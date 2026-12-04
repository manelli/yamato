use super::*;

fn invalid(text: &str) -> String {
    let config: Config = toml::from_str(text).expect("configuration parses");
    match config.validate() {
        Ok(()) => panic!("configuration should be rejected: {text}"),
        Err(error) => format!("{error:#}"),
    }
}

#[test]
fn config_rejects_cycles_and_resolves_relative_paths() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let file = directory.path().join("yamato.toml");
    fs::write(
        &file,
        r#"
        [[workflows.example.steps]]
        id = "first"
        objective = "Start"
        depends_on = ["second"]
        [[workflows.example.steps]]
        id = "second"
        objective = "Finish"
        depends_on = ["first"]
    "#,
    )?;
    let error = Config::load(Some(&file))
        .err()
        .context("configuration should reject the cycle")?;
    assert!(format!("{error:#}").contains("cycle"));
    fs::write(
        &file,
        r#"
        [projects.example]
        path = "project"
        workspace_setup = "bin/setup"
    "#,
    )?;
    let config = Config::load(Some(&file))?;
    let base = fs::canonicalize(directory.path())?;
    assert_eq!(config.projects["example"].path, base.join("project"));
    assert_eq!(
        config.projects["example"].workspace_setup,
        Some(base.join("bin/setup"))
    );
    Ok(())
}

#[test]
fn executables_resolve_against_the_file_or_home_and_bare_names_use_path() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let file = directory.path().join("yamato.toml");
    fs::write(
        &file,
        r#"
        [runtime]
        provider = "herdr"
        herdr = "bin/hc"
        tmux = "tmux"
        rex = "/opt/rex"
        rex_socket = "rex.sock"
        [providers.codex]
        executable = "~/bin/codex"
        [projects.home]
        path = "~"
        [workflows.review]
        description = "Review the change in natural language."
    "#,
    )?;
    let config = Config::load(Some(&file))?;
    let base = fs::canonicalize(directory.path())?;
    let home = PathBuf::from(env::var_os("HOME").context("tests need HOME")?);
    assert_eq!(config.runtime.herdr, Some(base.join("bin/hc")));
    assert_eq!(config.runtime.tmux, Some(PathBuf::from("tmux")));
    assert_eq!(config.runtime.rex, Some(PathBuf::from("/opt/rex")));
    assert_eq!(config.runtime.rex_socket, Some(base.join("rex.sock")));
    assert_eq!(config.providers["codex"].executable, home.join("bin/codex"));
    assert_eq!(config.projects["home"].path, home);
    Ok(())
}

#[test]
fn loading_reports_the_file_that_failed() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let file = directory.path().join("yamato.toml");
    let error = |file: &Path| match Config::load(Some(file)) {
        Ok(_) => panic!("{} should be rejected", file.display()),
        Err(error) => format!("{error:#}"),
    };
    assert!(error(&file).starts_with(&format!("reading {}: ", file.display())));
    fs::write(&file, "[limits]\nunknown = 1\n")?;
    assert!(error(&file).starts_with(&format!("parsing {}: ", file.display())));
    fs::write(&file, "[limits]\nmax_workers = 0\n")?;
    assert_eq!(
        error(&file),
        format!(
            "validating {}: limits.max_workers must be positive",
            file.display()
        )
    );
    Ok(())
}

#[test]
fn validation_rejects_out_of_range_limits_and_unknown_integrations() {
    for (text, message) in [
        (
            "[limits]\nreconcile_seconds = 0",
            "limits.reconcile_seconds must be 1–3600",
        ),
        (
            "[limits]\nworkspace_timeout_seconds = 3601",
            "limits.workspace_timeout_seconds must be 1–3600",
        ),
        (
            "[limits]\nretention_days = 0",
            "limits.retention_days must be 1–3650",
        ),
        (
            "[providers.gpt]\nexecutable = \"gpt\"",
            "unknown agent provider gpt",
        ),
        (
            "[supervisor]\nprovider = \"gpt\"",
            "unknown agent provider gpt",
        ),
        ("[runtime]\nprovider = \"screen\"", "unknown runtime screen"),
    ] {
        assert_eq!(invalid(text), message);
    }
}

#[test]
fn validation_rejects_malformed_workflows() {
    for (text, message) in [
        (
            "[[workflows.w.steps]]\nid = \" \"\nobjective = \"Start\"",
            "workflow w has a step with an empty id or objective",
        ),
        (
            "[[workflows.w.steps]]\nid = \"a\"\nobjective = \"Start\"\nprovider = \"gpt\"",
            "workflow w step a uses unknown agent provider gpt",
        ),
        (
            "[[workflows.w.steps]]\nid = \"a\"\nobjective = \"Start\"\n[[workflows.w.steps]]\nid = \"a\"\nobjective = \"Again\"",
            "workflow w repeats step a",
        ),
        ("[workflows.w]\ndescription = \" \"", "workflow w is empty"),
        (
            "[[workflows.w.steps]]\nid = \"a\"\nobjective = \"Start\"\ndepends_on = [\"b\"]",
            "invalid steps in workflow w: a depends on unknown item b",
        ),
    ] {
        assert_eq!(invalid(text), message);
    }
    // The last step waits for both earlier ones, the first of which unblocks only the second.
    let config: Config = toml::from_str(
        r#"
        [[workflows.w.steps]]
        id = "a"
        objective = "Start"
        provider = "claude"
        [[workflows.w.steps]]
        id = "b"
        objective = "Review"
        depends_on = ["a"]
        [[workflows.w.steps]]
        id = "c"
        objective = "Finish"
        depends_on = ["a", "b"]
    "#,
    )
    .expect("configuration parses");
    assert!(config.validate().is_ok());
}

#[test]
fn a_missing_optional_file_means_the_defaults() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let config = Config::read(&directory.path().join("missing.toml"), false)?;
    assert_eq!(config.limits.reconcile_seconds, 5);
    assert!(config.projects.is_empty());
    Ok(())
}

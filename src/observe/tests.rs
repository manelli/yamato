use std::fs;

use anyhow::Result;
use serde_json::json;

use super::*;
use crate::{domain::Id, testing::script};

fn command(program: &str, args: &[&str]) -> CheckCommand {
    CheckCommand {
        program: program.into(),
        args: args.iter().map(|arg| (*arg).to_owned()).collect(),
        cwd: None,
        format: CheckFormat::Json,
    }
}

fn error<T: std::fmt::Debug>(result: Result<T>) -> String {
    match result {
        Ok(value) => panic!("expected an error, got {value:?}"),
        Err(error) => format!("{error:#}"),
    }
}

fn check(command: CheckCommand, timeout_seconds: u64) -> Check {
    Check {
        id: Id::new_v4(),
        name: "Probe".into(),
        command,
        registered_by: None,
        objective: None,
        recipient: None,
        active: true,
        interval_seconds: DEFAULT_INTERVAL,
        timeout_seconds,
        next_poll: 0,
        failures: 0,
        last_error: None,
        observation: None,
    }
}

async fn sample_of(script: &str, format: CheckFormat) -> Result<Value> {
    let directory = tempfile::tempdir()?;
    let mut spec = resolve(command("/bin/sh", &["-c", script]), directory.path())?;
    spec.format = format;
    sample(&check(spec, 1)).await
}

#[test]
fn commands_are_validated_and_resolved_against_their_directory() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let cwd = directory.path();
    let file = cwd.join("file");
    fs::write(&file, "")?;
    for (spec, default_cwd, message) in [
        (
            command("sh", &[]),
            Path::new("relative"),
            "check working directory must be an existing absolute path",
        ),
        (
            command("sh", &[]),
            file.as_path(),
            "check working directory must be an existing absolute path",
        ),
        (command("", &[]), cwd, "check program is required"),
        (
            command("sh", &["x"; 129]),
            cwd,
            "check supports up to 128 arguments",
        ),
        (
            command("sh", &[&"x".repeat(32_769)]),
            cwd,
            "check arguments exceed 32 KiB",
        ),
        (
            command("sh", &["a\0b"]),
            cwd,
            "check argument contains a NUL character",
        ),
    ] {
        assert_eq!(error(resolve(spec, default_cwd)), message);
    }
    assert_eq!(
        error(resolve(command("bin/missing", &[]), cwd)),
        format!(
            "check program {} is unavailable or not executable",
            cwd.join("bin/missing").display()
        )
    );
    fs::create_dir(cwd.join("bin"))?;
    script(&cwd.join("bin/probe"), "#!/bin/sh\n")?;
    // Relative programs follow the check's directory, not the daemon's.
    assert!(resolve(command("bin/probe", &[]), Path::new("/")).is_err());
    let explicit = CheckCommand {
        cwd: Some(cwd.to_owned()),
        ..command("bin/probe", &[])
    };
    let resolved = resolve(explicit, Path::new("/"))?;
    assert_eq!(resolved.program, cwd.join("bin/probe"));
    assert_eq!(resolved.cwd.as_deref(), Some(cwd));
    let searched = resolve(command("sh", &[]), cwd)?;
    assert!(searched.program.is_absolute());
    Ok(())
}

#[tokio::test]
async fn samples_parse_json_or_text_and_report_failures() -> Result<()> {
    assert_eq!(
        sample_of("printf '{\"ready\":true}'", CheckFormat::Json).await?,
        json!({"ready": true})
    );
    assert_eq!(
        sample_of("printf 'line one\\r\\n\\n'", CheckFormat::Text).await?,
        json!("line one")
    );
    for (script, format, message) in [
        (
            "echo oops >&2; exit 3",
            CheckFormat::Json,
            "check process returned exit status: 3: oops".to_owned(),
        ),
        (
            "head -c 65537 /dev/zero",
            CheckFormat::Text,
            "check output exceeds 65536 bytes".into(),
        ),
        (
            "printf '{'",
            CheckFormat::Json,
            "check did not return a JSON value at line 1, column 1".into(),
        ),
        (
            "printf '\\377'",
            CheckFormat::Text,
            "check output is not valid UTF-8: invalid utf-8 sequence of 1 bytes from index 0"
                .into(),
        ),
        (
            "sleep 5",
            CheckFormat::Text,
            "/bin/sh timed out after 1s".into(),
        ),
    ] {
        assert_eq!(error(sample_of(script, format).await), message, "{script}");
    }
    let unplaced = check(command("/bin/sh", &[]), 1);
    assert_eq!(
        error(sample(&unplaced).await),
        "check has no recorded working directory"
    );
    Ok(())
}

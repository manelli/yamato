use std::{
    ffi::OsStr,
    fs,
    os::unix::{ffi::OsStrExt, net::UnixListener},
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result};
use serde_json::json;
use tokio::process::Command;

use crate::{
    config::Config,
    domain::{Id, Role},
    testing::{Harness, PROVIDER, script},
};

use super::{
    bounded, checked, executable, installed,
    providers::{self, Invocation, LaunchCommand, Provider},
    run,
    runtimes::{self, Runtime, Session},
    version,
};

#[test]
fn executables_resolve_by_path_or_search_path() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let program = script(&directory.path().join("tool"), "#!/bin/sh\n")?;
    assert_eq!(executable(&program), Some(program.clone()));
    fs::write(directory.path().join("plain"), "")?;
    assert_eq!(executable(&directory.path().join("plain")), None);
    assert_eq!(executable(directory.path()), None);
    assert!(executable(Path::new("sh")).is_some_and(|path| path.is_absolute()));
    assert_eq!(executable(Path::new("yamato-missing-program")), None);
    assert!(installed("sh").is_some());
    assert_eq!(installed("yamato-missing-program"), None);
    Ok(())
}

#[tokio::test]
async fn run_sends_input_and_tolerates_programs_that_ignore_it() -> Result<()> {
    let output = run(
        Command::new("cat").arg("-"),
        Duration::from_secs(5),
        Some(b"payload".to_vec()),
    )
    .await?;
    assert_eq!(output.stdout, b"payload");
    let output = run(
        &mut Command::new("true"),
        Duration::from_secs(5),
        Some(vec![0; 1 << 20]),
    )
    .await?;
    assert!(output.status.success());
    // A NUL byte fails before a process exists, unlike exec errors, which emulators may report
    // as exit status 127.
    let error = run(
        &mut Command::new("bad\0program"),
        Duration::from_secs(5),
        None,
    )
    .await
    .err()
    .context("invalid programs cannot start")?;
    assert!(error.to_string().starts_with("starting "), "{error:#}");
    Ok(())
}

#[tokio::test]
async fn timeouts_kill_the_whole_process_group() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let marker = directory.path().join("survivor");
    let error = run(
        Command::new("sh")
            .args(["-c", "(sleep 1; touch \"$0\") & sleep 30"])
            .arg(&marker),
        Duration::from_millis(300),
        None,
    )
    .await
    .err()
    .context("the command should time out")?;
    assert_eq!(error.to_string(), "sh timed out after 0.3s");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(!marker.exists(), "a helper outlived the timeout");
    Ok(())
}

#[tokio::test]
async fn output_is_bounded_and_failures_report_stderr() -> Result<()> {
    let oversized = vec![0_u8; 4 * 1024 * 1024 + 1];
    let error = bounded(&oversized[..]).await.err().context("over limit")?;
    assert_eq!(error.to_string(), "adapter output exceeded 4 MiB");
    let flood = run(
        Command::new("head").args(["-c", "4194305", "/dev/zero"]),
        Duration::from_secs(10),
        None,
    )
    .await
    .err()
    .context("a program cannot exceed the output limit")?;
    assert_eq!(flood.to_string(), "adapter output exceeded 4 MiB");
    let failure = run(
        Command::new("sh").args(["-c", "printf '\\n  \\n\\033[31mboom\\n' >&2; exit 3"]),
        Duration::from_secs(5),
        None,
    )
    .await?;
    let error = checked("probe", failure).err().context("nonzero exit")?;
    assert_eq!(error.to_string(), "probe returned exit status: 3: [31mboom");
    let silent = run(&mut Command::new("false"), Duration::from_secs(5), None).await?;
    let error = checked("probe", silent).err().context("nonzero exit")?;
    assert_eq!(error.to_string(), "probe returned exit status: 1: ");
    Ok(())
}

#[tokio::test]
async fn versions_come_from_the_first_output_line() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let program = script(&directory.path().join("tool"), PROVIDER)?;
    assert_eq!(
        version(program.as_os_str()).await.as_deref(),
        Some("provider fixture 1.0")
    );
    assert_eq!(version(OsStr::new("false")).await, None);
    assert_eq!(version(OsStr::new("/nonexistent/tool")).await, None);
    Ok(())
}

fn provider(harness: &Harness, id: &str) -> Result<Provider> {
    providers::discover(&harness.core.config)
        .into_iter()
        .find(|provider| provider.id == id)
        .context("provider is not discovered")
}

fn invocation<'a>(
    agent: Id,
    resume: Option<&'a str>,
    prompt: Option<&'a str>,
    yamato: &'a Path,
    state_dir: &'a Path,
) -> Invocation<'a> {
    Invocation {
        agent,
        launch: Id::nil(),
        model: Some("fixture-model"),
        resume,
        instructions: "Guidance",
        prompt,
        yamato,
        state_dir,
    }
}

fn strings(command: &LaunchCommand) -> Vec<String> {
    command
        .args
        .iter()
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect()
}

#[test]
fn codex_passes_mcp_and_instructions_as_toml_overrides() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let codex = provider(&harness, "codex")?;
    let agent = Id::new_v4();
    let yamato = Path::new("/fixtures/yamato \"quoted\"");
    let state = Path::new("/state dir");
    let fresh = codex.build(invocation(agent, None, None, yamato, state))?;
    assert_eq!(fresh.binary, harness.fixtures.join("codex"));
    assert_eq!(fresh.provider_ref, None);
    let args = strings(&fresh);
    assert_eq!(&args[..2], ["--model", "fixture-model"]);
    let overrides: toml::Table = args[2..]
        .chunks(2)
        .map(|pair| {
            assert_eq!(pair[0], "-c");
            let (key, value) = pair[1].split_once('=').context("override")?;
            let value: toml::Table = toml::from_str(&format!("v = {value}"))?;
            Ok((key.to_owned(), value["v"].clone()))
        })
        .collect::<Result<_>>()?;
    assert_eq!(
        overrides["mcp_servers.yamato_orchestrator.command"].as_str(),
        Some("/fixtures/yamato \"quoted\"")
    );
    assert_eq!(
        overrides["mcp_servers.yamato_orchestrator.args"],
        toml::Value::try_from([
            "--state-dir",
            "/state dir",
            "mcp",
            "--agent",
            agent.to_string().as_str()
        ])?
    );
    assert_eq!(
        overrides["developer_instructions"].as_str(),
        Some("Guidance")
    );

    let resumed = codex.build(invocation(
        agent,
        Some("session-7"),
        Some("Go"),
        yamato,
        state,
    ))?;
    assert_eq!(resumed.provider_ref.as_deref(), Some("session-7"));
    assert_eq!(strings(&resumed)[8..], ["resume", "session-7", "--", "Go"]);
    Ok(())
}

#[test]
fn claude_records_a_known_session_and_resumes_it() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let claude = provider(&harness, "claude")?;
    let agent = Id::new_v4();
    let state = Path::new("/state");
    let fresh = claude.build(Invocation {
        launch: Id::from_u128(7),
        ..invocation(
            agent,
            None,
            Some("Objective"),
            Path::new("/bin/yamato"),
            state,
        )
    })?;
    let session = Id::from_u128(7).to_string();
    assert_eq!(fresh.provider_ref.as_deref(), Some(session.as_str()));
    let args = strings(&fresh);
    let config = json!({"mcpServers":{"yamato_orchestrator":{"command":"/bin/yamato","args":["--state-dir","/state","mcp","--agent",agent.to_string()]}}});
    assert_eq!(
        args,
        [
            "--model",
            "fixture-model",
            "--append-system-prompt",
            "Guidance",
            "--session-id",
            &session,
            "--mcp-config",
            &config.to_string(),
            "--",
            "Objective",
        ]
    );
    let resumed = claude.build(invocation(
        agent,
        Some("abc"),
        None,
        Path::new("/bin/yamato"),
        state,
    ))?;
    assert_eq!(resumed.provider_ref.as_deref(), Some("abc"));
    assert_eq!(strings(&resumed)[4..6], ["--resume", "abc"]);
    assert_eq!(strings(&resumed).last().map(String::as_str), Some("--"));
    Ok(())
}

#[test]
fn providers_validate_references_paths_and_availability() -> Result<()> {
    let harness = Harness::with("herdr", |config| {
        config.providers.get_mut("claude").unwrap().executable = "/nonexistent/claude".into();
    })?;
    let codex = provider(&harness, "codex")?;
    let state = Path::new("/state");
    let yamato = Path::new("/bin/yamato");
    for reference in ["-flag", "line\nbreak"] {
        let error = codex
            .build(invocation(Id::nil(), Some(reference), None, yamato, state))
            .err()
            .context("invalid reference")?;
        assert_eq!(error.to_string(), "invalid provider session reference");
    }
    let invalid = PathBuf::from(OsStr::from_bytes(b"/tmp/\xff"));
    let error = codex
        .build(invocation(Id::nil(), None, None, &invalid, state))
        .err()
        .context("non-UTF-8 executable")?;
    assert_eq!(
        error.to_string(),
        "yamato executable path must be UTF-8 for MCP"
    );
    let error = codex
        .build(invocation(Id::nil(), None, None, yamato, &invalid))
        .err()
        .context("non-UTF-8 state")?;
    assert_eq!(
        error.to_string(),
        "state directory path must be UTF-8 for MCP"
    );
    let antigravity = provider(&harness, "antigravity")?;
    let error = antigravity
        .build(invocation(Id::nil(), None, None, yamato, &invalid))
        .err()
        .context("non-UTF-8 state")?;
    assert_eq!(
        error.to_string(),
        "state directory path must be UTF-8 for MCP"
    );
    let fresh = antigravity.build(invocation(Id::nil(), None, None, yamato, state))?;
    assert_eq!(strings(&fresh).last().map(String::as_str), Some("Guidance"));

    let claude = provider(&harness, "claude")?;
    assert_eq!(claude.executable, None);
    let error = claude
        .build(invocation(Id::nil(), None, None, yamato, state))
        .err()
        .context("unavailable provider")?;
    assert_eq!(error.to_string(), "provider claude is unavailable");
    assert!(providers::is_supported("antigravity") && !providers::is_supported("gpt"));
    Ok(())
}

#[tokio::test]
async fn providers_describe_installation_and_version() -> Result<()> {
    let harness = Harness::with("herdr", |config| {
        config.providers.remove("antigravity");
        config.providers.get_mut("claude").unwrap().executable = "/nonexistent/claude".into();
    })?;
    let described = provider(&harness, "codex")?.describe().await;
    assert_eq!(described["version"], "provider fixture 1.0");
    assert_eq!(described["available"], true);
    let missing = provider(&harness, "claude")?.describe().await;
    assert_eq!(missing["installed"], false);
    assert_eq!(missing["available"], false);
    Ok(())
}

#[tokio::test]
async fn runtimes_whose_version_command_fails_are_unavailable() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let broken = script(&directory.path().join("broken"), "#!/bin/sh\nexit 1\n")?;
    let harness = Harness::with("herdr", |config| {
        config.runtime.herdr = Some(broken.clone());
        config.runtime.tmux = Some(broken.clone());
        config.runtime.rex = Some(broken.clone());
    })?;
    for id in ["herdr", "tmux", "rex"] {
        let described = runtime(&harness, id)?.describe().await;
        assert_eq!(
            (
                described["installed"].clone(),
                described["available"].clone()
            ),
            (json!(true), json!(false)),
            "{id}"
        );
    }
    Ok(())
}

fn runtime(harness: &Harness, id: &str) -> Result<Runtime> {
    runtime_in(&harness.core.config, &harness.state, id)
}

fn runtime_in(config: &Config, state: &Path, id: &str) -> Result<Runtime> {
    runtimes::discover(config, state)
        .into_iter()
        .find(|runtime| runtime.id == id)
        .context("runtime is not discovered")
}

fn program(harness: &Harness) -> LaunchCommand {
    LaunchCommand {
        binary: harness.fixtures.join("codex"),
        args: vec!["--flag".into()],
        provider_ref: None,
    }
}

fn reference(session: Session) -> Result<String> {
    match session {
        Session::Live { reference } => Ok(reference),
        _ => anyhow::bail!("session is not live"),
    }
}

async fn error_of(result: impl Future<Output = Result<Session>>) -> Result<String> {
    Ok(format!(
        "{:#}",
        result.await.err().context("operation should fail")?
    ))
}

#[tokio::test]
async fn herdr_launches_labelled_terminals_and_reads_their_state() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let herdr = runtime(&harness, "herdr")?;
    let described = herdr.describe().await;
    assert_eq!(described["version"], "hc fixture 0.1.23");
    assert_eq!(described["parent_links"], true);
    let agent = harness.agent(Role::Worker, "herdr")?;
    assert_eq!(herdr.launch(&agent, &program(&harness), None).await?, "t1");
    let args = fs::read_to_string(harness.fixtures.join("t1.args"))?;
    assert!(args.contains(&format!("--label yamato_launch={}", agent.launch_id)));
    assert!(args.contains("--no-parent -- ") && args.ends_with("codex --flag\n"));
    let child = harness.agent(Role::Worker, "herdr")?;
    herdr.launch(&child, &program(&harness), Some("t1")).await?;
    assert!(
        fs::read_to_string(harness.fixtures.join("t2.args"))?
            .contains("--parent t1 --outlive-parent")
    );

    assert_eq!(
        reference(herdr.inspect(agent.launch_id, None).await?)?,
        "t1"
    );
    assert!(matches!(
        herdr.inspect(Id::new_v4(), None).await?,
        Session::Missing
    ));
    fs::write(harness.fixtures.join("t1.state"), "finished")?;
    fs::write(harness.fixtures.join("t1.exit"), "3")?;
    assert!(matches!(
        herdr.inspect(agent.launch_id, None).await?,
        Session::Exited {
            exit_code: Some(3),
            ..
        }
    ));
    fs::write(harness.fixtures.join("t1.state"), "paused")?;
    assert_eq!(
        error_of(herdr.inspect(agent.launch_id, None)).await?,
        "Herdr terminal state is paused"
    );
    harness.flag("duplicate")?;
    assert_eq!(
        error_of(herdr.inspect(child.launch_id, None)).await?,
        "multiple Herdr terminals share this launch label"
    );
    harness.flag("garbage")?;
    assert!(
        error_of(herdr.inspect(child.launch_id, None))
            .await?
            .starts_with("invalid Herdr terminal list")
    );
    harness.flag("disconnected")?;
    assert_eq!(
        error_of(herdr.inspect(child.launch_id, None)).await?,
        "herdr returned exit status: 1: server unavailable"
    );

    assert_eq!(
        herdr.attach("t2"),
        Some(vec![
            harness.fixtures.join("hc").display().to_string(),
            "attach".into(),
            "t2".into()
        ])
    );
    assert_eq!(herdr.native_session("t2", child.launch_id), None);
    assert_eq!(herdr.output("t2", 2).await?, "second\nthird");
    herdr.interrupt("t2").await?;
    herdr.stop("t2").await?;
    assert_eq!(
        fs::read_to_string(harness.fixtures.join("t2.state"))?,
        "finished"
    );
    let calls = harness.calls("hc");
    assert!(calls.contains("interrupt --json t2") && calls.contains("read --lines 2 t2"));
    Ok(())
}

#[tokio::test]
async fn herdr_rejects_unusable_launch_receipts() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let herdr = runtime(&harness, "herdr")?;
    let agent = harness.agent(Role::Worker, "herdr")?;
    for (flag, message) in [
        ("bad-receipt", "invalid local Herdr terminal address"),
        (
            "fail-launch",
            "herdr returned exit status: 1: launch refused",
        ),
        ("lose-receipt", "herdr returned exit status: 1: "),
    ] {
        harness.flag(flag)?;
        let error = herdr.launch(&agent, &program(&harness), None).await.err();
        assert_eq!(
            format!("{:#}", error.context("launch should fail")?),
            message
        );
        let _ = fs::remove_file(harness.fixtures.join(flag));
    }
    Ok(())
}

#[tokio::test]
async fn tmux_uses_a_private_server_and_reports_window_zero() -> Result<()> {
    let harness = Harness::new("tmux")?;
    let tmux = runtime(&harness, "tmux")?;
    assert_eq!(tmux.describe().await["version"], "tmux 3.8");
    assert!(!tmux.parent_links());
    let agent = harness.agent(Role::Worker, "tmux")?;
    let name = tmux.launch(&agent, &program(&harness), None).await?;
    assert_eq!(name.len(), 32);
    assert_eq!(
        fs::read_to_string(harness.state.join("tmux.conf"))?,
        "set -g remain-on-exit on\n"
    );
    tmux.launch(
        &harness.agent(Role::Worker, "tmux")?,
        &program(&harness),
        None,
    )
    .await?;
    let session = harness.fixtures.join("tmux.sessions").join(&name);
    assert_eq!(reference(tmux.inspect(agent.launch_id, None).await?)?, name);
    fs::write(&session, "1|7")?;
    assert!(matches!(
        tmux.inspect(agent.launch_id, None).await?,
        Session::Exited {
            exit_code: Some(7),
            ..
        }
    ));
    fs::write(&session, "x|")?;
    assert_eq!(
        error_of(tmux.inspect(agent.launch_id, None)).await?,
        "invalid tmux pane state"
    );
    assert!(matches!(
        tmux.inspect(Id::new_v4(), None).await?,
        Session::Missing
    ));
    let socket = harness.state.join("t.sock").display().to_string();
    assert_eq!(
        tmux.attach(&name),
        Some(vec![
            harness.fixtures.join("tmux").display().to_string(),
            "-S".into(),
            socket,
            "attach-session".into(),
            "-t".into(),
            format!("={name}"),
        ])
    );
    assert_eq!(tmux.output(&name, 2).await?, "two\nthree");
    tmux.interrupt(&name).await?;
    tmux.stop(&name).await?;
    assert!(!session.exists());
    harness.flag("disconnected")?;
    assert_eq!(
        error_of(tmux.inspect(agent.launch_id, None)).await?,
        "tmux returned exit status: 1: lost server"
    );
    harness.flag("fail-launch")?;
    let error = tmux.launch(&agent, &program(&harness), None).await.err();
    assert_eq!(
        format!("{:#}", error.context("launch should fail")?),
        "tmux returned exit status: 1: tmux launch refused"
    );
    Ok(())
}

#[tokio::test]
async fn tmux_sessions_are_gone_when_the_private_server_is_not_running() -> Result<()> {
    let harness = Harness::new("tmux")?;
    let state = harness.directory.path().join("stopped");
    fs::create_dir(&state)?;
    let tmux = runtime_in(&harness.core.config, &state, "tmux")?;
    assert!(matches!(
        tmux.inspect(Id::new_v4(), None).await?,
        Session::Gone
    ));
    drop(UnixListener::bind(state.join("t.sock"))?);
    assert!(state.join("t.sock").exists());
    assert!(matches!(
        tmux.inspect(Id::new_v4(), None).await?,
        Session::Gone
    ));
    Ok(())
}

#[tokio::test]
async fn rex_tracks_the_exact_terminal_block() -> Result<()> {
    let harness = Harness::with("rex", |config| {
        config.runtime.rex_socket = Some("/fixtures/rex.sock".into());
    })?;
    let rex = runtime(&harness, "rex")?;
    let described = rex.describe().await;
    assert_eq!(described["version"], "1.0.1");
    assert_eq!(described["attach_cli"], false);
    let agent = harness.agent(Role::Worker, "rex")?;
    let launched = rex.launch(&agent, &program(&harness), None).await?;
    let session = "session:00000000-0000-4000-8000-000000000001";
    let block = "block:00000000-0000-4000-9000-000000000001";
    assert_eq!(launched, format!("{session}/{block}"));
    assert!(
        harness
            .calls("rex")
            .contains("-S /fixtures/rex.sock new y-")
    );
    assert_eq!(rex.attach(&launched), None);
    let native = rex
        .native_session(&launched, agent.launch_id)
        .context("Rex reports its native session")?;
    assert_eq!(native["block_id"], block);
    assert_eq!(native["socket"], "/fixtures/rex.sock");
    assert_eq!(native["client"], "Rex");
    assert_eq!(rex.native_session("invalid", agent.launch_id), None);

    assert_eq!(
        reference(rex.inspect(agent.launch_id, None).await?)?,
        launched
    );
    assert_eq!(
        reference(rex.inspect(agent.launch_id, Some(&launched)).await?)?,
        launched
    );
    assert!(matches!(
        rex.inspect(Id::new_v4(), None).await?,
        Session::Missing
    ));
    let state = harness.fixtures.join(format!("{block}.state"));
    fs::write(&state, "exited 4")?;
    assert!(matches!(
        rex.inspect(agent.launch_id, Some(&launched)).await?,
        Session::Exited {
            exit_code: Some(4),
            ..
        }
    ));
    fs::write(&state, "exited -1")?;
    assert!(matches!(
        rex.inspect(agent.launch_id, Some(&launched)).await?,
        Session::Exited {
            exit_code: None,
            ..
        }
    ));
    fs::write(&state, "none")?;
    assert_eq!(
        error_of(rex.inspect(agent.launch_id, None)).await?,
        "Rex terminal has no observable child or exit status"
    );
    let other = format!("session:00000000-0000-4000-8000-000000000009/{block}");
    assert_eq!(
        error_of(rex.inspect(agent.launch_id, Some(&other))).await?,
        "Rex launch name now refers to a different session"
    );
    for (flag, message) in [
        ("not-terminal", "Rex launch block is not a terminal"),
        ("no-blocks", "Rex launch has no unique block"),
        ("bad-block", "invalid Rex block ID"),
        ("bad-session", "invalid Rex session ID"),
        ("duplicate", "multiple Rex sessions share this launch name"),
    ] {
        harness.flag(flag)?;
        assert_eq!(error_of(rex.inspect(agent.launch_id, None)).await?, message);
        harness.unflag(flag)?;
    }

    assert_eq!(rex.output(&launched, 5).await?, "alpha\nbeta");
    rex.interrupt(&launched).await?;
    rex.stop(&launched).await?;
    assert_eq!(fs::read_to_string(&state)?, "exited 0");
    for invalid in ["no-separator", "session:x/block:y"] {
        let error = rex.stop(invalid).await.err().context("invalid reference")?;
        assert_eq!(error.to_string(), "invalid Rex runtime reference");
    }
    harness.flag("empty-receipt")?;
    let error = rex.launch(&agent, &program(&harness), None).await.err();
    assert_eq!(
        error.context("launch should fail")?.to_string(),
        "Rex launch returned no terminal block"
    );
    Ok(())
}

#[tokio::test]
async fn unavailable_runtimes_describe_themselves_and_use_default_clients() -> Result<()> {
    let harness = Harness::with("herdr", |config| {
        config.runtime.herdr = Some("/nonexistent/hc".into());
        config.runtime.tmux = Some("/nonexistent/tmux".into());
        config.runtime.rex = Some("/nonexistent/rex".into());
    })?;
    for id in ["herdr", "tmux", "rex"] {
        let runtime = runtime(&harness, id)?;
        assert_eq!(runtime.executable, None);
        let described = runtime.describe().await;
        assert_eq!(
            (
                described["installed"].clone(),
                described["available"].clone()
            ),
            (json!(false), json!(false))
        );
        let error = runtime
            .stop("t1")
            .await
            .err()
            .context("unavailable runtime")?;
        assert_eq!(error.to_string(), format!("runtime {id} is unavailable"));
    }
    assert_eq!(
        runtime(&harness, "herdr")?.attach("t1").context("attach")?[0],
        "herdr-core"
    );
    assert_eq!(
        runtime(&harness, "tmux")?.attach("t1").context("attach")?[0],
        "tmux"
    );
    assert_eq!(runtimes::canonical_id("herdr-core"), "herdr");
    assert!(runtimes::is_supported("herdr-core") && !runtimes::is_supported("screen"));
    runtimes::attach_client("true", &[])?;
    let error = runtimes::attach_client("false", &[])
        .err()
        .context("client fails")?;
    assert_eq!(
        error.to_string(),
        "runtime client exited with exit status: 1"
    );
    Ok(())
}

#[test]
fn unconfigured_runtimes_are_found_on_the_search_path() -> Result<()> {
    let state = tempfile::tempdir()?;
    let runtimes = runtimes::discover(&Config::default(), state.path());
    let ids: Vec<_> = runtimes.iter().map(|runtime| runtime.id).collect();
    assert_eq!(ids, ["herdr", "tmux", "rex"]);
    for runtime in runtimes {
        if let Some(path) = runtime.executable {
            assert!(path.is_absolute());
        }
    }
    Ok(())
}

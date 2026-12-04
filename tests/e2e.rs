use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader, Read, Write},
    os::unix::{fs::PermissionsExt, net::UnixStream},
    path::{Path, PathBuf},
    process::{Child, ChildStdin, ChildStdout, Command, ExitStatus, Output, Stdio},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use rustix::process::{Pid, Signal, kill_process};
use serde_json::{Value, json};
use tempfile::{Builder, TempDir};
use uuid::Uuid;

const YAMATO: &str = env!("CARGO_BIN_EXE_yamato");
const REX_FIXTURE: &str = include_str!("fixtures/rex.sh");

// The fixture intentionally loses the launch receipt after writing an inventory entry.
// It implements only the documented CLI responses used by the adapter.
const HERDR_FIXTURE: &str = r#"#!/bin/sh
set -eu
test_root=$(dirname "$0")
case "$1" in
  --version) printf '%s\n' 'hc fixture' ;;
  run)
    shift
    while test "$#" -gt 0; do
      case "$1" in
        --label) launch_id=${2#yamato_launch=}; shift 2 ;;
        --) break ;;
        *) shift ;;
      esac
    done
    n=$(wc -l < "$test_root/launches" | tr -d ' ')
    ref="t$((n+1))"
    printf '%s\n' "$ref" >> "$test_root/launches"
    printf '%s\n' "$ref" > "$test_root/$launch_id"
    if test -f "$test_root/lose-receipt"; then
      rm "$test_root/lose-receipt"
      exit 1
    fi
    printf '{"address":"%s","state":"live"}\n' "$ref"
    ;;
  attach) exit 0 ;;
  ls)
    if test -f "$test_root/disconnected"; then exit 1; fi
    for current in "$@"; do
      case "$current" in yamato_launch=*) launch_id=${current#yamato_launch=} ;; esac
    done
    if test -f "$test_root/$launch_id"; then
      ref=$(cat "$test_root/$launch_id")
      printf '{"terminals":[{"address":"%s","state":"live"}]}\n' "$ref"
    else
      printf '{"terminals":[]}\n'
    fi
    ;;
  *) exit 2 ;;
esac
"#;

struct Process(Child);

impl Process {
    /// Waits for the process to exit by itself.
    fn finish(&mut self, within: Duration) -> Result<Option<ExitStatus>> {
        let deadline = Instant::now() + within;
        loop {
            if let Some(status) = self.0.try_wait()? {
                return Ok(Some(status));
            }
            if Instant::now() >= deadline {
                return Ok(None);
            }
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn signal(&self, signal: Signal) -> Result<()> {
        let pid = Pid::from_raw(i32::try_from(self.0.id())?).context("process ID")?;
        kill_process(pid, signal)?;
        Ok(())
    }

    /// Asks the process to stop and returns how it exited.
    fn stop(mut self, signal: Signal) -> Result<ExitStatus> {
        self.signal(signal)?;
        self.finish(Duration::from_secs(20))?
            .context("process did not stop")
    }

    /// Ends the process abruptly, as a crash or power loss would.
    fn crash(mut self) -> Result<()> {
        self.0.kill()?;
        self.0.wait()?;
        Ok(())
    }
}

impl Drop for Process {
    /// Stops the process cleanly when possible, so instrumented builds record their coverage.
    fn drop(&mut self) {
        if matches!(self.0.try_wait(), Ok(None)) {
            let _ = self.signal(Signal::TERM);
            if !matches!(self.finish(Duration::from_secs(20)), Ok(Some(_))) {
                let _ = self.0.kill();
            }
        }
        let _ = self.0.wait();
    }
}

struct Environment {
    _directory: TempDir,
    state: PathBuf,
    config: PathBuf,
    variables: BTreeMap<String, PathBuf>,
}

impl Environment {
    fn with_runtime(runtime: &str, override_path: Option<&Path>, provider: &Path) -> Result<Self> {
        let directory = Builder::new().prefix("ym-").tempdir_in("/tmp")?;
        let state = directory.path().join("state");
        let config = directory.path().join("config.toml");
        let runtime_override = match (runtime, override_path) {
            ("herdr", Some(path)) => format!("herdr = {:?}\n", path.to_str().unwrap()),
            ("tmux", Some(path)) => format!("tmux = {:?}\n", path.to_str().unwrap()),
            _ => String::new(),
        };
        fs::write(
            &config,
            format!(
                "[limits]\nreconcile_seconds=1\n[runtime]\nprovider={runtime:?}\n{runtime_override}[providers.codex]\nexecutable={:?}\n",
                provider.to_str().unwrap()
            ),
        )?;
        Ok(Self {
            _directory: directory,
            state,
            config,
            variables: BTreeMap::new(),
        })
    }

    fn command(&self) -> Command {
        let mut command = Command::new(YAMATO);
        command
            .arg("--state-dir")
            .arg(&self.state)
            .arg("--config")
            .arg(&self.config)
            .envs(&self.variables);
        command
    }

    fn daemon(&self) -> Result<Process> {
        let child = self
            .command()
            .arg("daemon")
            .stderr(Stdio::inherit())
            .spawn()?;
        let mut process = Process(child);
        eventually(|| {
            if let Some(status) = process.0.try_wait()? {
                anyhow::bail!("daemon exited during startup: {status}");
            }
            Ok(ready(&self.state.join("api.sock")))
        })?;
        Ok(process)
    }

    fn run(&self, args: &[&str]) -> Result<Value> {
        let output = self.command().args(args).output()?;
        ensure!(
            output.status.success(),
            "yamato {:?}: {}",
            args.first(),
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(serde_json::from_slice(&output.stdout)?)
    }

    /// Runs a command that must fail and returns its output and error text.
    fn fail(&self, args: &[&str]) -> Result<(Value, String)> {
        let mut command = self.command();
        command.args(args);
        failure(exits(command)?)
    }

    fn configure(&self, extra: &str) -> Result<()> {
        let config = fs::read_to_string(&self.config)?;
        fs::write(&self.config, format!("{config}{extra}"))?;
        Ok(())
    }

    fn call(&self, name: &str, arguments: Value) -> Result<Value> {
        self.run(&["call", name, &arguments.to_string()])
    }
}

struct Client {
    process: Process,
    input: Option<ChildStdin>,
    output: BufReader<ChildStdout>,
    next_id: u64,
}

impl Drop for Client {
    /// The bridge exits on its own once its input ends.
    fn drop(&mut self) {
        self.input.take();
        let _ = self.process.finish(Duration::from_secs(10));
    }
}

impl Client {
    fn open(env: &Environment, agent: &Value) -> Result<Self> {
        let mut process = env
            .command()
            .args([
                "mcp",
                "--agent",
                agent.as_str().context("missing agent ID")?,
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let input = process.stdin.take();
        let output = BufReader::new(process.stdout.take().context("bridge output")?);
        let mut client = Self {
            process: Process(process),
            input,
            output,
            next_id: 1,
        };
        assert_eq!(
            client.exchange("initialize", json!({"protocolVersion":"2025-11-25"}))?["protocolVersion"],
            "2025-11-25"
        );
        client.send(&json!({"jsonrpc":"2.0","method":"notifications/initialized"}))?;
        Ok(client)
    }

    fn send(&mut self, message: &Value) -> Result<()> {
        let input = self.input.as_mut().context("bridge input is closed")?;
        writeln!(input, "{message}")?;
        Ok(())
    }

    fn exchange(&mut self, method: &str, params: Value) -> Result<Value> {
        let id = self.next_id;
        self.next_id += 1;
        self.send(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))?;
        let mut line = String::new();
        self.output.read_line(&mut line)?;
        let response: Value = serde_json::from_str(&line)?;
        assert_eq!(response["id"], id);
        ensure!(
            response.get("error").is_none(),
            "MCP protocol error: {}",
            response["error"]
        );
        Ok(response["result"].clone())
    }

    fn call(&mut self, name: &str, arguments: Value) -> Result<Value> {
        let result = self.exchange("tools/call", json!({"name":name,"arguments":arguments}))?;
        ensure!(
            result["isError"] != true,
            "MCP tool failed: {}",
            result["content"]
        );
        Ok(result["structuredContent"]["result"].clone())
    }
}

/// Reports whether the daemon answers a ping. Accepting a connection is not enough: the daemon
/// handles signals only once it serves requests.
fn ready(socket: &Path) -> bool {
    let ping = || -> Result<bool> {
        let mut stream = UnixStream::connect(socket)?;
        stream.write_all(b"{\"method\":\"ping\"}\n")?;
        let mut reply = String::new();
        BufReader::new(stream).read_line(&mut reply)?;
        Ok(reply.contains("\"ready\":true"))
    };
    ping().unwrap_or(false)
}

/// Runs a command that should exit by itself. One that keeps running, such as a daemon that
/// started after all, is stopped so the test fails instead of hanging.
fn exits(mut command: Command) -> Result<Output> {
    let child = command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut process = Process(child);
    let status = process
        .finish(Duration::from_secs(20))?
        .context("command did not exit")?;
    let mut stdout = Vec::new();
    let mut stderr = Vec::new();
    process
        .0
        .stdout
        .take()
        .context("stdout")?
        .read_to_end(&mut stdout)?;
    process
        .0
        .stderr
        .take()
        .context("stderr")?
        .read_to_end(&mut stderr)?;
    Ok(Output {
        status,
        stdout,
        stderr,
    })
}

fn failure(output: Output) -> Result<(Value, String)> {
    ensure!(
        !output.status.success(),
        "command unexpectedly succeeded: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let stdout = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
    Ok((stdout, String::from_utf8_lossy(&output.stderr).into_owned()))
}

fn make_executable(path: &Path, body: &str) -> Result<()> {
    fs::write(path, body)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

fn eventually(mut condition: impl FnMut() -> Result<bool>) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(9);
    while Instant::now() < deadline {
        if condition()? {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(75));
    }
    anyhow::bail!("condition did not become true before deadline");
}

fn fake_environment() -> Result<(TempDir, Environment)> {
    let fixtures = Builder::new().prefix("yf-").tempdir_in("/tmp")?;
    let hc = fixtures.path().join("hc");
    let provider = fixtures.path().join("codex");
    make_executable(&hc, HERDR_FIXTURE)?;
    make_executable(&provider, "#!/bin/sh\nprintf '%s\\n' 'codex fixture'\n")?;
    fs::write(fixtures.path().join("launches"), "")?;
    let env = Environment::with_runtime("herdr", Some(&hc), &provider)?;
    Ok((fixtures, env))
}

#[test]
fn mcp_coordination_and_uncertain_launch_recovery() -> Result<()> {
    let (fixtures, env) = fake_environment()?;
    let daemon = env.daemon()?;
    let supervisor = env.run(&["start-supervisor", "--runtime", "herdr"])?;
    assert_eq!(supervisor["runtime"], "herdr");
    let mut coordinator = Client::open(&env, &supervisor["id"])?;
    assert!(
        coordinator.exchange("tools/list", json!({}))?["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == "spawn_agent" && tool["inputSchema"]["type"] == "object")
    );
    let objective = coordinator.call(
        "create_objective",
        json!({"description":"Compare two data interpretations"}),
    )?;
    let plan = coordinator.call(
        "record_plan",
        json!({
            "objective":objective["id"],"description":"Have two workers exchange evidence",
            "decision":"supervisor_reported_approval"
        }),
    )?;
    assert_eq!(plan["author"], supervisor["id"]);
    let task = coordinator.call(
        "create_task",
        json!({"objective":objective["id"],"description":"Inspect common evidence"}),
    )?;

    let request = Uuid::new_v4();
    fs::write(fixtures.path().join("lose-receipt"), "")?;
    let worker_args = json!({"request_id":request,"task":task["id"]});
    let a = coordinator.call("spawn_agent", worker_args.clone())?;
    assert_eq!(a["state"], "unknown");
    // The restart follows a crash, so the daemon must replace the stale socket.
    daemon.crash()?;
    assert!(env.state.join("api.sock").exists());
    rusqlite::Connection::open(env.state.join("state.db"))?.execute(
        "UPDATE records SET data=json_set(data, '$.runtime', 'herdr-core') WHERE kind='agent'",
        [],
    )?;

    let _daemon = env.daemon()?;
    eventually(|| Ok(env.call("get_agent", json!({"id":a["id"]}))?["state"] == "running"))?;
    let same_a = coordinator.call("spawn_agent", worker_args)?;
    assert_eq!(a["id"], same_a["id"]);
    assert_eq!(same_a["runtime"], "herdr");
    let b = coordinator.call("spawn_agent", json!({"task":task["id"]}))?;
    assert_eq!(b["runtime"], "herdr");
    assert_eq!(
        fs::read_to_string(fixtures.path().join("launches"))?
            .lines()
            .count(),
        3
    );
    let mut first = Client::open(&env, &a["id"])?;
    let mut second = Client::open(&env, &b["id"])?;
    first.call(
        "send_message",
        json!({"recipients":[b["id"]],"text":"Evidence A"}),
    )?;
    second.call(
        "send_message",
        json!({"recipients":[a["id"]],"text":"Challenge B"}),
    )?;
    let page = second.call("get_messages", json!({}))?;
    assert_eq!(page["messages"][0]["sender"], a["id"]);
    second.call(
        "acknowledge_message",
        json!({"id":page["messages"][0]["id"]}),
    )?;
    assert_eq!(
        second.call("get_messages", json!({}))?["messages"],
        json!([])
    );
    assert_eq!(
        first.call("get_messages", json!({}))?["messages"][0]["content"]["text"],
        "Challenge B"
    );
    second.call(
        "report_task_result",
        json!({"task":task["id"],"result":"Reviewed both interpretations"}),
    )?;
    assert!(
        coordinator.call("get_messages", json!({}))?["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["kind"] == "task_result")
    );
    assert_eq!(
        coordinator.call("list_tasks", json!({"objective":objective["id"]}))?[0]["state"],
        "active"
    );

    fs::write(fixtures.path().join("disconnected"), "")?;
    eventually(|| Ok(env.call("get_agent", json!({"id":b["id"]}))?["state"] == "unknown"))?;
    fs::remove_file(fixtures.path().join("disconnected"))?;
    eventually(|| Ok(env.call("get_agent", json!({"id":b["id"]}))?["state"] == "running"))?;
    fs::remove_file(fixtures.path().join(b["launch_id"].as_str().unwrap()))?;
    assert_eq!(
        coordinator.call(
            "retire_agent",
            json!({"id":b["id"],"reason":"The fixture inventory was discarded"})
        )?["state"],
        "retired"
    );
    assert_eq!(
        env.call("get_agent", json!({"id":b["id"]}))?["state"],
        "retired"
    );
    Ok(())
}

#[test]
fn scheduled_check_notifies_on_change_and_survives_restart() -> Result<()> {
    let (fixtures, env) = fake_environment()?;
    let sample = fixtures.path().join("deployment status (preview).json");
    fs::write(&sample, r#"{"revision":1,"ready":true}"#)?;
    let daemon = env.daemon()?;
    let supervisor = env.run(&["start-supervisor"])?;
    let mut agent = Client::open(&env, &supervisor["id"])?;
    let spec = json!({
        "request_id":Uuid::new_v4(),
        "name":"Deployment state",
        "command":{"program":"cat","args":[sample]},
        "interval_seconds":1,
    });
    let check = agent.call("register_check", spec.clone())?;
    assert_eq!(agent.call("register_check", spec)?["id"], check["id"]);
    let args = json!({"id":check["id"]});
    eventually(|| {
        let initial = env.call("get_check", args.clone())?;
        Ok(initial["observation"]["value"]["revision"] == 1)
    })?;
    let received = agent.call("get_messages", json!({}))?;
    let message = &received["messages"][0];
    assert_eq!(message["kind"], "check_notification");
    assert_eq!(message["content"]["events"][0]["kind"], "check_observed");
    agent.call("acknowledge_message", json!({"id":message["id"]}))?;
    drop(daemon);

    let _daemon = env.daemon()?;
    let restored = env.call("get_check", args.clone())?;
    let time = restored["observation"]["observed_at"].as_i64().unwrap();
    eventually(|| {
        let check = env.call("get_check", args.clone())?;
        Ok(check["observation"]["observed_at"].as_i64().unwrap_or(0) > time)
    })?;
    assert_eq!(
        agent.call("get_messages", json!({}))?["messages"],
        json!([])
    );
    let changed = fixtures.path().join("replacement.json");
    fs::write(&changed, r#"{"revision":2,"ready":false}"#)?;
    fs::rename(changed, sample)?;
    let page = agent.call("get_messages", json!({"wait_seconds":5}))?;
    let event = &page["messages"][0]["content"]["events"][0];
    assert_eq!(event["kind"], "check_changed");
    assert_eq!(event["check"], check["id"]);
    assert_eq!(event["payload"]["details"]["value"]["revision"], 2);
    let stopped = agent.call("stop_check", args)?;
    assert_eq!(stopped["active"], false);
    assert_eq!(stopped["observation"]["value"]["revision"], 2);
    Ok(())
}

#[test]
#[ignore = "requires tmux; launches an inert fixture on a private socket"]
fn real_tmux_keeps_agent_alive_after_daemon_restart() -> Result<()> {
    let fixtures = Builder::new().prefix("yf-").tempdir_in("/tmp")?;
    let provider = fixtures.path().join("codex");
    make_executable(
        &provider,
        "#!/bin/sh\nprintf '%s\\n' 'local provider fixture ready'\nexec /bin/sleep 45\n",
    )?;
    let env = Environment::with_runtime("tmux", None, &provider)?;
    struct Server(PathBuf);
    impl Drop for Server {
        fn drop(&mut self) {
            let _ = Command::new("tmux")
                .arg("-S")
                .arg(&self.0)
                .arg("kill-server")
                .output();
        }
    }
    let _server = Server(env.state.join("t.sock"));
    let daemon = env.daemon()?;
    let supervisor = env.run(&["start-supervisor"])?;
    let tmux = || {
        let mut cmd = Command::new("tmux");
        cmd.arg("-S").arg(env.state.join("t.sock"));
        cmd
    };
    assert!(
        tmux()
            .args([
                "new-session",
                "-d",
                "-s",
                "unrelated",
                "--",
                "/bin/sleep",
                "45"
            ])
            .status()?
            .success()
    );
    let args = json!({"id":supervisor["id"]});
    eventually(|| {
        Ok(env.call("get_agent_output", args.clone())?["text"]
            .as_str()
            .unwrap_or("")
            .contains("local provider fixture ready"))
    })?;
    drop(daemon);
    let _daemon = env.daemon()?;
    let agent = env.call("get_agent", args.clone())?;
    assert_eq!(agent["id"], supervisor["id"]);
    assert_eq!(agent["runtime_ref"], supervisor["runtime_ref"]);
    assert_eq!(env.call("stop_agent", args)?["state"], "stopped");
    assert!(
        tmux()
            .args(["has-session", "-t", "=unrelated"])
            .status()?
            .success()
    );
    Ok(())
}

#[test]
#[ignore = "requires Herdr Core 0.1.23 or compatible; set YAMATO_TEST_HERDR_CORE"]
fn real_herdr_core_preserves_parent_and_launch_identity() -> Result<()> {
    let fixtures = Builder::new().prefix("yh-").tempdir_in("/tmp")?;
    let provider = fixtures.path().join("codex");
    let hc = PathBuf::from(
        std::env::var_os("YAMATO_TEST_HERDR_CORE")
            .context("set YAMATO_TEST_HERDR_CORE to the path of an hc executable")?,
    );
    make_executable(
        &provider,
        "#!/bin/sh\nprintf '%s\\n' 'local provider fixture ready'\nexec /bin/sleep 45\n",
    )?;
    let mut env = Environment::with_runtime("herdr", Some(&hc), &provider)?;
    let state = fixtures.path().join("hc");
    fs::create_dir(&state)?;
    env.variables = BTreeMap::from([
        ("HC_RUNTIME".into(), state.clone()),
        ("HC_SOCKET".into(), state.join("core.sock")),
        ("XDG_CONFIG_HOME".into(), fixtures.path().join("config")),
        ("XDG_STATE_HOME".into(), fixtures.path().join("state")),
    ]);

    struct CoreServer {
        binary: PathBuf,
        environment: BTreeMap<String, PathBuf>,
    }
    impl Drop for CoreServer {
        fn drop(&mut self) {
            let _ = Command::new(&self.binary)
                .envs(&self.environment)
                .args(["server", "stop"])
                .output();
        }
    }
    let _server = CoreServer {
        binary: hc.clone(),
        environment: env.variables.clone(),
    };
    let daemon = env.daemon()?;
    let supervisor = env.run(&["start-supervisor"])?;
    assert_eq!(supervisor["runtime"], "herdr");
    let mut coordinator = Client::open(&env, &supervisor["id"])?;
    let worker = coordinator.call("spawn_agent", json!({"prompt":"fixture task"}))?;
    assert_eq!(worker["state"], "running");
    let reference = worker["runtime_ref"]
        .as_str()
        .context("missing worker terminal reference")?;
    let output = Command::new(&hc)
        .envs(&env.variables)
        .args(["get", "--json", reference])
        .output()?;
    ensure!(output.status.success(), "Herdr Core get failed");
    let terminal: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(terminal["labels"]["yamato_launch"], worker["launch_id"]);
    assert_eq!(terminal["parent"], supervisor["runtime_ref"]);
    assert_eq!(terminal["die_with_parent"], false);
    drop(daemon);

    let _daemon = env.daemon()?;
    let agent = env.call("get_agent", json!({"id":worker["id"]}))?;
    assert_eq!(agent["runtime_ref"], worker["runtime_ref"]);
    let sup_info = env.call("stop_agent", json!({"id":supervisor["id"]}))?;
    assert_eq!(sup_info["state"], "stopped");
    assert_eq!(
        env.call("stop_agent", json!({"id":worker["id"]}))?["state"],
        "stopped"
    );
    Ok(())
}

#[test]
#[ignore = "requires Rex CLI and server 1.0.1 or compatible; set YAMATO_TEST_REX"]
fn real_rex_tracks_the_terminal_process_across_restart() -> Result<()> {
    let fixtures = Builder::new().prefix("yr-").tempdir_in("/tmp")?;
    let rex = PathBuf::from(
        std::env::var_os("YAMATO_TEST_REX").context("set YAMATO_TEST_REX to the Rex executable")?,
    );
    let socket = fixtures.path().join("rex.sock");
    let rex_config = fixtures.path().join("init.lua");
    fs::write(&rex_config, "")?;
    let _rex_server = Process(
        Command::new(&rex)
            .args(["server", "run", "--restore=false", "--listen"])
            .arg(&socket)
            .arg("--state-dir")
            .arg(fixtures.path().join("state"))
            .arg("--config")
            .arg(&rex_config)
            .stderr(Stdio::null())
            .spawn()?,
    );
    eventually(|| Ok(std::os::unix::net::UnixStream::connect(&socket).is_ok()))?;
    let provider = fixtures.path().join("codex");
    make_executable(
        &provider,
        "#!/bin/sh\nprintf '%s\\n' 'local provider fixture ready'\nexec /bin/sleep 5\n",
    )?;
    let env = Environment::with_runtime("rex", None, &provider)?;
    let config = fs::read_to_string(&env.config)?.replace(
        "[runtime]\n",
        &format!(
            "[runtime]\nrex={:?}\nrex_socket={:?}\n",
            rex.to_str().unwrap(),
            socket.to_str().unwrap()
        ),
    );
    fs::write(&env.config, config)?;

    let daemon = env.daemon()?;
    let supervisor = env.run(&["start-supervisor"])?;
    let args = json!({"id":supervisor["id"]});
    assert_eq!(supervisor["native_session"]["client"], "Rex");
    let session = &supervisor["runtime_ref"];
    drop(daemon);

    let _daemon = env.daemon()?;
    let restored = env.call("get_agent", args.clone())?;
    assert_eq!(&restored["runtime_ref"], session);
    assert_eq!(restored["state"], "running");
    eventually(|| {
        let output = env.call("get_agent_output", args.clone())?;
        Ok(output["text"]
            .as_str()
            .unwrap_or("")
            .contains("local provider fixture ready"))
    })
    .context("Rex did not capture the fixture output")?;
    eventually(|| Ok(env.call("get_agent", args.clone())?["state"] == "exited"))?;
    assert_eq!(
        env.call("get_agent", args)?["detail"],
        "process exit code 0"
    );
    let worker = env.call("spawn_agent", json!({}))?;
    let worker_args = json!({"id":worker["id"]});
    eventually(|| Ok(env.call("get_agent", worker_args.clone())?["state"] == "running"))?;
    assert_eq!(env.call("stop_agent", worker_args)?["state"], "stopped");
    Ok(())
}

/// A yamato command with no state, configuration or XDG settings from the test environment.
fn bare(home: Option<&Path>) -> Command {
    let mut command = Command::new(YAMATO);
    command
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default());
    // Instrumented builds write coverage where this names.
    if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
        command.env("LLVM_PROFILE_FILE", profile);
    }
    if let Some(home) = home {
        command.env("HOME", home);
    }
    command
}

fn path(path: &Path) -> Result<&str> {
    path.to_str().context("test paths are UTF-8")
}

#[test]
fn cli_reports_usage_and_configuration_errors() -> Result<()> {
    let (_fixtures, env) = fake_environment()?;
    assert_eq!(env.run(&["tools"])?.as_array().map(Vec::len), Some(30));
    let (report, error) = env.fail(&["doctor"])?;
    assert_eq!(report["daemon"]["ready"], false);
    assert_eq!(report["runtimes"][0]["available"], true);
    assert!(
        report["daemon"]["detail"]
            .as_str()
            .unwrap_or("")
            .starts_with("cannot reach daemon")
    );
    assert!(error.contains("the daemon is not reachable"));
    let (_, error) = env.fail(&["call", "get_agent", "{"])?;
    assert!(error.contains("arguments must be JSON"), "{error}");
    let (_, error) = env.fail(&["call", "list_projects"])?;
    assert!(error.contains("cannot reach daemon"), "{error}");
    fs::write(&env.config, "[limits]\nreconcile_seconds = 0\n")?;
    let (_, error) = env.fail(&["daemon"])?;
    assert!(
        error.contains("limits.reconcile_seconds must be 1–3600"),
        "{error}"
    );
    fs::remove_file(&env.config)?;
    let (_, error) = env.fail(&["doctor"])?;
    assert!(error.contains("reading"), "{error}");
    Ok(())
}

#[test]
fn default_directories_follow_xdg_variables_and_home() -> Result<()> {
    let (fixtures, _env) = fake_environment()?;
    let root = Builder::new().prefix("yx-").tempdir_in("/tmp")?;
    let home = root.path();
    let configured = home.join("config/yamato");
    fs::create_dir_all(&configured)?;
    let hc = fixtures.path().join("hc");
    fs::write(
        configured.join("config.toml"),
        format!(
            "[runtime]\nprovider = \"herdr\"\nherdr = {:?}\n",
            path(&hc)?
        ),
    )?;
    let xdg = || {
        let mut command = bare(Some(home));
        command
            .env("XDG_STATE_HOME", home.join("state"))
            .env("XDG_CONFIG_HOME", home.join("config"));
        command
    };
    let mut daemon = xdg();
    let daemon = Process(daemon.arg("daemon").spawn()?);
    let socket = home.join("state/yamato/api.sock");
    eventually(|| Ok(ready(&socket)))?;
    let output = xdg().arg("doctor").output()?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(report["runtimes"][0]["executable"], path(&hc)?);
    assert!(daemon.stop(Signal::TERM)?.success());

    // Empty variables fall back to the home directory.
    let mut fallback = bare(Some(home));
    fallback
        .env("XDG_STATE_HOME", "")
        .env("XDG_CONFIG_HOME", "");
    let (report, _) = failure(exits({
        fallback.arg("doctor");
        fallback
    })?)?;
    assert!(
        report["daemon"]["detail"]
            .as_str()
            .unwrap_or("")
            .contains(path(&home.join(".local/state/yamato/api.sock"))?)
    );
    assert_eq!(report["runtimes"][0]["executable"], Value::Null);

    let (_, error) = failure(exits({
        let mut command = bare(None);
        command.arg("doctor");
        command
    })?)?;
    assert!(error.contains("HOME is unset"), "{error}");
    let (_, error) = failure(exits({
        let mut command = bare(None);
        command
            .arg("--state-dir")
            .arg(home.join("state"))
            .arg("doctor");
        command
    })?)?;
    assert!(error.contains("HOME is unset"), "{error}");
    let tilde = home.join("tilde.toml");
    fs::write(&tilde, "[projects.home]\npath = \"~/project\"\n")?;
    let (_, error) = failure(exits({
        let mut command = bare(None);
        command
            .arg("--state-dir")
            .arg(home.join("state"))
            .arg("--config")
            .arg(&tilde)
            .arg("doctor");
        command
    })?)?;
    assert!(error.contains("HOME is unset"), "{error}");
    Ok(())
}

#[test]
fn relative_paths_resolve_from_the_working_directory() -> Result<()> {
    let root = Builder::new().prefix("yw-").tempdir_in("/tmp")?;
    let directory = root.path();
    fs::create_dir(directory.join("project"))?;
    fs::write(
        directory.join("relative.toml"),
        "[projects.app]\npath = \"project\"\n",
    )?;
    let relative = || {
        let mut command = bare(Some(directory));
        command
            .current_dir(directory)
            .args(["--state-dir", "state", "--config", "relative.toml"]);
        command
    };
    let _daemon = Process(relative().arg("daemon").spawn()?);
    eventually(|| Ok(ready(&directory.join("state/api.sock"))))?;
    let output = relative().args(["call", "list_projects"]).output()?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let projects: Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(
        projects["app"]["path"],
        path(&fs::canonicalize(directory)?.join("project"))?
    );
    Ok(())
}

#[test]
fn daemon_guards_its_state_directory() -> Result<()> {
    let (_fixtures, env) = fake_environment()?;
    fs::create_dir(&env.state)?;
    fs::set_permissions(&env.state, fs::Permissions::from_mode(0o755))?;
    let (_, error) = env.fail(&["daemon"])?;
    assert!(
        error.contains("must be a private directory (chmod 700)"),
        "{error}"
    );
    fs::set_permissions(&env.state, fs::Permissions::from_mode(0o700))?;
    let socket = env.state.join("api.sock");
    fs::write(&socket, "")?;
    let (_, error) = env.fail(&["daemon"])?;
    assert!(error.contains("refusing to replace non-socket"), "{error}");
    fs::remove_file(&socket)?;

    let daemon = env.daemon()?;
    let (_, error) = env.fail(&["daemon"])?;
    assert!(
        error.contains("could not acquire the state directory lock"),
        "{error}"
    );
    assert!(daemon.stop(Signal::INT)?.success());
    assert!(!socket.exists(), "a clean stop removes the socket");

    // A socket path that can no longer be removed is reported without failing the stop.
    let daemon = env.daemon()?;
    fs::remove_file(&socket)?;
    fs::create_dir(&socket)?;
    assert!(daemon.stop(Signal::TERM)?.success());
    fs::remove_dir(&socket)?;

    let elsewhere = |state: &Path| {
        let mut command = Command::new(YAMATO);
        command
            .arg("--state-dir")
            .arg(state)
            .arg("--config")
            .arg(&env.config)
            .arg("daemon");
        command
    };
    let (_, error) = failure(exits(elsewhere(&env.state.join("daemon.lock/state")))?)?;
    assert!(error.contains("creating"), "{error}");
    let (_, error) = failure(exits(elsewhere(&env.state.join("x".repeat(120))))?)?;
    assert!(error.contains("binding local socket"), "{error}");
    Ok(())
}

#[test]
fn cli_starts_and_attaches_supervisors() -> Result<()> {
    let (fixtures, env) = fake_environment()?;
    let project = fixtures.path().join("project");
    fs::create_dir(&project)?;
    env.configure(&format!("[projects.app]\npath = {:?}\n", path(&project)?))?;
    let _daemon = env.daemon()?;
    assert_eq!(env.run(&["doctor"])?["daemon"]["ready"], true);
    assert_eq!(
        env.run(&["start-supervisor", "--attach"])?["state"],
        "running"
    );
    let placed = env.run(&["start-supervisor", "--project", "app"])?;
    assert_eq!(placed["cwd"], path(&project)?);
    let id = placed["id"].as_str().context("agent ID")?;
    let attached = env.command().args(["attach", id]).status()?;
    assert!(attached.success());

    let mut piped = env
        .command()
        .args(["call", "get_agent", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    piped
        .stdin
        .take()
        .context("stdin")?
        .write_all(json!({"id": id}).to_string().as_bytes())?;
    let output = piped.wait_with_output()?;
    assert!(output.status.success());
    assert_eq!(serde_json::from_slice::<Value>(&output.stdout)?["id"], id);
    let mut oversized = env
        .command()
        .args(["call", "get_agent", "-"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut input = oversized.stdin.take().context("stdin")?;
    let _ = input.write_all(&vec![b' '; 1024 * 1024 + 1]);
    drop(input);
    let (_, error) = failure(oversized.wait_with_output()?)?;
    assert!(
        error.contains("JSON arguments exceed 1048576 bytes"),
        "{error}"
    );

    fs::write(fixtures.path().join("lose-receipt"), "")?;
    let (uncertain, error) = env.fail(&["start-supervisor"])?;
    assert_eq!(uncertain["state"], "unknown");
    assert!(error.contains("supervisor launch is uncertain"), "{error}");
    let launch = uncertain["launch_id"].as_str().context("launch ID")?;
    fs::remove_file(fixtures.path().join(launch))?;
    let uncertain = uncertain["id"].as_str().context("agent ID")?;
    let (_, error) = env.fail(&["attach", uncertain])?;
    assert!(
        error.contains("agent has no native terminal attachment"),
        "{error}"
    );

    // A client that disconnects mid-request does not disturb the daemon.
    let mut partial = UnixStream::connect(env.state.join("api.sock"))?;
    partial.write_all(b"{\"method\"")?;
    drop(partial);
    assert_eq!(env.run(&["doctor"])?["daemon"]["ready"], true);
    Ok(())
}

#[test]
fn shutdown_lets_requests_in_flight_finish() -> Result<()> {
    let (_fixtures, env) = fake_environment()?;
    let daemon = env.daemon()?;
    let supervisor = env.run(&["start-supervisor"])?;
    let wait = json!({"recipient": supervisor["id"], "wait_seconds": 5});
    let waiting = env
        .command()
        .args(["call", "get_messages", &wait.to_string()])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    thread::sleep(Duration::from_millis(1500));
    assert!(daemon.stop(Signal::TERM)?.success());
    let output = waiting.wait_with_output()?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&output.stdout)?["messages"],
        json!([])
    );
    Ok(())
}

#[test]
fn rex_sessions_open_in_the_native_client() -> Result<()> {
    let fixtures = Builder::new().prefix("yr-").tempdir_in("/tmp")?;
    let rex = fixtures.path().join("rex");
    let provider = fixtures.path().join("codex");
    make_executable(&rex, REX_FIXTURE)?;
    make_executable(&provider, "#!/bin/sh\n")?;
    let env = Environment::with_runtime("rex", None, &provider)?;
    let config = fs::read_to_string(&env.config)?.replace(
        "[runtime]\n",
        &format!(
            "[runtime]\nrex={:?}\nrex_socket={:?}\n",
            path(&rex)?,
            path(&fixtures.path().join("rex.sock"))?
        ),
    );
    fs::write(&env.config, config)?;
    let _daemon = env.daemon()?;
    let (started, error) = env.fail(&["start-supervisor", "--attach"])?;
    assert_eq!(started["state"], "running");
    assert_eq!(started["native_session"]["client"], "Rex");
    assert!(error.contains("in the \"Rex\" client"), "{error}");
    let id = started["id"].as_str().context("agent ID")?;
    let (_, error) = env.fail(&["attach", id])?;
    assert!(error.contains("open session"), "{error}");
    Ok(())
}

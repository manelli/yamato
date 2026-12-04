use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader, Write},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use tempfile::{Builder, TempDir};
use uuid::Uuid;

const YAMATO: &str = env!("CARGO_BIN_EXE_yamato");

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

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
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
            Ok(std::os::unix::net::UnixStream::connect(self.state.join("api.sock")).is_ok())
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

    fn call(&self, name: &str, arguments: Value) -> Result<Value> {
        self.run(&["call", name, &arguments.to_string()])
    }
}

struct Client {
    _process: Process,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
    next_id: u64,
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
        let input = process.stdin.take().unwrap();
        let output = BufReader::new(process.stdout.take().unwrap());
        let mut client = Self {
            _process: Process(process),
            input,
            output,
            next_id: 1,
        };
        assert_eq!(
            client.exchange("initialize", json!({"protocolVersion":"2025-11-25"}))?["protocolVersion"],
            "2025-11-25"
        );
        writeln!(
            client.input,
            "{}",
            json!({"jsonrpc":"2.0","method":"notifications/initialized"})
        )?;
        Ok(client)
    }

    fn exchange(&mut self, method: &str, params: Value) -> Result<Value> {
        let id = self.next_id;
        self.next_id += 1;
        writeln!(
            self.input,
            "{}",
            json!({"jsonrpc":"2.0","id":id,"method":method,"params":params})
        )?;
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
    drop(daemon);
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

# yamato

yamato runs a supervisor and its workers in existing agent CLIs and terminal runtimes. Talk to the supervisor in its native conversation. It investigates, proposes a strategy, asks for approval, and delegates through MCP. A local Rust daemon keeps track of sessions, objectives, tasks, messages, workspaces, and scheduled checks.

## Start a supervisor

Install with Rust 1.100 or newer and a C compiler for bundled SQLite. Have one supported provider signed in and a supported runtime available on the host.

```sh
cargo install --path . --locked
yamato daemon
```

In a second terminal, from your working directory, run:

```sh
yamato doctor
yamato start-supervisor --attach
```

`yamato doctor` lists the providers and runtimes it found and exits with an error while the daemon does not answer.

For example, ask the supervisor to have two workers investigate a flaky test and exchange findings. Approve or adjust its proposal in that conversation. You can close the terminal client and reconnect by running `yamato call list_agents` followed by `yamato attach <agent-id>` on the same host.

On a headless server, connect with your existing SSH terminal client and use the same commands. Herdr Core also exposes its managed terminals to compatible Herdr clients. Use the command returned in an agent's `attach` field to connect directly with its native runtime.

## Configuration

The default configuration path is `$XDG_CONFIG_HOME/yamato/config.toml` or `~/.config/yamato/config.toml`. Use `--config` or `YAMATO_CONFIG` for another file. State lives under `$XDG_STATE_HOME/yamato` or `~/.local/state/yamato`. Use `--state-dir` or `YAMATO_STATE_DIR` consistently across the daemon and CLI. Start with a short private path if your system imposes a Unix socket path limit.

Provider discovery prefers Codex, then Claude Code, then Antigravity. Runtime discovery prefers `herdr` (Herdr Core), then `tmux`, then `rex`. Override the defaults in TOML or select a provider and runtime with `start-supervisor --provider … --runtime …`. For Rex, run an existing local Rex Server, omit `--attach`, and open the returned `native_session` in a Rex client. The daemon reads its configuration at startup. See [config.example.toml](config.example.toml) for projects, workspaces, worker limits, and recipes.

## Diagnostics and observation

```sh
yamato call list_agents
yamato call list_objectives
yamato call list_tasks
yamato call get_events
yamato tools
```

Ask the supervisor to monitor a PR, deployment, or other resource. The supervisor identifies an installed read-only command and registers it through MCP. Yamato runs it on schedule, remembers its latest output across restarts, and sends observations to the assigned inbox. To register a check from the terminal:

```sh
yamato call register_check '{"name":"Deployment status","command":{"program":"cat","args":["/absolute/path/to/deployment.json"]},"interval_seconds":60}'
yamato call list_checks
```

Use `get_check` to inspect the latest observation and `stop_check` to stop polling. Link a check to an objective or specify a recipient to route notifications. See the [scheduled check contract](docs/integrations.md#scheduled-checks).

## Integration status

| Integration | Status |
| --- | --- |
| Codex CLI | Interactive launch and per-session MCP verified with the installed CLI. Codex's native MCP client successfully created an inert worker through yamato. Native resume accepts an explicit Codex session ID. |
| Claude Code | Native launch verified with Claude Code 2.1.332. The MCP configuration and resume arguments follow the documented CLI interface. A live model-driven MCP call and native resume remain unverified. |
| Antigravity CLI | Experimental interactive launch and explicit conversation resume. Configure the stdio MCP server once in Antigravity. Live validation is pending. |
| `herdr` | Uses the Herdr Core CLI for launch, identity labels, native attachment commands, lifecycle queries, and stop. Tested with Core 0.1.23. Worker launches can retain native parent links. |
| tmux | Launch, native attachment commands, output, stop, and recovery verified with tmux 3.8. Sessions use a separate socket for each yamato state directory. |
| Rex Server | Session and process inspection, output and stop via the local Rex CLI, tested with Rex Server 1.0.1. Connect through a Rex client using the reported session label. |
| Linux and Moshi | Linux is the initial deployment target and has a CI job. Moshi can be used as an SSH terminal, with native discovery and device behavior pending validation. |

Inbox delivery uses MCP pull and a bounded wait. An agent can pick up notifications on its next turn or during an active wait. It receives no unsolicited terminal keystrokes. Provider sessions retain their existing credentials, tools, and permission prompts. See [architecture and operations](docs/architecture.md) and [integration contracts](docs/integrations.md).

## Test

```sh
cargo fmt --all --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --all-targets
cargo test --locked --test e2e real_tmux -- --ignored
YAMATO_TEST_HERDR_CORE=/path/to/hc cargo test --locked --test e2e real_herdr_core -- --ignored
YAMATO_TEST_REX=/path/to/rex cargo test --locked --test e2e real_rex -- --ignored
```

`scripts/coverage.sh` runs the default suite with LLVM coverage instrumentation, including the daemons and MCP bridges the end-to-end tests start. It needs the `llvm-tools-preview` rustup component, writes `target/coverage/lcov.info`, and fails unless every line of product code runs. CI runs it on Linux with the Rust release named in `.github/workflows/ci.yml`; other releases can count lines differently, so run it with `RUSTUP_TOOLCHAIN` set to that release to match CI.

The default suite uses isolated Unix sockets and fake runtime responses. It requires no agent sign-in or model calls. CI runs all three runtime tests on Linux. These tests launch inert fixtures in private servers.

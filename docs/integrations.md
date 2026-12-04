# Integration contracts

Each integration has a dedicated source file in [agent providers](../src/adapters/providers/) or [terminal runtimes](../src/adapters/runtimes/). The shared modules handle discovery and dispatch.

## Agent providers

- **Codex CLI** uses session-scoped `-c` overrides for the yamato MCP server and additional developer instructions. The existing CLI configuration and authentication are loaded normally. For a conversation that has exited, use `resume_agent` with the exact Codex session ID.
- **Claude Code** uses `--mcp-config`, `--append-system-prompt`, and a known UUID passed to `--session-id`. The recorded UUID is the requested session identifier. The provider can still reject a resume if it never saved that session.
- **Antigravity** uses the interactive prompt flag and passes the logical agent ID and state directory in the terminal environment. Configure one Antigravity stdio MCP entry with command `yamato` and args `["mcp"]`. Managed launches set `YAMATO_AGENT` and `YAMATO_STATE_DIR`, which the bridge reads. Antigravity needs an exact provider conversation ID for resume.

See the [Codex MCP documentation](https://developers.openai.com/codex/mcp), [Claude Code CLI reference](https://code.claude.com/docs/en/cli-reference), and [Antigravity CLI reference](https://antigravity.google/docs/cli/reference?app=antigravity).

## Runtime identity and recovery

The `herdr` runtime uses the Herdr Core executable (`hc` or `herdr-core`). Configure `runtime.herdr` to override its path. Herdr Core receives a unique launch label and a short terminal name. yamato uses the label to reconcile and the native terminal address to attach. Where the parent is a confirmed live Herdr terminal, workers carry the runtime parent relationship. They can outlive the parent. Herdr's automatic parent terminal notes are disabled for yamato launches so application updates arrive through the durable inbox.

tmux starts a dedicated server on `t.sock` under the state directory, using a small private tmux config that keeps exited panes available for observation. The launch ID determines the session name. Attach using the command returned by yamato, which supplies the socket explicitly. Output capture drops the blank rows below the last line of text. Stopping works for live and exited sessions. When the private server is no longer running, for example after a reboot, its agents are recorded as exited. Both adapters can verify a managed session before applying a stop. Continuous working, idle, and permission status remains provider-specific.

Rex uses a local server you already run. Configure an absolute `runtime.rex_socket` path if it differs from the CLI's default. Rex session names carry the launch identity, and yamato records the exact terminal block ID. It consults Rex's terminal process API for exit status. The `native_session` result provides the label and IDs to open in your Rex client. When starting a supervisor in Rex, omit the CLI's `--attach` option.

The integration was guided by [Herdr Core](https://github.com/herdrdev/herdr-core), [Rex's CLI and server API](https://www.superlogical.com/rex/docs/automate/server-api), and [Moshi's supported SSH terminal workflow](https://getmoshi.app/).

## Workspace executable

The daemon runs the configured executable directly with the project directory as its working directory. Stdin receives one JSON object followed by EOF with the keys `project`, `project_path`, `workspace`, `objective`, `task`, and `purpose`. Optional values are null. The executable returns zero with this shape on stdout:

```json
{"path":"/absolute/path/to/workspace","metadata":{"purpose":"review"}}
```

Relative output paths resolve against the project directory. The directory must exist. Stderr is available for short failure diagnostics. The configured timeout bounds the call. If an executable times out, fails, or loses its result to an interruption, inspect the workspace record and possible external side effects before attempting a new provision. Workspace cleanup stays with the user and agent.

## Scheduled checks

`register_check` takes a descriptive `name` and a `command` with `program`, `args`, optional absolute `cwd`, and optional `format`. The program can be an executable name, an absolute path, or a path such as `./checks/review-state` relative to the working directory. The default working directory is the registering agent's directory, or the daemon's state directory for CLI registrations. Yamato resolves the executable at registration and passes the arguments directly. Provide an optional `request_id` UUID to retry a registration without creating a duplicate.

Choose a noninteractive command that only reads data and can safely be rerun. It runs with the daemon's OS permissions and environment. Read-only behavior is part of the command contract. Arguments and observations are persisted. An installed CLI or executable manages its own credentials.

The first run is due immediately. The defaults are a 120-second interval and a 30-second timeout. On success, return a single JSON value on stdout, or select `format: "text"` for UTF-8 text. Keep output under 64 KiB and select stable fields to avoid notifications for irrelevant changes. Object key order and JSON formatting are ignored. Text is compared after trimming trailing line breaks. Exit nonzero or time out to report an unsuccessful poll.

The first successful snapshot, changes, the first poll failure, and recovery produce events. Repeated failures back off and leave the last successful snapshot available. An explicit `recipient` receives notifications first. Otherwise the current objective supervisor or the registering agent receives them. For CLI checks without a recipient or supervisor, read the events with `get_events`. Checks survive daemon restarts and continue after the registering agent exits. `stop_check` ends scheduling and ignores any result already in flight.

## References considered

- AWS Labs' CLI Agent Orchestrator demonstrates native supervisor delegation and different Herdr and tmux status capabilities. yamato keeps a single application inbox across runtimes. [Herdr backend notes](https://github.com/awslabs/cli-agent-orchestrator/blob/main/docs/herdr.md)
- Orchestrator.inc shows how CI and review can remain relevant after implementation. yamato emits facts for agent judgment. [Agent Orchestrator](https://github.com/OrchestratorInc/agent-orchestrator)
- Cezar illustrates reusable recipes, and Ordewell illustrates turning a goal into an editable plan. yamato lets the supervisor interpret optional recipes and plans. [Cezar](https://github.com/open-mercato/cezar) · [Ordewell](https://github.com/ordewell/ordewell)
- The MCP bridge uses newline-delimited stdio with JSON-RPC initialization, tool listing, and tool calls. It accepts requests once `initialize` succeeds, rejects messages over 1 MiB without ending the session, and processes a final message that lacks a newline. [MCP transports](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports)

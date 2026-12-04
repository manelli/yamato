# Architecture and operations

## ADR 1 · Local daemon, embedded state, and native terminals

One Rust binary exposes a CLI, a local daemon, and a stdio MCP bridge. The daemon owns operational state and schedules polling and reconciliation. The MCP bridge forwards structured calls through a Unix socket and identifies its originating logical agent. The native provider UI remains the human interface. The supervisor's judgment, conversational approval, and handling of observations remain in that conversation.

Agents run in persistent terminal runtimes such as Herdr Core, tmux, and Rex. Yamato launches scheduled checks and workspace setup executables as short-lived subprocesses, each in its own process group. A timeout ends the whole group, including helpers the executable started.

The daemon uses bundled SQLite in WAL mode with an exclusive per-state-directory process lock. Projections use typed Rust records and a versioned SQLite schema. At startup the daemon migrates a database from an earlier supported schema in place and refuses unknown versions. Messages and events have dedicated indexed sequences for cursors. Object updates, resulting events, and message acknowledgements commit together where applicable. Persisted data includes agent-reported content and selected external observations. Full provider transcripts and terminal scrollback stay in their existing tools.

Tokio drives bounded local connections, subprocess I/O, reconciliation, and polling. Clap parses CLI input, Serde and TOML load configuration, and Schemars derives MCP input schemas from the same Rust types used to validate calls. Tracing writes operational diagnostics to stderr. The CLI and MCP receive JSON over local protocols.

## Operational state

- An objective represents the human's intended outcome. Tasks and plan revisions are optional. Dependency edges gate dispatch and reject cycles. Messages can flow in either direction and can be exchanged directly among workers.
- An agent has a stable logical ID. Each launch has its own correlation ID, independent from the provider's conversation ID and runtime terminal reference. Exiting a process leaves the task open for a supervisor assessment.
- An agent runs in its workspace directory, else in an explicit `cwd`, else in its project's directory, else in its parent's directory. A request cannot name both a workspace and a `cwd`.
- Starting an agent records intent before invoking the runtime. On restart the daemon looks up the correlation label or session name. A missing inventory entry or a disconnected runtime leaves the outcome unknown. Reconciliation tells the parent or objective supervisor about every exit and about an unknown outcome once per launch, and it continues with the other agents when one of them fails to reconcile. The daemon only resumes a confirmed exited or stopped agent and uses its exact provider session reference.
- An explicit `request_id` ties repeated worker or workspace requests to the same record. Reusing an ID returns the prior result, including an uncertain launch or provision. The daemon makes no automatic retry of these external side effects. After investigating an uncertain launch, the supervisor can use `retire_agent` to close its tracking record and release its worker slot.
- Mailboxes are durable. Pending and acknowledged are application-level states. A read delivers data to the client, and acknowledgement means the client reports processing it. Current adapters use pull delivery with an optional short wait during an active turn. Up to 128 reads wait at once; further reads return immediately so other calls keep their connections. At startup and every hour after, the daemon deletes acknowledged messages and events older than `limits.retention_days` (30 by default). Pending messages and current records are kept.
- Tasks of a closed objective accept closing updates only. Reopening one, or adding a task, requires reopening the objective first.
- The agent chooses the read-only command and the fields that describe the monitored condition. A scheduled check persists its command, next execution time, last successful snapshot, and any current error. The daemon commits snapshot changes, events, and inbox notifications in one transaction. Failed polls retain their prior snapshot and back off. Checks run independently of agent sessions.
- The daemon stops its pollers and gives local requests up to 15 seconds to finish on shutdown. Existing terminal sessions remain under the runtime's management. A setup executable interrupted by a daemon restart leaves the corresponding workspace uncertain.

## Operating boundary

Run the daemon under the same user as the installed agent CLIs. Keep the state directory private and use native SSH or runtime clients for remote access. The daemon exposes no TCP listener. An agent ID supplies attribution at the application layer. Code running as the same OS identity can access the socket and can exercise its local orchestration privileges. Provider approval prompts and host isolation remain in effect according to their own configuration.

The journal records supervisor-reported decisions, reports from agents, and observations from scheduled checks. It contains no independent verification of what a human said. Check output, workspace diagnostics, and terminal output can contain untrusted text. Use their provenance when interpreting them.

## Development and milestones

The first vertical slice proves provider launch, the stdio bridge, and runtime identity before adding durable messaging, work tracking, provisioning, and observation. Deterministic tests cover dependency gating, in-flight launch recovery, cyclic messaging, acknowledgement across restarts, and scheduled checks. Live runtime tests are opt-in.

Remaining integration work includes provider-native wakeup across idle sessions where a safe documented interface exists, more session-ID discovery, and Linux deployment verification. More structured recipe execution can reuse task dependencies if needed.

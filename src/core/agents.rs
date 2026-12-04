use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail, ensure};
use rusqlite::Connection;
use serde_json::{Value, json};

use crate::{
    adapters::{
        providers::{self, Invocation, LaunchCommand, Provider},
        runtimes::{self, Runtime, Session, TerminalAction},
    },
    domain::{
        Agent, AgentState, Event, Id, Objective, Role, Task, WorkState, Workspace, WorkspaceState,
    },
    store,
    tools::{Query, Resume, Retire, Spawn},
};

use super::{Core, check_text, event_message, log_failure, queue, scope};

/// How often acknowledged messages and old events are pruned.
const PRUNE_INTERVAL: Duration = Duration::from_secs(3600);

impl Core {
    fn provider(&self, selection: Option<&str>) -> Result<Provider> {
        let providers = providers::discover(&self.config);
        if let Some(id) = selection {
            let provider = providers
                .into_iter()
                .find(|provider| provider.id == id)
                .with_context(|| format!("unknown provider {id}"))?;
            ensure!(
                provider.executable.is_some(),
                "provider {id} is unavailable"
            );
            return Ok(provider);
        }
        providers
            .into_iter()
            .find(|provider| provider.executable.is_some())
            .context("no supported agent provider on PATH")
    }

    fn runtime(&self, selection: Option<&str>) -> Result<Runtime> {
        let runtimes = runtimes::discover(&self.config, &self.state);
        if let Some(id) = selection {
            let canonical = runtimes::canonical_id(id);
            return runtimes
                .into_iter()
                .find(|runtime| runtime.id == canonical)
                .with_context(|| format!("unknown runtime {id}"));
        }
        runtimes
            .into_iter()
            .find(|runtime| runtime.executable.is_some())
            .context("no supported runtime on PATH")
    }

    pub async fn agent_view(&self, id: Id) -> Result<Value> {
        let _operation = self.lifecycle.lock().await;
        let mut agent: Agent = store::get(&self.store.read(), id)?;
        if agent.state.tracked() {
            let runtime = self.runtime(Some(&agent.runtime))?;
            self.refresh(&runtime, &mut agent).await?;
        }
        self.view(&agent)
    }

    pub fn list_agents(&self, query: Query) -> Result<Vec<Value>> {
        self.list::<Agent>(query)?
            .iter()
            .map(|agent| self.view(agent))
            .collect()
    }

    fn view(&self, agent: &Agent) -> Result<Value> {
        let mut value = serde_json::to_value(agent)?;
        value["runtime"] = json!(runtimes::canonical_id(&agent.runtime));
        if agent.state == AgentState::Running
            && let Some(reference) = &agent.runtime_ref
            && let Ok(runtime) = self.runtime(Some(&agent.runtime))
        {
            if let Some(command) = runtime.attach(reference) {
                value["attach"] = json!(command);
            }
            if let Some(session) = runtime.native_session(reference, agent.launch_id) {
                value["native_session"] = session;
            }
        }
        Ok(value)
    }

    pub async fn spawn(&self, actor: Option<Id>, role: Role, args: Spawn) -> Result<Value> {
        let _operation = self.lifecycle.lock().await;
        let id = args.request_id.unwrap_or_else(Id::new_v4);
        let existing = store::find::<Agent>(&self.store.read(), id)?;
        if let Some(existing) = existing {
            ensure!(
                same_launch(&existing, actor, role, &args),
                "request id is already used by another launch"
            );
            return self.view(&existing);
        }
        for (value, field, max) in [
            (args.prompt.as_deref(), "prompt", 24_000),
            (args.reason.as_deref(), "reason", 4_000),
            (args.model.as_deref(), "model", 256),
        ] {
            if let Some(value) = value {
                check_text(value, field, max)?;
            }
        }
        let parent = actor
            .map(|id| store::get::<Agent>(&self.store.read(), id))
            .transpose()?;
        let provider = self.provider(args.provider.as_deref().or_else(|| {
            parent.as_ref().map(|agent| agent.provider.as_str()).or(self
                .config
                .supervisor
                .provider
                .as_deref())
        }))?;
        let runtime = self.runtime(args.runtime.as_deref().or_else(|| {
            parent.as_ref().map(|agent| agent.runtime.as_str()).or(self
                .config
                .runtime
                .provider
                .as_deref())
        }))?;
        ensure!(
            runtime.executable.is_some(),
            "runtime {} is unavailable",
            runtime.id
        );
        let (mut agent, program) = self.store.transaction(|db| {
            let objective = scope(db, args.objective, args.task)?
                .or_else(|| parent.as_ref().and_then(|agent| agent.objective));
            let objective_row = objective.map(|id| store::get::<Objective>(db, id)).transpose()?;
            if let Some(objective) = &objective_row {
                ensure!(!objective.state.closed(), "objective is closed");
            }
            let project = args.project.clone().or_else(|| objective_row.and_then(|objective| objective.project))
                .or_else(|| parent.as_ref().and_then(|agent| agent.project.clone()));
            let workspace = args.workspace.map(|id| store::get::<Workspace>(db, id)).transpose()?;
            let project = project.or_else(|| workspace.as_ref().map(|workspace| workspace.project.clone()));
            let settings = project.as_ref().map(|name| self.config.projects.get(name).with_context(|| format!("unknown project {name}"))).transpose()?;
            // An explicit workspace or working directory takes precedence over inherited defaults.
            let cwd = match (workspace, &args.cwd) {
                (Some(_), Some(_)) => bail!("specify either a workspace or a working directory, not both"),
                (Some(workspace), None) => {
                    ensure!(workspace.state == WorkspaceState::Ready, "workspace is not ready");
                    ensure!(project.as_deref() == Some(&workspace.project), "workspace belongs to another project");
                    workspace.path.context("ready workspace has no path")?
                }
                (None, Some(path)) => {
                    ensure!(path.is_absolute(), "working directory must be absolute");
                    path.to_owned()
                }
                (None, None) => settings
                    .map(|settings| settings.path.clone())
                    .or_else(|| parent.as_ref().map(|parent| parent.cwd.clone()))
                    .unwrap_or_else(|| self.state.clone()),
            };
            ensure!(cwd.is_dir(), "working directory {} does not exist", cwd.display());
            if role == Role::Worker { self.check_worker_limit(db)?; }
            let mut agent = Agent {
                id, role, provider: provider.id.into(), runtime: runtime.id.into(),
                model: args.model.clone().or_else(|| if role == Role::Supervisor { self.config.supervisor.model.clone() } else { None }),
                parent: actor, objective, task: args.task, project, workspace: args.workspace, cwd,
                reason: args.reason.clone(), state: AgentState::Launching, launch_id: Id::new_v4(),
                runtime_ref: None, provider_ref: None, detail: None, reported_unknown: false,
            };
            let mut prompt = args.prompt.clone();
            if let Some(task_id) = agent.task {
                let mut task: Task = store::get(db, task_id)?;
                ensure!(!task.state.closed() && task.state != WorkState::Suspended, "task is closed or suspended");
                super::work::ready(db, &task)?;
                prompt = Some(prompt.unwrap_or_else(|| task.description.clone()));
                if !task.assignees.contains(&id) { task.assignees.push(id); }
                task.state = WorkState::Active;
                store::save(db, &task)?;
            }
            if let Some(description) = prompt {
                check_text(&description, "launch prompt", 24_000)?;
                prompt = Some(format!(
                    "Delegated task from yamato. Agent: {id}. Objective: {:?}. Task: {:?}.\n\n{description}",
                    agent.objective, agent.task
                ));
            }
            let program = self.program(&provider, &agent, None, prompt.as_deref())?;
            agent.provider_ref.clone_from(&program.provider_ref);
            record_agent(db, &agent, "agent_launch_requested")?;
            Ok((agent, program))
        })?;
        let parent_ref = parent_terminal(&runtime, parent.as_ref()).await;
        self.launch(&runtime, &mut agent, program, parent_ref.as_deref())
            .await
    }

    fn program(
        &self,
        provider: &Provider,
        agent: &Agent,
        resume: Option<&str>,
        prompt: Option<&str>,
    ) -> Result<LaunchCommand> {
        let guidance = match agent.role {
            Role::Supervisor => include_str!("../supervisor.txt"),
            Role::Worker => include_str!("../worker.txt"),
        };
        let mut instructions = format!(
            "{guidance}\nYour yamato logical agent ID is {}. Use list_capabilities for installed integrations.",
            agent.id
        );
        if let Some(project_instructions) = agent
            .project
            .as_ref()
            .and_then(|name| self.config.projects.get(name))
            .and_then(|project| project.instructions.as_ref())
        {
            check_text(project_instructions, "project instructions", 24_000)?;
            instructions.push_str("\n\nConfigured project instructions:\n");
            instructions.push_str(project_instructions);
        }
        provider.build(Invocation {
            agent: agent.id,
            launch: agent.launch_id,
            model: agent.model.as_deref(),
            resume,
            instructions: &instructions,
            prompt,
            yamato: &self.binary,
            state_dir: &self.state,
        })
    }

    async fn launch(
        &self,
        runtime: &Runtime,
        agent: &mut Agent,
        program: LaunchCommand,
        parent: Option<&str>,
    ) -> Result<Value> {
        match runtime.launch(agent, &program, parent).await {
            Ok(reference) => {
                agent.runtime_ref = Some(reference);
                agent.state = AgentState::Running;
                agent.detail = None;
            }
            Err(error) => {
                agent.state = AgentState::Unknown;
                agent.detail = Some(format!("{error:#}"));
            }
        }
        self.store
            .transaction(|db| record_agent(db, agent, "agent_launch_result"))?;
        self.view(agent)
    }

    pub async fn resume(&self, _actor: Option<Id>, args: Resume) -> Result<Value> {
        let _operation = self.lifecycle.lock().await;
        let mut agent: Agent = store::get(&self.store.read(), args.id)?;
        let runtime = self.runtime(Some(&agent.runtime))?;
        if agent.state.tracked() {
            self.refresh(&runtime, &mut agent).await?;
        }
        ensure!(
            matches!(agent.state, AgentState::Exited | AgentState::Stopped),
            "agent is {:?}; resume requires confirmed exit or stop",
            agent.state
        );
        let provider = self.provider(Some(&agent.provider))?;
        let reference = args
            .provider_session
            .as_ref()
            .or(agent.provider_ref.as_ref())
            .context("resume requires the exact native provider session ID")?
            .to_owned();
        check_text(&reference, "provider session reference", 512)?;
        if let Some(prompt) = &args.prompt {
            check_text(prompt, "resume prompt", 24_000)?;
        }
        agent.launch_id = Id::new_v4();
        agent.runtime = runtime.id.into();
        agent.runtime_ref = None;
        agent.provider_ref = Some(reference.clone());
        agent.state = AgentState::Launching;
        agent.detail = None;
        agent.reported_unknown = false;
        let program = self.program(&provider, &agent, Some(&reference), args.prompt.as_deref())?;
        self.store.transaction(|db| {
            if agent.role == Role::Worker {
                self.check_worker_limit(db)?;
            }
            if let Some(task) = agent.task {
                let task: Task = store::get(db, task)?;
                ensure!(
                    task.state != WorkState::Suspended && !task.state.closed(),
                    "task is closed or suspended"
                );
                super::work::ready(db, &task)?;
            }
            record_agent(db, &agent, "agent_resume_requested")
        })?;
        let parent = agent
            .parent
            .map(|id| store::get::<Agent>(&self.store.read(), id))
            .transpose()?;
        let parent_ref = parent_terminal(&runtime, parent.as_ref()).await;
        self.launch(&runtime, &mut agent, program, parent_ref.as_deref())
            .await
    }

    pub async fn control(&self, id: Id, action: TerminalAction) -> Result<Value> {
        let _operation = self.lifecycle.lock().await;
        let mut agent: Agent = store::get(&self.store.read(), id)?;
        if action == TerminalAction::Stop && agent.state == AgentState::Stopped {
            return self.view(&agent);
        }
        ensure!(agent.state != AgentState::Retired, "agent has been retired");
        let runtime = self.runtime(Some(&agent.runtime))?;
        let session = runtime
            .inspect(agent.launch_id, agent.runtime_ref.as_deref())
            .await?;
        match (action, session) {
            // A session whose server is gone has nothing left to stop.
            (TerminalAction::Stop, Session::Gone) => {}
            // Exited sessions are kept for observation until they are stopped explicitly.
            (
                TerminalAction::Stop,
                Session::Live { reference } | Session::Exited { reference, .. },
            ) => runtime.stop(&reference).await?,
            (TerminalAction::Interrupt, Session::Live { reference }) => {
                runtime.interrupt(&reference).await?;
                return Ok(json!({"id":id,"interruption":"requested"}));
            }
            (
                TerminalAction::Capture(lines),
                Session::Live { reference } | Session::Exited { reference, .. },
            ) => {
                let text = runtime.output(&reference, lines).await?;
                return Ok(json!({"id":id,"source":"runtime_terminal","text":text}));
            }
            _ => bail!("no matching runtime session for {id}"),
        }
        agent.state = AgentState::Stopped;
        agent.detail = None;
        self.store
            .transaction(|db| record_agent(db, &agent, "agent_stopped"))?;
        self.view(&agent)
    }

    pub async fn retire(&self, args: Retire) -> Result<Value> {
        check_text(&args.reason, "retirement reason", 4_000)?;
        let _operation = self.lifecycle.lock().await;
        let mut agent: Agent = store::get(&self.store.read(), args.id)?;
        if agent.state == AgentState::Retired {
            return self.view(&agent);
        }
        ensure!(agent.state.tracked(), "agent has already exited or stopped");
        let runtime = self.runtime(Some(&agent.runtime))?;
        self.refresh(&runtime, &mut agent).await?;
        ensure!(
            agent.state == AgentState::Unknown,
            "retirement requires an uncertain launch"
        );
        agent.state = AgentState::Retired;
        agent.detail = Some(args.reason);
        self.store
            .transaction(|db| record_agent(db, &agent, "agent_retired"))?;
        self.view(&agent)
    }

    pub async fn reconcile_loop(&self) {
        let mut timer =
            tokio::time::interval(Duration::from_secs(self.config.limits.reconcile_seconds));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut pruned_at: Option<Instant> = None;
        loop {
            timer.tick().await;
            log_failure(self.reconcile().await, "runtime reconciliation");
            if pruned_at.is_none_or(|at| at.elapsed() >= PRUNE_INTERVAL) {
                pruned_at = Some(Instant::now());
                log_failure(self.prune(), "retention pruning");
            }
        }
    }

    /// Refreshes every tracked agent. One agent's failure does not prevent the others' refresh.
    pub async fn reconcile(&self) -> Result<()> {
        let agents = store::tracked_agents(&self.store.read())?;
        for tracked in agents {
            let result = self.reconcile_agent(tracked.id).await;
            log_failure(result, &format!("reconciliation of agent {}", tracked.id));
        }
        Ok(())
    }

    async fn reconcile_agent(&self, id: Id) -> Result<()> {
        let _operation = self.lifecycle.lock().await;
        let mut agent: Agent = store::get(&self.store.read(), id)?;
        if agent.state.tracked() {
            let runtime = self.runtime(Some(&agent.runtime))?;
            self.refresh(&runtime, &mut agent).await?;
        }
        Ok(())
    }

    async fn refresh(&self, runtime: &Runtime, agent: &mut Agent) -> Result<()> {
        let (state, reference, detail) = match runtime
            .inspect(agent.launch_id, agent.runtime_ref.as_deref())
            .await
        {
            Ok(Session::Live { reference }) => (AgentState::Running, Some(reference), None),
            Ok(Session::Exited {
                reference,
                exit_code,
            }) => (
                AgentState::Exited,
                Some(reference),
                exit_code.map(|code| format!("process exit code {code}")),
            ),
            Ok(Session::Gone) => (
                AgentState::Exited,
                agent.runtime_ref.clone(),
                Some("runtime server is not running".into()),
            ),
            Ok(Session::Missing) => (
                AgentState::Unknown,
                agent.runtime_ref.clone(),
                Some("launch identity absent from runtime inventory".into()),
            ),
            Err(error) => (
                AgentState::Unknown,
                agent.runtime_ref.clone(),
                Some(format!("{error:#}")),
            ),
        };
        if agent.state == state && agent.runtime_ref == reference && agent.detail == detail {
            return Ok(());
        }
        // Exits are final for a launch. An uncertain state is reported once per launch so a
        // flapping runtime connection does not flood the responsible inbox.
        let notify = match state {
            AgentState::Exited => true,
            AgentState::Unknown => !agent.reported_unknown,
            _ => false,
        };
        agent.reported_unknown |= notify && state == AgentState::Unknown;
        agent.state = state;
        agent.runtime_ref = reference;
        agent.detail = detail;
        self.store.transaction(|db| {
            let event = record_agent(db, agent, "runtime_state_observed")?;
            if notify {
                notify_responsible(db, agent, &event)?;
            }
            Ok(())
        })?;
        self.signal_inboxes();
        Ok(())
    }

    fn check_worker_limit(&self, db: &Connection) -> Result<()> {
        if let Some(limit) = self.config.limits.max_workers {
            let count = store::tracked_agents(db)?
                .into_iter()
                .filter(|agent| agent.role == Role::Worker)
                .count();
            ensure!(
                count < limit,
                "worker limit reached ({limit}); unknown workers reserve capacity"
            );
        }
        Ok(())
    }
}

/// Reports whether a repeated spawn request matches the launch first recorded for its ID.
fn same_launch(existing: &Agent, actor: Option<Id>, role: Role, args: &Spawn) -> bool {
    fn matches<T: PartialEq>(requested: Option<&T>, recorded: Option<&T>) -> bool {
        requested.is_none_or(|value| Some(value) == recorded)
    }
    existing.parent == actor
        && existing.role == role
        && matches(args.task.as_ref(), existing.task.as_ref())
        && matches(args.objective.as_ref(), existing.objective.as_ref())
        && matches(args.workspace.as_ref(), existing.workspace.as_ref())
        && matches(args.project.as_ref(), existing.project.as_ref())
        && matches(args.provider.as_ref(), Some(&existing.provider))
        && matches(args.model.as_ref(), existing.model.as_ref())
        && matches(args.reason.as_ref(), existing.reason.as_ref())
        && matches(args.cwd.as_ref(), Some(&existing.cwd))
        && args.runtime.as_deref().is_none_or(|runtime| {
            runtimes::canonical_id(runtime) == runtimes::canonical_id(&existing.runtime)
        })
}

/// Finds the parent's live terminal when the runtime can record parent links.
async fn parent_terminal(runtime: &Runtime, parent: Option<&Agent>) -> Option<String> {
    let parent = parent.filter(|parent| {
        runtime.parent_links() && runtimes::canonical_id(&parent.runtime) == runtime.id
    })?;
    match runtime
        .inspect(parent.launch_id, parent.runtime_ref.as_deref())
        .await
    {
        Ok(Session::Live { reference }) => Some(reference),
        _ => None,
    }
}

fn record_agent(db: &Connection, agent: &Agent, kind: &str) -> Result<Event> {
    let runtime = runtimes::canonical_id(&agent.runtime);
    tracing::debug!(agent = %agent.id, launch = %agent.launch_id, %runtime, state = ?agent.state, %kind, "agent state");
    store::save(db, agent)?;
    let mut event = Event::new(
        if kind == "runtime_state_observed" {
            "runtime"
        } else {
            "application"
        },
        kind,
        json!({
            "state":agent.state,"launch_id":agent.launch_id,"runtime":runtime,"runtime_ref":agent.runtime_ref,"detail":agent.detail
        }),
    );
    event.agent = Some(agent.id);
    event.objective = agent.objective;
    event.task = agent.task;
    store::event(db, &event)?;
    Ok(event)
}

/// Queues a runtime observation for the agent's parent, or else its objective's supervisor.
fn notify_responsible(db: &Connection, agent: &Agent, event: &Event) -> Result<()> {
    let supervisor = agent
        .objective
        .map(|id| store::get::<Objective>(db, id))
        .transpose()?
        .and_then(|objective| objective.supervisor);
    if let Some(recipient) = agent
        .parent
        .or(supervisor)
        .filter(|recipient| *recipient != agent.id)
    {
        queue(
            db,
            &event_message(
                event,
                recipient,
                "runtime",
                json!({"agent":agent.id,"event":event.kind,"state":event.payload}),
            ),
        )?;
    }
    Ok(())
}

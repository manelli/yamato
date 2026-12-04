use std::{fs, path::Path, time::Duration};

use anyhow::{Context, Result};
use serde_json::{Value, json};
use tempfile::tempdir;

use crate::{
    adapters::runtimes::TerminalAction,
    config::{Config, Project},
    domain::{
        Agent, AgentState, Check, CheckCommand, CheckFormat, Event, Id, Message, Objective,
        PlanDecision, Role, Task, WorkState, Workspace, WorkspaceState, now,
    },
    store::{self, Store},
    testing::{Harness, script},
    tools::{
        Acknowledge, EventQuery, Inbox, NewCheck, NewObjective, NewPlan, NewTask, NewWorkspace,
        Query, Report, Resume, Retire, Send, Spawn, UpdateObjective, UpdateTask,
    },
};

use super::{Core, MAX_INBOX_WAITERS};

fn failure<T: std::fmt::Debug>(result: Result<T>) -> String {
    match result {
        Ok(value) => panic!("expected an error, got {value:?}"),
        Err(error) => format!("{error:#}"),
    }
}

fn inbox() -> Inbox {
    Inbox {
        recipient: None,
        history: false,
        after: 0,
        limit: None,
        wait_seconds: None,
    }
}

fn send(recipients: Vec<Id>, text: &str) -> Send {
    Send {
        recipients,
        text: text.into(),
        objective: None,
        task: None,
    }
}

fn objective(core: &Core, actor: Option<Id>) -> Result<Objective> {
    core.create_objective(
        actor,
        NewObjective {
            description: "Investigate".into(),
            project: None,
        },
    )
}

fn task(core: &Core, objective: Id, depends_on: Vec<Id>) -> Result<Task> {
    core.create_task(
        None,
        NewTask {
            objective,
            description: "Collect data".into(),
            depends_on,
        },
    )
}

fn update(id: Id) -> UpdateTask {
    UpdateTask {
        id,
        state: None,
        description: None,
        depends_on: None,
        assignees: None,
        assessment: None,
    }
}

fn set_state(core: &Core, id: Id, state: WorkState) -> Result<Task> {
    core.update_task(
        None,
        UpdateTask {
            state: Some(state),
            ..update(id)
        },
    )
}

fn set_objective(core: &Core, objective: Id, state: WorkState) -> Result<Objective> {
    core.update_objective(
        None,
        UpdateObjective {
            id: objective,
            state: Some(state),
            assessment: None,
            supervisor: None,
        },
    )
}

fn all() -> Query {
    Query {
        objective: None,
        offset: 0,
        limit: Some(100),
    }
}

/// Makes every insert into the table fail, as a full disk or a damaged database would.
fn fail_inserts(core: &Core, table: &str) -> Result<()> {
    core.store.read().execute_batch(&format!(
        "CREATE TRIGGER fail_{table} BEFORE INSERT ON {table}
         BEGIN SELECT RAISE(ABORT, '{table} unavailable'); END;"
    ))?;
    Ok(())
}

/// Makes recording one kind of event fail, so an operation fails at the write that records it.
fn fail_event(core: &Core, kind: &str) -> Result<()> {
    core.store.read().execute_batch(&format!(
        "CREATE TRIGGER fail_{kind} BEFORE INSERT ON events
         WHEN json_extract(NEW.data, '$.kind') = '{kind}'
         BEGIN SELECT RAISE(ABORT, '{kind} unavailable'); END;"
    ))?;
    Ok(())
}

fn restore_inserts(core: &Core, table: &str) -> Result<()> {
    core.store
        .read()
        .execute_batch(&format!("DROP TRIGGER fail_{table};"))?;
    Ok(())
}

fn id(value: &Value) -> Result<Id> {
    Ok(value["id"].as_str().context("view has an ID")?.parse()?)
}

/// Copies a spawn request, since repeated requests must carry identical arguments.
fn copy(request: &Spawn) -> Result<Spawn> {
    Ok(serde_json::from_value(serde_json::to_value(request)?)?)
}

async fn supervisor(harness: &Harness) -> Result<Value> {
    harness
        .core
        .spawn(
            None,
            Role::Supervisor,
            Spawn {
                cwd: Some(harness.state.clone()),
                ..Spawn::default()
            },
        )
        .await
}

fn launches(harness: &Harness) -> usize {
    fs::read_to_string(harness.fixtures.join("hc.launches"))
        .unwrap_or_default()
        .lines()
        .count()
}

fn messages(core: &Core, recipient: Id) -> Result<Vec<Value>> {
    let page = store::inbox(&core.store.read(), recipient, true, 0, 100)?;
    Ok(page["messages"].as_array().cloned().unwrap_or_default())
}

#[tokio::test]
async fn direct_cyclic_messages_survive_restart_and_acknowledgement() -> Result<()> {
    let directory = tempdir()?;
    let database = directory.path().join("test.db");
    let open = || -> Result<Core> {
        Ok(Core::new(
            Config::default(),
            Store::open(&database)?,
            directory.path().into(),
            "/yamato".into(),
        ))
    };
    let service = open()?;
    let agent = |role| -> Result<Id> {
        let id = Id::new_v4();
        service.store.transaction(|db| {
            store::save(
                db,
                &Agent {
                    id,
                    role,
                    provider: "fixture".into(),
                    runtime: "fixture".into(),
                    model: None,
                    parent: None,
                    objective: None,
                    task: None,
                    project: None,
                    workspace: None,
                    cwd: directory.path().into(),
                    reason: None,
                    state: AgentState::Running,
                    launch_id: Id::new_v4(),
                    runtime_ref: None,
                    provider_ref: None,
                    detail: None,
                    reported_unknown: false,
                },
            )
        })?;
        Ok(id)
    };
    let a = agent(Role::Worker)?;
    let b = agent(Role::Worker)?;
    let first = service
        .send(Some(a), send(vec![b], "Hypothesis A"))?
        .pop()
        .context("message")?;
    service.send(Some(b), send(vec![a], "Test result B"))?;
    let missing = service.send(Some(a), send(vec![b, Id::new_v4()], "aborted message"));
    assert!(failure(missing).starts_with("agent "));
    drop(service);

    let service = open()?;
    let page = service.inbox(Some(b), inbox()).await?;
    assert_eq!(page["messages"].as_array().map(Vec::len), Some(1));
    assert_eq!(page["messages"][0]["sender"], a.to_string());
    let acknowledge = || {
        service.acknowledge(
            Some(b),
            Acknowledge {
                id: first.id,
                recipient: None,
            },
        )
    };
    let acknowledged = acknowledge()?;
    assert_eq!(acknowledged.acknowledged_at, acknowledge()?.acknowledged_at);
    drop(service);

    let service = open()?;
    assert_eq!(
        service.inbox(Some(b), inbox()).await?["messages"],
        json!([])
    );
    assert_eq!(
        service.inbox(Some(a), inbox()).await?["messages"][0]["content"]["text"],
        "Test result B"
    );
    let history = service
        .inbox(
            Some(b),
            Inbox {
                history: true,
                ..inbox()
            },
        )
        .await?;
    assert_eq!(history["messages"][0]["id"], first.id.to_string());
    Ok(())
}

#[tokio::test]
async fn inbox_rules_cover_owners_waits_and_capacity() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let core = &harness.core;
    let a = harness.agent(Role::Worker, "herdr")?.id;
    let b = harness.agent(Role::Worker, "herdr")?.id;
    let waiting = core.inbox(
        Some(b),
        Inbox {
            wait_seconds: Some(5),
            ..inbox()
        },
    );
    let sending = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        core.send(Some(a), send(vec![b, b], "Hello"))
    };
    let (received, sent) = tokio::try_join!(waiting, sending)?;
    assert_eq!(sent.len(), 1);
    assert_eq!(received["messages"][0]["id"], sent[0].id.to_string());

    // A wait with nothing new returns the same cursor after the timeout.
    let after = received["cursor"].as_i64().context("cursor")?;
    let started = std::time::Instant::now();
    let quiet = core
        .inbox(
            Some(b),
            Inbox {
                after,
                wait_seconds: Some(1),
                ..inbox()
            },
        )
        .await?;
    assert_eq!(quiet["messages"], json!([]));
    assert!(started.elapsed() >= Duration::from_secs(1));

    // Without a free waiter slot the read returns at once.
    let permits = core
        .inbox_waiters
        .try_acquire_many(u32::try_from(MAX_INBOX_WAITERS)?)?;
    let started = std::time::Instant::now();
    core.inbox(
        Some(b),
        Inbox {
            after,
            wait_seconds: Some(20),
            ..inbox()
        },
    )
    .await?;
    assert!(started.elapsed() < Duration::from_secs(1));
    drop(permits);

    let other = Inbox {
        recipient: Some(a),
        ..inbox()
    };
    assert_eq!(
        failure(core.inbox(Some(b), other).await),
        "use your own inbox"
    );
    assert_eq!(
        failure(core.inbox(None, inbox()).await),
        "specify a recipient when calling from the CLI"
    );
    let operator = Inbox {
        recipient: Some(b),
        history: true,
        ..inbox()
    };
    assert_eq!(
        core.inbox(None, operator).await?["messages"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );
    let ghost = Id::new_v4();
    let absent = Inbox {
        recipient: Some(ghost),
        ..inbox()
    };
    assert_eq!(
        failure(core.inbox(None, absent).await),
        format!("agent {ghost} does not exist")
    );
    let unknown = Acknowledge {
        id: Id::new_v4(),
        recipient: None,
    };
    assert!(failure(core.acknowledge(Some(a), unknown)).ends_with("is not in this inbox"));
    Ok(())
}

#[test]
fn messages_validate_text_recipients_and_scope() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let core = &harness.core;
    let a = harness.agent(Role::Worker, "herdr")?.id;
    for (message, error) in [
        (send(vec![a], " \n"), "message must not be empty"),
        (
            send(vec![a], &"x".repeat(16_001)),
            "message exceeds 16000 bytes",
        ),
        (send(vec![a], "nul\0"), "message contains a NUL character"),
        (send(vec![], "Hi"), "supply 1–32 recipients"),
        (send(vec![a; 33], "Hi"), "supply 1–32 recipients"),
    ] {
        assert_eq!(failure(core.send(Some(a), message)), error);
    }
    let first = objective(core, None)?;
    let second = objective(core, None)?;
    let work = task(core, first.id, vec![])?;
    let mismatched = Send {
        objective: Some(second.id),
        task: Some(work.id),
        ..send(vec![a], "Scoped")
    };
    assert_eq!(
        failure(core.send(None, mismatched)),
        "task belongs to a different objective"
    );
    let scoped = Send {
        task: Some(work.id),
        ..send(vec![a], "Scoped")
    };
    let delivered = core.send(None, scoped)?;
    assert_eq!(delivered[0].objective, Some(first.id));
    assert_eq!(delivered[0].sender, None);
    let ghost = Id::new_v4();
    let unscoped = Send {
        objective: Some(ghost),
        ..send(vec![a], "Scoped")
    };
    assert_eq!(
        failure(core.send(None, unscoped)),
        format!("objective {ghost} does not exist")
    );
    Ok(())
}

#[tokio::test]
async fn spawn_launches_workers_with_inherited_context() -> Result<()> {
    let harness = Harness::with("herdr", |config| {
        config.supervisor.model = Some("large".into());
    })?;
    let core = &harness.core;
    let lead = supervisor(&harness).await?;
    assert_eq!(lead["state"], "running");
    assert_eq!(lead["model"], "large");
    assert_eq!(lead["attach"][1], "attach");
    let lead_id = id(&lead)?;
    let goal = objective(core, Some(lead_id))?;
    assert_eq!(goal.supervisor, Some(lead_id));
    let work = task(core, goal.id, vec![])?;
    let request = Spawn {
        task: Some(work.id),
        reason: Some("Collect".into()),
        ..Spawn::default()
    };
    let worker = core.spawn(Some(lead_id), Role::Worker, request).await?;
    assert_eq!(worker["parent"], lead_id.to_string());
    assert_eq!(worker["model"], Value::Null);
    assert_eq!(worker["objective"], goal.id.to_string());
    assert_eq!(worker["cwd"], harness.state.display().to_string());
    let args = fs::read_to_string(harness.fixtures.join("t2.args"))?;
    assert!(args.contains("--parent t1 --outlive-parent"));
    assert!(args.contains(&format!(
        "Delegated task from yamato. Agent: {}",
        id(&worker)?
    )));
    let assigned: Task = store::get(&core.store.read(), work.id)?;
    assert_eq!(assigned.state, WorkState::Active);
    assert_eq!(assigned.assignees, [id(&worker)?]);

    let listed = core.list_agents(Query {
        objective: None,
        offset: 0,
        limit: None,
    })?;
    assert_eq!(listed.len(), 2);
    assert!(listed.iter().all(|agent| agent["attach"].is_array()));
    assert_eq!(core.agent_view(id(&worker)?).await?["runtime_ref"], "t2");

    // An agent recorded with a runtime this build does not know still has a view.
    let mut legacy = harness.agent(Role::Worker, "fixture")?;
    legacy.state = AgentState::Exited;
    harness.save(&legacy)?;
    assert_eq!(core.agent_view(legacy.id).await?["attach"], Value::Null);
    Ok(())
}

#[tokio::test]
async fn spawn_resolves_the_working_directory() -> Result<()> {
    let directory = tempdir()?;
    let project = directory.path().join("project");
    let elsewhere = directory.path().join("elsewhere");
    fs::create_dir(&project)?;
    fs::create_dir(&elsewhere)?;
    let harness = Harness::with("herdr", |config| {
        for name in ["app", "docs"] {
            config.projects.insert(
                name.into(),
                Project {
                    path: project.clone(),
                    workspace_setup: None,
                    instructions: Some("Follow the conventions.".into()),
                },
            );
        }
    })?;
    let core = &harness.core;
    let spawn = |args: Spawn| core.spawn(None, Role::Worker, args);
    let in_project = Spawn {
        project: Some("app".into()),
        ..Spawn::default()
    };
    assert_eq!(
        spawn(in_project).await?["cwd"],
        project.display().to_string()
    );
    assert!(
        fs::read_to_string(harness.fixtures.join("t1.args"))?
            .contains("Configured project instructions:")
    );
    let explicit = Spawn {
        project: Some("app".into()),
        cwd: Some(elsewhere.clone()),
        ..Spawn::default()
    };
    let explicit = spawn(explicit).await?;
    assert_eq!(explicit["cwd"], elsewhere.display().to_string());
    let child = core
        .spawn(Some(id(&explicit)?), Role::Worker, Spawn::default())
        .await?;
    assert_eq!(child["cwd"], project.display().to_string());
    assert_eq!(child["project"], "app");
    assert_eq!(
        spawn(Spawn::default()).await?["cwd"],
        harness.state.display().to_string()
    );

    let workspace = core
        .create_workspace(
            None,
            NewWorkspace {
                request_id: None,
                project: "app".into(),
                objective: None,
                task: None,
                purpose: None,
            },
        )
        .await?;
    let placed = Spawn {
        workspace: Some(workspace.id),
        ..Spawn::default()
    };
    let placed = spawn(placed).await?;
    assert_eq!(placed["cwd"], project.display().to_string());
    assert_eq!(placed["project"], "app");
    let both = Spawn {
        workspace: Some(workspace.id),
        cwd: Some(elsewhere.clone()),
        ..Spawn::default()
    };
    assert_eq!(
        failure(spawn(both).await),
        "specify either a workspace or a working directory, not both"
    );
    let other_project = Spawn {
        workspace: Some(workspace.id),
        project: Some("docs".into()),
        ..Spawn::default()
    };
    assert_eq!(
        failure(spawn(other_project).await),
        "workspace belongs to another project"
    );
    let mut preparing = Workspace {
        id: Id::new_v4(),
        project: "app".into(),
        objective: None,
        task: None,
        path: None,
        metadata: Value::Null,
        state: WorkspaceState::Preparing,
        detail: None,
    };
    core.store.transaction(|db| store::save(db, &preparing))?;
    let not_ready = Spawn {
        workspace: Some(preparing.id),
        ..Spawn::default()
    };
    assert_eq!(failure(spawn(not_ready).await), "workspace is not ready");
    preparing.state = WorkspaceState::Ready;
    core.store.transaction(|db| store::save(db, &preparing))?;
    let pathless = Spawn {
        workspace: Some(preparing.id),
        ..Spawn::default()
    };
    assert_eq!(
        failure(spawn(pathless).await),
        "ready workspace has no path"
    );
    let relative = Spawn {
        cwd: Some("relative".into()),
        ..Spawn::default()
    };
    assert_eq!(
        failure(spawn(relative).await),
        "working directory must be absolute"
    );
    let missing = directory.path().join("missing");
    let absent = Spawn {
        cwd: Some(missing.clone()),
        ..Spawn::default()
    };
    assert_eq!(
        failure(spawn(absent).await),
        format!("working directory {} does not exist", missing.display())
    );
    let unknown = Spawn {
        project: Some("nope".into()),
        ..Spawn::default()
    };
    assert_eq!(failure(spawn(unknown).await), "unknown project nope");
    Ok(())
}

#[tokio::test]
async fn spawn_validates_requests_and_records_uncertain_launches() -> Result<()> {
    let harness = Harness::with("herdr", |config| {
        config.limits.max_workers = Some(2);
        if let Some(claude) = config.providers.get_mut("claude") {
            claude.executable = "/nonexistent/claude".into();
        }
        config.runtime.rex = Some("/nonexistent/rex".into());
        config.projects.insert(
            "blank".into(),
            Project {
                path: "/".into(),
                workspace_setup: None,
                instructions: Some(" ".into()),
            },
        );
    })?;
    let core = &harness.core;
    let goal = objective(core, None)?;
    let work = task(core, goal.id, vec![])?;
    let request = Spawn {
        request_id: Some(Id::new_v4()),
        task: Some(work.id),
        model: Some("small".into()),
        ..Spawn::default()
    };
    let spawn = |args: Spawn| core.spawn(None, Role::Worker, args);
    let first = spawn(copy(&request)?).await?;
    assert_eq!(spawn(copy(&request)?).await?["id"], first["id"]);
    assert_eq!(launches(&harness), 1);
    let changed = Spawn {
        model: Some("large".into()),
        ..copy(&request)?
    };
    assert_eq!(
        failure(spawn(changed).await),
        "request id is already used by another launch"
    );
    let as_supervisor = core.spawn(None, Role::Supervisor, copy(&request)?).await;
    assert_eq!(
        failure(as_supervisor),
        "request id is already used by another launch"
    );
    let restated = Spawn {
        runtime: Some("herdr-core".into()),
        cwd: Some(harness.state.clone()),
        provider: Some("codex".into()),
        objective: Some(goal.id),
        ..copy(&request)?
    };
    assert_eq!(spawn(restated).await?["id"], first["id"]);

    for (args, message) in [
        (
            Spawn {
                prompt: Some(" ".into()),
                ..Spawn::default()
            },
            "prompt must not be empty",
        ),
        (
            Spawn {
                reason: Some("r".repeat(4_001)),
                ..Spawn::default()
            },
            "reason exceeds 4000 bytes",
        ),
        (
            Spawn {
                model: Some("m\0".into()),
                ..Spawn::default()
            },
            "model contains a NUL character",
        ),
        (
            Spawn {
                provider: Some("gpt".into()),
                ..Spawn::default()
            },
            "unknown provider gpt",
        ),
        (
            Spawn {
                provider: Some("claude".into()),
                ..Spawn::default()
            },
            "provider claude is unavailable",
        ),
        (
            Spawn {
                runtime: Some("screen".into()),
                ..Spawn::default()
            },
            "unknown runtime screen",
        ),
        (
            Spawn {
                runtime: Some("rex".into()),
                ..Spawn::default()
            },
            "runtime rex is unavailable",
        ),
        (
            Spawn {
                project: Some("blank".into()),
                ..Spawn::default()
            },
            "project instructions must not be empty",
        ),
    ] {
        assert_eq!(failure(spawn(args).await), message);
    }

    let blocked = task(core, goal.id, vec![work.id])?;
    let waiting = Spawn {
        task: Some(blocked.id),
        ..Spawn::default()
    };
    assert_eq!(
        failure(spawn(waiting).await),
        format!("task is waiting for prerequisite {}", work.id)
    );
    set_state(core, blocked.id, WorkState::Suspended)?;
    let suspended = Spawn {
        task: Some(blocked.id),
        ..Spawn::default()
    };
    assert_eq!(
        failure(spawn(suspended).await),
        "task is closed or suspended"
    );

    harness.flag("fail-launch")?;
    let uncertain = spawn(Spawn::default()).await?;
    assert_eq!(uncertain["state"], "unknown");
    assert_eq!(
        uncertain["detail"],
        "herdr returned exit status: 1: launch refused"
    );
    assert_eq!(
        failure(spawn(Spawn::default()).await),
        "worker limit reached (2); unknown workers reserve capacity"
    );
    // Supervisors do not count toward the worker limit.
    core.spawn(None, Role::Supervisor, Spawn::default()).await?;

    set_objective(core, goal.id, WorkState::Completed)?;
    let closed = Spawn {
        objective: Some(goal.id),
        ..Spawn::default()
    };
    assert_eq!(failure(spawn(closed).await), "objective is closed");
    Ok(())
}

#[tokio::test]
async fn selection_requires_installed_integrations() -> Result<()> {
    let harness = Harness::with("herdr", |config| {
        for provider in config.providers.values_mut() {
            provider.executable = "/nonexistent/provider".into();
        }
    })?;
    assert_eq!(
        failure(
            harness
                .core
                .spawn(None, Role::Worker, Spawn::default())
                .await
        ),
        "no supported agent provider on PATH"
    );
    let working = Harness::with("herdr", |config| {
        config.runtime.provider = None;
        config.runtime.herdr = Some("/nonexistent/hc".into());
        config.runtime.tmux = Some("/nonexistent/tmux".into());
        config.runtime.rex = Some("/nonexistent/rex".into());
    })?;
    assert_eq!(
        failure(
            working
                .core
                .spawn(None, Role::Worker, Spawn::default())
                .await
        ),
        "no supported runtime on PATH"
    );
    let capabilities = working.core.capabilities().await?;
    assert_eq!(capabilities["providers"][0]["id"], "codex");
    assert_eq!(capabilities["runtimes"].as_array().map(Vec::len), Some(3));
    assert_eq!(capabilities["mailbox"]["delivery"], "pull");
    Ok(())
}

#[tokio::test]
async fn resume_requires_a_confirmed_exit_and_an_exact_session() -> Result<()> {
    let harness = Harness::with("herdr", |config| config.limits.max_workers = Some(1))?;
    let core = &harness.core;
    let lead = id(&supervisor(&harness).await?)?;
    let goal = objective(core, Some(lead))?;
    let work = task(core, goal.id, vec![])?;
    let assigned = Spawn {
        task: Some(work.id),
        ..Spawn::default()
    };
    let worker = id(&core.spawn(Some(lead), Role::Worker, assigned).await?)?;
    let resume = |session: Option<&str>, prompt: Option<&str>| {
        core.resume(
            None,
            Resume {
                id: worker,
                provider_session: session.map(Into::into),
                prompt: prompt.map(Into::into),
            },
        )
    };
    assert_eq!(
        failure(resume(Some("s-1"), None).await),
        "agent is Running; resume requires confirmed exit or stop"
    );
    fs::write(harness.fixtures.join("t2.state"), "finished")?;
    fs::write(harness.fixtures.join("t2.exit"), "0")?;
    assert_eq!(
        failure(resume(None, None).await),
        "resume requires the exact native provider session ID"
    );
    assert_eq!(
        failure(resume(Some(" "), None).await),
        "provider session reference must not be empty"
    );
    assert_eq!(
        failure(resume(Some("s-1"), Some("")).await),
        "resume prompt must not be empty"
    );
    assert_eq!(
        failure(resume(Some("-s"), None).await),
        "invalid provider session reference"
    );

    // The exited worker's slot is free, so another worker can take it first.
    let other = core.spawn(None, Role::Worker, Spawn::default()).await?;
    assert_eq!(
        failure(resume(Some("s-1"), None).await),
        "worker limit reached (1); unknown workers reserve capacity"
    );
    core.control(id(&other)?, TerminalAction::Stop).await?;
    set_state(core, work.id, WorkState::Suspended)?;
    assert_eq!(
        failure(resume(Some("s-1"), None).await),
        "task is closed or suspended"
    );
    let prerequisite = task(core, goal.id, vec![])?;
    core.update_task(
        None,
        UpdateTask {
            state: Some(WorkState::Open),
            depends_on: Some(vec![prerequisite.id]),
            ..update(work.id)
        },
    )?;
    assert_eq!(
        failure(resume(Some("s-1"), None).await),
        format!("task is waiting for prerequisite {}", prerequisite.id)
    );
    set_state(core, prerequisite.id, WorkState::Completed)?;

    let resumed = resume(Some("s-1"), Some("Continue")).await?;
    assert_eq!(resumed["state"], "running");
    assert_eq!(resumed["provider_ref"], "s-1");
    assert_eq!(resumed["reported_unknown"], false);
    let args = fs::read_to_string(harness.fixtures.join("t4.args"))?;
    assert!(args.contains("--parent t1"));
    assert!(args.contains("resume s-1 -- Continue"));
    Ok(())
}

#[tokio::test]
async fn terminal_control_confirms_the_launch_identity() -> Result<()> {
    let harness = Harness::new("tmux")?;
    let core = &harness.core;
    let agent = id(&core.spawn(None, Role::Worker, Spawn::default()).await?)?;
    let name = harness.load(agent)?.runtime_ref.context("tmux reference")?;
    assert_eq!(
        core.control(agent, TerminalAction::Interrupt).await?["interruption"],
        "requested"
    );
    assert_eq!(
        core.control(agent, TerminalAction::Capture(1)).await?["text"],
        "three"
    );
    let session = harness.fixtures.join("tmux.sessions").join(&name);
    fs::write(&session, "1|0")?;
    assert_eq!(
        failure(core.control(agent, TerminalAction::Interrupt).await),
        format!("no matching runtime session for {agent}")
    );
    assert_eq!(
        core.control(agent, TerminalAction::Capture(5)).await?["source"],
        "runtime_terminal"
    );
    assert_eq!(
        core.control(agent, TerminalAction::Stop).await?["state"],
        "stopped"
    );
    assert!(!session.exists());
    let calls = harness.calls("tmux").lines().count();
    assert_eq!(
        core.control(agent, TerminalAction::Stop).await?["state"],
        "stopped"
    );
    assert_eq!(harness.calls("tmux").lines().count(), calls);

    let missing = harness.agent(Role::Worker, "tmux")?.id;
    assert_eq!(
        failure(core.control(missing, TerminalAction::Stop).await),
        format!("no matching runtime session for {missing}")
    );
    // Without the private server the session cannot be live, so stopping only records it.
    fs::remove_file(harness.state.join("t.sock"))?;
    assert_eq!(
        core.control(missing, TerminalAction::Stop).await?["state"],
        "stopped"
    );
    let mut retired = harness.agent(Role::Worker, "tmux")?;
    retired.state = AgentState::Retired;
    harness.save(&retired)?;
    assert_eq!(
        failure(core.control(retired.id, TerminalAction::Stop).await),
        "agent has been retired"
    );
    Ok(())
}

#[tokio::test]
async fn retirement_requires_an_uncertain_launch() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let core = &harness.core;
    let retire = |id: Id, reason: &str| {
        core.retire(Retire {
            id,
            reason: reason.into(),
        })
    };
    let running = id(&core.spawn(None, Role::Worker, Spawn::default()).await?)?;
    assert_eq!(
        failure(retire(running, "").await),
        "retirement reason must not be empty"
    );
    assert_eq!(
        failure(retire(running, "Gone").await),
        "retirement requires an uncertain launch"
    );
    let missing = harness.agent(Role::Worker, "herdr")?.id;
    let retired = retire(missing, "Inventory was discarded").await?;
    assert_eq!(retired["state"], "retired");
    assert_eq!(retired["detail"], "Inventory was discarded");
    assert_eq!(
        retire(missing, "Again").await?["detail"],
        "Inventory was discarded"
    );
    let mut exited = harness.agent(Role::Worker, "herdr")?;
    exited.state = AgentState::Exited;
    harness.save(&exited)?;
    assert_eq!(
        failure(retire(exited.id, "Done").await),
        "agent has already exited or stopped"
    );
    Ok(())
}

#[tokio::test]
async fn reconciliation_reports_exits_and_uncertainty_once_per_launch() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let core = &harness.core;
    let lead = id(&supervisor(&harness).await?)?;
    let worker = id(&core
        .spawn(Some(lead), Role::Worker, Spawn::default())
        .await?)?;
    // An agent with an unknown runtime fails to reconcile without stopping the others.
    harness.agent(Role::Worker, "fixture")?;
    harness.flag("disconnected")?;
    core.reconcile().await?;
    core.reconcile().await?;
    assert_eq!(harness.load(worker)?.state, AgentState::Unknown);
    assert_eq!(messages(core, lead)?.len(), 1);
    harness.unflag("disconnected")?;
    core.reconcile().await?;
    assert_eq!(harness.load(worker)?.state, AgentState::Running);
    harness.flag("disconnected")?;
    core.reconcile().await?;
    assert_eq!(
        messages(core, lead)?.len(),
        1,
        "uncertainty is reported once per launch"
    );
    harness.unflag("disconnected")?;
    fs::write(harness.fixtures.join("t2.state"), "finished")?;
    fs::write(harness.fixtures.join("t2.exit"), "2")?;
    core.reconcile().await?;
    let exited = harness.load(worker)?;
    assert_eq!(exited.state, AgentState::Exited);
    assert_eq!(exited.detail.as_deref(), Some("process exit code 2"));
    let reports = messages(core, lead)?;
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[1]["kind"], "runtime");
    assert_eq!(reports[1]["content"]["state"]["state"], "exited");
    assert_eq!(core.agent_view(worker).await?["state"], "exited");

    // Without a parent, the objective's supervisor is told.
    let goal = objective(core, Some(lead))?;
    let mut orphan = harness.agent(Role::Worker, "herdr")?;
    orphan.objective = Some(goal.id);
    harness.save(&orphan)?;
    // An agent with neither a parent nor a supervisor has no one to tell.
    harness.agent(Role::Worker, "herdr")?;
    core.reconcile().await?;
    assert_eq!(messages(core, lead)?.len(), 3);
    assert_eq!(
        harness.load(orphan.id)?.detail.as_deref(),
        Some("launch identity absent from runtime inventory")
    );
    Ok(())
}

#[tokio::test]
async fn reconciliation_treats_a_stopped_tmux_server_as_an_exit() -> Result<()> {
    let harness = Harness::new("tmux")?;
    let core = &harness.core;
    let agent = id(&core.spawn(None, Role::Worker, Spawn::default()).await?)?;
    fs::remove_file(harness.state.join("t.sock"))?;
    core.reconcile().await?;
    let exited = harness.load(agent)?;
    assert_eq!(exited.state, AgentState::Exited);
    assert_eq!(
        exited.detail.as_deref(),
        Some("runtime server is not running")
    );
    assert!(exited.runtime_ref.is_some());
    Ok(())
}

#[tokio::test]
async fn background_reconciliation_prunes_old_records() -> Result<()> {
    let harness = Harness::with("herdr", |config| config.limits.retention_days = 1)?;
    let core = &harness.core;
    let agent = harness.agent(Role::Worker, "herdr")?.id;
    let old = now() - 3 * 86_400;
    core.store.transaction(|db| {
        let mut event = Event::new("application", "ancient", Value::Null);
        event.observed_at = old;
        store::event(db, &event)?;
        let message = Message {
            id: Id::new_v4(),
            sender: None,
            recipient: agent,
            kind: "direct".into(),
            content: json!({"text":"old"}),
            objective: None,
            task: None,
            event: None,
            created_at: old,
            acknowledged_at: Some(old),
        };
        store::message(db, &message)?;
        store::message(
            db,
            &Message {
                id: Id::new_v4(),
                acknowledged_at: None,
                ..message
            },
        )
    })?;
    // A broken record makes reconciliation log a failure while the loop continues.
    harness.agent(Role::Worker, "fixture")?;
    let background = tokio::time::timeout(Duration::from_millis(500), core.reconcile_loop()).await;
    assert!(background.is_err(), "the loop runs until cancelled");
    assert_eq!(messages(core, agent)?.len(), 1, "pending messages are kept");
    let events = core.events(EventQuery {
        objective: None,
        after: 0,
        limit: Some(100),
    })?;
    assert!(
        events["events"]
            .as_array()
            .context("events")?
            .iter()
            .all(|event| event["kind"] != "ancient")
    );
    assert_eq!(core.prune()?, json!({"messages": 0, "events": 0}));
    Ok(())
}

#[test]
fn objectives_plans_and_supervision() -> Result<()> {
    let harness = Harness::with("herdr", |config| {
        config.projects.insert(
            "app".into(),
            Project {
                path: "/".into(),
                workspace_setup: None,
                instructions: None,
            },
        );
    })?;
    let core = &harness.core;
    let lead = harness.agent(Role::Supervisor, "herdr")?.id;
    let mut worker = harness.agent(Role::Worker, "herdr")?;
    worker.project = Some("app".into());
    harness.save(&worker)?;
    let unknown = NewObjective {
        description: "Ship".into(),
        project: Some("nope".into()),
    };
    assert_eq!(
        failure(core.create_objective(None, unknown)),
        "unknown project nope"
    );
    let empty = NewObjective {
        description: "".into(),
        project: None,
    };
    assert_eq!(
        failure(core.create_objective(None, empty)),
        "objective description must not be empty"
    );
    let inherited = objective(core, Some(worker.id))?;
    assert_eq!(inherited.project.as_deref(), Some("app"));
    assert_eq!(inherited.supervisor, None);

    let change = |actor, supervisor, assessment: Option<&str>| {
        core.update_objective(
            actor,
            UpdateObjective {
                id: inherited.id,
                state: None,
                assessment: assessment.map(Into::into),
                supervisor,
            },
        )
    };
    assert_eq!(
        failure(change(None, None, Some(" "))),
        "assessment must not be empty"
    );
    assert_eq!(
        failure(change(None, Some(worker.id), None)),
        format!("agent {} is not a supervisor", worker.id)
    );
    assert_eq!(
        change(Some(worker.id), None, Some("Pending"))?.supervisor,
        None
    );
    let claimed = change(Some(lead), None, None)?;
    assert_eq!(claimed.supervisor, Some(lead));
    assert_eq!(claimed.assessment.as_deref(), Some("Pending"));
    let other = harness.agent(Role::Supervisor, "herdr")?.id;
    assert_eq!(change(None, Some(other), None)?.supervisor, Some(other));
    assert_eq!(change(Some(lead), None, None)?.supervisor, Some(other));

    let plan = |revision_of, objective| {
        core.record_plan(
            Some(lead),
            NewPlan {
                objective,
                revision_of,
                description: "Split the work".into(),
                decision: PlanDecision::Proposed,
            },
        )
    };
    let first = plan(None, inherited.id)?;
    assert_eq!(
        plan(Some(first.id), inherited.id)?.revision_of,
        Some(first.id)
    );
    let unrelated = objective(core, None)?;
    assert_eq!(
        failure(plan(Some(first.id), unrelated.id)),
        "previous plan belongs to another objective"
    );
    let blank = NewPlan {
        objective: inherited.id,
        revision_of: None,
        description: "".into(),
        decision: PlanDecision::Proposed,
    };
    assert_eq!(
        failure(core.record_plan(None, blank)),
        "plan must not be empty"
    );
    let view = core.get_objective(inherited.id)?;
    assert_eq!(view["plans"].as_array().map(Vec::len), Some(2));
    assert_eq!(view["objective"]["supervisor"], other.to_string());
    let page: Vec<Objective> = core.list(Query {
        objective: None,
        offset: 0,
        limit: Some(1),
    })?;
    assert_eq!(page.len(), 1);
    Ok(())
}

#[test]
fn dependencies_gate_work_and_reject_cycles_atomically() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let core = &harness.core;
    let goal = objective(core, None)?;
    let a = task(core, goal.id, vec![])?;
    let b = task(core, goal.id, vec![a.id, a.id])?;
    assert_eq!(b.depends_on, [a.id]);
    assert!(set_state(core, b.id, WorkState::Active).is_err());
    let cycle = UpdateTask {
        depends_on: Some(vec![b.id]),
        ..update(a.id)
    };
    assert_eq!(
        failure(core.update_task(None, cycle)),
        "execution dependencies contain a cycle"
    );
    assert!(
        store::get::<Task>(&core.store.read(), a.id)?
            .depends_on
            .is_empty()
    );
    set_state(core, a.id, WorkState::Completed)?;
    assert_eq!(
        set_state(core, b.id, WorkState::Active)?.state,
        WorkState::Active
    );

    // Reopening a prerequisite leaves unrelated edits of active dependents possible.
    set_state(core, a.id, WorkState::Open)?;
    let edited = core.update_task(
        None,
        UpdateTask {
            description: Some("Analyze again".into()),
            assessment: Some("Waiting on new data".into()),
            state: Some(WorkState::Active),
            ..update(b.id)
        },
    )?;
    assert_eq!(edited.description, "Analyze again");
    assert!(set_state(core, b.id, WorkState::Completed).is_err());

    let worker = harness.agent(Role::Worker, "herdr")?.id;
    let assigned = core.update_task(
        None,
        UpdateTask {
            assignees: Some(vec![worker, worker]),
            ..update(b.id)
        },
    )?;
    assert_eq!(assigned.assignees, [worker]);
    let ghost = Id::new_v4();
    let unknown = UpdateTask {
        assignees: Some(vec![ghost]),
        ..update(b.id)
    };
    assert_eq!(
        failure(core.update_task(None, unknown)),
        format!("agent {ghost} does not exist")
    );
    let blank = UpdateTask {
        description: Some("".into()),
        ..update(b.id)
    };
    assert_eq!(
        failure(core.update_task(None, blank)),
        "task description must not be empty"
    );
    let long = UpdateTask {
        assessment: Some("a".repeat(24_001)),
        ..update(b.id)
    };
    assert_eq!(
        failure(core.update_task(None, long)),
        "assessment exceeds 24000 bytes"
    );

    let elsewhere = objective(core, None)?;
    let foreign = task(core, elsewhere.id, vec![])?;
    assert_eq!(
        failure(task(core, goal.id, vec![foreign.id])),
        format!("dependency {} belongs to another objective", foreign.id)
    );
    let crossing = UpdateTask {
        depends_on: Some(vec![foreign.id]),
        ..update(a.id)
    };
    assert_eq!(
        failure(core.update_task(None, crossing)),
        format!("{} depends on unknown item {}", a.id, foreign.id)
    );
    let empty = NewTask {
        objective: goal.id,
        description: " ".into(),
        depends_on: vec![],
    };
    assert_eq!(
        failure(core.create_task(None, empty)),
        "task description must not be empty"
    );

    // A closed objective accepts closing edits but cannot reopen work or take new tasks.
    set_objective(core, goal.id, WorkState::Cancelled)?;
    assert_eq!(
        set_state(core, a.id, WorkState::Cancelled)?.state,
        WorkState::Cancelled
    );
    assert_eq!(
        failure(set_state(core, a.id, WorkState::Open)),
        "objective is closed"
    );
    assert_eq!(failure(task(core, goal.id, vec![])), "objective is closed");
    set_objective(core, goal.id, WorkState::Open)?;
    assert_eq!(
        set_state(core, a.id, WorkState::Open)?.state,
        WorkState::Open
    );
    Ok(())
}

#[tokio::test]
async fn reported_results_reach_the_responsible_supervisor() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let core = &harness.core;
    let lead = harness.agent(Role::Supervisor, "herdr")?.id;
    let mut worker = harness.agent(Role::Worker, "herdr")?;
    let goal = objective(core, Some(lead))?;
    let work = task(core, goal.id, vec![])?;
    let report = |actor, task, result: &str| {
        core.report(
            actor,
            Report {
                task,
                result: result.into(),
            },
        )
    };
    assert_eq!(
        failure(report(Some(worker.id), work.id, "")),
        "task result must not be empty"
    );
    report(Some(worker.id), work.id, "Collected the data")?;
    assert_eq!(
        store::get::<Task>(&core.store.read(), work.id)?.state,
        WorkState::Open
    );
    let result = core.inbox(Some(lead), inbox()).await?;
    assert_eq!(result["messages"][0]["kind"], "task_result");
    assert_eq!(result["messages"][0]["sender"], worker.id.to_string());
    // The supervisor's own report is not sent back to it.
    report(Some(lead), work.id, "Verified")?;
    assert_eq!(messages(core, lead)?.len(), 1);

    // Without an objective supervisor, the reporting agent's parent is told.
    let parentless = objective(core, None)?;
    let other = task(core, parentless.id, vec![])?;
    worker.parent = Some(lead);
    harness.save(&worker)?;
    report(Some(worker.id), other.id, "Done")?;
    assert_eq!(messages(core, lead)?.len(), 2);
    report(None, other.id, "Operator note")?;
    assert_eq!(messages(core, lead)?.len(), 2);
    Ok(())
}

#[tokio::test]
async fn workspace_setup_is_validated_and_uncertain_on_failure() -> Result<()> {
    let directory = tempdir()?;
    let project = directory.path().join("project");
    fs::create_dir_all(project.join("trees/review"))?;
    let setup = |name: &str, body: &str| script(&directory.path().join(name), body);
    let bloated = format!(
        "#!/bin/sh\nprintf '{{\"path\":\".\",\"metadata\":\"{}\"}}'\n",
        "m".repeat(32_001)
    );
    let scripts = [
        ("normal", None),
        (
            "provisioned",
            Some(setup(
                "provisioned",
                "#!/bin/sh\ncat > input.json\nprintf '{\"path\":\"trees/review\",\"metadata\":{\"purpose\":\"review\"}}'\n",
            )?),
        ),
        ("broken", Some(setup("broken", "#!/bin/sh\nexit 1\n")?)),
        (
            "garbled",
            Some(setup("garbled", "#!/bin/sh\nprintf 'not json'\n")?),
        ),
        (
            "absent",
            Some(setup(
                "absent",
                "#!/bin/sh\nprintf '{\"path\":\"/nonexistent/tree\"}'\n",
            )?),
        ),
        ("bloated", Some(setup("bloated", &bloated)?)),
        ("slow", Some(setup("slow", "#!/bin/sh\nsleep 5\n")?)),
    ];
    let harness = Harness::with("herdr", |config| {
        config.limits.workspace_timeout_seconds = 1;
        for (name, workspace_setup) in scripts {
            config.projects.insert(
                name.into(),
                Project {
                    path: project.clone(),
                    workspace_setup,
                    instructions: None,
                },
            );
        }
        config.projects.insert(
            "moved".into(),
            Project {
                path: directory.path().join("moved"),
                workspace_setup: None,
                instructions: None,
            },
        );
    })?;
    let core = &harness.core;
    let goal = objective(core, None)?;
    let request = |project: &str, request_id: Option<Id>, purpose: Option<&str>| NewWorkspace {
        request_id,
        project: project.into(),
        objective: Some(goal.id),
        task: None,
        purpose: purpose.map(Into::into),
    };
    let normal = core
        .create_workspace(None, request("normal", None, None))
        .await?;
    assert_eq!(normal.state, WorkspaceState::Ready);
    assert_eq!(normal.path.as_deref(), Some(project.as_path()));
    let provisioned = core
        .create_workspace(
            None,
            request("provisioned", Some(Id::new_v4()), Some("review")),
        )
        .await?;
    assert_eq!(provisioned.path, Some(project.join("trees/review")));
    assert_eq!(provisioned.metadata, json!({"purpose":"review"}));
    let input: Value = serde_json::from_slice(&fs::read(project.join("input.json"))?)?;
    assert_eq!(input["purpose"], "review");
    assert_eq!(input["objective"], goal.id.to_string());
    let reused = core
        .create_workspace(
            None,
            request("provisioned", Some(provisioned.id), Some("review")),
        )
        .await?;
    assert_eq!(reused.metadata, provisioned.metadata);
    assert_eq!(
        failure(
            core.create_workspace(None, request("normal", Some(provisioned.id), None))
                .await
        ),
        "request id is already used by another workspace"
    );
    for (name, detail) in [
        ("broken", "workspace setup returned exit status: 1: ".to_owned()),
        (
            "garbled",
            "workspace setup must return a JSON object with path and optional metadata: expected ident at line 1 column 2".into(),
        ),
        ("absent", "workspace setup returned an unavailable directory".into()),
        ("bloated", "workspace metadata exceeds 32 KB".into()),
        (
            "slow",
            format!("{} timed out after 1s", directory.path().join("slow").display()),
        ),
    ] {
        let workspace = core
            .create_workspace(None, request(name, None, None))
            .await?;
        assert_eq!(workspace.state, WorkspaceState::Uncertain, "{name}");
        assert_eq!(workspace.detail.as_deref(), Some(detail.as_str()), "{name}");
    }
    assert_eq!(
        failure(
            core.create_workspace(None, request("missing", None, None))
                .await
        ),
        "unknown project missing"
    );
    assert_eq!(
        failure(
            core.create_workspace(None, request("moved", None, None))
                .await
        ),
        format!(
            "project directory {} does not exist",
            directory.path().join("moved").display()
        )
    );
    assert_eq!(
        failure(
            core.create_workspace(None, request("normal", None, Some("")))
                .await
        ),
        "workspace purpose must not be empty"
    );

    let interrupted = Workspace {
        id: Id::new_v4(),
        project: "normal".into(),
        objective: Some(goal.id),
        task: None,
        path: None,
        metadata: Value::Null,
        state: WorkspaceState::Preparing,
        detail: None,
    };
    core.store.transaction(|db| store::save(db, &interrupted))?;
    core.recover_workspaces()?;
    let recovered: Workspace = store::get(&core.store.read(), interrupted.id)?;
    assert_eq!(recovered.state, WorkspaceState::Uncertain);
    let journal = core.events(EventQuery {
        objective: Some(goal.id),
        after: 0,
        limit: Some(100),
    })?;
    assert!(
        journal["events"]
            .as_array()
            .context("events")?
            .iter()
            .any(|event| event["kind"] == "workspace_setup_interrupted")
    );
    Ok(())
}

#[test]
fn actors_must_exist() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let ghost = Id::new_v4();
    assert_eq!(
        failure(harness.core.validate_actor(Some(ghost))),
        format!("agent {ghost} does not exist")
    );
    harness.core.validate_actor(None)?;
    let present = harness.agent(Role::Worker, "herdr")?.id;
    harness.core.validate_actor(Some(present))?;
    assert!(Path::new(&harness.state).is_dir());
    Ok(())
}

#[tokio::test]
async fn resume_restarts_supervisors_and_unassigned_workers() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let core = &harness.core;
    let lead = id(&supervisor(&harness).await?)?;
    let worker = id(&core
        .spawn(Some(lead), Role::Worker, Spawn::default())
        .await?)?;
    for reference in ["t1", "t2"] {
        fs::write(
            harness.fixtures.join(format!("{reference}.state")),
            "finished",
        )?;
    }
    let resume = |id| {
        core.resume(
            None,
            Resume {
                id,
                provider_session: Some("s-1".into()),
                prompt: None,
            },
        )
    };
    // The parent's terminal has exited, so the resumed worker is not linked to it.
    assert_eq!(resume(worker).await?["state"], "running");
    assert!(!fs::read_to_string(harness.fixtures.join("t3.args"))?.contains("--parent"));
    assert_eq!(resume(lead).await?["state"], "running");
    assert!(!fs::read_to_string(harness.fixtures.join("t4.args"))?.contains("--parent"));
    Ok(())
}

#[tokio::test]
async fn reconciliation_skips_agents_that_stop_while_it_waits() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let core = &harness.core;
    let mut agent = harness.agent(Role::Worker, "herdr")?;
    let id = agent.id;
    let operation = core.lifecycle.lock().await;
    let stop = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        agent.state = AgentState::Stopped;
        harness.save(&agent)?;
        drop(operation);
        anyhow::Ok(())
    };
    let (reconciled, stopped) = tokio::join!(core.reconcile(), stop);
    reconciled?;
    stopped?;
    assert_eq!(harness.load(id)?.state, AgentState::Stopped);
    assert_eq!(harness.calls("hc"), "", "the runtime is not queried");
    Ok(())
}

#[tokio::test]
async fn native_sessions_describe_runtimes_without_attach_commands() -> Result<()> {
    let harness = Harness::new("rex")?;
    let view = harness
        .core
        .spawn(None, Role::Worker, Spawn::default())
        .await?;
    assert_eq!(view["state"], "running");
    assert_eq!(view["native_session"]["client"], "Rex");
    assert_eq!(view["attach"], Value::Null);
    Ok(())
}

#[tokio::test]
async fn failed_journal_writes_roll_back_each_operation() -> Result<()> {
    let harness = Harness::with("herdr", |config| {
        config.projects.insert(
            "app".into(),
            Project {
                path: "/".into(),
                workspace_setup: None,
                instructions: None,
            },
        );
    })?;
    let core = &harness.core;
    let lead = harness.agent(Role::Supervisor, "herdr")?.id;
    let mut worker = harness.agent(Role::Worker, "herdr")?;
    let goal = objective(core, Some(lead))?;
    let work = task(core, goal.id, vec![])?;
    let probe = || NewCheck {
        request_id: None,
        name: "Probe".into(),
        command: CheckCommand {
            program: "/bin/echo".into(),
            args: vec!["1".into()],
            cwd: None,
            format: CheckFormat::Json,
        },
        objective: None,
        recipient: None,
        interval_seconds: None,
        timeout_seconds: None,
    };
    let check = core.register_check(None, probe())?;

    fail_inserts(core, "events")?;
    let unavailable = "events unavailable";
    assert!(failure(objective(core, None)).starts_with(unavailable));
    assert_eq!(core.list::<Objective>(all())?.len(), 1);
    let assessed = UpdateObjective {
        id: goal.id,
        state: None,
        assessment: Some("Done".into()),
        supervisor: None,
    };
    assert!(failure(core.update_objective(None, assessed)).starts_with(unavailable));
    assert_eq!(
        core.get_objective(goal.id)?["objective"]["assessment"],
        Value::Null
    );
    let plan = NewPlan {
        objective: goal.id,
        revision_of: None,
        description: "Split the work".into(),
        decision: PlanDecision::Proposed,
    };
    assert!(failure(core.record_plan(None, plan)).starts_with(unavailable));
    assert_eq!(core.get_objective(goal.id)?["plans"], json!([]));
    assert!(failure(task(core, goal.id, vec![])).starts_with(unavailable));
    assert_eq!(core.list::<Task>(all())?.len(), 1);
    let renamed = UpdateTask {
        description: Some("Renamed".into()),
        ..update(work.id)
    };
    assert!(failure(core.update_task(None, renamed)).starts_with(unavailable));
    assert_eq!(core.list::<Task>(all())?[0].description, "Collect data");
    let result = Report {
        task: work.id,
        result: "Collected".into(),
    };
    assert!(failure(core.report(Some(worker.id), result)).starts_with(unavailable));
    assert!(failure(core.register_check(None, probe())).starts_with(unavailable));
    assert_eq!(core.list::<Check>(all())?.len(), 1);
    assert!(failure(core.stop_check(check.id)).starts_with(unavailable));
    assert!(core.get_check(check.id)?.active);
    // A setup outcome that cannot be recorded leaves the workspace preparing until recovery.
    let request = NewWorkspace {
        request_id: None,
        project: "app".into(),
        objective: None,
        task: None,
        purpose: None,
    };
    assert!(failure(core.create_workspace(None, request).await).starts_with(unavailable));
    let workspaces: Vec<Workspace> = core.list(all())?;
    assert_eq!(workspaces[0].state, WorkspaceState::Preparing);
    restore_inserts(core, "events")?;
    core.recover_workspaces()?;
    let recovered: Workspace = store::get(&core.store.read(), workspaces[0].id)?;
    assert_eq!(recovered.state, WorkspaceState::Uncertain);

    // A notification that cannot be queued also undoes the state change it reports.
    fail_inserts(core, "messages")?;
    let result = Report {
        task: work.id,
        result: "Collected".into(),
    };
    assert!(failure(core.report(Some(worker.id), result)).starts_with("messages unavailable"));
    let journal = core.events(EventQuery {
        objective: Some(goal.id),
        after: 0,
        limit: Some(100),
    })?;
    assert!(
        journal["events"]
            .as_array()
            .context("events")?
            .iter()
            .all(|event| event["kind"] != "task_result_reported")
    );
    worker.parent = Some(lead);
    harness.save(&worker)?;
    core.reconcile().await?;
    assert_eq!(harness.load(worker.id)?.state, AgentState::Running);
    restore_inserts(core, "messages")?;
    core.reconcile().await?;
    assert_eq!(harness.load(worker.id)?.state, AgentState::Unknown);
    assert_eq!(messages(core, lead)?.len(), 1);

    // An agent operation whose outcome cannot be recorded fails after it reaches the runtime,
    // and the agent keeps its recorded state.
    let running = id(&core.spawn(None, Role::Worker, Spawn::default()).await?)?;
    fail_event(core, "agent_launch_result")?;
    assert!(
        failure(core.spawn(None, Role::Worker, Spawn::default()).await)
            .starts_with("agent_launch_result unavailable")
    );
    let launching = core.list::<Agent>(all())?;
    assert!(
        launching
            .iter()
            .any(|agent| agent.state == AgentState::Launching)
    );
    fail_event(core, "agent_stopped")?;
    assert!(
        failure(core.control(running, TerminalAction::Stop).await)
            .starts_with("agent_stopped unavailable")
    );
    assert_eq!(harness.load(running)?.state, AgentState::Running);
    let lost = harness.agent(Role::Worker, "herdr")?;
    fail_event(core, "agent_retired")?;
    let retirement = Retire {
        id: lost.id,
        reason: "Discarded".into(),
    };
    assert!(failure(core.retire(retirement).await).starts_with("agent_retired unavailable"));
    assert_eq!(harness.load(lost.id)?.state, AgentState::Unknown);
    Ok(())
}

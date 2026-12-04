use std::path::Path;

use anyhow::Result;
use tempfile::tempdir;

use crate::{
    config::{Config, Project},
    domain::{Agent, AgentState, Id, Role, Task, WorkState, WorkspaceState},
    store::{self, Store},
    tools::{Acknowledge, Inbox, NewObjective, NewTask, NewWorkspace, Report, Send, UpdateTask},
};

use super::Core;

fn core(state: &Path, store: Store) -> Core {
    Core::new(Config::default(), store, state.into(), "/yamato".into())
}

fn agent(service: &Core, role: Role) -> Result<Id> {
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
                cwd: service.state.clone(),
                reason: None,
                state: AgentState::Running,
                launch_id: Id::new_v4(),
                runtime_ref: None,
                provider_ref: None,
                detail: None,
            },
        )
    })?;
    Ok(id)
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

#[tokio::test]
async fn direct_cyclic_messages_survive_restart_and_acknowledgement() -> Result<()> {
    let directory = tempdir()?;
    let database = directory.path().join("test.db");
    let service = core(directory.path(), Store::open(&database)?);
    let a = agent(&service, Role::Worker)?;
    let b = agent(&service, Role::Worker)?;
    let send = |from, to, text: &str| {
        service.send(
            Some(from),
            Send {
                recipients: vec![to],
                text: text.into(),
                objective: None,
                task: None,
            },
        )
    };
    let first = send(a, b, "Hypothesis A")?.pop().unwrap();
    send(b, a, "Test result B")?;
    assert!(
        service
            .send(
                Some(a),
                Send {
                    recipients: vec![b, Id::new_v4()],
                    text: "aborted message".into(),
                    objective: None,
                    task: None,
                }
            )
            .is_err()
    );
    drop(service);

    let service = core(directory.path(), Store::open(&database)?);
    let page = service.inbox(Some(b), inbox()).await?;
    assert_eq!(page["messages"].as_array().unwrap().len(), 1);
    assert_eq!(page["messages"][0]["sender"], a.to_string());
    let acknowledged = service.acknowledge(
        Some(b),
        Acknowledge {
            id: first.id,
            recipient: None,
        },
    )?;
    let repeated = service.acknowledge(
        Some(b),
        Acknowledge {
            id: first.id,
            recipient: None,
        },
    )?;
    assert_eq!(acknowledged.acknowledged_at, repeated.acknowledged_at);
    drop(service);

    let service = core(directory.path(), Store::open(&database)?);
    assert!(
        service.inbox(Some(b), inbox()).await?["messages"]
            .as_array()
            .unwrap()
            .is_empty()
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
async fn inbox_wait_wakes_when_another_agent_sends() -> Result<()> {
    let directory = tempdir()?;
    let service = core(directory.path(), Store::memory()?);
    let a = agent(&service, Role::Worker)?;
    let b = agent(&service, Role::Worker)?;
    let receive = service.inbox(
        Some(b),
        Inbox {
            wait_seconds: Some(5),
            ..inbox()
        },
    );
    let send = async {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        service.send(
            Some(a),
            Send {
                recipients: vec![b, b],
                text: "Hello".into(),
                objective: None,
                task: None,
            },
        )
    };
    let (received, sent) = tokio::try_join!(receive, send)?;
    assert_eq!(sent.len(), 1);
    assert_eq!(received["messages"][0]["id"], sent[0].id.to_string());
    Ok(())
}

#[test]
fn dependencies_gate_work_and_reject_cycles_atomically() -> Result<()> {
    let directory = tempdir()?;
    let service = core(directory.path(), Store::memory()?);
    let objective = service.create_objective(
        None,
        NewObjective {
            description: "Investigate".into(),
            project: None,
        },
    )?;
    let new_task = |text: &str, depends_on| {
        service.create_task(
            None,
            NewTask {
                objective: objective.id,
                description: text.into(),
                depends_on,
            },
        )
    };
    let a = new_task("Collect data", vec![])?;
    let b = new_task("Analyze data", vec![a.id])?;
    let update = |id, state, depends_on| {
        service.update_task(
            None,
            UpdateTask {
                id,
                state,
                depends_on,
                description: None,
                assignees: None,
                assessment: None,
            },
        )
    };
    assert!(update(b.id, Some(WorkState::Active), None).is_err());
    assert!(update(a.id, None, Some(vec![b.id])).is_err());
    assert!(
        store::get::<Task>(&*service.store.read()?, a.id)?
            .depends_on
            .is_empty()
    );
    update(a.id, Some(WorkState::Completed), None)?;
    assert_eq!(
        update(b.id, Some(WorkState::Active), None)?.state,
        WorkState::Active
    );
    Ok(())
}

#[tokio::test]
async fn reported_semantic_result_does_not_close_a_task() -> Result<()> {
    let directory = tempdir()?;
    let service = core(directory.path(), Store::memory()?);
    let supervisor = agent(&service, Role::Supervisor)?;
    let worker = agent(&service, Role::Worker)?;
    let objective = service.create_objective(
        Some(supervisor),
        NewObjective {
            description: "Investigate".into(),
            project: None,
        },
    )?;
    let task = service.create_task(
        Some(supervisor),
        NewTask {
            objective: objective.id,
            description: "Collect data".into(),
            depends_on: vec![],
        },
    )?;
    service.report(
        Some(worker),
        Report {
            task: task.id,
            result: "Collected the data".into(),
        },
    )?;
    assert_eq!(
        store::get::<Task>(&*service.store.read()?, task.id)?.state,
        WorkState::Open
    );
    let result = service.inbox(Some(supervisor), inbox()).await?;
    assert_eq!(result["messages"][0]["kind"], "task_result");
    assert_eq!(result["messages"][0]["sender"], worker.to_string());
    Ok(())
}

#[tokio::test]
async fn workspace_setup_failure_is_uncertain_and_project_directory_is_preserved() -> Result<()> {
    let directory = tempdir()?;
    let mut service = core(directory.path(), Store::memory()?);
    let add = |setup| Project {
        path: directory.path().into(),
        workspace_setup: setup,
        instructions: None,
    };
    service.config.projects.insert("normal".into(), add(None));
    service
        .config
        .projects
        .insert("broken".into(), add(Some("/usr/bin/false".into())));
    for (name, expected) in [
        ("normal", WorkspaceState::Ready),
        ("broken", WorkspaceState::Uncertain),
    ] {
        let workspace = service
            .create_workspace(
                None,
                NewWorkspace {
                    request_id: None,
                    project: name.into(),
                    objective: None,
                    task: None,
                    purpose: None,
                },
            )
            .await?;
        assert_eq!(workspace.state, expected);
        assert!(directory.path().is_dir());
    }
    Ok(())
}

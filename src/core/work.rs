use std::{collections::BTreeMap, path::PathBuf, time::Duration};

use anyhow::{Context, Result, ensure};
use rusqlite::Connection;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::process::Command;

use crate::{
    adapters::{checked, run},
    config::check_dependencies,
    domain::{Agent, Event, Id, Objective, Plan, Role, Task, WorkState, Workspace, WorkspaceState},
    store,
    tools::{NewObjective, NewPlan, NewTask, NewWorkspace, Report, UpdateObjective, UpdateTask},
};

use super::{Core, check_text, event_message, queue, scope};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Provisioned {
    path: PathBuf,
    #[serde(default)]
    metadata: Value,
}

impl Core {
    pub fn create_objective(&self, actor: Option<Id>, args: NewObjective) -> Result<Objective> {
        check_text(&args.description, "objective description", 24_000)?;
        self.store.transaction(|db| {
            let agent = actor.map(|id| store::get::<Agent>(db, id)).transpose()?;
            let project = args
                .project
                .or_else(|| agent.as_ref().and_then(|agent| agent.project.clone()));
            if let Some(name) = &project {
                ensure!(
                    self.config.projects.contains_key(name),
                    "unknown project {name}"
                );
            }
            let objective = Objective {
                id: Id::new_v4(),
                description: args.description,
                project,
                supervisor: agent
                    .filter(|agent| agent.role == Role::Supervisor)
                    .map(|agent| agent.id),
                state: WorkState::Open,
                assessment: None,
            };
            store::save(db, &objective)?;
            work_event(
                db,
                "objective_created",
                actor,
                objective.id,
                None,
                Value::Null,
            )?;
            Ok(objective)
        })
    }

    pub fn update_objective(&self, actor: Option<Id>, args: UpdateObjective) -> Result<Objective> {
        if let Some(text) = &args.assessment {
            check_text(text, "assessment", 24_000)?;
        }
        self.store.transaction(|db| {
            let mut objective: Objective = store::get(db, args.id)?;
            objective.state = args.state.unwrap_or(objective.state);
            objective.assessment = args.assessment.or(objective.assessment);
            if let Some(supervisor) = args.supervisor {
                let agent: Agent = store::get(db, supervisor)?;
                ensure!(
                    agent.role == Role::Supervisor,
                    "agent {supervisor} is not a supervisor"
                );
                objective.supervisor = Some(supervisor);
            } else if objective.supervisor.is_none() {
                objective.supervisor = actor
                    .map(|id| store::get::<Agent>(db, id))
                    .transpose()?
                    .filter(|agent| agent.role == Role::Supervisor)
                    .map(|agent| agent.id);
            }
            store::save(db, &objective)?;
            work_event(
                db,
                "objective_updated",
                actor,
                objective.id,
                None,
                json!({"state": objective.state,"supervisor":objective.supervisor}),
            )?;
            Ok(objective)
        })
    }

    pub fn get_objective(&self, id: Id) -> Result<Value> {
        let db = self.store.read();
        let objective: Objective = store::get(&db, id)?;
        let tasks = store::list::<Task>(&db, Some(id), 0, 30)?;
        let plans = store::list::<Plan>(&db, Some(id), 0, 30)?;
        Ok(json!({"objective":objective,"tasks":tasks,"plans":plans}))
    }

    pub fn record_plan(&self, actor: Option<Id>, args: NewPlan) -> Result<Plan> {
        check_text(&args.description, "plan", 24_000)?;
        self.store.transaction(|db| {
            store::get::<Objective>(db, args.objective)?;
            if let Some(prior) = args.revision_of {
                let previous: Plan = store::get(db, prior)?;
                ensure!(
                    previous.objective == args.objective,
                    "previous plan belongs to another objective"
                );
            }
            let plan = Plan {
                id: Id::new_v4(),
                objective: args.objective,
                author: actor,
                revision_of: args.revision_of,
                description: args.description,
                decision: args.decision,
            };
            store::save(db, &plan)?;
            work_event(
                db,
                "plan_recorded",
                actor,
                plan.objective,
                None,
                json!({"plan":plan.id,"decision":plan.decision}),
            )?;
            Ok(plan)
        })
    }

    pub fn create_task(&self, actor: Option<Id>, args: NewTask) -> Result<Task> {
        check_text(&args.description, "task description", 20_000)?;
        self.store.transaction(|db| {
            let objective: Objective = store::get(db, args.objective)?;
            ensure!(!objective.state.closed(), "objective is closed");
            let mut task = Task {
                id: Id::new_v4(),
                objective: objective.id,
                description: args.description,
                depends_on: args.depends_on,
                assignees: Vec::new(),
                state: WorkState::Open,
                assessment: None,
            };
            task.depends_on.sort_unstable();
            task.depends_on.dedup();
            for id in &task.depends_on {
                let dependency: Task = store::get(db, *id)?;
                ensure!(
                    dependency.objective == objective.id,
                    "dependency {id} belongs to another objective"
                );
            }
            store::save(db, &task)?;
            work_event(
                db,
                "task_created",
                actor,
                task.objective,
                Some(task.id),
                Value::Null,
            )?;
            Ok(task)
        })
    }

    pub fn update_task(&self, actor: Option<Id>, args: UpdateTask) -> Result<Task> {
        if let Some(text) = &args.description {
            check_text(text, "task description", 20_000)?;
        }
        if let Some(text) = &args.assessment {
            check_text(text, "assessment", 24_000)?;
        }
        self.store.transaction(|db| {
            let mut task: Task = store::get(db, args.id)?;
            let objective: Objective = store::get(db, task.objective)?;
            ensure!(
                !objective.state.closed() || args.state.is_none_or(WorkState::closed),
                "objective is closed"
            );
            let state_changed = args.state.is_some_and(|state| state != task.state);
            let dependencies_changed = args.depends_on.is_some();
            if let Some(description) = args.description {
                task.description = description;
            }
            if let Some(assessment) = args.assessment {
                task.assessment = Some(assessment);
            }
            if let Some(mut assignees) = args.assignees {
                assignees.sort_unstable();
                assignees.dedup();
                for id in &assignees {
                    store::get::<Agent>(db, *id)?;
                }
                task.assignees = assignees;
            }
            if let Some(mut dependencies) = args.depends_on {
                dependencies.sort_unstable();
                dependencies.dedup();
                task.depends_on = dependencies;
                let tasks = store::list::<Task>(db, Some(task.objective), 0, u32::MAX)?;
                let mut graph: BTreeMap<_, _> =
                    tasks.iter().map(|row| (&row.id, &row.depends_on)).collect();
                graph.insert(&task.id, &task.depends_on);
                check_dependencies(&graph)?;
            }
            if let Some(state) = args.state {
                task.state = state;
            }
            // Prerequisites gate starting and completing work. Unrelated edits to a task that is
            // already active stay possible after a prerequisite is reopened.
            if (state_changed || dependencies_changed)
                && matches!(task.state, WorkState::Active | WorkState::Completed)
            {
                ready(db, &task)?;
            }
            store::save(db, &task)?;
            work_event(
                db,
                "task_updated",
                actor,
                task.objective,
                Some(task.id),
                json!({"state":task.state}),
            )?;
            Ok(task)
        })
    }

    pub fn report(&self, actor: Option<Id>, args: Report) -> Result<Event> {
        check_text(&args.result, "task result", 24_000)?;
        let event = self.store.transaction(|db| {
            let task: Task = store::get(db, args.task)?;
            let objective: Objective = store::get(db, task.objective)?;
            let event = work_event(
                db,
                "task_result_reported",
                actor,
                task.objective,
                Some(task.id),
                json!({"result":args.result}),
            )?;
            let parent = actor
                .map(|id| store::get::<Agent>(db, id))
                .transpose()?
                .and_then(|agent| agent.parent);
            if let Some(recipient) = objective
                .supervisor
                .or(parent)
                .filter(|id| Some(*id) != actor)
            {
                queue(
                    db,
                    &event_message(&event, recipient, "task_result", event.payload.clone()),
                )?;
            }
            Ok(event)
        })?;
        self.signal_inboxes();
        Ok(event)
    }

    pub async fn create_workspace(
        &self,
        actor: Option<Id>,
        args: NewWorkspace,
    ) -> Result<Workspace> {
        let config = self
            .config
            .projects
            .get(&args.project)
            .with_context(|| format!("unknown project {}", args.project))?;
        ensure!(
            config.path.is_dir(),
            "project directory {} does not exist",
            config.path.display()
        );
        if let Some(text) = &args.purpose {
            check_text(text, "workspace purpose", 16_000)?;
        }
        let (mut workspace, created) = self.store.transaction(|db| {
            let id = args.request_id.unwrap_or_else(Id::new_v4);
            let objective = scope(db, args.objective, args.task)?;
            if let Some(existing) = store::find::<Workspace>(db, id)? {
                ensure!(
                    existing.project == args.project
                        && existing.objective == objective
                        && existing.task == args.task,
                    "request id is already used by another workspace"
                );
                return Ok((existing, false));
            }
            let workspace = Workspace {
                id,
                project: args.project,
                objective,
                task: args.task,
                path: None,
                metadata: Value::Null,
                state: WorkspaceState::Preparing,
                detail: None,
            };
            store::save(db, &workspace)?;
            Ok((workspace, true))
        })?;
        if !created {
            return Ok(workspace);
        }
        let provisioned = if let Some(setup) = &config.workspace_setup {
            let mut command = Command::new(setup);
            command.current_dir(&config.path);
            let input = serde_json::to_vec(&json!({
                "project":workspace.project, "project_path":config.path, "workspace":workspace.id,
                "objective":workspace.objective,"task":workspace.task,"purpose":args.purpose,
            }))?;
            let output = run(
                &mut command,
                Duration::from_secs(self.config.limits.workspace_timeout_seconds),
                Some(input),
            )
            .await;
            output
                .and_then(|output| checked("workspace setup", output))
                .and_then(|bytes| {
                    serde_json::from_slice::<Provisioned>(&bytes).context(
                        "workspace setup must return a JSON object with path and optional metadata",
                    )
                })
                .and_then(|mut output| {
                    if output.path.is_relative() {
                        output.path = config.path.join(&output.path);
                    }
                    ensure!(
                        output.path.is_dir(),
                        "workspace setup returned an unavailable directory"
                    );
                    ensure!(
                        serde_json::to_vec(&output.metadata)?.len() <= 32_000,
                        "workspace metadata exceeds 32 KB"
                    );
                    Ok(output)
                })
        } else {
            Ok(Provisioned {
                path: config.path.clone(),
                metadata: Value::Null,
            })
        };
        match provisioned {
            Ok(output) => {
                workspace.path = Some(output.path);
                workspace.metadata = output.metadata;
                workspace.state = WorkspaceState::Ready;
            }
            Err(error) => {
                workspace.state = WorkspaceState::Uncertain;
                workspace.detail = Some(format!("{error:#}"));
            }
        }
        self.store.transaction(|db| {
            store::save(db, &workspace)?;
            let mut event = Event::new(
                "application",
                "workspace_setup_result",
                json!({"workspace":workspace.id,"state":workspace.state,"detail":workspace.detail}),
            );
            event.agent = actor;
            event.objective = workspace.objective;
            event.task = workspace.task;
            store::event(db, &event)
        })?;
        Ok(workspace)
    }

    pub fn recover_workspaces(&self) -> Result<()> {
        self.store.transaction(|db| {
            for mut workspace in store::interrupted_workspaces(db)? {
                workspace.state = WorkspaceState::Uncertain;
                workspace.detail = Some(
                    "daemon restarted before workspace setup outcome could be recorded".into(),
                );
                store::save(db, &workspace)?;
                let mut event = Event::new(
                    "application",
                    "workspace_setup_interrupted",
                    json!({"workspace":workspace.id}),
                );
                event.objective = workspace.objective;
                event.task = workspace.task;
                store::event(db, &event)?;
            }
            Ok(())
        })
    }
}

pub(super) fn ready(db: &Connection, task: &Task) -> Result<()> {
    for id in &task.depends_on {
        let prerequisite: Task = store::get(db, *id)?;
        ensure!(
            prerequisite.state == WorkState::Completed,
            "task is waiting for prerequisite {id}"
        );
    }
    Ok(())
}

fn work_event(
    db: &Connection,
    kind: &str,
    actor: Option<Id>,
    objective: Id,
    task: Option<Id>,
    payload: Value,
) -> Result<Event> {
    let mut event = Event::new(
        if actor.is_some() {
            "agent"
        } else {
            "application"
        },
        kind,
        payload,
    );
    event.objective = Some(objective);
    event.task = task;
    event.agent = actor;
    store::event(db, &event)?;
    Ok(event)
}

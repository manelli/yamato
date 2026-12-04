use anyhow::{Result, bail};
use schemars::{JsonSchema, schema_for};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    adapters::runtimes::TerminalAction,
    core::Core,
    domain::{CheckCommand, Id, PlanDecision, WorkState},
};

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Empty {}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ById {
    pub id: Id,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Query {
    pub objective: Option<Id>,
    #[serde(default)]
    pub offset: u32,
    pub limit: Option<u32>,
}

#[derive(Default, Deserialize, serde::Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Spawn {
    pub request_id: Option<Id>,
    pub cwd: Option<std::path::PathBuf>,
    pub objective: Option<Id>,
    pub task: Option<Id>,
    pub project: Option<String>,
    pub workspace: Option<Id>,
    pub provider: Option<String>,
    pub runtime: Option<String>,
    pub model: Option<String>,
    pub prompt: Option<String>,
    pub reason: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Resume {
    pub id: Id,
    pub provider_session: Option<String>,
    pub prompt: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Output {
    pub id: Id,
    pub lines: Option<u32>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Retire {
    pub id: Id,
    pub reason: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NewObjective {
    pub description: String,
    pub project: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateObjective {
    pub id: Id,
    pub state: Option<WorkState>,
    pub assessment: Option<String>,
    pub supervisor: Option<Id>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NewPlan {
    pub objective: Id,
    pub revision_of: Option<Id>,
    pub description: String,
    pub decision: PlanDecision,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NewTask {
    pub objective: Id,
    pub description: String,
    #[serde(default)]
    pub depends_on: Vec<Id>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateTask {
    pub id: Id,
    pub state: Option<WorkState>,
    pub description: Option<String>,
    pub depends_on: Option<Vec<Id>>,
    pub assignees: Option<Vec<Id>>,
    pub assessment: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub task: Id,
    pub result: String,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Send {
    pub recipients: Vec<Id>,
    pub text: String,
    pub objective: Option<Id>,
    pub task: Option<Id>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Inbox {
    pub recipient: Option<Id>,
    #[serde(default)]
    pub history: bool,
    #[serde(default)]
    pub after: i64,
    pub limit: Option<u32>,
    pub wait_seconds: Option<u64>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Acknowledge {
    pub id: Id,
    pub recipient: Option<Id>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EventQuery {
    pub objective: Option<Id>,
    #[serde(default)]
    pub after: i64,
    pub limit: Option<u32>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NewWorkspace {
    pub request_id: Option<Id>,
    pub project: String,
    pub objective: Option<Id>,
    pub task: Option<Id>,
    pub purpose: Option<String>,
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NewCheck {
    /// Optional UUID to make a retried registration idempotent.
    pub request_id: Option<Id>,
    pub name: String,
    /// A read-only executable and its literal arguments. Select JSON or text output.
    pub command: CheckCommand,
    pub objective: Option<Id>,
    pub recipient: Option<Id>,
    pub interval_seconds: Option<u64>,
    pub timeout_seconds: Option<u64>,
}

macro_rules! orchestration_tools {
    ($( $name:literal, $input:ty, $description:literal => |$core:ident, $actor:ident, $arg:ident| $body:expr; )*) => {
        pub fn definitions() -> Vec<Value> {
            vec![$(json!({"name": $name, "description": $description, "inputSchema": schema_for!($input)})),*]
        }

        pub async fn call(core: &Core, actor: Option<Id>, name: &str, arguments: Value) -> Result<Value> {
            match name {
                $($name => {
                    let $core = core;
                    let $actor = actor;
                    let $arg: $input = serde_json::from_value(arguments)?;
                    Ok(serde_json::to_value($body?)?)
                },)*
                _ => bail!("unknown tool {name}"),
            }
        }
    };
}

orchestration_tools! {
    "list_capabilities", Empty, "Discover installed agent providers, terminal runtimes, check scheduling, and delivery capabilities." =>
        |core, _actor, _args| core.capabilities().await;
    "list_projects", Empty, "List configured projects, working paths, and project instructions." =>
        |core, _actor, _args| Ok::<_, anyhow::Error>(&core.config.projects);
    "list_workflows", Empty, "Read optional natural-language and structured recipes for the supervisor to interpret." =>
        |core, _actor, _args| Ok::<_, anyhow::Error>(&core.config.workflows);
    "list_agents", Query, "List logical agents and last observed session state. The attach field contains commands for a terminal client." =>
        |core, _actor, args| core.list_agents(args);
    "get_agent", ById, "Get a logical agent, launch state and native attachment command." =>
        |core, _actor, args| core.agent_view(args.id).await;
    "spawn_agent", Spawn, "Launch a worker with selected provider, model and optional project, task or workspace. Declared prerequisites must be complete." =>
        |core, actor, args| core.spawn(actor, crate::domain::Role::Worker, args).await;
    "resume_agent", Resume, "Resume an exited or stopped agent using its exact native provider session identifier. Uncertain launches are reconciled first." =>
        |core, actor, args| core.resume(actor, args).await;
    "stop_agent", ById, "Stop a managed agent terminal, live or exited, after confirming its launch identity." =>
        |core, _actor, args| core.control(args.id, TerminalAction::Stop).await;
    "retire_agent", Retire, "After investigating an unknown launch, stop tracking it and release its worker slot. This records the decision without terminating a terminal." =>
        |core, _actor, args| core.retire(args).await;
    "interrupt_agent", ById, "Send an explicit interruption to a managed live terminal." =>
        |core, _actor, args| core.control(args.id, TerminalAction::Interrupt).await;
    "get_agent_output", Output, "Read recent untrusted visible terminal text on demand." =>
        |core, _actor, args| core.control(args.id, TerminalAction::Capture(args.lines.unwrap_or(60).clamp(1, 200))).await;
    "create_objective", NewObjective, "Record the human's objective and optional configured project." =>
        |core, actor, args| core.create_objective(actor, args);
    "update_objective", UpdateObjective, "Record objective state or assessment, or explicitly transfer coordination to another supervisor." =>
        |core, actor, args| core.update_objective(actor, args);
    "get_objective", ById, "Read an objective with its recent tasks and plan records." =>
        |core, _actor, args| core.get_objective(args.id);
    "list_objectives", Query, "List persisted objectives for supervisor recovery." =>
        |core, _actor, args| core.list::<crate::domain::Objective>(args);
    "record_plan", NewPlan, "Record a proposed plan or the supervisor's account of the human's response. Supports revisions." =>
        |core, actor, args| core.record_plan(actor, args);
    "create_task", NewTask, "Create a task with optional execution prerequisites within an objective." =>
        |core, actor, args| core.create_task(actor, args);
    "update_task", UpdateTask, "Refine a task, set assignees, or record a supervisor assessment. Execution prerequisites must remain acyclic." =>
        |core, actor, args| core.update_task(actor, args);
    "list_tasks", Query, "List tasks, optionally scoped to an objective." =>
        |core, _actor, args| core.list::<crate::domain::Task>(args);
    "report_task_result", Report, "Record a worker's result and deliver it to the responsible supervisor for assessment." =>
        |core, actor, args| core.report(actor, args);
    "send_message", Send, "Queue a durable message in one or more logical agents' inboxes. Recipients acknowledge messages after processing." =>
        |core, actor, args| core.send(actor, args);
    "get_messages", Inbox, "Read unacknowledged messages from your inbox, or include history. wait_seconds waits up to 20 seconds for pending messages." =>
        |core, actor, args| core.inbox(actor, args).await;
    "acknowledge_message", Acknowledge, "Mark a message in your inbox as processed. This is idempotent." =>
        |core, actor, args| core.acknowledge(actor, args);
    "get_events", EventQuery, "Read persisted observations and reported events after a cursor." =>
        |core, _actor, args| core.events(args);
    "create_workspace", NewWorkspace, "Use a project's optional setup executable to prepare a workspace, or record the project directory." =>
        |core, actor, args| core.create_workspace(actor, args).await;
    "list_workspaces", Query, "List workspace references and provisioning state." =>
        |core, _actor, args| core.list::<crate::domain::Workspace>(args);
    "register_check", NewCheck, "Schedule a read-only command chosen by the agent. Submit an executable and literal arguments that only read data and can safely be rerun. The daemon compares JSON values or text and routes observations to an inbox." =>
        |core, actor, args| core.register_check(actor, args);
    "stop_check", ById, "Stop scheduling a check and retain its latest observation and history." =>
        |core, _actor, args| core.stop_check(args.id);
    "get_check", ById, "Get a scheduled check, its latest successful observation and any polling error." =>
        |core, _actor, args| core.get_check(args.id);
    "list_checks", Query, "List scheduled and stopped checks, optionally scoped to an objective." =>
        |core, _actor, args| core.list::<crate::domain::Check>(args);
}

#[cfg(test)]
mod tests;

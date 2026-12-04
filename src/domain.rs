use std::{path::PathBuf, time::SystemTime};

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

pub type Id = Uuid;

pub fn now() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_secs() as i64)
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Supervisor,
    Worker,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AgentState {
    Launching,
    Running,
    Unknown,
    Exited,
    Stopped,
    Retired,
}

impl AgentState {
    pub fn tracked(self) -> bool {
        matches!(self, Self::Launching | Self::Running | Self::Unknown)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Agent {
    pub id: Id,
    pub role: Role,
    pub provider: String,
    pub runtime: String,
    pub model: Option<String>,
    pub parent: Option<Id>,
    pub objective: Option<Id>,
    pub task: Option<Id>,
    pub project: Option<String>,
    pub workspace: Option<Id>,
    pub cwd: PathBuf,
    pub reason: Option<String>,
    pub state: AgentState,
    pub launch_id: Id,
    pub runtime_ref: Option<String>,
    pub provider_ref: Option<String>,
    pub detail: Option<String>,
    /// Whether this launch's uncertain state was already reported to its parent or supervisor.
    #[serde(default)]
    pub reported_unknown: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkState {
    Open,
    Active,
    Suspended,
    Completed,
    Failed,
    Cancelled,
}

impl WorkState {
    pub fn closed(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Objective {
    pub id: Id,
    pub description: String,
    pub project: Option<String>,
    pub supervisor: Option<Id>,
    pub state: WorkState,
    pub assessment: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Task {
    pub id: Id,
    pub objective: Id,
    pub description: String,
    pub depends_on: Vec<Id>,
    pub assignees: Vec<Id>,
    pub state: WorkState,
    pub assessment: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PlanDecision {
    Proposed,
    SupervisorReportedApproval,
    SupervisorReportedRejection,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Plan {
    pub id: Id,
    pub objective: Id,
    pub revision_of: Option<Id>,
    pub author: Option<Id>,
    pub description: String,
    pub decision: PlanDecision,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceState {
    Preparing,
    Ready,
    Uncertain,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Workspace {
    pub id: Id,
    pub project: String,
    pub objective: Option<Id>,
    pub task: Option<Id>,
    pub path: Option<PathBuf>,
    pub metadata: Value,
    pub state: WorkspaceState,
    pub detail: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Message {
    pub id: Id,
    pub sender: Option<Id>,
    pub recipient: Id,
    pub kind: String,
    pub content: Value,
    pub objective: Option<Id>,
    pub task: Option<Id>,
    pub event: Option<Id>,
    pub created_at: i64,
    pub acknowledged_at: Option<i64>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Event {
    pub id: Id,
    pub source: String,
    pub kind: String,
    pub observed_at: i64,
    pub agent: Option<Id>,
    pub objective: Option<Id>,
    pub task: Option<Id>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub check: Option<Id>,
    pub payload: Value,
}

impl Event {
    pub fn new(source: &str, kind: &str, payload: Value) -> Self {
        Self {
            id: Id::new_v4(),
            source: source.into(),
            kind: kind.into(),
            observed_at: now(),
            agent: None,
            objective: None,
            task: None,
            check: None,
            payload,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum CheckFormat {
    #[default]
    Json,
    Text,
}

#[derive(Clone, Debug, Deserialize, Serialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CheckCommand {
    pub program: PathBuf,
    #[serde(default)]
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
    #[serde(default)]
    pub format: CheckFormat,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct CheckObservation {
    pub observed_at: i64,
    pub value: Value,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Check {
    pub id: Id,
    pub name: String,
    pub command: CheckCommand,
    pub registered_by: Option<Id>,
    pub objective: Option<Id>,
    pub recipient: Option<Id>,
    pub active: bool,
    pub interval_seconds: u64,
    pub timeout_seconds: u64,
    pub next_poll: i64,
    pub failures: u32,
    pub last_error: Option<String>,
    pub observation: Option<CheckObservation>,
}

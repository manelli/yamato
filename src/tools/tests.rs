use std::fs;

use anyhow::{Context, Result};
use serde_json::{Value, json};

use super::{call, definitions};
use crate::{config::Project, domain::Role, testing::Harness};

#[tokio::test]
async fn every_tool_dispatches_to_the_core() -> Result<()> {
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
    let tool = |name: &'static str, arguments: Value| call(core, None, name, arguments);

    assert_eq!(definitions().len(), 30);
    assert!(
        definitions()
            .iter()
            .all(|tool| tool["inputSchema"]["type"] == "object")
    );
    assert_eq!(
        tool("list_capabilities", json!({})).await?["mailbox"]["durable"],
        true
    );
    assert_eq!(tool("list_projects", json!({})).await?["app"]["path"], "/");
    assert_eq!(tool("list_workflows", json!({})).await?, json!({}));

    let worker = tool("spawn_agent", json!({})).await?;
    let agent = json!({"id": worker["id"]});
    assert_eq!(tool("list_agents", json!({})).await?[0]["id"], worker["id"]);
    assert_eq!(tool("get_agent", agent.clone()).await?["state"], "running");
    assert_eq!(
        tool("interrupt_agent", agent.clone()).await?["interruption"],
        "requested"
    );
    let output = json!({"id": worker["id"], "lines": 0});
    assert_eq!(tool("get_agent_output", output).await?["text"], "third");

    let objective = tool("create_objective", json!({"description": "Ship"})).await?;
    let scope = json!({"objective": objective["id"]});
    let assessed = json!({"id": objective["id"], "assessment": "On track"});
    assert_eq!(
        tool("update_objective", assessed).await?["assessment"],
        "On track"
    );
    let plan =
        json!({"objective": objective["id"], "description": "Split", "decision": "proposed"});
    assert_eq!(tool("record_plan", plan).await?["decision"], "proposed");
    let by_id = json!({"id": objective["id"]});
    assert_eq!(
        tool("get_objective", by_id).await?["plans"]
            .as_array()
            .map(Vec::len),
        Some(1)
    );
    assert_eq!(
        tool("list_objectives", json!({})).await?[0]["id"],
        objective["id"]
    );
    let task = json!({"objective": objective["id"], "description": "Build"});
    let task = tool("create_task", task).await?;
    let renamed = json!({"id": task["id"], "description": "Build it"});
    assert_eq!(
        tool("update_task", renamed).await?["description"],
        "Build it"
    );
    assert_eq!(
        tool("list_tasks", scope.clone()).await?[0]["id"],
        task["id"]
    );
    let result = json!({"task": task["id"], "result": "Built"});
    assert_eq!(
        tool("report_task_result", result).await?["kind"],
        "task_result_reported"
    );

    let message = json!({"recipients": [worker["id"]], "text": "Hello"});
    let sent = tool("send_message", message).await?;
    let inbox = json!({"recipient": worker["id"]});
    assert_eq!(
        tool("get_messages", inbox).await?["messages"][0]["id"],
        sent[0]["id"]
    );
    let acknowledgement = json!({"id": sent[0]["id"], "recipient": worker["id"]});
    assert!(tool("acknowledge_message", acknowledgement).await?["acknowledged_at"].is_i64());
    assert!(tool("get_events", json!({})).await?["cursor"].as_i64() > Some(0));

    let workspace = json!({"project": "app", "objective": objective["id"]});
    assert_eq!(tool("create_workspace", workspace).await?["state"], "ready");
    assert_eq!(
        tool("list_workspaces", scope.clone()).await?[0]["project"],
        "app"
    );

    let check = json!({"name": "Probe", "command": {"program": "/bin/echo", "args": ["1"]}});
    let check = tool("register_check", check).await?;
    let by_id = json!({"id": check["id"]});
    assert_eq!(tool("get_check", by_id.clone()).await?["active"], true);
    assert_eq!(tool("list_checks", json!({})).await?[0]["id"], check["id"]);
    assert_eq!(tool("stop_check", by_id).await?["active"], false);

    assert_eq!(tool("stop_agent", agent.clone()).await?["state"], "stopped");
    let resumed = json!({"id": worker["id"], "provider_session": "s-1"});
    assert_eq!(tool("resume_agent", resumed).await?["state"], "running");
    let lost = harness.agent(Role::Worker, "herdr")?;
    let retirement = json!({"id": lost.id, "reason": "Discarded"});
    assert_eq!(tool("retire_agent", retirement).await?["state"], "retired");

    let unknown = tool("nope", json!({}))
        .await
        .err()
        .context("unknown tool")?;
    assert_eq!(unknown.to_string(), "unknown tool nope");
    let invalid = tool("get_agent", json!({"id": 1}))
        .await
        .err()
        .context("invalid arguments")?;
    assert!(invalid.to_string().starts_with("invalid type"));
    assert!(fs::read_to_string(harness.fixtures.join("hc.calls"))?.contains("interrupt"));
    Ok(())
}

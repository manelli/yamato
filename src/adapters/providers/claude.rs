use anyhow::Result;
use serde_json::json;

use super::{Adapter, Invocation, LaunchCommand};

pub(super) const ADAPTER: Adapter = Adapter {
    id: "claude",
    executable: "claude",
    automatic_mcp: true,
    build,
};

fn build(mut command: LaunchCommand, invocation: Invocation<'_>) -> Result<LaunchCommand> {
    let (mcp_program, mcp_args) = invocation.mcp_command()?;
    let config =
        json!({"mcpServers":{"yamato_orchestrator":{"command":mcp_program,"args":mcp_args}}});
    command.args.extend([
        "--append-system-prompt".into(),
        invocation.instructions.into(),
    ]);
    if let Some(reference) = invocation.resume {
        command.args.extend(["--resume".into(), reference.into()]);
    } else {
        let reference = invocation.launch.to_string();
        command
            .args
            .extend(["--session-id".into(), reference.clone().into()]);
        command.provider_ref = Some(reference);
    }
    command.args.extend([
        "--mcp-config".into(),
        config.to_string().into(),
        "--".into(),
    ]);
    if let Some(prompt) = invocation.prompt {
        command.args.push(prompt.into());
    }
    Ok(command)
}

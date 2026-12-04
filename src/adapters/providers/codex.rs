use anyhow::Result;

use super::{Adapter, Invocation, LaunchCommand};

pub(super) const ADAPTER: Adapter = Adapter {
    id: "codex",
    executable: "codex",
    automatic_mcp: true,
    build,
};

fn build(mut command: LaunchCommand, invocation: Invocation<'_>) -> Result<LaunchCommand> {
    let (mcp_program, mcp_args) = invocation.mcp_command()?;
    for (key, value) in [
        (
            "mcp_servers.yamato_orchestrator.command",
            toml_value(mcp_program)?,
        ),
        (
            "mcp_servers.yamato_orchestrator.args",
            toml_value(&mcp_args[..])?,
        ),
        (
            "developer_instructions",
            toml_value(invocation.instructions)?,
        ),
    ] {
        command
            .args
            .extend(["-c".into(), format!("{key}={value}").into()]);
    }
    if let Some(reference) = invocation.resume {
        command.args.extend(["resume".into(), reference.into()]);
    }
    if let Some(prompt) = invocation.prompt {
        command.args.extend(["--".into(), prompt.into()]);
    }
    Ok(command)
}

fn toml_value<T: serde::Serialize + ?Sized>(value: &T) -> Result<String> {
    Ok(toml::Value::try_from(value)?.to_string())
}

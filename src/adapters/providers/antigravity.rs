use std::{mem, path::PathBuf};

use anyhow::{Context, Result};

use super::{Adapter, Invocation, LaunchCommand};

pub(super) const ADAPTER: Adapter = Adapter {
    id: "antigravity",
    executable: "agy",
    automatic_mcp: false,
    build,
};

fn build(mut command: LaunchCommand, invocation: Invocation<'_>) -> Result<LaunchCommand> {
    if let Some(reference) = invocation.resume {
        command
            .args
            .extend(["--conversation".into(), reference.into()]);
    }
    let prompt = match invocation.prompt {
        Some(prompt) => format!("{}\n\n{prompt}", invocation.instructions),
        None => invocation.instructions.to_owned(),
    };
    command
        .args
        .extend(["--prompt-interactive".into(), prompt.into()]);

    // The manually configured MCP bridge reads the identity from the agent's environment.
    let state = invocation
        .state_dir
        .to_str()
        .context("state directory path must be UTF-8 for MCP")?;
    let program = mem::replace(&mut command.binary, PathBuf::from("/usr/bin/env"));
    let mut args = vec![
        format!("YAMATO_AGENT={}", invocation.agent).into(),
        format!("YAMATO_STATE_DIR={state}").into(),
        program.into_os_string(),
    ];
    args.append(&mut command.args);
    command.args = args;
    Ok(command)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use crate::domain::Id;

    use super::super::Provider;
    use super::*;

    #[test]
    fn launch_passes_mcp_identity_and_provider_arguments() -> Result<()> {
        let agent = Id::nil();
        let provider = Provider {
            id: ADAPTER.id,
            executable: Some("/fixtures/agy".into()),
            adapter: &ADAPTER,
        };
        let command = provider.build(Invocation {
            agent,
            launch: Id::nil(),
            model: Some("fixture"),
            resume: Some("conversation-id"),
            instructions: "Supervisor guidance",
            prompt: Some("User objective"),
            yamato: Path::new("/fixtures/yamato"),
            state_dir: Path::new("/fixtures/yamato state"),
        })?;

        assert_eq!(command.binary, Path::new("/usr/bin/env"));
        assert_eq!(
            command.args,
            [
                format!("YAMATO_AGENT={agent}").as_str(),
                "YAMATO_STATE_DIR=/fixtures/yamato state",
                "/fixtures/agy",
                "--model",
                "fixture",
                "--conversation",
                "conversation-id",
                "--prompt-interactive",
                "Supervisor guidance\n\nUser objective",
            ]
        );
        assert_eq!(command.provider_ref.as_deref(), Some("conversation-id"));
        Ok(())
    }
}

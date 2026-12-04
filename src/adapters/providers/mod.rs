mod antigravity;
mod claude;
mod codex;

use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};

use crate::{config::Config, domain::Id};

use super::{executable, installed, version};

pub struct LaunchCommand {
    pub binary: PathBuf,
    pub args: Vec<OsString>,
    pub provider_ref: Option<String>,
}

pub struct Provider {
    pub id: &'static str,
    pub executable: Option<PathBuf>,
    adapter: &'static Adapter,
}

pub struct Invocation<'a> {
    pub agent: Id,
    pub launch: Id,
    pub model: Option<&'a str>,
    pub resume: Option<&'a str>,
    pub instructions: &'a str,
    pub prompt: Option<&'a str>,
    pub yamato: &'a Path,
    pub state_dir: &'a Path,
}

struct Adapter {
    id: &'static str,
    executable: &'static str,
    automatic_mcp: bool,
    build: fn(LaunchCommand, Invocation<'_>) -> Result<LaunchCommand>,
}

const ADAPTERS: [&Adapter; 3] = [&codex::ADAPTER, &claude::ADAPTER, &antigravity::ADAPTER];

pub fn is_supported(id: &str) -> bool {
    ADAPTERS.iter().any(|adapter| adapter.id == id)
}

pub fn discover(config: &Config) -> Vec<Provider> {
    ADAPTERS
        .into_iter()
        .map(|adapter| Provider {
            id: adapter.id,
            executable: match config.providers.get(adapter.id) {
                Some(settings) => executable(&settings.executable),
                None => installed(adapter.executable),
            },
            adapter,
        })
        .collect()
}

impl Provider {
    pub async fn describe(&self) -> Value {
        let (version, installed) = match &self.executable {
            Some(path) => (version(path.as_os_str()).await, true),
            None => (None, false),
        };
        json!({
            "id": self.id, "executable": self.executable, "installed": installed,
            "available": version.is_some(), "version": version, "authentication": "unknown",
            "operational": "unknown", "model_override": true, "interactive": true,
            "resume": "explicit provider session id", "automatic_mcp": self.adapter.automatic_mcp,
            "inbox_delivery": "pull", "busy_steering": false,
        })
    }

    pub fn build(&self, invocation: Invocation<'_>) -> Result<LaunchCommand> {
        let binary = self
            .executable
            .clone()
            .with_context(|| format!("provider {} is unavailable", self.id))?;
        if let Some(reference) = invocation.resume {
            ensure!(
                !reference.starts_with('-') && !reference.chars().any(char::is_control),
                "invalid provider session reference"
            );
        }
        let mut args = Vec::new();
        if let Some(model) = invocation.model {
            args.extend(["--model".into(), model.into()]);
        }
        let launch = LaunchCommand {
            binary,
            args,
            provider_ref: invocation.resume.map(str::to_owned),
        };
        (self.adapter.build)(launch, invocation)
    }
}

impl Invocation<'_> {
    fn mcp_command(&self) -> Result<(&str, [String; 5])> {
        let program = self
            .yamato
            .to_str()
            .context("yamato executable path must be UTF-8 for MCP")?;
        let state = self
            .state_dir
            .to_str()
            .context("state directory path must be UTF-8 for MCP")?;
        Ok((
            program,
            [
                "--state-dir".into(),
                state.into(),
                "mcp".into(),
                "--agent".into(),
                self.agent.to_string(),
            ],
        ))
    }
}

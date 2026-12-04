mod herdr;
mod rex;
mod tmux;

use std::{
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context, Result};
use serde_json::{Value, json};
use tokio::process::Command;

use crate::{
    config::Config,
    domain::{Agent, Id},
};

use super::{checked, executable, providers::LaunchCommand, run, version};

enum Backend {
    Herdr,
    Tmux(tmux::Tmux),
    Rex { socket: Option<PathBuf> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TerminalAction {
    Stop,
    Interrupt,
    Capture(u32),
}

pub struct Runtime {
    pub id: &'static str,
    pub executable: Option<PathBuf>,
    backend: Backend,
}

pub enum Session {
    Live {
        reference: String,
    },
    Exited {
        reference: String,
        exit_code: Option<i32>,
    },
    /// The launch identity is absent, so its outcome is uncertain.
    Missing,
    /// The runtime server that owned the session is not running, so the session cannot be live.
    Gone,
}

pub fn canonical_id(id: &str) -> &str {
    match id {
        herdr::LEGACY_ID => herdr::ID,
        _ => id,
    }
}

pub fn is_supported(id: &str) -> bool {
    matches!(canonical_id(id), herdr::ID | tmux::ID | rex::ID)
}

pub fn attach_client(executable: &str, arguments: &[String]) -> Result<()> {
    let status = std::process::Command::new(executable)
        .args(arguments)
        .env_remove(tmux::CLIENT_CONTEXT)
        .status()?;
    anyhow::ensure!(status.success(), "runtime client exited with {status}");
    Ok(())
}

pub fn discover(config: &Config, state: &Path) -> Vec<Runtime> {
    let config = &config.runtime;
    vec![
        Runtime {
            id: herdr::ID,
            executable: discover_executable(config.herdr.as_deref(), herdr::discover),
            backend: Backend::Herdr,
        },
        Runtime {
            id: tmux::ID,
            executable: discover_executable(config.tmux.as_deref(), tmux::discover),
            backend: Backend::Tmux(tmux::Tmux::new(state)),
        },
        Runtime {
            id: rex::ID,
            executable: discover_executable(config.rex.as_deref(), rex::discover),
            backend: Backend::Rex {
                socket: config.rex_socket.clone(),
            },
        },
    ]
}

fn discover_executable(
    configured: Option<&Path>,
    discover_default: impl FnOnce() -> Option<PathBuf>,
) -> Option<PathBuf> {
    match configured {
        Some(path) => executable(path),
        None => discover_default(),
    }
}

impl Runtime {
    pub async fn describe(&self) -> Value {
        let version = match (&self.executable, &self.backend) {
            (Some(path), Backend::Herdr) => version(path.as_os_str()).await,
            (Some(path), Backend::Tmux(_)) => tmux::version(path).await,
            (Some(path), Backend::Rex { .. }) => rex::version(path).await,
            (None, _) => None,
        };
        json!({
            "id": self.id, "executable": self.executable, "installed": self.executable.is_some(),
            "available": version.is_some(), "version": version, "connected": "unknown",
            "persistent": true, "attach": true, "attach_cli": !matches!(self.backend, Backend::Rex { .. }),
            "reconcile": true, "parent_links": self.parent_links(), "safe_message_push": false,
        })
    }

    fn executable_path(&self) -> Result<&Path> {
        self.executable
            .as_deref()
            .with_context(|| format!("runtime {} is unavailable", self.id))
    }

    fn command(&self) -> Result<Command> {
        let path = self.executable_path()?;
        let mut command = match &self.backend {
            Backend::Herdr => Command::new(path),
            Backend::Tmux(adapter) => adapter.command(path),
            Backend::Rex { socket } => rex::command(path, socket.as_deref()),
        };
        // A daemon launched from an attached pane should still target the configured runtime.
        herdr::clear_terminal_context(&mut command);
        tmux::clear_terminal_context(&mut command);
        Ok(command)
    }

    pub fn parent_links(&self) -> bool {
        matches!(self.backend, Backend::Herdr)
    }

    pub async fn launch(
        &self,
        agent: &Agent,
        program: &LaunchCommand,
        parent: Option<&str>,
    ) -> Result<String> {
        let mut command = self.command()?;
        let name = session_name(agent.launch_id);
        match &self.backend {
            Backend::Herdr => {
                herdr::prepare_launch(&mut command, &name, agent.launch_id, &agent.cwd, parent)
            }
            Backend::Tmux(adapter) => adapter.prepare_launch(&mut command, &name, &agent.cwd)?,
            Backend::Rex { .. } => rex::prepare_launch(&mut command, &name, &agent.cwd),
        }
        command.arg("--").arg(&program.binary).args(&program.args);
        let bytes = execute(self.id, &mut command).await?;
        match self.backend {
            Backend::Herdr => herdr::receipt(&bytes),
            Backend::Tmux(_) => Ok(name),
            Backend::Rex { .. } => rex::receipt(&bytes),
        }
    }

    pub async fn inspect(&self, launch: Id, known: Option<&str>) -> Result<Session> {
        match &self.backend {
            Backend::Herdr => herdr::inspect(self.command()?, launch).await,
            Backend::Tmux(adapter) => adapter.inspect(self.command()?, session_name(launch)).await,
            Backend::Rex { socket } => {
                rex::inspect(
                    self.executable_path()?,
                    socket.as_deref(),
                    &session_name(launch),
                    known,
                )
                .await
            }
        }
    }

    pub fn attach(&self, reference: &str) -> Option<Vec<String>> {
        let fallback = match self.backend {
            Backend::Herdr => herdr::CORE_EXECUTABLE,
            _ => self.id,
        };
        let program = self
            .executable
            .as_ref()
            .map_or_else(|| fallback.into(), |path| path.display().to_string());
        match &self.backend {
            Backend::Herdr => Some(herdr::attach(program, reference)),
            Backend::Tmux(adapter) => Some(adapter.attach(program, reference)),
            Backend::Rex { .. } => None,
        }
    }

    pub fn native_session(&self, reference: &str, launch: Id) -> Option<Value> {
        match &self.backend {
            Backend::Rex { socket } => {
                rex::native_session(reference, &session_name(launch), socket.as_deref())
            }
            _ => None,
        }
    }

    async fn control(&self, reference: &str, action: TerminalAction) -> Result<Vec<u8>> {
        let mut command = self.command()?;
        match self.backend {
            Backend::Herdr => herdr::prepare_action(&mut command, reference, action),
            Backend::Tmux(_) => tmux::prepare_action(&mut command, reference, action),
            Backend::Rex { .. } => rex::prepare_action(&mut command, reference, action)?,
        }
        execute(self.id, &mut command).await
    }

    pub async fn stop(&self, reference: &str) -> Result<()> {
        self.control(reference, TerminalAction::Stop).await?;
        Ok(())
    }

    pub async fn interrupt(&self, reference: &str) -> Result<()> {
        self.control(reference, TerminalAction::Interrupt).await?;
        Ok(())
    }

    pub async fn output(&self, reference: &str, lines: u32) -> Result<String> {
        let bytes = self
            .control(reference, TerminalAction::Capture(lines))
            .await?;
        Ok(last_lines(&String::from_utf8_lossy(&bytes), lines))
    }
}

/// Terminal captures can be padded to the pane height, so trailing blank lines are dropped
/// before selecting the most recent lines.
fn last_lines(text: &str, lines: u32) -> String {
    let selected: Vec<_> = text.trim_end().lines().rev().take(lines as usize).collect();
    selected.into_iter().rev().collect::<Vec<_>>().join("\n")
}

async fn execute(id: &str, command: &mut Command) -> Result<Vec<u8>> {
    checked(id, run(command, Duration::from_secs(12), None).await?)
}

fn session_name(launch: Id) -> String {
    format!(
        "y-{}",
        launch
            .simple()
            .to_string()
            .chars()
            .take(30)
            .collect::<String>()
    )
}

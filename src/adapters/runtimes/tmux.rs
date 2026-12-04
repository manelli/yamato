use std::{
    io::ErrorKind,
    os::unix::net::UnixStream,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Result, bail};
use tokio::process::Command;

use crate::adapters::{installed, run};

use super::{Session, TerminalAction, execute};

pub(super) const ID: &str = "tmux";
pub(super) const CLIENT_CONTEXT: &str = "TMUX";

pub(super) struct Tmux {
    socket: PathBuf,
    config: PathBuf,
}

impl Tmux {
    pub(super) fn new(state: &Path) -> Self {
        Self {
            socket: state.join("t.sock"),
            config: state.join("tmux.conf"),
        }
    }

    pub(super) fn command(&self, path: &Path) -> Command {
        let mut command = Command::new(path);
        command
            .arg("-S")
            .arg(&self.socket)
            .arg("-f")
            .arg(&self.config);
        command
    }

    pub(super) fn prepare_launch(
        &self,
        command: &mut Command,
        name: &str,
        cwd: &Path,
    ) -> Result<()> {
        if !self.config.exists() {
            std::fs::write(&self.config, "set -g remain-on-exit on\n")?;
        }
        command
            .args(["new-session", "-d", "-s", name, "-c"])
            .arg(cwd);
        Ok(())
    }

    /// yamato owns this socket, so an absent or refused server means no session on it can be live.
    fn server_running(&self) -> bool {
        !matches!(
            UnixStream::connect(&self.socket),
            Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::ConnectionRefused)
        )
    }

    pub(super) async fn inspect(
        &self,
        mut command: Command,
        session_name: String,
    ) -> Result<Session> {
        if !self.server_running() {
            return Ok(Session::Gone);
        }
        // tmux 3.4 replaces tabs in format output.
        command.args([
            "list-panes",
            "-a",
            "-F",
            "#{session_name}|#{window_index}|#{pane_index}|#{pane_dead}|#{pane_dead_status}",
        ]);
        let bytes = execute(ID, &mut command).await?;
        for line in std::str::from_utf8(&bytes)?.lines() {
            let fields: Vec<_> = line.split('|').collect();
            if let [session, "0", "0", dead, code] = fields.as_slice()
                && *session == session_name
            {
                return match *dead {
                    "0" => Ok(Session::Live {
                        reference: session_name,
                    }),
                    "1" => Ok(Session::Exited {
                        reference: session_name,
                        exit_code: code.parse().ok(),
                    }),
                    _ => bail!("invalid tmux pane state"),
                };
            }
        }
        Ok(Session::Missing)
    }

    pub(super) fn attach(&self, program: String, reference: &str) -> Vec<String> {
        vec![
            program,
            "-S".into(),
            self.socket.display().to_string(),
            "attach-session".into(),
            "-t".into(),
            format!("={reference}"),
        ]
    }
}

pub(super) fn discover() -> Option<PathBuf> {
    installed(ID)
}

pub(super) async fn version(path: &Path) -> Option<String> {
    let result = run(Command::new(path).arg("-V"), Duration::from_secs(3), None)
        .await
        .ok()?;
    result
        .status
        .success()
        .then(|| String::from_utf8_lossy(&result.stdout).trim().to_owned())
}

pub(super) fn clear_terminal_context(command: &mut Command) {
    command.env_remove(CLIENT_CONTEXT).env_remove("TMUX_PANE");
}

pub(super) fn prepare_action(command: &mut Command, reference: &str, action: TerminalAction) {
    match action {
        TerminalAction::Stop => command.args(["kill-session", "-t", &format!("={reference}")]),
        TerminalAction::Interrupt => {
            command.args(["send-keys", "-t", &format!("={reference}:0.0"), "C-c"])
        }
        TerminalAction::Capture(lines) => command.args([
            "capture-pane",
            "-p",
            "-t",
            &format!("={reference}:0.0"),
            "-S",
            &format!("-{lines}"),
        ]),
    };
}

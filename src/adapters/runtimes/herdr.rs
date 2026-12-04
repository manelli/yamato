use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use serde::Deserialize;
use tokio::process::Command;

use crate::{adapters::installed, domain::Id};

use super::{Session, TerminalAction, execute};

pub(super) const ID: &str = "herdr";
pub(super) const CORE_EXECUTABLE: &str = "herdr-core";
pub(super) const LEGACY_ID: &str = "herdr-core";

#[derive(Deserialize)]
struct Inventory {
    terminals: Vec<Terminal>,
}

#[derive(Deserialize)]
struct Terminal {
    address: String,
    state: String,
    exit_code: Option<i32>,
}

pub(super) fn discover() -> Option<PathBuf> {
    installed("hc").or_else(|| installed(CORE_EXECUTABLE))
}

pub(super) fn clear_terminal_context(command: &mut Command) {
    command.env_remove("HC_TERMINAL_ID");
}

pub(super) fn prepare_launch(
    command: &mut Command,
    name: &str,
    id: Id,
    cwd: &Path,
    parent: Option<&str>,
) {
    command
        .args([
            "run",
            "--json",
            "--bg",
            "--no-notify",
            "--name",
            name,
            "--cwd",
        ])
        .arg(cwd)
        .arg("--label")
        .arg(label(id));
    if let Some(parent) = parent {
        command.args(["--parent", parent, "--outlive-parent"]);
    } else {
        command.arg("--no-parent");
    }
}

pub(super) fn receipt(bytes: &[u8]) -> Result<String> {
    let terminal: Terminal =
        serde_json::from_slice(bytes).context("invalid Herdr launch receipt")?;
    ensure!(
        local_address(&terminal.address),
        "invalid local Herdr terminal address"
    );
    Ok(terminal.address)
}

pub(super) async fn inspect(mut command: Command, launch: Id) -> Result<Session> {
    command
        .args(["ls", "--json", "--all", "--label"])
        .arg(label(launch));
    let bytes = execute(ID, &mut command).await?;
    let list: Inventory = serde_json::from_slice(&bytes).context("invalid Herdr terminal list")?;
    let mut matches = list
        .terminals
        .into_iter()
        .filter(|terminal| local_address(&terminal.address));
    let Some(terminal) = matches.next() else {
        return Ok(Session::Missing);
    };
    ensure!(
        matches.next().is_none(),
        "multiple Herdr terminals share this launch label"
    );
    let reference = terminal.address;
    match terminal.state.as_str() {
        "live" => Ok(Session::Live { reference }),
        "finished" => Ok(Session::Exited {
            reference,
            exit_code: terminal.exit_code,
        }),
        other => bail!("Herdr terminal state is {other}"),
    }
}

pub(super) fn attach(program: String, reference: &str) -> Vec<String> {
    vec![program, "attach".into(), reference.into()]
}

pub(super) fn prepare_action(command: &mut Command, reference: &str, action: TerminalAction) {
    match action {
        TerminalAction::Stop => command.args(["kill", "--json", reference]),
        TerminalAction::Interrupt => command.args(["interrupt", "--json", reference]),
        TerminalAction::Capture(lines) => {
            command.args(["read", "--lines", &lines.to_string(), reference])
        }
    };
}

fn label(launch: Id) -> String {
    format!("yamato_launch={launch}")
}

fn local_address(address: &str) -> bool {
    address
        .strip_prefix('t')
        .is_some_and(|id| !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_alphanumeric()))
}

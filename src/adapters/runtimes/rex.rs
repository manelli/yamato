use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use tokio::process::Command;
use uuid::Uuid;

use crate::adapters::installed;

use super::{Session, TerminalAction, execute};

pub(super) const ID: &str = "rex";

pub(super) fn discover() -> Option<PathBuf> {
    installed(ID).or_else(bundled_executable)
}

/// The macOS app bundles the command-line client.
#[cfg(target_os = "macos")]
fn bundled_executable() -> Option<PathBuf> {
    crate::adapters::executable(Path::new(
        "/Applications/Rex.app/Contents/Helpers/Rex Server.rex/Contents/MacOS/rex",
    ))
}

#[cfg(not(target_os = "macos"))]
fn bundled_executable() -> Option<PathBuf> {
    None
}

pub(super) fn command(path: &Path, socket: Option<&Path>) -> Command {
    let mut command = Command::new(path);
    command.arg("--autostart=false");
    if let Some(socket) = socket {
        command.arg("-S").arg(socket);
    }
    command
        .env_remove("REX_SESSION")
        .env_remove("REX_BLOCK")
        .env_remove("REX_WINDOW");
    command
}

pub(super) async fn version(path: &Path) -> Option<String> {
    let value: Value = query(Command::new(path).args(["version", "--json"]))
        .await
        .ok()?;
    value["rex_version"].as_str().map(str::to_owned)
}

pub(super) fn prepare_launch(command: &mut Command, name: &str, cwd: &Path) {
    command
        .args([
            "new",
            name,
            "--json",
            "--keep-open",
            "--shell=none",
            "--cwd",
        ])
        .arg(cwd);
}

pub(super) fn prepare_action(
    command: &mut Command,
    reference: &str,
    action: TerminalAction,
) -> Result<()> {
    let (session, block) = target(reference)?;
    match action {
        TerminalAction::Stop => command.args(["block", "close", "-s", session, block]),
        TerminalAction::Interrupt => {
            command.args(["send-key", "-s", session, "-b", block, "ctrl+c"])
        }
        TerminalAction::Capture(_) => {
            command.args(["capture", "-s", session, "-b", block, "--trim"])
        }
    };
    Ok(())
}

#[derive(Deserialize)]
struct Launch {
    session_id: String,
    initial_windows: Vec<Window>,
}

#[derive(Deserialize)]
struct Window {
    block_ids: Vec<String>,
}

#[derive(Deserialize)]
struct Inventory {
    sessions: Vec<TerminalSession>,
}

#[derive(Deserialize)]
struct TerminalSession {
    label: String,
    session_id: String,
}

#[derive(Deserialize)]
struct Blocks {
    blocks: Vec<Block>,
}

#[derive(Deserialize)]
struct Block {
    block_id: String,
    creator_name: String,
}

#[derive(Deserialize)]
struct Process {
    child: Option<Value>,
    last_exit: Option<Exit>,
}

#[derive(Deserialize)]
struct Exit {
    exit_code: i32,
}

pub(super) fn receipt(bytes: &[u8]) -> Result<String> {
    let launch: Launch = serde_json::from_slice(bytes).context("invalid Rex launch receipt")?;
    let block = launch
        .initial_windows
        .first()
        .and_then(|window| window.block_ids.first())
        .context("Rex launch returned no terminal block")?;
    let reference = format!("{}/{block}", launch.session_id);
    target(&reference)?;
    Ok(reference)
}

pub(super) async fn inspect(
    path: &Path,
    socket: Option<&Path>,
    label: &str,
    known: Option<&str>,
) -> Result<Session> {
    let inventory: Inventory =
        query(command(path, socket).args(["ls", "--json", "--short=false"])).await?;
    let mut matches = inventory
        .sessions
        .into_iter()
        .filter(|session| session.label == label);
    let Some(session) = matches.next() else {
        return Ok(Session::Missing);
    };
    ensure!(
        matches.next().is_none(),
        "multiple Rex sessions share this launch name"
    );
    let session = &session.session_id;
    ensure!(valid_id(session, "session:"), "invalid Rex session ID");
    let block = match known {
        Some(reference) => {
            let (prior_session, block) = target(reference)?;
            ensure!(
                prior_session == session,
                "Rex launch name now refers to a different session"
            );
            block.to_owned()
        }
        None => {
            let blocks: Blocks =
                query(command(path, socket).args(["block", "ls", "-s", session, "--json"])).await?;
            let [block] = blocks.blocks.as_slice() else {
                bail!("Rex launch has no unique block");
            };
            ensure!(
                block.creator_name == "com.superlogical.terminal",
                "Rex launch block is not a terminal"
            );
            block.block_id.clone()
        }
    };
    ensure!(valid_id(&block, "block:"), "invalid Rex block ID");
    let process: Process = query(
        command(path, socket).args(["block", "call", "-s", session, "-b", &block, "process"]),
    )
    .await?;
    let reference = format!("{session}/{block}");
    if let Some(exit) = process.last_exit {
        return Ok(Session::Exited {
            reference,
            exit_code: (exit.exit_code >= 0).then_some(exit.exit_code),
        });
    }
    if process.child.is_some() {
        return Ok(Session::Live { reference });
    }
    bail!("Rex terminal has no observable child or exit status")
}

fn target(reference: &str) -> Result<(&str, &str)> {
    let (session, block) = reference
        .split_once('/')
        .context("invalid Rex runtime reference")?;
    ensure!(
        valid_id(session, "session:") && valid_id(block, "block:"),
        "invalid Rex runtime reference"
    );
    Ok((session, block))
}

fn valid_id(value: &str, prefix: &str) -> bool {
    value
        .strip_prefix(prefix)
        .is_some_and(|value| Uuid::parse_str(value).is_ok())
}

async fn query<T: DeserializeOwned>(command: &mut Command) -> Result<T> {
    let bytes = execute(ID, command).await?;
    serde_json::from_slice(&bytes).context("invalid Rex API response")
}

pub(super) fn native_session(reference: &str, label: &str, socket: Option<&Path>) -> Option<Value> {
    target(reference).ok().map(|(session, block)| {
        json!({
            "session_id":session,"block_id":block,"label":label,"socket":socket,"client":"Rex",
        })
    })
}

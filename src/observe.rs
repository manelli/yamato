use std::{path::Path, time::Duration};

use anyhow::{Context, Result, ensure};
use serde_json::Value;
use tokio::process::Command;

use crate::{
    adapters::{checked, executable, run},
    domain::{Check, CheckCommand, CheckFormat},
};

pub const DEFAULT_INTERVAL: u64 = 120;
pub const DEFAULT_TIMEOUT: u64 = 30;
const MAX_OUTPUT: usize = 64 * 1024;

pub fn resolve(mut command: CheckCommand, default_cwd: &Path) -> Result<CheckCommand> {
    let cwd = command.cwd.as_deref().unwrap_or(default_cwd);
    ensure!(
        cwd.is_absolute() && cwd.is_dir(),
        "check working directory must be an existing absolute path"
    );
    ensure!(
        !command.program.as_os_str().is_empty(),
        "check program is required"
    );
    ensure!(
        command.args.len() <= 128,
        "check supports up to 128 arguments"
    );
    ensure!(
        command.args.iter().map(String::len).sum::<usize>() <= 32_768,
        "check arguments exceed 32 KiB"
    );
    ensure!(
        command.args.iter().all(|arg| !arg.contains('\0')),
        "check argument contains a NUL character"
    );
    let path = if command.program.is_relative() && command.program.components().count() > 1 {
        cwd.join(&command.program)
    } else {
        command.program
    };
    command.program = executable(&path).with_context(|| {
        format!(
            "check program {} is unavailable or not executable",
            path.display()
        )
    })?;
    command.cwd = Some(cwd.to_owned());
    Ok(command)
}

pub async fn sample(check: &Check) -> Result<Value> {
    let spec = &check.command;
    let cwd = spec
        .cwd
        .as_ref()
        .context("check has no recorded working directory")?;
    let mut command = Command::new(&spec.program);
    command.current_dir(cwd).args(&spec.args);
    let output = run(
        &mut command,
        Duration::from_secs(check.timeout_seconds),
        None,
    )
    .await?;
    // A failed check reports the first line of its stderr as a diagnostic.
    let stdout = checked("check process", output)?;
    ensure!(
        stdout.len() <= MAX_OUTPUT,
        "check output exceeds {MAX_OUTPUT} bytes"
    );
    match spec.format {
        CheckFormat::Json => serde_json::from_slice(&stdout).map_err(|error| {
            anyhow::anyhow!(
                "check did not return a JSON value at line {}, column {}",
                error.line(),
                error.column()
            )
        }),
        CheckFormat::Text => {
            let stdout = std::str::from_utf8(&stdout).context("check output is not valid UTF-8")?;
            Ok(Value::String(stdout.trim_end_matches(['\r', '\n']).into()))
        }
    }
}

#[cfg(test)]
mod tests;

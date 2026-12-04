pub mod providers;
pub mod runtimes;

use std::{
    env,
    ffi::OsStr,
    fs,
    io::ErrorKind,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Output, Stdio},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use rustix::process::{Pid, Signal, kill_process_group};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    process::Command,
    time::timeout,
};

#[cfg(test)]
mod tests;

pub fn executable(path: &Path) -> Option<PathBuf> {
    let usable = |path: &Path| {
        fs::metadata(path)
            .is_ok_and(|metadata| metadata.is_file() && metadata.permissions().mode() & 0o111 != 0)
    };
    if path.components().count() > 1 || path.is_absolute() {
        return usable(path).then(|| absolute(path)).flatten();
    }
    env::split_paths(&env::var_os("PATH")?)
        .map(|dir| dir.join(path))
        .find(|candidate| usable(candidate))
        .and_then(|path| absolute(&path))
}

pub fn installed(name: &str) -> Option<PathBuf> {
    executable(Path::new(name)).or_else(|| {
        let local = PathBuf::from(env::var_os("HOME")?)
            .join(".local/bin")
            .join(name);
        executable(&local)
    })
}

fn absolute(path: &Path) -> Option<PathBuf> {
    // Preserve the executable's basename and symlink spelling for multicall programs.
    std::path::absolute(path).ok()
}

/// Runs a short-lived subprocess in its own process group. A timeout kills the whole group so
/// helpers started by the program cannot outlive the call.
pub async fn run(
    command: &mut Command,
    within: Duration,
    input: Option<Vec<u8>>,
) -> Result<Output> {
    let program = PathBuf::from(command.as_std().get_program());
    command
        .kill_on_drop(true)
        .process_group(0)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.stdin(if input.is_some() {
        Stdio::piped()
    } else {
        Stdio::null()
    });
    let mut child = command
        .spawn()
        .with_context(|| format!("starting {}", program.display()))?;
    let group = child.id().and_then(|id| Pid::from_raw(id.try_into().ok()?));
    let input_pipe = child.stdin.take();
    let stdout = child.stdout.take().context("missing stdout pipe")?;
    let stderr = child.stderr.take().context("missing stderr pipe")?;
    let collect = async {
        let send = async {
            if let (Some(data), Some(mut pipe)) = (input, input_pipe)
                && let Err(error) = pipe.write_all(&data).await
            {
                // A program may exit without reading all of its input.
                ensure!(error.kind() == ErrorKind::BrokenPipe, error);
            }
            Ok(())
        };
        let (status, stdout, stderr, ()) = tokio::try_join!(
            async { Ok(child.wait().await?) },
            bounded(stdout),
            bounded(stderr),
            send,
        )?;
        Ok(Output {
            status,
            stdout,
            stderr,
        })
    };
    let Ok(output) = timeout(within, collect).await else {
        // The group may already be gone; the direct child is also killed on drop.
        let _ = group.map(|group| kill_process_group(group, Signal::KILL));
        bail!(
            "{} timed out after {}s",
            program.display(),
            within.as_secs_f32()
        );
    };
    output
}

async fn bounded(reader: impl AsyncRead + Unpin) -> Result<Vec<u8>> {
    const MAX_OUTPUT: usize = 4 * 1024 * 1024;
    let mut bytes = Vec::new();
    reader
        .take(MAX_OUTPUT as u64 + 1)
        .read_to_end(&mut bytes)
        .await?;
    ensure!(bytes.len() <= MAX_OUTPUT, "adapter output exceeded 4 MiB");
    Ok(bytes)
}

pub fn checked(program: &str, output: Output) -> Result<Vec<u8>> {
    if !output.status.success() {
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        let line = diagnostic
            .lines()
            .find(|line| !line.trim().is_empty())
            .unwrap_or("");
        bail!(
            "{program} returned {}: {}",
            output.status,
            line.chars()
                .filter(|c| !c.is_control())
                .take(400)
                .collect::<String>()
        );
    }
    Ok(output.stdout)
}

pub async fn version(program: &OsStr) -> Option<String> {
    let mut command = Command::new(program);
    let result = run(command.arg("--version"), Duration::from_secs(3), None).await;
    // A program that cannot start and one that fails both have no version.
    let output = result.ok().filter(|output| output.status.success())?;
    let text = String::from_utf8_lossy(&output.stdout);
    let first = text.lines().next().unwrap_or("");
    Some(first.chars().take(180).collect())
}

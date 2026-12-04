use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    os::unix::fs::{DirBuilderExt, FileTypeExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    signal::unix::{SignalKind, signal},
    task::JoinSet,
    time::timeout,
};

use crate::{
    config::Config,
    core::{Core, MAX_INBOX_WAITERS},
    domain::{Id, Role},
    store::Store,
    tools::{self, Spawn},
};

const MAX_REQUEST: usize = 1024 * 1024;
const MAX_RESPONSE: usize = 16 * 1024 * 1024;
/// Inbox reads may wait for messages, so the limit leaves room for other calls beyond the
/// waiters.
const MAX_CLIENTS: usize = MAX_INBOX_WAITERS + 128;
/// How long shutdown waits for in-flight requests before cancelling them.
const DRAIN: Duration = Duration::from_secs(15);

#[derive(Deserialize, Serialize)]
#[serde(tag = "method", rename_all = "snake_case")]
pub enum Request {
    Ping,
    Tool {
        agent: Option<Id>,
        name: String,
        arguments: Value,
    },
    StartSupervisor {
        args: Spawn,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum Reply {
    Ok { result: Value },
    Error { message: String },
}

struct BoundSocket {
    _lock: File,
    path: PathBuf,
}

impl Drop for BoundSocket {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_file(&self.path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(%error, "could not remove daemon socket");
        }
    }
}

pub async fn daemon(state: PathBuf, config: Config, binary: PathBuf) -> Result<()> {
    DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&state)
        .with_context(|| format!("creating {}", state.display()))?;
    let metadata = fs::symlink_metadata(&state)?;
    ensure!(
        metadata.is_dir() && metadata.permissions().mode() & 0o077 == 0,
        "state directory {} must be a private directory (chmod 700)",
        state.display()
    );
    let state = fs::canonicalize(state)?;
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .mode(0o600)
        .open(state.join("daemon.lock"))?;
    lock.try_lock()
        .context("could not acquire the state directory lock; another daemon may be running")?;
    let path = socket_path(&state);
    // The lock proves no other daemon serves this directory, so a leftover socket is stale.
    match fs::symlink_metadata(&path) {
        Ok(meta) => {
            ensure!(
                meta.file_type().is_socket(),
                "refusing to replace non-socket {}",
                path.display()
            );
            fs::remove_file(&path)?;
        }
        Err(error) => ensure!(error.kind() == std::io::ErrorKind::NotFound, error),
    }
    let listener = UnixListener::bind(&path)
        .with_context(|| format!("binding local socket {}", path.display()))?;
    let _bound = BoundSocket {
        _lock: lock,
        path: path.clone(),
    };
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    let store = Store::open(&state.join("state.db"))?;
    let core = Arc::new(Core::new(config, store, state, binary));
    core.recover_workspaces()?;
    let mut background = JoinSet::new();
    let service = Arc::clone(&core);
    background.spawn(async move { service.reconcile_loop().await });
    let service = Arc::clone(&core);
    background.spawn(async move { service.observation_loop().await });

    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut clients = JoinSet::new();
    tracing::info!(socket = %path.display(), "yamato daemon ready");
    loop {
        tokio::select! {
            _ = terminate.recv() => break,
            _ = interrupt.recv() => break,
            result = background.join_next() => bail!("background service stopped unexpectedly: {result:?}"),
            result = clients.join_next(), if !clients.is_empty() => {
                if let Some(Err(error)) = result { tracing::warn!(%error, "local client handler panicked"); }
            }
            accepted = listener.accept(), if clients.len() < MAX_CLIENTS => {
                let (stream, _) = accepted.context("accepting local connection")?;
                let service = Arc::clone(&core);
                clients.spawn(async move {
                    if let Err(error) = serve(&service, stream).await {
                        tracing::debug!(%error, "local client ended");
                    }
                });
            }
        }
    }
    drop(listener);
    background.shutdown().await;
    let drained = timeout(DRAIN, async {
        while clients.join_next().await.is_some() {}
    })
    .await;
    tracing::debug!(drained = drained.is_ok(), "local requests finished");
    clients.shutdown().await;
    tracing::info!("yamato daemon stopped");
    Ok(())
}

async fn serve(core: &Core, stream: UnixStream) -> Result<()> {
    let mut stream = BufReader::new(stream);
    let Some(bytes) =
        timeout(Duration::from_secs(5), read_line(&mut stream, MAX_REQUEST)).await??
    else {
        return Ok(());
    };
    let result = match serde_json::from_slice(&bytes) {
        Ok(Request::Ping) => {
            Ok(json!({"ready":true,"protocol":1,"version":env!("CARGO_PKG_VERSION")}))
        }
        Ok(Request::StartSupervisor { args }) => core.spawn(None, Role::Supervisor, args).await,
        Ok(Request::Tool {
            agent,
            name,
            arguments,
        }) => match core.validate_actor(agent) {
            Ok(()) => tools::call(core, agent, &name, arguments).await,
            Err(error) => Err(error),
        },
        Err(error) => Err(error.into()),
    };
    let reply = match result {
        Ok(result) => Reply::Ok { result },
        Err(error) => Reply::Error {
            message: format!("{error:#}"),
        },
    };
    timeout(
        Duration::from_secs(5),
        write_line(stream.get_mut(), &reply, MAX_RESPONSE),
    )
    .await??;
    Ok(())
}

pub async fn request(state: &Path, request: &Request) -> Result<Value> {
    let path = socket_path(state);
    let stream = timeout(Duration::from_secs(5), UnixStream::connect(&path))
        .await?
        .with_context(|| {
            format!(
                "cannot reach daemon at {} (start yamato daemon with the same --state-dir)",
                path.display()
            )
        })?;
    let mut stream = BufReader::new(stream);
    timeout(
        Duration::from_secs(5),
        write_line(stream.get_mut(), request, MAX_REQUEST),
    )
    .await??;
    let bytes = timeout(
        Duration::from_secs(3_660),
        read_line(&mut stream, MAX_RESPONSE),
    )
    .await??
    .context("daemon closed connection before replying; operation outcome may be uncertain")?;
    match serde_json::from_slice(&bytes)? {
        Reply::Ok { result } => Ok(result),
        Reply::Error { message } => bail!("{message}"),
    }
}

pub fn socket_path(state: &Path) -> PathBuf {
    state.join("api.sock")
}

pub async fn read_line(
    reader: &mut (impl AsyncBufRead + Unpin),
    limit: usize,
) -> Result<Option<Vec<u8>>> {
    let mut line = Vec::new();
    let count = reader
        .take(limit as u64 + 1)
        .read_until(b'\n', &mut line)
        .await?;
    if count == 0 {
        return Ok(None);
    }
    ensure!(count <= limit, "protocol frame exceeds {limit} bytes");
    ensure!(
        line.last() == Some(&b'\n'),
        "protocol frame is missing its newline"
    );
    line.pop();
    Ok(Some(line))
}

pub async fn write_line(
    writer: &mut (impl AsyncWrite + Unpin),
    item: &impl Serialize,
    limit: usize,
) -> Result<()> {
    let mut bytes = serde_json::to_vec(item)?;
    ensure!(
        bytes.len() < limit,
        "protocol response or request exceeds {limit} bytes"
    );
    bytes.push(b'\n');
    writer.write_all(&bytes).await?;
    writer.flush().await?;
    Ok(())
}

pub async fn read_arguments() -> Result<Value> {
    let mut stdin = tokio::io::stdin().take(MAX_REQUEST as u64 + 1);
    let mut bytes = Vec::new();
    stdin.read_to_end(&mut bytes).await?;
    ensure!(
        bytes.len() <= MAX_REQUEST,
        "JSON arguments exceed {MAX_REQUEST} bytes"
    );
    Ok(serde_json::from_slice(&bytes)?)
}

#[cfg(test)]
mod tests;

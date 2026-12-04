use anyhow::{Context, Result};
use serde_json::{Value, json};

use super::*;
use crate::{domain::Id, testing::Harness};

async fn line(bytes: &[u8], limit: usize) -> Result<Option<Vec<u8>>> {
    read_line(&mut BufReader::new(bytes), limit).await
}

fn error<T: std::fmt::Debug>(result: Result<T>) -> String {
    match result {
        Ok(value) => panic!("expected an error, got {value:?}"),
        Err(error) => format!("{error:#}"),
    }
}

/// Serves each connection on the harness socket with the daemon's request handler.
fn listen(harness: &Harness) -> Result<UnixListener> {
    Ok(UnixListener::bind(socket_path(&harness.state))?)
}

async fn answer(harness: &Harness, listener: &UnixListener, request: &Request) -> Result<Value> {
    let accepted = async {
        let (stream, _) = listener.accept().await?;
        serve(&harness.core, stream).await
    };
    let (served, result) = tokio::join!(accepted, super::request(&harness.state, request));
    served?;
    result
}

#[tokio::test]
async fn frames_are_newline_terminated_and_bounded() -> Result<()> {
    assert_eq!(line(b"", 8).await?, None);
    assert_eq!(line(b"ping\nnext", 8).await?, Some(b"ping".to_vec()));
    assert_eq!(
        error(line(b"ping", 8).await),
        "protocol frame is missing its newline"
    );
    assert_eq!(
        error(line(b"123456789\n", 8).await),
        "protocol frame exceeds 8 bytes"
    );
    let mut written = Vec::new();
    write_line(&mut written, &json!("ok"), 8).await?;
    assert_eq!(written, b"\"ok\"\n");
    assert_eq!(
        error(write_line(&mut written, &json!("too long"), 8).await),
        "protocol response or request exceeds 8 bytes"
    );
    Ok(())
}

#[tokio::test]
async fn requests_reach_the_core_and_errors_come_back_as_messages() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let listener = listen(&harness)?;
    let ping = answer(&harness, &listener, &Request::Ping).await?;
    assert_eq!(ping["ready"], true);
    let tool = |agent, name: &str| Request::Tool {
        agent,
        name: name.into(),
        arguments: json!({}),
    };
    assert_eq!(
        answer(&harness, &listener, &tool(None, "list_workflows")).await?,
        json!({})
    );
    let ghost = Id::new_v4();
    assert_eq!(
        error(answer(&harness, &listener, &tool(Some(ghost), "list_workflows")).await),
        format!("agent {ghost} does not exist")
    );
    let supervisor = Request::StartSupervisor {
        args: Spawn {
            cwd: Some(harness.state.clone()),
            ..Spawn::default()
        },
    };
    let started = answer(&harness, &listener, &supervisor).await?;
    assert_eq!(started["role"], "supervisor");
    assert_eq!(
        answer(&harness, &listener, &tool(None, "list_agents")).await?[0]["id"],
        started["id"]
    );
    Ok(())
}

#[tokio::test]
async fn malformed_and_abandoned_connections_are_handled() -> Result<()> {
    let harness = Harness::new("herdr")?;
    let (client, server) = UnixStream::pair()?;
    let mut client = BufReader::new(client);
    let serving = serve(&harness.core, server);
    let exchange = async {
        client
            .get_mut()
            .write_all(b"{\"method\":\"nope\"}\n")
            .await?;
        read_line(&mut client, MAX_RESPONSE).await
    };
    let (served, reply) = tokio::join!(serving, exchange);
    served?;
    let reply: Value = serde_json::from_slice(&reply?.context("a reply")?)?;
    assert_eq!(reply["status"], "error");
    assert!(
        reply["message"]
            .as_str()
            .context("message")?
            .starts_with("unknown variant `nope`")
    );

    // A client that disconnects without a request ends the connection quietly.
    let (client, server) = UnixStream::pair()?;
    drop(client);
    serve(&harness.core, server).await?;
    Ok(())
}

#[tokio::test]
async fn requests_report_unreachable_and_silent_daemons() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let state = directory.path();
    let unreachable = error(request(state, &Request::Ping).await);
    assert!(unreachable.starts_with(&format!(
        "cannot reach daemon at {} (start yamato daemon with the same --state-dir)",
        socket_path(state).display()
    )));
    let listener = UnixListener::bind(socket_path(state))?;
    let silent = async {
        let (stream, _) = listener.accept().await?;
        let mut stream = BufReader::new(stream);
        read_line(&mut stream, MAX_REQUEST).await?;
        anyhow::Ok(())
    };
    let (served, result) = tokio::join!(silent, request(state, &Request::Ping));
    served?;
    assert_eq!(
        error(result),
        "daemon closed connection before replying; operation outcome may be uncertain"
    );
    Ok(())
}

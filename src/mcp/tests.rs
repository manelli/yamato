use anyhow::{Context, Result};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::UnixListener,
};

use super::*;

/// Runs one bridge session over the given input and returns the responses in order.
async fn session(state: &Path, input: &[u8], capacity: usize) -> Result<Vec<Value>> {
    let mut output = Vec::new();
    let input = BufReader::with_capacity(capacity, input);
    serve_on(state, Id::new_v4(), input, &mut output).await?;
    output
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| Ok(serde_json::from_slice(line)?))
        .collect()
}

fn lines(messages: &[Value]) -> Vec<u8> {
    messages
        .iter()
        .flat_map(|message| format!("{message}\n").into_bytes())
        .collect()
}

fn request(id: Value, method: &str, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
}

#[tokio::test]
async fn requests_follow_the_initialization_lifecycle() -> Result<()> {
    let state = tempfile::tempdir()?;
    let mut input = lines(&[
        request(json!(1), "tools/list", json!({})),
        request(json!("p"), "ping", json!({})),
        request(json!(2), "initialize", json!({})),
        request(
            json!(3),
            "initialize",
            json!({"protocolVersion": "1999-01-01"}),
        ),
        request(
            json!(4),
            "initialize",
            json!({"protocolVersion": "2025-03-26"}),
        ),
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        request(json!(5), "tools/list", json!({})),
        request(json!(6), "tools/call", json!({})),
        request(
            json!(7),
            "tools/call",
            json!({"name": "get_agent", "arguments": []}),
        ),
        request(json!(8), "tools/call", json!({"name": "list_projects"})),
        request(json!(9), "resources/list", json!({})),
        request(json!({"nested": 1}), "ping", json!({})),
        json!({"jsonrpc": "1.0", "id": 10, "method": "ping"}),
        json!({"jsonrpc": "1.0", "method": "ping"}),
        json!([1, 2]),
    ]);
    input.extend_from_slice(b"not json\n");
    // The final message has no newline.
    input.extend_from_slice(request(json!(11), "ping", json!({})).to_string().as_bytes());
    let responses = session(state.path(), &input, 8 * 1024).await?;
    let code = |index: usize| responses[index]["error"]["code"].clone();
    assert_eq!(code(0), -32002);
    assert_eq!(responses[1]["result"], json!({}));
    assert_eq!(code(2), -32602);
    assert_eq!(responses[3]["result"]["protocolVersion"], LATEST);
    assert_eq!(responses[3]["result"]["serverInfo"]["name"], "yamato");
    assert_eq!(code(4), -32601, "initialization happens once");
    assert_eq!(
        responses[5]["result"]["tools"].as_array().map(Vec::len),
        Some(tools::definitions().len())
    );
    assert_eq!(responses[6]["error"]["message"], "tool name is required");
    assert_eq!(
        responses[7]["error"]["message"],
        "tool arguments must be an object"
    );
    assert_eq!(responses[8]["result"]["isError"], true);
    assert!(
        responses[8]["result"]["content"][0]["text"]
            .as_str()
            .context("error text")?
            .starts_with("cannot reach daemon")
    );
    assert_eq!(code(9), -32601);
    assert_eq!(responses[10]["id"], Value::Null);
    assert_eq!(responses[10]["error"]["message"], "invalid request ID");
    assert_eq!(responses[11]["id"], 10);
    assert_eq!(responses[11]["error"]["message"], "invalid request");
    assert_eq!(responses[12]["error"]["message"], "invalid request");
    assert_eq!(code(13), -32700);
    assert_eq!(responses[14]["id"], 11);
    assert_eq!(responses.len(), 15, "malformed notifications get no reply");
    Ok(())
}

#[tokio::test]
async fn oversized_messages_are_rejected_without_ending_the_session() -> Result<()> {
    let state = tempfile::tempdir()?;
    let mut input = vec![b' '; 2 * MAX_MESSAGE];
    input.push(b'\n');
    input.extend(lines(&[request(json!(1), "ping", json!({}))]));
    // A small buffer makes the bridge discard the oversized message in several reads.
    let responses = session(state.path(), &input, 4096).await?;
    assert_eq!(responses[0]["error"]["message"], "message exceeds 1 MiB");
    assert_eq!(responses[1]["id"], 1);

    let unterminated = vec![b' '; MAX_MESSAGE + 10];
    let responses = session(state.path(), &unterminated, 4096).await?;
    assert_eq!(responses.len(), 1);
    assert_eq!(responses[0]["error"]["code"], -32600);
    assert!(session(state.path(), b"", 4096).await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn tool_calls_are_forwarded_to_the_daemon_as_the_agent() -> Result<()> {
    let state = tempfile::tempdir()?;
    let listener = UnixListener::bind(transport::socket_path(state.path()))?;
    let daemon = tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        stream.read_line(&mut line).await?;
        let reply =
            json!({"status": "ok", "result": {"received": serde_json::from_str::<Value>(&line)?}});
        stream
            .get_mut()
            .write_all(format!("{reply}\n").as_bytes())
            .await?;
        anyhow::Ok(())
    });
    let input = lines(&[
        request(json!(1), "initialize", json!({"protocolVersion": LATEST})),
        request(
            json!(2),
            "tools/call",
            json!({"name": "get_messages", "arguments": {"wait_seconds": 1}}),
        ),
    ]);
    let responses = session(state.path(), &input, 8 * 1024).await?;
    daemon.await??;
    let result = &responses[1]["result"];
    assert_eq!(
        result["structuredContent"]["result"]["received"]["name"],
        "get_messages"
    );
    assert!(result["structuredContent"]["result"]["received"]["agent"].is_string());
    assert!(
        result["content"][0]["text"]
            .as_str()
            .context("text content")?
            .contains("get_messages")
    );
    Ok(())
}

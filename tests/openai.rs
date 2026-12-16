//! `OpenAiEmbedder` against a local HTTP server.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use ragpipe::chunk::Chars;
use ragpipe::embed::embed_with;
use ragpipe::embed::openai::{self, ApiError, OpenAiEmbedder, reqwest};
use ragpipe::error::Error;
use ragpipe::prelude::*;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

struct Received {
    /// Request line and headers, in lower case.
    head: String,
    body: Value,
}

/// Status, extra headers and body.
type Reply = (u16, &'static str, String);

/// Serves one request per connection. `reply` gets the request number and body.
async fn serve(
    reply: impl Fn(usize, &Value) -> Reply + Send + 'static,
) -> (String, Arc<Mutex<Vec<Received>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/v1", listener.local_addr().unwrap());
    let received = Arc::new(Mutex::new(Vec::new()));
    let log = received.clone();
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(socket);
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") {
                if socket.read_line(&mut head).await.unwrap() == 0 {
                    break;
                }
            }
            let head = head.to_lowercase();
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .map_or(0, |n| n.parse().unwrap());
            let mut body = vec![0; length];
            socket.read_exact(&mut body).await.unwrap();
            let body: Value = serde_json::from_slice(&body).unwrap();

            let number = log.lock().unwrap().len();
            let (status, headers, text) = reply(number, &body);
            log.lock().unwrap().push(Received { head, body });
            let response = format!(
                "HTTP/1.1 {status} X\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{text}",
                text.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    });
    (url, received)
}

/// One vector per input, `[length of the text]`, in reverse order.
fn embeddings(body: &Value) -> Reply {
    let texts = body["input"].as_array().unwrap().iter().enumerate();
    let mut data: Vec<_> = texts
        .map(|(i, text)| json!({"object": "embedding", "index": i, "embedding": [text.as_str().unwrap().len()]}))
        .collect();
    data.reverse();
    (200, "", json!({"object": "list", "data": data}).to_string())
}

fn texts(texts: &[&str]) -> Vec<String> {
    texts.iter().map(|text| text.to_string()).collect()
}

async fn error_for(status: u16, headers: &'static str, body: &'static str) -> Error {
    let (url, _) = serve(move |_, _| (status, headers, body.into())).await;
    let embedder = OpenAiEmbedder::new("m").base_url(url);
    embedder.embed(&texts(&["a"])).await.unwrap_err()
}

#[tokio::test]
async fn sends_the_documented_request_and_restores_order() {
    let (url, received) = serve(|_, body| embeddings(body)).await;
    let embedder = OpenAiEmbedder::new("text-embedding-3-small")
        .base_url(format!("{url}/"))
        .api_key("secret")
        .dimensions(256);
    let vectors = embedder.embed(&texts(&["a", "bb", "ccc"])).await.unwrap();
    assert_eq!(vectors, [[1.0], [2.0], [3.0]]);
    assert!(embedder.embed(&[]).await.unwrap().is_empty());

    let received = received.lock().unwrap();
    assert_eq!(received.len(), 1, "no request for an empty batch");
    let head = &received[0].head;
    assert!(head.starts_with("post /v1/embeddings "), "{head}");
    assert!(head.contains("authorization: bearer secret\r\n"), "{head}");
    let expected = json!({
        "model": "text-embedding-3-small",
        "input": ["a", "bb", "ccc"],
        "encoding_format": "float",
        "dimensions": 256,
    });
    assert_eq!(received[0].body, expected);
}

#[tokio::test]
async fn prefixes_and_optional_fields() {
    let (url, received) = serve(|_, body| embeddings(body)).await;
    let embedder = OpenAiEmbedder::new("nomic")
        .base_url(url)
        .document_prefix("doc: ")
        .query_prefix("query: ");
    embedder.embed(&texts(&["a"])).await.unwrap();
    assert_eq!(embedder.embed_query("b").await.unwrap(), [8.0]);

    let received = received.lock().unwrap();
    assert_eq!(received[0].body["input"], json!(["doc: a"]));
    assert_eq!(received[1].body["input"], json!(["query: b"]));
    assert!(received[0].body.get("dimensions").is_none());
    assert!(!received[0].head.contains("authorization"));
}

#[tokio::test]
async fn classifies_http_errors() {
    let body = r#"{"error": {"message": "Rate limit reached", "code": "rate_limit_exceeded"}}"#;
    let error = error_for(429, "retry-after: 2\r\n", body).await;
    let api = error.downcast_ref::<ApiError>().unwrap();
    assert_eq!((api.status, &*api.message), (429, "Rate limit reached"));
    assert!(openai::is_transient(&error));
    assert_eq!(openai::retry_after(&error), Some(Duration::from_secs(2)));

    let error = error_for(429, "retry-after-ms: 150\r\nretry-after: 1\r\n", body).await;
    let delay = openai::retry_after(&error);
    assert_eq!(delay, Some(Duration::from_millis(150)));

    // Nonsense and unsupported values are ignored.
    for header in [
        "retry-after: -1\r\n",
        "retry-after: soon\r\n",
        "retry-after: nan\r\n",
    ] {
        assert_eq!(
            openai::retry_after(&error_for(503, header, body).await),
            None
        );
    }

    let quota =
        r#"{"error": {"message": "You exceeded your quota", "code": "insufficient_quota"}}"#;
    assert!(!openai::is_transient(&error_for(429, "", quota).await));
    assert!(!openai::is_transient(&error_for(401, "", "{}").await));

    // Other servers: a plain string, or not JSON at all.
    let error = error_for(404, "", r#"{"error": "model not found"}"#).await;
    assert!(
        error.to_string().contains("404: model not found"),
        "{error}"
    );
    let error = error_for(502, "", "<html>Bad gateway</html>").await;
    assert!(error.to_string().contains("Bad gateway"), "{error}");
    assert!(openai::is_transient(&error));
}

#[tokio::test]
async fn never_returns_misplaced_vectors() {
    for body in [
        r#"{"data": []}"#,
        r#"{"data": [{"index": 1, "embedding": [1]}]}"#,
        r#"{"data": [{"index": 0, "embedding": [1]}, {"index": 0, "embedding": [2]}]}"#,
        "not json",
    ] {
        let error = error_for(200, "", body).await;
        assert!(!openai::is_transient(&error), "{error}");
    }
}

#[tokio::test]
async fn connection_failures_are_transient() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());

    // Connects through the backlog, but nobody answers.
    let client = reqwest::Client::builder().timeout(Duration::from_millis(100));
    let silent = OpenAiEmbedder::new("m")
        .base_url(&url)
        .client(client.build().unwrap());
    let error = silent.embed_query("a").await.unwrap_err();
    assert!(openai::is_transient(&error), "{error}");

    drop(listener);
    let refused = OpenAiEmbedder::new("m").base_url(&url);
    let error = refused.embed_query("a").await.unwrap_err();
    assert!(openai::is_transient(&error), "{error}");

    let invalid = OpenAiEmbedder::new("m").base_url("not a url");
    let error = invalid.embed_query("a").await.unwrap_err();
    assert!(!openai::is_transient(&error), "{error}");
}

#[tokio::test]
async fn pipeline_retries_and_pairs_chunks_with_their_vectors() {
    let overloaded = (503, "retry-after-ms: 1\r\n", String::new());
    let (url, received) = serve(move |number, body| match number {
        0 => overloaded.clone(),
        _ => embeddings(body),
    })
    .await;
    let retry = RetryPolicy::new(3)
        .retry_if(openai::is_transient)
        .retry_after(openai::retry_after);
    let pipeline = TextChunker::new(Chars, 10)
        .pipe(Batcher::new(4))
        .pipe(embed_with(OpenAiEmbedder::new("m").base_url(url)).with_retry(retry))
        .flatten();
    let (tx, mut rx, _cancel, handle) = Runtime::new().spawn(pipeline);
    let text = "a bb ccc dddd eeeee ffffff ggggggg hhhhhhhh";
    tx.send(Document::new("doc", text)).await.unwrap();
    drop(tx);

    let mut seen = 0usize;
    while let Some(EmbeddedChunk { chunk, embedding }) = rx.recv().await {
        assert_eq!(embedding, [chunk.embedding_text().len() as f32]);
        seen += 1;
    }
    handle.await.unwrap().unwrap();
    assert!(seen > 4, "{seen}");
    assert_eq!(received.lock().unwrap().len(), 1 + seen.div_ceil(4));
}

#[test]
fn model_tells_apart_settings_that_change_stored_vectors() {
    let plain = || OpenAiEmbedder::new("m");
    assert_eq!(plain().model(), "m");
    assert_eq!(plain().query_prefix("q: ").api_key("secret").model(), "m");
    let full = plain().dimensions(512).document_prefix("d: ").model();
    assert_eq!(full, "m dimensions=512 prefix=\"d: \"");
}

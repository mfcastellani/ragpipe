//! OpenAI embeddings, and any server with a compatible `/embeddings` endpoint:
//! Ollama, llama.cpp, vLLM, LM Studio, Text Embeddings Inference and others.
//!
//! ```no_run
//! use ragpipe::embed::Embedder;
//! use ragpipe::embed::openai::OpenAiEmbedder;
//!
//! # async fn example() -> ragpipe::error::Result<()> {
//! let key = std::env::var("OPENAI_API_KEY").expect("OPENAI_API_KEY is not set");
//! let openai = OpenAiEmbedder::new("text-embedding-3-small").api_key(key);
//!
//! let ollama = OpenAiEmbedder::new("nomic-embed-text")
//!     .base_url("http://localhost:11434/v1")
//!     .document_prefix("search_document: ")
//!     .query_prefix("search_query: ");
//!
//! let vector = openai.embed_query("how do I reset my password?").await?;
//! # Ok(())
//! # }
//! ```

use std::time::Duration;

use async_trait::async_trait;
use reqwest::StatusCode;
use reqwest::header::HeaderMap;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::embed::{Embedder, check_count};
use crate::error::{Error, Result};

/// The HTTP client, for [`OpenAiEmbedder::client`].
pub use reqwest;

/// Calls an OpenAI-compatible embeddings API. Clones share connections.
///
/// Each [`embed`](Embedder::embed) is one request, so its limits apply to the
/// batch. OpenAI takes up to 2,048 texts and 300,000 tokens per request, and
/// 8,192 tokens per text.
#[derive(Clone)]
pub struct OpenAiEmbedder {
    client: reqwest::Client,
    base_url: String,
    api_key: Option<String>,
    model: String,
    dimensions: Option<u32>,
    document_prefix: String,
    query_prefix: String,
}

impl OpenAiEmbedder {
    /// Use `model` on OpenAI's API. Requests time out after 60 seconds.
    ///
    /// # Panics
    ///
    /// If the TLS backend cannot be initialized, as `reqwest::Client::new`.
    pub fn new(model: impl Into<String>) -> Self {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .build()
            .expect("TLS backend initializes");
        Self {
            client,
            base_url: "https://api.openai.com/v1".into(),
            api_key: None,
            model: model.into(),
            dimensions: None,
            document_prefix: String::new(),
            query_prefix: String::new(),
        }
    }

    /// Sent as a bearer token. Local servers usually need none.
    pub fn api_key(mut self, key: impl Into<String>) -> Self {
        self.api_key = Some(key.into());
        self
    }

    /// Use another server. `/embeddings` is appended, so the URL usually ends
    /// in `/v1`.
    pub fn base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = url.into();
        self
    }

    /// Ask for shorter vectors, if the model supports it. The
    /// `text-embedding-3` models do.
    pub fn dimensions(mut self, dimensions: u32) -> Self {
        self.dimensions = Some(dimensions);
        self
    }

    /// Put `prefix` before every text to store.
    ///
    /// Some open models are trained with prefixes and retrieve worse without
    /// them: see the model's documentation. Chunk sizes do not include it.
    pub fn document_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.document_prefix = prefix.into();
        self
    }

    /// Put `prefix` before every query.
    pub fn query_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.query_prefix = prefix.into();
        self
    }

    /// Use your own HTTP client, for proxies, headers or other timeouts.
    ///
    /// Set a timeout on it: by default `reqwest` waits forever.
    pub fn client(mut self, client: reqwest::Client) -> Self {
        self.client = client;
        self
    }

    async fn request(&self, prefix: &str, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        if texts.is_empty() {
            return Ok(Vec::new()); // the API rejects it
        }
        let prefixed: Vec<String>;
        let input = if prefix.is_empty() {
            texts
        } else {
            prefixed = texts.iter().map(|text| format!("{prefix}{text}")).collect();
            &prefixed
        };
        let url = format!("{}/embeddings", self.base_url.trim_end_matches('/'));
        let mut request = self.client.post(url).json(&Request {
            model: &self.model,
            input,
            encoding_format: "float",
            dimensions: self.dimensions,
        });
        if let Some(key) = &self.api_key {
            request = request.bearer_auth(key);
        }

        let response = request.send().await.map_err(Error::external)?;
        let status = response.status();
        let retry_after = retry_after_header(response.headers());
        let body = response.bytes().await.map_err(Error::external)?;
        if !status.is_success() {
            return Err(Error::external(ApiError::new(status, retry_after, &body)));
        }

        let response: Response = serde_json::from_slice(&body).map_err(|e| {
            let body = excerpt(&body);
            Error::Message(format!("unexpected embeddings response: {e}: {body}"))
        })?;
        check_count(texts.len(), response.data.len())?;
        let mut data = response.data;
        data.sort_by_key(|item| item.index);
        if data.iter().enumerate().any(|(i, item)| item.index != i) {
            return Err(Error::Message(
                "embeddings response has repeated or missing indexes".into(),
            ));
        }
        Ok(data.into_iter().map(|item| item.embedding).collect())
    }
}

#[async_trait]
impl Embedder for OpenAiEmbedder {
    /// The model name, plus the dimensions and the document prefix if set.
    fn model(&self) -> String {
        let mut model = self.model.clone();
        if let Some(dimensions) = self.dimensions {
            model += &format!(" dimensions={dimensions}");
        }
        if !self.document_prefix.is_empty() {
            model += &format!(" prefix={:?}", self.document_prefix);
        }
        model
    }

    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        self.request(&self.document_prefix, texts).await
    }

    async fn embed_query(&self, text: &str) -> Result<Vec<f32>> {
        let mut vectors = self.request(&self.query_prefix, &[text.to_owned()]).await?;
        Ok(vectors.remove(0)) // `request` checked the count
    }
}

#[derive(Serialize)]
struct Request<'a> {
    model: &'a str,
    input: &'a [String],
    encoding_format: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    dimensions: Option<u32>,
}

#[derive(Deserialize)]
struct Response {
    data: Vec<Item>,
}

#[derive(Deserialize)]
struct Item {
    index: usize,
    embedding: Vec<f32>,
}

/// The server answered with an error status.
///
/// Get it with [`Error::downcast_ref`]. Connection errors and timeouts are
/// `reqwest::Error` instead.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
#[error("embeddings API returned {status}: {message}")]
#[non_exhaustive]
pub struct ApiError {
    /// HTTP status.
    pub status: u16,
    /// The server's explanation, or the start of the response.
    pub message: String,
    /// OpenAI's error code, such as `insufficient_quota`.
    pub code: Option<String>,
    /// How long the server asked to wait.
    pub retry_after: Option<Duration>,
}

impl ApiError {
    fn new(status: StatusCode, retry_after: Option<Duration>, body: &[u8]) -> Self {
        let json: Value = serde_json::from_slice(body).unwrap_or_default();
        let error = &json["error"];
        let message = error["message"].as_str().or(error.as_str());
        Self {
            status: status.as_u16(),
            message: message.map_or_else(|| excerpt(body), str::to_owned),
            code: error["code"].as_str().map(str::to_owned),
            retry_after,
        }
    }
}

/// Enough of a body to recognize it, such as a proxy's error page.
fn excerpt(body: &[u8]) -> String {
    let text = String::from_utf8_lossy(body);
    text.chars().take(300).collect()
}

fn retry_after_header(headers: &HeaderMap) -> Option<Duration> {
    let number = |name| headers.get(name)?.to_str().ok()?.trim().parse::<f64>().ok();
    let seconds = match number("retry-after-ms") {
        Some(ms) => ms / 1_000.0,
        None => number("retry-after")?, // the date format is not supported
    };
    Duration::try_from_secs_f64(seconds).ok()
}

/// Whether trying again may help: rate limits, server errors, timeouts and
/// connection failures. An exhausted OpenAI quota is not transient.
///
/// ```
/// use ragpipe::embed::openai;
/// use ragpipe::pipeline::retry::RetryPolicy;
///
/// let retry = RetryPolicy::new(5)
///     .retry_if(openai::is_transient)
///     .retry_after(openai::retry_after);
/// ```
pub fn is_transient(error: &Error) -> bool {
    if let Some(error) = error.downcast_ref::<ApiError>() {
        return match error.status {
            429 => error.code.as_deref() != Some("insufficient_quota"),
            status => status == 408 || status >= 500,
        };
    }
    error
        .downcast_ref::<reqwest::Error>()
        .is_some_and(|e| !e.is_builder() && !e.is_redirect())
}

/// The delay the server asked for. For
/// [`RetryPolicy::retry_after`](crate::pipeline::retry::RetryPolicy::retry_after).
pub fn retry_after(error: &Error) -> Option<Duration> {
    error.downcast_ref::<ApiError>()?.retry_after
}

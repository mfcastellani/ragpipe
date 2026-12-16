//! Turning text into vectors: the [`Embedder`] trait and its implementations.
//!
//! | Embedder | Feature |
//! |---|---|
//! | `openai::OpenAiEmbedder` | `openai` |
//!
//! Implement [`Embedder`] to use any other model. [`embed_with`] turns an
//! embedder into a pipeline stage.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;

use crate::document::{Chunk, EmbeddedChunk};
use crate::error::{Error, Result};
use crate::pipeline::adapters_try::{ByBatch, TryMapPipe};

#[cfg(feature = "openai")]
pub mod openai;

/// An embedding model.
#[async_trait]
pub trait Embedder: Send + Sync {
    /// Embed `texts` for storage: one vector for each, in the same order.
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>>;

    /// Identifies the model and every setting that changes the vectors of
    /// stored texts, such as the number of dimensions.
    ///
    /// [`Incremental`](crate::incremental::Incremental) stores it with each chunk,
    /// and embeds again those that have another one.
    fn model(&self) -> String;

    /// Embed a search query.
    ///
    /// Override it for models that treat queries and documents differently.
    async fn embed_query(&self, text: &str) -> Result<Vec<f32>> {
        let vectors = self.embed(&[text.to_owned()]).await?;
        check_count(1, vectors.len())?;
        Ok(vectors.into_iter().next().unwrap_or_default())
    }
}

#[async_trait]
impl<E: Embedder + ?Sized> Embedder for Arc<E> {
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>> {
        (**self).embed(texts).await
    }

    fn model(&self) -> String {
        (**self).model()
    }

    async fn embed_query(&self, text: &str) -> Result<Vec<f32>> {
        (**self).embed_query(text).await
    }
}

/// A vector on the wrong chunk would go unnoticed, so never guess.
pub(crate) fn check_count(texts: usize, vectors: usize) -> Result<()> {
    if texts == vectors {
        return Ok(());
    }
    Err(Error::Message(format!(
        "embedder returned {vectors} vectors for {texts} texts"
    )))
}

type EmbedFuture = Pin<Box<dyn Future<Output = Result<Vec<EmbeddedChunk>>> + Send>>;

/// A stage, named `"embed"`, that embeds batches of chunks.
///
/// Each batch becomes one call, with the [`Chunk::embedding_text`] of every
/// chunk. Like a `try_map_ref` stage, it takes retries, rate limits and
/// `Runtime::concurrency_stage("embed", n)`. Pass a clone or an `Arc` to keep
/// using the embedder for queries.
///
/// With dead letters, a chunk that the model rejects does not take its batch
/// along: see [`TryMapPipe::by_batch`].
///
/// ```
/// use std::time::Duration;
/// use ragpipe::chunk::Chars;
/// use ragpipe::embed::embed_with;
/// use ragpipe::prelude::*;
///
/// fn ingest(embedder: impl Embedder + 'static) {
///     let pipeline = TextChunker::new(Chars, 2_000)
///         .pipe(Batcher::new(64))
///         .pipe(
///             embed_with(embedder)
///                 .with_retry(RetryPolicy::new(5).retry_if(|_| true))
///                 .with_rate_limit(RateLimiter::new(500, Duration::from_secs(60))),
///         );
/// #   let _ = pipeline;
/// }
/// ```
pub fn embed_with<E: Embedder + 'static>(
    embedder: E,
) -> TryMapPipe<impl Fn(Arc<Vec<Chunk>>) -> EmbedFuture + Send + Sync + 'static, ByBatch> {
    let embedder = Arc::new(embedder);
    TryMapPipe::by_batch("embed", move |batch: Arc<Vec<Chunk>>| {
        let embedder = Arc::clone(&embedder);
        Box::pin(async move {
            let texts: Vec<_> = batch.iter().map(Chunk::embedding_text).collect();
            let vectors = embedder.embed(&texts).await?;
            check_count(texts.len(), vectors.len())?;
            let chunks = batch.iter().cloned().zip(vectors);
            Ok(chunks.map(|(c, vector)| c.with_embedding(vector)).collect())
        }) as EmbedFuture
    })
}

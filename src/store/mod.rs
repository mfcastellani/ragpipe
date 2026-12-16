//! Where embedded chunks go: the [`VectorStore`] trait and its implementations.
//!
//! | Store | Feature |
//! |---|---|
//! | `qdrant::QdrantStore` | `qdrant` |
//! | `pgvector::PgVectorStore` | `pgvector` |
//!
//! Implement [`VectorStore`] to use any other database. [`upsert_into`] turns a
//! store into the last stage of a pipeline.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;

use crate::document::{Chunk, ChunkId, EmbeddedChunk};
use crate::error::Result;
use crate::pipeline::adapters_try::{ByBatch, TryMapPipe};

pub mod debug;
#[cfg(feature = "pgvector")]
pub mod pgvector;
#[cfg(feature = "qdrant")]
pub mod qdrant;

/// A database of embedded chunks.
///
/// Only what every store can do is here. Filters, index settings and the like
/// differ too much between databases, and belong to each implementation.
#[async_trait]
pub trait VectorStore: Send + Sync {
    /// Store `chunks`, replacing those with the same [`Chunk::id`].
    ///
    /// When it returns, the chunks can be found. After an error some of them
    /// may have been stored; calling again with the same chunks is safe.
    async fn upsert(&self, chunks: &[EmbeddedChunk]) -> Result<()>;

    /// Delete every chunk of a document. Not an error if there are none.
    ///
    /// For a document that no longer exists. To replace one by a new version,
    /// see [`incremental`](crate::incremental).
    async fn delete_document(&self, document_id: &str) -> Result<()>;

    /// Every chunk of a document, in any order. Empty if there are none.
    async fn document_chunks(&self, document_id: &str) -> Result<Vec<Chunk>>;

    /// Replace all but the embedding of chunks that are already stored.
    ///
    /// Chunks that are not stored are ignored.
    async fn update(&self, chunks: &[Chunk]) -> Result<()>;

    /// Delete chunks by id. Not an error if some do not exist.
    async fn delete(&self, ids: &[ChunkId]) -> Result<()>;

    /// The `limit` chunks most similar to `embedding`, best first.
    ///
    /// `embedding` must come from the model that embedded the chunks.
    async fn search(&self, embedding: &[f32], limit: usize) -> Result<Vec<ScoredChunk>>;
}

/// A search result.
#[derive(Debug, Clone, PartialEq)]
pub struct ScoredChunk {
    /// The chunk found.
    pub chunk: Chunk,
    /// Similarity to the query. Its scale depends on the store and its distance
    /// function, so do not compare scores from different stores.
    pub score: f32,
}

#[async_trait]
impl<S: VectorStore + ?Sized> VectorStore for Arc<S> {
    async fn upsert(&self, chunks: &[EmbeddedChunk]) -> Result<()> {
        (**self).upsert(chunks).await
    }

    async fn delete_document(&self, document_id: &str) -> Result<()> {
        (**self).delete_document(document_id).await
    }

    async fn document_chunks(&self, document_id: &str) -> Result<Vec<Chunk>> {
        (**self).document_chunks(document_id).await
    }

    async fn update(&self, chunks: &[Chunk]) -> Result<()> {
        (**self).update(chunks).await
    }

    async fn delete(&self, ids: &[ChunkId]) -> Result<()> {
        (**self).delete(ids).await
    }

    async fn search(&self, embedding: &[f32], limit: usize) -> Result<Vec<ScoredChunk>> {
        (**self).search(embedding, limit).await
    }
}

type UpsertFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// A final stage, named `"store"`, that upserts batches of chunks into `store`.
///
/// Like a `try_map_ref` stage, it takes retries, rate limits and
/// `Runtime::concurrency_stage("store", n)`. Pass a clone or an `Arc` to keep
/// using the store elsewhere.
///
/// With dead letters, a chunk that the store rejects does not take its batch
/// along: see [`TryMapPipe::by_batch`].
///
/// ```
/// use ragpipe::pipeline::retry::RetryPolicy;
/// use ragpipe::store::{VectorStore, upsert_into};
///
/// fn sink(store: impl VectorStore + 'static) {
///     let stage = upsert_into(store).with_retry(RetryPolicy::new(5).retry_if(|_| true));
/// #   let _ = stage;
/// }
/// ```
pub fn upsert_into<S: VectorStore + 'static>(
    store: S,
) -> TryMapPipe<impl Fn(Arc<Vec<EmbeddedChunk>>) -> UpsertFuture + Send + Sync + 'static, ByBatch> {
    let store = Arc::new(store);
    TryMapPipe::by_batch("store", move |batch: Arc<Vec<EmbeddedChunk>>| {
        let store = Arc::clone(&store);
        Box::pin(async move { store.upsert(&batch).await }) as UpsertFuture
    })
}

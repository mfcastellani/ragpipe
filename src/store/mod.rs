//! Where embedded chunks go: the [`VectorStore`] trait and its implementations.
//!
//! | Store | Feature |
//! |---|---|
//! | `qdrant::QdrantStore` | `qdrant` |
//!
//! Implement [`VectorStore`] to use any other database. [`upsert_into`] turns a
//! store into the last stage of a pipeline.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;

use crate::document::{Chunk, EmbeddedChunk};
use crate::error::Result;
use crate::pipeline::adapters_try::{ByRef, TryMapPipe};

pub mod debug;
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
    /// Call it before ingesting a new version of a document. Otherwise chunks
    /// whose text changed remain next to the new ones.
    async fn delete_document(&self, document_id: &str) -> Result<()>;

    /// The `limit` chunks most similar to `embedding`, best first.
    ///
    /// `embedding` must come from the model that embedded the chunks.
    async fn search(&self, embedding: &[f32], limit: usize) -> Result<Vec<ScoredChunk>>;
}

/// A search result.
#[derive(Debug, Clone, PartialEq)]
pub struct ScoredChunk {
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

    async fn search(&self, embedding: &[f32], limit: usize) -> Result<Vec<ScoredChunk>> {
        (**self).search(embedding, limit).await
    }
}

type UpsertFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// A final stage, named `"store"`, that upserts batches of chunks into `store`.
///
/// It is a `try_map_ref` stage, so it takes retries, rate limits and
/// `Runtime::concurrency_stage("store", n)` like any other. Pass a clone or an
/// `Arc` to keep using the store elsewhere.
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
) -> TryMapPipe<impl Fn(Arc<Vec<EmbeddedChunk>>) -> UpsertFuture + Send + Sync + 'static, ByRef> {
    let store = Arc::new(store);
    TryMapPipe::by_ref("store", move |batch: Arc<Vec<EmbeddedChunk>>| {
        let store = Arc::clone(&store);
        Box::pin(async move { store.upsert(&batch).await }) as UpsertFuture
    })
}

//! Ingesting only what changed.
//!
//! [`Incremental`] compares each document with what the store already has. Only
//! chunks with new content go through the pipeline to be embedded, and the old
//! ones are deleted once the new ones are stored.
//!
//! ```
//! use ragpipe::chunk::Chars;
//! use ragpipe::embed::embed_with;
//! use ragpipe::incremental::Incremental;
//! use ragpipe::prelude::*;
//!
//! fn ingest(embedder: impl Embedder + 'static, store: impl VectorStore + 'static) {
//!     let incremental = Incremental::new(store, &embedder);
//!     let pipeline = incremental
//!         .changes(TextChunker::new(Chars, 2_000)) // Document -> Vec<Chunk>
//!         .flatten()
//!         .pipe(Batcher::new(64))
//!         .pipe(embed_with(embedder))
//!         .pipe(incremental.store());
//! #   let _ = pipeline;
//! }
//! ```
//!
//! The store itself is the record of what was done, so there are no checkpoint
//! files. If a run is interrupted, run it again: it continues with the chunks
//! that are missing.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

use crate::chunk::Chunker;
use crate::document::{Chunk, ChunkId, Document, EmbeddedChunk};
use crate::embed::Embedder;
use crate::error::Result;
use crate::pipeline::adapters_try::{ByBatch, ByRef, TryMapPipe};
use crate::store::VectorStore;

/// The metadata entry where [`Incremental`] stores [`Embedder::model`].
pub const MODEL_KEY: &str = "embedding_model";

type BoxFuture<T> = Pin<Box<dyn Future<Output = Result<T>> + Send>>;

/// The two ends of an incremental pipeline. See the [module](self).
///
/// What happens between them is up to you, as long as every chunk that leaves
/// [`changes`](Self::changes) reaches [`store`](Self::store). If one does not,
/// because it was filtered or failed, the old chunks of its document are kept
/// next to the new ones, and the next run tries again.
///
/// A chunk counts as unchanged if its text and headings are the same and the same
/// model embedded it. To know that, the chunk's metadata gets an entry named
/// [`MODEL_KEY`], which replaces any of yours with that name.
pub struct Incremental<S> {
    shared: Arc<Shared<S>>,
}

struct Shared<S> {
    store: S,
    model: String,
    /// Documents with chunks on their way to the store.
    documents: Mutex<HashMap<String, Arc<AsyncMutex<Progress>>>>,
    unchanged: AtomicU64,
    updated: AtomicU64,
    added: AtomicU64,
    deleted: AtomicU64,
}

/// What an [`Incremental`] did so far, in chunks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct IncrementalStats {
    /// Already stored, and left alone.
    pub unchanged: u64,
    /// Already stored, but with another position or metadata. These were
    /// rewritten without embedding them again.
    pub updated: u64,
    /// Sent to be embedded: new, or embedded by another model before.
    pub added: u64,
    /// Deleted because their document no longer has them.
    pub deleted: u64,
}

#[derive(Default)]
struct Progress {
    /// Chunks of the latest version. `None` until it was compared.
    wanted: Option<HashSet<ChunkId>>,
    stored: HashSet<ChunkId>,
    /// How many copies of each chunk are on their way. There can be more than
    /// one, or chunks that are no longer wanted, if a new version of the document
    /// came before the previous one was stored.
    in_flight: HashMap<ChunkId, usize>,
    /// Removed from the map: look it up again.
    finished: bool,
}

impl<S> Clone for Incremental<S> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<S: VectorStore + 'static> Incremental<S> {
    /// Ingest into `store` chunks embedded by `embedder`, which must be the one
    /// used in the pipeline. Only its [`model`](Embedder::model) is read.
    pub fn new(store: S, embedder: &(impl Embedder + ?Sized)) -> Self {
        Self {
            shared: Arc::new(Shared {
                store,
                model: embedder.model(),
                documents: Mutex::default(),
                unchanged: AtomicU64::new(0),
                updated: AtomicU64::new(0),
                added: AtomicU64::new(0),
                deleted: AtomicU64::new(0),
            }),
        }
    }

    /// A stage, named `"changes"`, that chunks documents and passes on only the
    /// chunks that are not stored yet.
    ///
    /// Its output is one `Vec` per document, empty if nothing has to be
    /// embedded. Follow it with `flatten`.
    ///
    /// Each document takes at least one request to the store, so consider
    /// `Runtime::concurrency_stage("changes", n)`. With several workers, do not
    /// send two versions of a document in the same run: they may be compared in
    /// any order.
    pub fn changes<C: Chunker + 'static>(
        &self,
        chunker: C,
    ) -> TryMapPipe<impl Fn(Arc<Document>) -> BoxFuture<Vec<Chunk>> + Send + Sync + 'static, ByRef>
    {
        let shared = Arc::clone(&self.shared);
        let chunker = Arc::new(chunker);
        TryMapPipe::by_ref("changes", move |document: Arc<Document>| {
            let shared = Arc::clone(&shared);
            let chunks = chunker.chunk(&document);
            Box::pin(async move { shared.compare(&document.id, chunks).await })
                as BoxFuture<Vec<Chunk>>
        })
    }

    /// The final stage, named `"store"`. It replaces
    /// [`upsert_into`](crate::store::upsert_into).
    ///
    /// When the last chunk of a document is stored, it deletes the chunks that
    /// the document no longer has. Until then searches may find both versions,
    /// but never neither.
    pub fn store(
        &self,
    ) -> TryMapPipe<
        impl Fn(Arc<Vec<EmbeddedChunk>>) -> BoxFuture<()> + Send + Sync + 'static,
        ByBatch,
    > {
        let shared = Arc::clone(&self.shared);
        TryMapPipe::by_batch("store", move |batch: Arc<Vec<EmbeddedChunk>>| {
            let shared = Arc::clone(&shared);
            Box::pin(async move { shared.commit(&batch).await }) as BoxFuture<()>
        })
    }

    /// The counts so far, also while the pipeline runs.
    pub fn stats(&self) -> IncrementalStats {
        let read = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        IncrementalStats {
            unchanged: read(&self.shared.unchanged),
            updated: read(&self.shared.updated),
            added: read(&self.shared.added),
            deleted: read(&self.shared.deleted),
        }
    }
}

impl<S: VectorStore> Shared<S> {
    /// Compare `chunks`, all those of a document, with the stored ones. Returns
    /// those to embed.
    async fn compare(&self, document_id: &str, chunks: Vec<Chunk>) -> Result<Vec<Chunk>> {
        // Held until the end, so that no chunk is deleted or recorded as stored
        // between reading the store and deciding.
        let mut progress = self.lock(document_id).await;

        let stored = self.store.document_chunks(document_id).await?;
        let mut stored: HashMap<_, _> = stored.into_iter().map(|c| (c.id, c)).collect();
        let mut stored_ids: HashSet<_> = stored.keys().copied().collect();
        let wanted: HashSet<_> = chunks.iter().map(|c| c.id).collect();
        let total = chunks.len();

        let mut added = Vec::new();
        let mut updated = Vec::new();
        for mut chunk in chunks {
            let model = self.model.as_str().into();
            chunk.metadata.insert(MODEL_KEY.to_owned(), model);
            match stored.remove(&chunk.id) {
                None => added.push(chunk),
                Some(old) if old.metadata.get(MODEL_KEY) != chunk.metadata.get(MODEL_KEY) => {
                    // Its vector is of no use: as if it were not stored.
                    stored_ids.remove(&chunk.id);
                    added.push(chunk);
                }
                Some(old) if old != chunk => updated.push(chunk),
                Some(_) => {}
            }
        }
        if !updated.is_empty() {
            self.store.update(&updated).await?;
        }

        progress.stored = stored_ids;
        progress.wanted = Some(wanted);
        self.delete_stale(&mut progress).await?;
        for chunk in &added {
            *progress.in_flight.entry(chunk.id).or_default() += 1;
        }
        self.forget_if_done(document_id, &mut progress);

        let count = |counter: &AtomicU64, n: usize| counter.fetch_add(n as u64, Ordering::Relaxed);
        count(&self.added, added.len());
        count(&self.updated, updated.len());
        count(&self.unchanged, total - added.len() - updated.len());
        Ok(added)
    }

    async fn commit(&self, batch: &[EmbeddedChunk]) -> Result<()> {
        self.store.upsert(batch).await?;

        let mut documents: HashMap<&str, Vec<ChunkId>> = HashMap::new();
        for EmbeddedChunk { chunk, .. } in batch {
            let ids = documents.entry(&chunk.document_id).or_default();
            ids.push(chunk.id);
        }
        let mut arrived = Vec::new();
        for (document_id, ids) in documents {
            let known = self.documents.lock().unwrap().get(document_id).cloned();
            // Chunks that did not come from `changes` are not known.
            let Some(progress) = known else { continue };
            let mut progress = progress.lock_owned().await;
            if progress.finished {
                continue;
            }
            progress.stored.extend(&ids);
            self.delete_stale(&mut progress).await?;
            drop(progress);
            arrived.push((document_id, ids));
        }

        // Nothing can fail from here on, so a retry never counts a chunk twice.
        for (document_id, ids) in arrived {
            let known = self.documents.lock().unwrap().get(document_id).cloned();
            let Some(progress) = known else { continue };
            let mut progress = progress.lock_owned().await;
            for id in ids {
                if let Some(copies) = progress.in_flight.get_mut(&id) {
                    *copies -= 1;
                    if *copies == 0 {
                        progress.in_flight.remove(&id);
                    }
                }
            }
            self.forget_if_done(document_id, &mut progress);
        }
        Ok(())
    }

    /// Once all the wanted chunks are stored, delete the others.
    async fn delete_stale(&self, progress: &mut Progress) -> Result<()> {
        let Some(wanted) = &progress.wanted else {
            return Ok(());
        };
        if !wanted.is_subset(&progress.stored) {
            return Ok(());
        }
        let stale: Vec<_> = progress.stored.difference(wanted).copied().collect();
        if !stale.is_empty() {
            self.store.delete(&stale).await?;
            progress.stored.retain(|id| wanted.contains(id));
            let stale = stale.len() as u64;
            self.deleted.fetch_add(stale, Ordering::Relaxed);
        }
        Ok(())
    }

    fn forget_if_done(&self, document_id: &str, progress: &mut Progress) {
        if progress.in_flight.is_empty() && !progress.finished {
            progress.finished = true;
            self.documents.lock().unwrap().remove(document_id);
        }
    }

    async fn lock(&self, document_id: &str) -> OwnedMutexGuard<Progress> {
        loop {
            let progress = {
                let mut documents = self.documents.lock().unwrap();
                Arc::clone(documents.entry(document_id.to_owned()).or_default())
            };
            let progress = progress.lock_owned().await;
            if !progress.finished {
                return progress;
            }
        }
    }
}

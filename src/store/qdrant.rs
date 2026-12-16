//! [Qdrant](https://qdrant.tech) vector store.
//!
//! ```no_run
//! use ragpipe::store::VectorStore;
//! use ragpipe::store::qdrant::QdrantStore;
//!
//! # async fn example(query: Vec<f32>) -> ragpipe::error::Result<()> {
//! // 6334 is Qdrant's gRPC port.
//! let store = QdrantStore::connect("http://localhost:6334", "docs")?;
//! store.ensure_collection(1536).await?; // dimensions of your embeddings
//!
//! for hit in store.search(&query, 5).await? {
//!     println!("{:.3} {}", hit.score, hit.chunk.text);
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Each chunk is a point whose id is the chunk id and whose payload has the
//! other fields of [`Chunk`]. Document metadata is under `metadata`, so filter
//! on keys such as `metadata.lang`.

use std::collections::HashMap;
use std::time::Duration;

use async_trait::async_trait;
use qdrant_client::qdrant::point_id::PointIdOptions;
use qdrant_client::qdrant::points_selector::PointsSelectorOneOf;
use qdrant_client::qdrant::points_update_operation::{Operation, OverwritePayload};
use qdrant_client::qdrant::vectors_config::Config;
use qdrant_client::qdrant::{
    self, Condition, CreateCollectionBuilder, CreateFieldIndexCollectionBuilder,
    DeletePointsBuilder, Distance, FieldType, Filter, PointId, PointStruct, PointsIdsList,
    PointsUpdateOperation, QueryPointsBuilder, ScoredPoint, ScrollPoints, ScrollPointsBuilder,
    UpdateBatchPointsBuilder, UpsertPointsBuilder, VectorParamsBuilder,
};
use qdrant_client::{Payload, Qdrant, QdrantError};
use serde_json::{Map, Value};

use crate::document::{Chunk, ChunkId, EmbeddedChunk};
use crate::error::{Error, Result};
use crate::store::{ScoredChunk, VectorStore};

/// The official client, for filters and everything else the store leaves out.
pub use qdrant_client;

/// Stores chunks in one Qdrant collection. Clones share the connection.
#[derive(Clone)]
pub struct QdrantStore {
    client: Qdrant,
    collection: String,
}

impl QdrantStore {
    /// Use `collection` on the server at `url`, which must be its gRPC port.
    ///
    /// Connects on the first request. For an API key, a timeout or other
    /// options, build the client yourself and use [`QdrantStore::new`].
    pub fn connect(url: &str, collection: impl Into<String>) -> Result<Self> {
        let client = Qdrant::from_url(url)
            // The check blocks the thread and prints to stdout.
            .skip_compatibility_check()
            .build()
            .map_err(Error::external)?;
        Ok(Self::new(client, collection))
    }

    /// Use `collection` through an existing client.
    ///
    /// ```no_run
    /// use ragpipe::store::qdrant::QdrantStore;
    /// use ragpipe::store::qdrant::qdrant_client::{Qdrant, QdrantError};
    ///
    /// # fn example() -> Result<(), QdrantError> {
    /// let client = Qdrant::from_url("https://example.cloud.qdrant.io:6334")
    ///     .api_key(std::env::var("QDRANT_API_KEY"))
    ///     .build()?;
    /// let store = QdrantStore::new(client, "docs");
    /// # Ok(())
    /// # }
    /// ```
    pub fn new(client: Qdrant, collection: impl Into<String>) -> Self {
        Self {
            client,
            collection: collection.into(),
        }
    }

    /// The official client, for everything the store leaves out.
    pub fn client(&self) -> &Qdrant {
        &self.client
    }

    /// The collection name.
    pub fn collection(&self) -> &str {
        &self.collection
    }

    /// Create the collection if it does not exist, for embeddings with
    /// `dimensions` components compared by cosine similarity.
    ///
    /// Fails if it exists with another number of dimensions, which usually
    /// means it was filled by another embedding model.
    ///
    /// Also indexes `document_id`, which [`VectorStore::delete_document`] needs
    /// to be fast. For other settings (distance, quantization, ...) create the
    /// collection through [`client`](Self::client) before calling this. The
    /// store uses the collection's default, unnamed vector.
    pub async fn ensure_collection(&self, dimensions: u64) -> Result<()> {
        if !self.exists().await? {
            let request = CreateCollectionBuilder::new(&self.collection)
                .vectors_config(VectorParamsBuilder::new(dimensions, Distance::Cosine));
            if let Err(error) = self.client.create_collection(request).await {
                // Another process may have created it in the meantime.
                if !self.exists().await? {
                    return Err(Error::external(error));
                }
            }
        }

        let found = self.dimensions().await?;
        if found != Some(dimensions) {
            let found = match found {
                Some(found) => format!("has {found} dimensions"),
                None => "has no default vector".to_owned(),
            };
            return Err(Error::Message(format!(
                "Qdrant collection {:?} {found}, expected {dimensions} dimensions",
                self.collection
            )));
        }

        // Does nothing if the index exists.
        let index = CreateFieldIndexCollectionBuilder::new(
            &self.collection,
            "document_id",
            FieldType::Keyword,
        );
        self.client
            .create_field_index(index.wait(true))
            .await
            .map_err(Error::external)?;
        Ok(())
    }

    /// Like [`VectorStore::search`], among the points that match `filter`.
    ///
    /// ```no_run
    /// use ragpipe::store::qdrant::QdrantStore;
    /// use ragpipe::store::qdrant::qdrant_client::qdrant::{Condition, Filter};
    ///
    /// # async fn example(store: QdrantStore, query: Vec<f32>) -> ragpipe::error::Result<()> {
    /// let filter = Filter::must([Condition::matches("metadata.lang", "pt".to_string())]);
    /// let hits = store.search_filtered(&query, 5, filter).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// On large collections, create a payload index for the fields you filter on.
    pub async fn search_filtered(
        &self,
        embedding: &[f32],
        limit: usize,
        filter: Filter,
    ) -> Result<Vec<ScoredChunk>> {
        if limit == 0 {
            return Ok(Vec::new()); // Qdrant rejects it
        }
        let request = QueryPointsBuilder::new(&self.collection)
            .query(embedding.to_vec())
            .limit(limit as u64)
            .filter(filter)
            .with_payload(true);
        let response = self.client.query(request).await.map_err(Error::external)?;
        response.result.into_iter().map(scored_chunk).collect()
    }

    async fn exists(&self) -> Result<bool> {
        self.client
            .collection_exists(&self.collection)
            .await
            .map_err(Error::external)
    }

    /// Size of the default vector, if the collection has one.
    async fn dimensions(&self) -> Result<Option<u64>> {
        let info = self
            .client
            .collection_info(&self.collection)
            .await
            .map_err(Error::external)?;
        let config = info
            .result
            .and_then(|info| info.config?.params?.vectors_config?.config);
        Ok(match config {
            Some(Config::Params(params)) => Some(params.size),
            _ => None,
        })
    }
}

#[async_trait]
impl VectorStore for QdrantStore {
    async fn upsert(&self, chunks: &[EmbeddedChunk]) -> Result<()> {
        if chunks.is_empty() {
            return Ok(()); // Qdrant rejects it
        }
        let points = chunks.iter().map(point).collect::<Result<Vec<_>>>()?;
        self.client
            .upsert_points(UpsertPointsBuilder::new(&self.collection, points).wait(true))
            .await
            .map_err(Error::external)?;
        Ok(())
    }

    async fn delete_document(&self, document_id: &str) -> Result<()> {
        let of_document = Condition::matches("document_id", document_id.to_owned());
        let request = DeletePointsBuilder::new(&self.collection)
            .points(Filter::must([of_document]))
            .wait(true);
        self.client
            .delete_points(request)
            .await
            .map_err(Error::external)?;
        Ok(())
    }

    async fn document_chunks(&self, document_id: &str) -> Result<Vec<Chunk>> {
        let of_document = Condition::matches("document_id", document_id.to_owned());
        let request = ScrollPointsBuilder::new(&self.collection)
            .filter(Filter::must([of_document]))
            .limit(500)
            .with_payload(true);
        let mut chunks = Vec::new();
        let mut offset = None;
        loop {
            let mut page: ScrollPoints = request.clone().build();
            page.offset = offset;
            let page = self.client.scroll(page).await.map_err(Error::external)?;
            for point in page.result {
                chunks.push(chunk(point.id, point.payload)?);
            }
            offset = page.next_page_offset;
            if offset.is_none() {
                return Ok(chunks);
            }
        }
    }

    async fn update(&self, chunks: &[Chunk]) -> Result<()> {
        // One operation per chunk, so keep requests to a reasonable size.
        for chunks in chunks.chunks(500) {
            let overwrite = |chunk: &Chunk| {
                Ok(PointsUpdateOperation {
                    operation: Some(Operation::OverwritePayload(OverwritePayload {
                        // By filter, because a missing id would be an error.
                        points_selector: Some(
                            PointsSelectorOneOf::Filter(Filter::must([Condition::has_id([chunk
                                .id
                                .to_string()])]))
                            .into(),
                        ),
                        payload: payload(chunk)?.into(),
                        ..Default::default()
                    })),
                })
            };
            let operations = chunks.iter().map(overwrite).collect::<Result<Vec<_>>>()?;
            let request = UpdateBatchPointsBuilder::new(&self.collection, operations).wait(true);
            self.client
                .update_points_batch(request)
                .await
                .map_err(Error::external)?;
        }
        Ok(())
    }

    async fn delete(&self, ids: &[ChunkId]) -> Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let request = DeletePointsBuilder::new(&self.collection)
            .points(point_ids(ids))
            .wait(true);
        self.client
            .delete_points(request)
            .await
            .map_err(Error::external)?;
        Ok(())
    }

    async fn search(&self, embedding: &[f32], limit: usize) -> Result<Vec<ScoredChunk>> {
        self.search_filtered(embedding, limit, Filter::default())
            .await
    }
}

fn point_ids(ids: &[ChunkId]) -> PointsIdsList {
    PointsIdsList {
        ids: ids.iter().map(|id| id.to_string().into()).collect(),
    }
}

fn point(item: &EmbeddedChunk) -> Result<PointStruct> {
    Ok(PointStruct::new(
        item.chunk.id.to_string(),
        item.embedding.clone(),
        payload(&item.chunk)?,
    ))
}

fn payload(chunk: &Chunk) -> Result<Payload> {
    let mut payload = match serde_json::to_value(chunk).map_err(Error::external)? {
        Value::Object(payload) => payload,
        _ => unreachable!("a struct serializes to an object"),
    };
    payload.remove("id"); // it is the point id
    Ok(Payload::from(payload))
}

/// The inverse of `point`, without the vector.
fn chunk(id: Option<PointId>, payload: HashMap<String, qdrant::Value>) -> Result<Chunk> {
    let id = match id.and_then(|id| id.point_id_options) {
        Some(PointIdOptions::Uuid(id)) => id,
        Some(PointIdOptions::Num(id)) => id.to_string(),
        None => String::new(),
    };
    let mut fields = Map::from(Payload::from(payload));
    fields.insert("id".to_owned(), id.clone().into());
    serde_json::from_value(fields.into())
        .map_err(|e| Error::Message(format!("Qdrant point {id:?} is not a ragpipe chunk: {e}")))
}

/// Read a point returned by a query made through [`QdrantStore::client`].
///
/// The query must ask for the payload. Fails if the point was not written by a
/// [`QdrantStore`].
pub fn scored_chunk(point: ScoredPoint) -> Result<ScoredChunk> {
    Ok(ScoredChunk {
        score: point.score,
        chunk: chunk(point.id, point.payload)?,
    })
}

/// Whether trying again may help: the server is unreachable, overloaded or too
/// slow. For [`RetryPolicy::retry_if`](crate::pipeline::retry::RetryPolicy::retry_if).
///
/// ```
/// use ragpipe::pipeline::retry::RetryPolicy;
/// use ragpipe::store::qdrant;
///
/// let retry = RetryPolicy::new(5)
///     .retry_if(qdrant::is_transient)
///     .retry_after(qdrant::retry_after);
/// ```
pub fn is_transient(error: &Error) -> bool {
    // gRPC status codes. The client reports its own timeouts as CANCELLED and
    // failed connections as INTERNAL.
    const CANCELLED: i32 = 1;
    const DEADLINE_EXCEEDED: i32 = 4;
    const RESOURCE_EXHAUSTED: i32 = 8;
    const ABORTED: i32 = 10;
    const INTERNAL: i32 = 13;
    const UNAVAILABLE: i32 = 14;
    match error.downcast_ref::<QdrantError>() {
        Some(QdrantError::ResourceExhaustedError { .. }) => true,
        Some(QdrantError::ResponseError { status }) => matches!(
            status.code() as i32,
            CANCELLED | DEADLINE_EXCEEDED | RESOURCE_EXHAUSTED | ABORTED | INTERNAL | UNAVAILABLE
        ),
        _ => false,
    }
}

/// The delay a rate-limited Qdrant server asked for. For
/// [`RetryPolicy::retry_after`](crate::pipeline::retry::RetryPolicy::retry_after).
pub fn retry_after(error: &Error) -> Option<Duration> {
    match error.downcast_ref::<QdrantError>()? {
        QdrantError::ResourceExhaustedError {
            retry_after_seconds,
            ..
        } => Some(Duration::from_secs(*retry_after_seconds)),
        _ => None,
    }
}

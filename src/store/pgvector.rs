//! Postgres vector store, with the [pgvector](https://github.com/pgvector/pgvector)
//! extension, version 0.8 or newer.
//!
//! ```no_run
//! use ragpipe::store::VectorStore;
//! use ragpipe::store::pgvector::PgVectorStore;
//!
//! # async fn example(query: Vec<f32>) -> ragpipe::error::Result<()> {
//! let store = PgVectorStore::connect("postgres://user:password@localhost/app", "chunks")?;
//! store.ensure_table(1536).await?; // dimensions of your embeddings
//!
//! for hit in store.search(&query, 5).await? {
//!     println!("{:.3} {}", hit.score, hit.chunk.text);
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Each chunk is a row. [`PgVectorStore::ensure_table`] shows the columns, which
//! you can query and join like any other table.

use std::collections::BTreeMap;

use async_trait::async_trait;
use pgvector::Vector;
use serde_json::Value;
use sqlx::postgres::{PgPoolOptions, PgRow};
use sqlx::types::{Json, Uuid};
use sqlx::{AssertSqlSafe, PgPool, Row};

use crate::document::{Chunk, ChunkId, EmbeddedChunk, Metadata};
use crate::error::{Error, Result};
use crate::store::{ScoredChunk, VectorStore};

/// The Postgres client, to build pools and run your own queries.
pub use sqlx;

/// Largest vectors that pgvector can index, as `vector` and as `halfvec`.
const MAX_INDEXED: u64 = 2_000;
const MAX_INDEXED_HALF: u64 = 4_000;

/// Stores chunks in one Postgres table. Clones share the connection pool.
#[derive(Clone)]
pub struct PgVectorStore {
    pool: PgPool,
    table: String,
}

impl PgVectorStore {
    /// Use `table` in the database at `url`, with up to 10 connections.
    ///
    /// Connects on the first request. Must be called within a Tokio runtime.
    pub fn connect(url: &str, table: impl Into<String>) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .connect_lazy(url)
            .map_err(Error::external)?;
        Ok(Self::new(pool, table))
    }

    /// Use `table` through an existing pool, such as your application's.
    ///
    /// The name is case-sensitive and may include a schema: `"rag.chunks"`.
    pub fn new(pool: PgPool, table: impl Into<String>) -> Self {
        Self {
            pool,
            table: table.into(),
        }
    }

    /// The connection pool, to run your own queries.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// The table name, as given.
    pub fn table(&self) -> &str {
        &self.table
    }

    /// Create the extension, the table and its indexes, if they do not exist,
    /// for embeddings with `dimensions` components compared by cosine
    /// similarity.
    ///
    /// Fails if the table exists with another number of dimensions, which
    /// usually means it was filled by another embedding model.
    ///
    /// ```sql
    /// CREATE TABLE chunks (
    ///     id uuid PRIMARY KEY,
    ///     document_id text NOT NULL,
    ///     chunk_index bigint NOT NULL,
    ///     text text NOT NULL,
    ///     range_start bigint NOT NULL, -- bytes, within the document
    ///     range_end bigint NOT NULL,
    ///     headings text[] NOT NULL,
    ///     size bigint NOT NULL,        -- tokens
    ///     metadata jsonb NOT NULL,
    ///     embedding vector(1536) NOT NULL
    /// );
    /// CREATE INDEX chunks_document_id_idx ON chunks (document_id);
    /// CREATE INDEX chunks_embedding_idx ON chunks USING hnsw (embedding vector_cosine_ops);
    /// ```
    ///
    /// pgvector cannot index a `vector` of more than 2,000 dimensions. Up to
    /// 4,000 the index uses half precision; beyond that there is none, and each
    /// search reads the whole table.
    ///
    /// To manage the schema with your own migrations, skip this method. Keep the
    /// column names, and types that accept the same values.
    pub async fn ensure_table(&self, dimensions: u64) -> Result<()> {
        let table = self.quoted_table()?;
        let name = self.table.rsplit('.').next().unwrap_or_default();
        // Postgres cuts longer names, and both indexes would get the same one.
        let max = 63 - "_document_id_idx".len();
        if name.len() > max {
            return Err(Error::Message(format!(
                "table name {name:?} is longer than {max} bytes"
            )));
        }
        let document_index = quote(&format!("{name}_document_id_idx"));
        let embedding_index = quote(&format!("{name}_embedding_idx"));

        let mut tx = self.pool.begin().await.map_err(Error::external)?;
        // `IF NOT EXISTS` still fails if two sessions create at the same time.
        let lock = "SELECT pg_advisory_xact_lock(hashtext('ragpipe.ensure_table'))";
        sqlx::query(lock)
            .execute(&mut *tx)
            .await
            .map_err(Error::external)?;
        let create = format!(
            "CREATE EXTENSION IF NOT EXISTS vector;
             CREATE TABLE IF NOT EXISTS {table} (
                 id uuid PRIMARY KEY,
                 document_id text NOT NULL,
                 chunk_index bigint NOT NULL,
                 text text NOT NULL,
                 range_start bigint NOT NULL,
                 range_end bigint NOT NULL,
                 headings text[] NOT NULL,
                 size bigint NOT NULL,
                 metadata jsonb NOT NULL,
                 embedding vector({dimensions}) NOT NULL
             )"
        );
        sqlx::raw_sql(AssertSqlSafe(create))
            .execute(&mut *tx)
            .await
            .map_err(Error::external)?;

        let column = "SELECT format_type(atttypid, atttypmod) FROM pg_attribute
                      WHERE attrelid = $1::regclass AND attname = 'embedding'";
        let found: Option<String> = sqlx::query_scalar(column)
            .bind(&table)
            .fetch_optional(&mut *tx)
            .await
            .map_err(Error::external)?;
        // The type has a schema in front if it is not in the search path.
        let expected = format!("vector({dimensions})");
        let found = found.unwrap_or_else(|| "missing".into());
        if found.rsplit('.').next() != Some(&expected) {
            return Err(Error::Message(format!(
                "column \"embedding\" of table {table} is {found}, expected {expected}"
            )));
        }

        let mut indexes =
            format!("CREATE INDEX IF NOT EXISTS {document_index} ON {table} (document_id);");
        if dimensions <= MAX_INDEXED_HALF {
            let (column, ops) = if dimensions <= MAX_INDEXED {
                ("embedding".to_owned(), "vector_cosine_ops")
            } else {
                let column = format!("(embedding::halfvec({dimensions}))");
                (column, "halfvec_cosine_ops")
            };
            indexes += &format!(
                "CREATE INDEX IF NOT EXISTS {embedding_index} ON {table} USING hnsw ({column} {ops});"
            );
        }
        sqlx::raw_sql(AssertSqlSafe(indexes))
            .execute(&mut *tx)
            .await
            .map_err(Error::external)?;
        tx.commit().await.map_err(Error::external)
    }

    /// Like [`VectorStore::search`], among the chunks whose metadata contains
    /// `metadata` (the `@>` operator of `jsonb`).
    ///
    /// ```no_run
    /// # async fn example(
    /// #     store: ragpipe::store::pgvector::PgVectorStore,
    /// #     query: Vec<f32>,
    /// # ) -> ragpipe::error::Result<()> {
    /// let portuguese = serde_json::json!({"lang": "pt"});
    /// let hits = store.search_filtered(&query, 5, &portuguese).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// If few rows match, the vector index may give up before finding `limit`
    /// of them. `CREATE INDEX ON chunks USING gin (metadata jsonb_path_ops)`
    /// lets Postgres start from the metadata instead. For other conditions,
    /// write your own query on [`pool`](Self::pool).
    pub async fn search_filtered(
        &self,
        embedding: &[f32],
        limit: usize,
        metadata: &Value,
    ) -> Result<Vec<ScoredChunk>> {
        self.select(embedding, limit, Some(metadata)).await
    }

    async fn select(
        &self,
        embedding: &[f32],
        limit: usize,
        metadata: Option<&Value>,
    ) -> Result<Vec<ScoredChunk>> {
        let table = self.quoted_table()?;
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        let dimensions = embedding.len();
        // Must match the indexed expression, or the index is not used.
        let order = if (MAX_INDEXED + 1..=MAX_INDEXED_HALF).contains(&(dimensions as u64)) {
            format!("embedding::halfvec({dimensions}) <=> $1::halfvec({dimensions})")
        } else {
            "embedding <=> $1".to_owned()
        };
        let filter = match metadata {
            Some(_) => "WHERE metadata @> $3",
            None => "",
        };
        // The outer query orders by the exact distance, not the half-precision
        // one.
        let sql = format!(
            "SELECT * FROM (
                 SELECT {COLUMNS}, embedding <=> $1 AS distance
                 FROM {table} {filter} ORDER BY {order} LIMIT $2
             ) AS nearest ORDER BY distance"
        );

        let mut tx = self.pool.begin().await.map_err(Error::external)?;
        // By default an index scan returns at most 40 rows, before filtering.
        let settings = "SELECT set_config('hnsw.iterative_scan', 'strict_order', true),
            set_config('hnsw.ef_search', least(1000, greatest($1,
                coalesce(nullif(current_setting('hnsw.ef_search', true), '')::bigint, 40)
            ))::text, true)";
        sqlx::query(settings)
            .bind(limit)
            .execute(&mut *tx)
            .await
            .map_err(Error::external)?;
        let mut query = sqlx::query(AssertSqlSafe(sql))
            .bind(Vector::from(embedding.to_vec()))
            .bind(limit);
        if let Some(metadata) = metadata {
            query = query.bind(Json(metadata));
        }
        let rows = query.fetch_all(&mut *tx).await.map_err(Error::external)?;
        tx.commit().await.map_err(Error::external)?;
        rows.iter().map(scored_chunk).collect()
    }

    fn quoted_table(&self) -> Result<String> {
        let parts: Vec<_> = self.table.split('.').collect();
        if parts.len() > 2 || parts.contains(&"") {
            return Err(Error::Message(format!(
                "invalid table name {:?}",
                self.table
            )));
        }
        let quoted: Vec<_> = parts.into_iter().map(quote).collect();
        Ok(quoted.join("."))
    }
}

fn quote(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

#[async_trait]
impl VectorStore for PgVectorStore {
    async fn upsert(&self, chunks: &[EmbeddedChunk]) -> Result<()> {
        // One statement cannot update a row twice, so the last one wins. Sorting
        // makes concurrent calls lock rows in the same order.
        let chunks: BTreeMap<_, _> = chunks.iter().map(|item| (item.chunk.id, item)).collect();
        if chunks.is_empty() {
            return Ok(());
        }
        let embeddings: Vec<_> = chunks
            .values()
            .map(|item| Vector::from(item.embedding.clone()))
            .collect();
        let chunks: Vec<_> = chunks.values().map(|item| &item.chunk).collect();

        let sql = format!(
            "INSERT INTO {} ({COLUMNS}, embedding)
             SELECT {FROM_ARRAYS}, embedding
             FROM unnest({ARRAYS}, $10::vector[]) AS new ({COLUMNS}, embedding)
             ON CONFLICT (id) DO UPDATE SET
                 document_id = excluded.document_id, chunk_index = excluded.chunk_index,
                 text = excluded.text, range_start = excluded.range_start,
                 range_end = excluded.range_end, headings = excluded.headings,
                 size = excluded.size, metadata = excluded.metadata,
                 embedding = excluded.embedding",
            self.quoted_table()?
        );
        bind_arrays(sqlx::query(AssertSqlSafe(sql)), &chunks)
            .bind(embeddings)
            .execute(&self.pool)
            .await
            .map_err(Error::external)?;
        Ok(())
    }

    async fn document_chunks(&self, document_id: &str) -> Result<Vec<Chunk>> {
        let sql = format!(
            "SELECT {COLUMNS} FROM {} WHERE document_id = $1",
            self.quoted_table()?
        );
        let rows = sqlx::query(AssertSqlSafe(sql))
            .bind(document_id)
            .fetch_all(&self.pool)
            .await
            .map_err(Error::external)?;
        rows.iter()
            .map(|row| chunk(row).map_err(Error::external))
            .collect()
    }

    async fn update(&self, chunks: &[Chunk]) -> Result<()> {
        // As in `upsert`.
        let chunks: BTreeMap<_, _> = chunks.iter().map(|chunk| (chunk.id, chunk)).collect();
        let chunks: Vec<_> = chunks.into_values().collect();
        if chunks.is_empty() {
            return Ok(());
        }
        let sql = format!(
            "UPDATE {} AS old SET
                 document_id = new.document_id, chunk_index = new.chunk_index,
                 text = new.text, range_start = new.range_start,
                 range_end = new.range_end, headings = new.headings,
                 size = new.size, metadata = new.metadata
             FROM (SELECT {FROM_ARRAYS} FROM unnest({ARRAYS}) AS arrays ({COLUMNS})) AS new
             WHERE old.id = new.id",
            self.quoted_table()?
        );
        bind_arrays(sqlx::query(AssertSqlSafe(sql)), &chunks)
            .execute(&self.pool)
            .await
            .map_err(Error::external)?;
        Ok(())
    }

    async fn delete(&self, ids: &[ChunkId]) -> Result<()> {
        let ids: Vec<_> = ids
            .iter()
            .map(|id| Uuid::from_bytes(*id.as_bytes()))
            .collect();
        let sql = format!("DELETE FROM {} WHERE id = ANY($1)", self.quoted_table()?);
        sqlx::query(AssertSqlSafe(sql))
            .bind(ids)
            .execute(&self.pool)
            .await
            .map_err(Error::external)?;
        Ok(())
    }

    async fn delete_document(&self, document_id: &str) -> Result<()> {
        let sql = format!(
            "DELETE FROM {} WHERE document_id = $1",
            self.quoted_table()?
        );
        sqlx::query(AssertSqlSafe(sql))
            .bind(document_id)
            .execute(&self.pool)
            .await
            .map_err(Error::external)?;
        Ok(())
    }

    async fn search(&self, embedding: &[f32], limit: usize) -> Result<Vec<ScoredChunk>> {
        self.select(embedding, limit, None).await
    }
}

/// Every column but the embedding.
const COLUMNS: &str = "id, document_id, chunk_index, text, range_start, range_end, \
                       headings, size, metadata";

/// The parameters of `bind_arrays`, for `unnest`.
const ARRAYS: &str = "$1::uuid[], $2::text[], $3::bigint[], $4::text[], $5::bigint[], \
                      $6::bigint[], $7::jsonb[], $8::bigint[], $9::jsonb[]";

/// `COLUMNS`, read from the unnested arrays. Arrays of arrays would have to be
/// rectangular, so headings travel as JSON.
const FROM_ARRAYS: &str = "id, document_id, chunk_index, text, range_start, range_end, \
                           ARRAY(SELECT jsonb_array_elements_text(headings)) AS headings, \
                           size, metadata";

type PgQuery<'q> = sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>;

fn bind_arrays<'q>(query: PgQuery<'q>, chunks: &[&Chunk]) -> PgQuery<'q> {
    fn column<T>(chunks: &[&Chunk], get: impl Fn(&Chunk) -> T) -> Vec<T> {
        chunks.iter().map(|chunk| get(chunk)).collect()
    }
    query
        .bind(column(chunks, |c| Uuid::from_bytes(*c.id.as_bytes())))
        .bind(column(chunks, |c| c.document_id.clone()))
        .bind(column(chunks, |c| c.index as i64))
        .bind(column(chunks, |c| c.text.clone()))
        .bind(column(chunks, |c| c.range.start as i64))
        .bind(column(chunks, |c| c.range.end as i64))
        .bind(column(chunks, |c| Json(c.headings.clone())))
        .bind(column(chunks, |c| c.size as i64))
        .bind(column(chunks, |c| Json(c.metadata.clone())))
}

fn chunk(row: &PgRow) -> std::result::Result<Chunk, sqlx::Error> {
    let number = |column| row.try_get::<i64, _>(column).map(|n| n as usize);
    Ok(Chunk {
        id: ChunkId::from_bytes(row.try_get::<Uuid, _>("id")?.into_bytes()),
        document_id: row.try_get("document_id")?,
        index: number("chunk_index")?,
        text: row.try_get("text")?,
        range: number("range_start")?..number("range_end")?,
        headings: row.try_get("headings")?,
        size: number("size")?,
        metadata: row.try_get::<Json<Metadata>, _>("metadata")?.0,
    })
}

fn scored_chunk(row: &PgRow) -> Result<ScoredChunk> {
    let distance: f64 = row.try_get("distance").map_err(Error::external)?;
    Ok(ScoredChunk {
        chunk: chunk(row).map_err(Error::external)?,
        score: (1.0 - distance) as f32,
    })
}

/// Whether trying again may help: the server is unreachable, restarting or out
/// of resources, or the call lost to a concurrent one. For
/// [`RetryPolicy::retry_if`](crate::pipeline::retry::RetryPolicy::retry_if).
///
/// ```
/// use ragpipe::pipeline::retry::RetryPolicy;
/// use ragpipe::store::pgvector;
///
/// let retry = RetryPolicy::new(5).retry_if(pgvector::is_transient);
/// ```
pub fn is_transient(error: &Error) -> bool {
    match error.downcast_ref::<sqlx::Error>() {
        Some(sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut) => true,
        Some(sqlx::Error::Database(error)) => error.code().is_some_and(|code| {
            // Connection failure, insufficient resources, shutdown and startup,
            // serialization failure, deadlock.
            ["08", "53", "57P", "40001", "40P01"]
                .iter()
                .any(|prefix| code.starts_with(prefix))
        }),
        _ => false,
    }
}

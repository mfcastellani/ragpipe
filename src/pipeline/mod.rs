//! Stages, how to chain them and how to run them.

/// The stages behind `map`, `filter`, `inspect` and `flatten`.
pub mod adapters;
/// The stage behind `try_map` and `try_map_ref`.
pub mod adapters_try;
/// Grouping items.
pub mod batch;
/// Stopping a pipeline.
pub mod cancel;
/// Connecting stages.
pub mod chain;
pub(crate) mod config;
pub mod dead_letter;
pub mod metrics;
/// The trait that every stage implements.
pub mod pipe;
/// Respecting API quotas.
pub mod rate_limit;
/// What to do when an item fails.
pub mod retry;
/// Running pipelines.
pub mod runtime;
pub(crate) mod stage;

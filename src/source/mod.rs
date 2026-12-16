//! First stages, which read data when they get their `()` trigger.

/// Files as raw bytes.
pub mod fs;
/// Files with one JSON value per line.
#[cfg(feature = "ndjson")]
pub mod ndjson;

//! NDJSON streaming support.
//!
//! This module is available with the `ndjson` feature.

mod decoder;
pub(crate) mod lines;

pub use decoder::NdjsonDecoder;
pub use lines::{InvalidLine, LineAction};

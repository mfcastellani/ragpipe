use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::mpsc::{Receiver, Sender};

use crate::error::Result;
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::pipe::Pipe;
use crate::pipeline::stage::{self, StageIo};

/// Groups items into `Vec`s, for APIs that are faster or cheaper in bulk.
///
/// A batch is sent as soon as it reaches any configured limit, or when the
/// input ends. Undo it with `flatten`.
///
/// ```
/// use std::time::Duration;
/// use ragpipe::document::Chunk;
/// use ragpipe::pipeline::batch::Batcher;
///
/// let batcher = Batcher::new(64)
///     .max_weight(8_000, |chunk: &Chunk| chunk.size) // tokens
///     .max_wait(Duration::from_millis(500));
/// ```
///
/// Channels after this stage hold whole batches, so consider a small
/// `Runtime::buffer_stage` for the stage that receives them.
pub struct Batcher<T> {
    max_items: usize,
    max_weight: usize,
    weight: fn(&T) -> usize,
    max_wait: Option<Duration>,
}

impl<T> Batcher<T> {
    /// Batches of up to `max_items` (minimum 1).
    pub fn new(max_items: usize) -> Self {
        Self {
            max_items: max_items.max(1),
            max_weight: usize::MAX,
            weight: |_| 0,
            max_wait: None,
        }
    }

    /// Also keep the total `weight` of a batch within `max`.
    ///
    /// An item heavier than `max` is sent in a batch of its own.
    pub fn max_weight(mut self, max: usize, weight: fn(&T) -> usize) -> Self {
        self.max_weight = max;
        self.weight = weight;
        self
    }

    /// Send an incomplete batch this long after its first item arrived.
    ///
    /// Without it, a slow source can leave items waiting indefinitely.
    pub fn max_wait(mut self, wait: Duration) -> Self {
        self.max_wait = Some(wait);
        self
    }
}

#[async_trait]
impl<T: Send + 'static> Pipe<T, Vec<T>> for Batcher<T> {
    fn stage_name(&self) -> &'static str {
        "batch"
    }

    async fn process(
        &self,
        mut input: Receiver<T>,
        output: Sender<Vec<T>>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let mut io = StageIo::new("batch", &cancel);
        let mut batch = Vec::new();
        let mut batch_weight = 0usize;
        let mut deadline = None;

        loop {
            let next = io.recv(&mut input);
            let next = match deadline {
                Some(at) if !batch.is_empty() => tokio::time::timeout_at(at, next).await,
                _ => Ok(next.await),
            };
            io.resume(); // the timeout may have interrupted `recv`
            let started = Instant::now();
            match next {
                Ok(Some(item)) => {
                    let weight = (self.weight)(&item);
                    let too_heavy = batch_weight.saturating_add(weight) > self.max_weight;
                    if too_heavy && !batch.is_empty() {
                        let full = std::mem::take(&mut batch);
                        batch_weight = 0;
                        if !io.send(&output, full).await {
                            return Ok(());
                        }
                    }
                    if batch.is_empty() {
                        deadline = self.max_wait.map(|wait| tokio::time::Instant::now() + wait);
                    }
                    batch.push(item);
                    batch_weight = batch_weight.saturating_add(weight);
                    if batch.len() < self.max_items && batch_weight < self.max_weight {
                        continue;
                    }
                }
                Ok(None) => break,
                Err(_timeout) => {}
            }
            let full = std::mem::take(&mut batch);
            batch_weight = 0;
            if !io.send(&output, full).await {
                return Ok(());
            }
            stage::yield_if_slow(started).await;
        }

        // After cancellation `send` refuses the leftovers.
        if !batch.is_empty() {
            io.send(&output, batch).await;
        }
        Ok(())
    }
}

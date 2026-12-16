use std::time::Instant;

use async_trait::async_trait;
use tokio::sync::mpsc::{Receiver, Sender};

use crate::error::Result;
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::pipe::Pipe;
use crate::pipeline::stage::{self, StageIo};

/// Transforms each item with the closure.
pub struct MapPipe<F>(pub F);

#[async_trait]
impl<I, N, F> Pipe<I, N> for MapPipe<F>
where
    I: Send + 'static,
    N: Send + 'static,
    F: Fn(I) -> N + Send + Sync + 'static,
{
    fn stage_name(&self) -> &'static str {
        "map"
    }

    async fn process(
        &self,
        mut input: Receiver<I>,
        output: Sender<N>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let mut io = StageIo::new(self.stage_name(), &cancel);
        while let Some(v) = io.recv(&mut input).await {
            let started = Instant::now();
            if !io.send(&output, (self.0)(v)).await {
                break;
            }
            stage::yield_if_slow(started).await;
        }
        Ok(())
    }
}

/// Keeps the items for which the closure returns `true`.
pub struct FilterPipe<P>(pub P);

#[async_trait]
impl<T, P> Pipe<T, T> for FilterPipe<P>
where
    T: Send + 'static,
    P: Fn(&T) -> bool + Send + Sync + 'static,
{
    fn stage_name(&self) -> &'static str {
        "filter"
    }

    async fn process(
        &self,
        mut input: Receiver<T>,
        output: Sender<T>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let mut io = StageIo::new(self.stage_name(), &cancel);
        while let Some(v) = io.recv(&mut input).await {
            let started = Instant::now();
            if (self.0)(&v) && !io.send(&output, v).await {
                break;
            }
            stage::yield_if_slow(started).await;
        }
        Ok(())
    }
}

/// Calls the closure with each item and passes the item on.
pub struct InspectPipe<F>(pub F);

#[async_trait]
impl<T, F> Pipe<T, T> for InspectPipe<F>
where
    T: Send + 'static,
    F: Fn(&T) + Send + Sync + 'static,
{
    fn stage_name(&self) -> &'static str {
        "inspect"
    }

    async fn process(
        &self,
        mut input: Receiver<T>,
        output: Sender<T>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let mut io = StageIo::new(self.stage_name(), &cancel);
        while let Some(v) = io.recv(&mut input).await {
            let started = Instant::now();
            (self.0)(&v);
            if !io.send(&output, v).await {
                break;
            }
            stage::yield_if_slow(started).await;
        }
        Ok(())
    }
}

/// Sends the elements of each input one by one.
pub struct FlattenPipe;

#[async_trait]
impl<I> Pipe<I, I::Item> for FlattenPipe
where
    I: IntoIterator + Send + 'static,
    I::IntoIter: Send,
    I::Item: Send + 'static,
{
    fn stage_name(&self) -> &'static str {
        "flatten"
    }

    async fn process(
        &self,
        mut input: Receiver<I>,
        output: Sender<I::Item>,
        _buffer: usize,
        cancel: CancelToken,
    ) -> Result<()> {
        let mut io = StageIo::new("flatten", &cancel);
        while let Some(items) = io.recv(&mut input).await {
            for item in items {
                if !io.send(&output, item).await {
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

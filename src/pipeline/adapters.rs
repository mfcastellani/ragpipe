use std::time::Instant;

use async_trait::async_trait;
use tokio::sync::mpsc::{Receiver, Sender};

use crate::error::Result;
use crate::pipeline::cancel::CancelToken;
use crate::pipeline::pipe::Pipe;
use crate::pipeline::stage;

/// map: O -> N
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
        let name = self.stage_name();
        while let Some(v) = stage::recv(&mut input, &cancel, name).await {
            let started = Instant::now();
            if !stage::send(&output, (self.0)(v), &cancel, name).await {
                break;
            }
            stage::yield_if_slow(started).await;
        }
        Ok(())
    }
}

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
        let name = self.stage_name();
        while let Some(v) = stage::recv(&mut input, &cancel, name).await {
            let started = Instant::now();
            if (self.0)(&v) && !stage::send(&output, v, &cancel, name).await {
                break;
            }
            stage::yield_if_slow(started).await;
        }
        Ok(())
    }
}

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
        let name = self.stage_name();
        while let Some(v) = stage::recv(&mut input, &cancel, name).await {
            let started = Instant::now();
            (self.0)(&v);
            if !stage::send(&output, v, &cancel, name).await {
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
        let name = "flatten";
        while let Some(items) = stage::recv(&mut input, &cancel, name).await {
            for item in items {
                if !stage::send(&output, item, &cancel, name).await {
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

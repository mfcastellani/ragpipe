//! Where items go when a stage gives up on them.

use std::future::Future;

use tokio::sync::mpsc;

use crate::error::Error;

/// An item that a `try_map` or `try_map_ref` stage could not process.
///
/// See [`TryMapPipe::dead_letters`](crate::pipeline::adapters_try::TryMapPipe::dead_letters).
#[derive(Debug)]
pub struct DeadLetter<T> {
    /// The stage that failed.
    pub stage: &'static str,
    /// What the stage received, in an `Arc` if it is a `try_map_ref` stage.
    pub item: T,
    /// The error of the last attempt.
    pub error: Error,
    /// How many attempts were made.
    pub attempts: u32,
}

/// What a stage does with items it gives up on. Either `()`, which fails the
/// pipeline, or the sender of a channel of [`DeadLetter`]s.
pub trait DeadLetters<T>: sealed::Sealed + Clone + Send + Sync + 'static {
    #[doc(hidden)]
    const ENABLED: bool;

    /// Gives the letter back if nobody will receive it.
    #[doc(hidden)]
    fn deliver(
        &self,
        letter: DeadLetter<T>,
    ) -> impl Future<Output = Result<(), DeadLetter<T>>> + Send;
}

impl<T: Send + 'static> DeadLetters<T> for () {
    const ENABLED: bool = false;

    async fn deliver(&self, letter: DeadLetter<T>) -> Result<(), DeadLetter<T>> {
        Err(letter)
    }
}

impl<T: Send + 'static> DeadLetters<T> for mpsc::Sender<DeadLetter<T>> {
    const ENABLED: bool = true;

    async fn deliver(&self, letter: DeadLetter<T>) -> Result<(), DeadLetter<T>> {
        self.send(letter).await.map_err(|e| e.0)
    }
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for () {}
    impl<T> Sealed for tokio::sync::mpsc::Sender<super::DeadLetter<T>> {}
}

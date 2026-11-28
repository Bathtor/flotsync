//! Completion observers for operations initiated before returning to the caller.

use crate::BoxFuture;
use pin_project_lite::pin_project;
use std::{
    future::{self, Future, Ready},
    pin::Pin,
    task::{Context, Poll},
};

/// Heap-allocated, `Send` completion observer for dyn-compatible APIs.
pub type BoxEagerFuture<'a, T> = EagerFuture<BoxFuture<'a, T>>;

/// Owned, optional observer of a fallible operation that has already been initiated
/// or whose result is already available.
///
/// The operation proceeds independently of the observer.
pub type FutureResult<T, E> = BoxEagerFuture<'static, Result<T, E>>;

pin_project! {
    /// Observes the outcome of an operation that has already been initiated.
    ///
    /// Before returning this future, a producer dispatches the operation,
    /// joins one already in progress, or determines the outcome immediately.
    /// The executor may begin processing the operation later. Callers may
    /// discard the observer at any time and the operation proceeds independently.
    pub struct EagerFuture<F> {
        #[pin]
        completion: F,
    }
}

impl<F: Future> EagerFuture<F> {
    /// Wrap the completion observer for an operation that has already been initiated.
    ///
    /// The producer must ensure that the operation proceeds even if the supplied
    /// future is dropped without polling. Polling the supplied future may receive
    /// or translate the outcome.
    pub fn from_started(completion: F) -> Self {
        Self { completion }
    }

    /// Box the completion future while preserving the eager observer.
    pub fn boxed<'a>(self) -> BoxEagerFuture<'a, F::Output>
    where
        F: Send + 'a,
    {
        EagerFuture::from_started(Box::pin(self.completion))
    }
}

impl<T, E, F: Future<Output = Result<T, E>>> EagerFuture<F> {
    /// Transform a successful result when it is observed.
    pub fn map_ok<U>(
        self,
        map: impl FnOnce(T) -> U,
    ) -> EagerFuture<impl Future<Output = Result<U, E>>> {
        EagerFuture::from_started(async move { self.await.map(map) })
    }

    /// Transform a failed result when it is observed.
    pub fn map_err<U>(
        self,
        map: impl FnOnce(E) -> U,
    ) -> EagerFuture<impl Future<Output = Result<T, U>>> {
        EagerFuture::from_started(async move { self.await.map_err(map) })
    }
}

impl<T> EagerFuture<Ready<T>> {
    /// Observe an outcome that is already available.
    pub fn ready(output: T) -> Self {
        Self::from_started(future::ready(output))
    }
}

impl<T, E> FutureResult<T, E> {
    /// Box an owned completion observer after initiating the operation.
    ///
    /// The producer must ensure that the operation proceeds even if the observer
    /// is dropped before polling, as with [`EagerFuture::from_started`].
    pub fn from_completion(
        completion: impl Future<Output = Result<T, E>> + Send + 'static,
    ) -> Self {
        EagerFuture::from_started(completion).boxed()
    }
}

impl<T: Send + 'static, E: Send + 'static> FutureResult<T, E> {
    /// Observe an available result.
    pub fn from_result(result: Result<T, E>) -> Self {
        Self::from_completion(future::ready(result))
    }

    /// Observe an available success.
    pub fn ready_ok(value: T) -> Self {
        Self::from_result(Ok(value))
    }

    /// Observe an available failure.
    pub fn ready_err(error: E) -> Self {
        Self::from_result(Err(error))
    }
}

impl<F: Future> Future for EagerFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().completion.poll(cx)
    }
}

#[cfg(test)]
mod tests {
    //! Poll forwarding for borrowed and owned completion observers.

    use super::*;
    use std::task::Waker;

    #[test]
    fn forwards_poll_to_a_borrowing_async_block() {
        let output = String::from("completed");
        let mut observer = std::pin::pin!(EagerFuture::from_started(async { output.as_str() }));
        let mut context = Context::from_waker(Waker::noop());
        assert_eq!(
            observer.as_mut().poll(&mut context),
            Poll::Ready("completed")
        );
    }

    #[test]
    fn future_result_observes_available_outcomes_and_an_owned_async_block() {
        let output = String::from("completed");
        let mut context = Context::from_waker(Waker::noop());
        let cases = [
            (
                FutureResult::from_completion(async move { Ok(output) }),
                Ok("completed".to_owned()),
            ),
            (FutureResult::from_result(Err("failed")), Err("failed")),
            (FutureResult::ready_err("unavailable"), Err("unavailable")),
            (
                FutureResult::ready_ok("ready".to_owned()),
                Ok("ready".to_owned()),
            ),
        ];
        for (mut observer, outcome) in cases {
            assert_eq!(
                Pin::new(&mut observer).poll(&mut context),
                Poll::Ready(outcome)
            );
        }
    }

    #[test]
    fn maps_only_the_matching_result_branch_when_observed() {
        let value = String::from("borrowed");
        let mut context = Context::from_waker(Waker::noop());
        for (outcome, expected) in [(Ok(value.as_str()), Ok(8)), (Err("error"), Err(5))] {
            let mut observer = EagerFuture::ready(outcome)
                .map_ok(str::len)
                .map_err(str::len)
                .boxed();
            assert_eq!(
                Pin::new(&mut observer).poll(&mut context),
                Poll::Ready(expected)
            );
        }
    }

    #[test]
    fn dropping_mapped_observers_skips_the_callbacks() {
        let success =
            FutureResult::<(), ()>::ready_ok(()).map_ok(|()| panic!("unexpected mapping"));
        let failure =
            FutureResult::<(), ()>::ready_err(()).map_err(|()| panic!("unexpected mapping"));
        drop((success, failure));
    }
}

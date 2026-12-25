//! Adds opt-in deadlines to futures.

use snafu::Snafu;
use std::{
    future::{Future, poll_fn},
    pin::pin,
    task::Poll,
    time::Duration,
};

/// Adds timeout operations to futures.
pub trait FutureTimeoutExt: Future + Sized {
    /// Returns a future that completes with this future's output or a timeout.
    ///
    /// The timeout starts on the first poll. If both futures are ready on the
    /// same poll, the operation's output wins.
    /// When the timeout expires, the wrapper drops the operation future.
    /// Work submitted independently of that future can continue.
    fn timeout(
        self,
        timeout: Duration,
    ) -> impl Future<Output = Result<Self::Output, TimeoutError>> {
        async move {
            let mut timer = pin!(smol::Timer::after(timeout));
            let mut operation = pin!(self);
            poll_fn(|cx| match operation.as_mut().poll(cx) {
                Poll::Ready(output) => Poll::Ready(Ok(output)),
                Poll::Pending => timer.as_mut().poll(cx).map(|_| Err(TimeoutError)),
            })
            .await
        }
    }

    /// Returns this future's result or converts a timeout into its error type.
    ///
    /// The timeout follows the same polling and cancellation rules as [`Self::timeout`].
    fn timeout_fold_err<T, E>(self, timeout: Duration) -> impl Future<Output = Result<T, E>>
    where
        Self: Future<Output = Result<T, E>>,
        E: From<TimeoutError>,
    {
        async move {
            match self.timeout(timeout).await {
                Ok(result) => result,
                Err(error) => Err(E::from(error)),
            }
        }
    }
}

impl<F: Future> FutureTimeoutExt for F {}

/// Indicates that the timeout expired while the operation was pending.
#[derive(Debug, Snafu)]
#[snafu(display("future has timed out"))]
pub struct TimeoutError;

#[cfg(test)]
mod tests {
    //! Checks timeout ordering, timing and error conversion.

    use super::*;
    use std::{
        future::{pending, ready},
        time::Instant,
    };

    #[test]
    fn ready_non_unpin_operation_wins_at_zero_timeout() {
        let operation = async { 7 };
        assert_eq!(
            smol::block_on(operation.timeout(Duration::ZERO)).expect("operation is ready"),
            7
        );
    }

    #[test]
    fn timeout_starts_on_first_poll() {
        let duration = Duration::from_millis(50);
        let operation = pending::<()>().timeout(duration);
        std::thread::sleep(duration);

        let start = Instant::now();
        assert!(matches!(smol::block_on(operation), Err(TimeoutError)));
        assert!(start.elapsed() >= duration);
    }

    #[test]
    fn timeout_fold_err_preserves_operation_errors_and_converts_timeouts() {
        #[derive(Debug, PartialEq, Eq, Snafu)]
        enum OperationError {
            Failed,
            TimedOut,
        }

        impl From<TimeoutError> for OperationError {
            fn from(_: TimeoutError) -> Self {
                Self::TimedOut
            }
        }

        let failed = ready(Err::<(), _>(OperationError::Failed)).timeout_fold_err(Duration::ZERO);
        assert_eq!(smol::block_on(failed), Err(OperationError::Failed));

        let pending = pending::<Result<(), OperationError>>().timeout_fold_err(Duration::ZERO);
        assert_eq!(smol::block_on(pending), Err(OperationError::TimedOut));
    }
}

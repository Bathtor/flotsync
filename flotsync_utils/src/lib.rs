//! Shared utility helpers used across Flotsync crates.
//!
//! The `async-timeouts` feature enables future timeouts backed by Smol.
//! The `kompact-runtime` feature enables Kompact configuration, state machines,
//! testing helpers, claimable promises, and handler-error extensions.

#[cfg(feature = "kompact-runtime")]
use kompact::prelude::{HandlerError, HandlerResultExt as _};
#[cfg(feature = "kompact-runtime")]
use snafu::{FromString, OptionExt as SnafuOptionExt, ResultExt as SnafuResultExt};
use std::{
    convert::Infallible,
    error::Error,
    fmt,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    time::Duration,
};

#[cfg(feature = "kompact-runtime")]
pub mod claimable_promise;
pub mod debugging;
mod eager_future;
pub mod err;
#[cfg(feature = "kompact-runtime")]
pub mod kompact_config;
#[cfg(feature = "kompact-runtime")]
pub mod kompact_fsm;
#[cfg(feature = "kompact-runtime")]
pub mod kompact_testing;
pub mod projected_hash_map;
mod projected_index_hash_map;
pub mod testing;
#[cfg(feature = "async-timeouts")]
mod timeouts;

#[cfg(feature = "kompact-runtime")]
pub use claimable_promise::KClaimablePromise;
pub use eager_future::{BoxEagerFuture, EagerFuture, FutureResult};
#[cfg(feature = "kompact-runtime")]
pub use kompact;
pub use projected_hash_map::{
    DuplicateProjectedIndexKeyError,
    DuplicateProjectedKeyError,
    KeyProjection,
    ProjectedHashMap,
    ProjectedHashMapIntoIter,
    ProjectedHashMapIter,
    ProjectedHashMapRefMut,
    ProjectedIndexHashMap,
};

#[cfg(feature = "async-timeouts")]
pub use timeouts::{FutureTimeoutExt, TimeoutError};

/// Heap-allocated, `Send` future used by dyn-friendly async APIs.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Heap-allocated, `Send + Sync` error used by dyn-friendly public APIs.
pub type BoxError = Box<dyn Error + Send + Sync + 'static>;

/// Non-owning phantom marker for generic parameters that affect a type's API
/// surface but are neither stored nor dropped by that type.
///
/// This is equivalent to `PhantomData<fn() -> T>`, which keeps the generic
/// parameter visible to the type system without modeling the enclosing type as
/// logically owning a `T`.
pub type NonOwningPhantomData<T> = PhantomData<fn() -> T>;

/// Extends [`Duration`] with rounding to millisecond precision.
pub trait DurationExt {
    /// Round up to the nearest whole millisecond.
    ///
    /// Zero and whole milliseconds stay unchanged. Returns [`Duration::MAX`] if rounding up
    /// would exceed the representable range.
    #[must_use]
    fn ceil_to_millis(self) -> Duration;
}

impl DurationExt for Duration {
    fn ceil_to_millis(self) -> Duration {
        const NANOS_PER_MILLI: u32 = 1_000_000;
        let remainder = self.subsec_nanos() % NANOS_PER_MILLI;
        if remainder == 0 {
            self
        } else {
            let missing_nanos = u64::from(NANOS_PER_MILLI - remainder);
            self.saturating_add(Duration::from_nanos(missing_nanos))
        }
    }
}

/// Convert an impossible error into any requested error type.
///
/// This is useful as the conversion function passed to [`Result::map_err`]
/// when composing a result whose error type is [`Infallible`].
#[must_use]
pub fn coerce_infallible<T>(infallible: Infallible) -> T {
    match infallible {}
}

/// Snafu `Whatever` context helpers that immediately classify handler errors.
#[cfg(feature = "kompact-runtime")]
pub trait ResultExt<T, E>: Sized {
    /// Add eager `Whatever` context and classify failures as benign handler errors.
    ///
    /// # Errors
    ///
    /// Returns [`HandlerError::Benign`] when `self` is `Err`.
    fn whatever_benign<S>(self, context: S) -> Result<T, HandlerError>
    where
        S: Into<String>,
        E: Into<<snafu::Whatever as FromString>::Source>;

    /// Add lazy `Whatever` context and classify failures as benign handler errors.
    ///
    /// # Errors
    ///
    /// Returns [`HandlerError::Benign`] when `self` is `Err`.
    fn with_whatever_benign<F, S>(self, context: F) -> Result<T, HandlerError>
    where
        F: FnOnce(&mut E) -> S,
        S: Into<String>,
        E: Into<<snafu::Whatever as FromString>::Source>;

    /// Add eager `Whatever` context and classify failures as recoverable handler errors.
    ///
    /// # Errors
    ///
    /// Returns [`HandlerError::Recoverable`] when `self` is `Err`.
    fn whatever_recoverable<S>(self, context: S) -> Result<T, HandlerError>
    where
        S: Into<String>,
        E: Into<<snafu::Whatever as FromString>::Source>;

    /// Add lazy `Whatever` context and classify failures as recoverable handler errors.
    ///
    /// # Errors
    ///
    /// Returns [`HandlerError::Recoverable`] when `self` is `Err`.
    fn with_whatever_recoverable<F, S>(self, context: F) -> Result<T, HandlerError>
    where
        F: FnOnce(&mut E) -> S,
        S: Into<String>,
        E: Into<<snafu::Whatever as FromString>::Source>;

    /// Add eager `Whatever` context and classify failures as unrecoverable handler errors.
    ///
    /// # Errors
    ///
    /// Returns [`HandlerError::Unrecoverable`] when `self` is `Err`.
    fn whatever_unrecoverable<S>(self, context: S) -> Result<T, HandlerError>
    where
        S: Into<String>,
        E: Into<<snafu::Whatever as FromString>::Source>;

    /// Add lazy `Whatever` context and classify failures as unrecoverable handler errors.
    ///
    /// # Errors
    ///
    /// Returns [`HandlerError::Unrecoverable`] when `self` is `Err`.
    fn with_whatever_unrecoverable<F, S>(self, context: F) -> Result<T, HandlerError>
    where
        F: FnOnce(&mut E) -> S,
        S: Into<String>,
        E: Into<<snafu::Whatever as FromString>::Source>;
}

#[cfg(feature = "kompact-runtime")]
impl<T, E> ResultExt<T, E> for Result<T, E> {
    fn whatever_benign<S>(self, context: S) -> Result<T, HandlerError>
    where
        S: Into<String>,
        E: Into<<snafu::Whatever as FromString>::Source>,
    {
        SnafuResultExt::whatever_context::<S, snafu::Whatever>(self, context).benign_err()
    }

    fn with_whatever_benign<F, S>(self, context: F) -> Result<T, HandlerError>
    where
        F: FnOnce(&mut E) -> S,
        S: Into<String>,
        E: Into<<snafu::Whatever as FromString>::Source>,
    {
        SnafuResultExt::with_whatever_context::<F, S, snafu::Whatever>(self, context).benign_err()
    }

    fn whatever_recoverable<S>(self, context: S) -> Result<T, HandlerError>
    where
        S: Into<String>,
        E: Into<<snafu::Whatever as FromString>::Source>,
    {
        SnafuResultExt::whatever_context::<S, snafu::Whatever>(self, context).recoverable_err()
    }

    fn with_whatever_recoverable<F, S>(self, context: F) -> Result<T, HandlerError>
    where
        F: FnOnce(&mut E) -> S,
        S: Into<String>,
        E: Into<<snafu::Whatever as FromString>::Source>,
    {
        SnafuResultExt::with_whatever_context::<F, S, snafu::Whatever>(self, context)
            .recoverable_err()
    }

    fn whatever_unrecoverable<S>(self, context: S) -> Result<T, HandlerError>
    where
        S: Into<String>,
        E: Into<<snafu::Whatever as FromString>::Source>,
    {
        SnafuResultExt::whatever_context::<S, snafu::Whatever>(self, context).unrecoverable_err()
    }

    fn with_whatever_unrecoverable<F, S>(self, context: F) -> Result<T, HandlerError>
    where
        F: FnOnce(&mut E) -> S,
        S: Into<String>,
        E: Into<<snafu::Whatever as FromString>::Source>,
    {
        SnafuResultExt::with_whatever_context::<F, S, snafu::Whatever>(self, context)
            .unrecoverable_err()
    }
}

/// Adds conditional construction and, with `kompact-runtime`, handler-error
/// classification to `Option`.
pub trait OptionExt<T> {
    /// Construct `Some` only when `cond` is true.
    fn when(cond: bool, thunk: impl FnOnce() -> T) -> Option<T>;

    /// Add eager `Whatever` context and classify absence as a benign handler error.
    ///
    /// # Errors
    ///
    /// Returns [`HandlerError::Benign`] when `self` is `None`.
    #[cfg(feature = "kompact-runtime")]
    fn whatever_benign<S>(self, context: S) -> Result<T, HandlerError>
    where
        S: Into<String>;

    /// Add lazy `Whatever` context and classify absence as a benign handler error.
    ///
    /// # Errors
    ///
    /// Returns [`HandlerError::Benign`] when `self` is `None`.
    #[cfg(feature = "kompact-runtime")]
    fn with_whatever_benign<F, S>(self, context: F) -> Result<T, HandlerError>
    where
        F: FnOnce() -> S,
        S: Into<String>;

    /// Add eager `Whatever` context and classify absence as a recoverable handler error.
    ///
    /// # Errors
    ///
    /// Returns [`HandlerError::Recoverable`] when `self` is `None`.
    #[cfg(feature = "kompact-runtime")]
    fn whatever_recoverable<S>(self, context: S) -> Result<T, HandlerError>
    where
        S: Into<String>;

    /// Add lazy `Whatever` context and classify absence as a recoverable handler error.
    ///
    /// # Errors
    ///
    /// Returns [`HandlerError::Recoverable`] when `self` is `None`.
    #[cfg(feature = "kompact-runtime")]
    fn with_whatever_recoverable<F, S>(self, context: F) -> Result<T, HandlerError>
    where
        F: FnOnce() -> S,
        S: Into<String>;

    /// Add eager `Whatever` context and classify absence as an unrecoverable handler error.
    ///
    /// # Errors
    ///
    /// Returns [`HandlerError::Unrecoverable`] when `self` is `None`.
    #[cfg(feature = "kompact-runtime")]
    fn whatever_unrecoverable<S>(self, context: S) -> Result<T, HandlerError>
    where
        S: Into<String>;

    /// Add lazy `Whatever` context and classify absence as an unrecoverable handler error.
    ///
    /// # Errors
    ///
    /// Returns [`HandlerError::Unrecoverable`] when `self` is `None`.
    #[cfg(feature = "kompact-runtime")]
    fn with_whatever_unrecoverable<F, S>(self, context: F) -> Result<T, HandlerError>
    where
        F: FnOnce() -> S,
        S: Into<String>;
}

impl<T> OptionExt<T> for Option<T> {
    fn when(cond: bool, thunk: impl FnOnce() -> T) -> Option<T> {
        if cond { Some(thunk()) } else { None }
    }

    #[cfg(feature = "kompact-runtime")]
    fn whatever_benign<S>(self, context: S) -> Result<T, HandlerError>
    where
        S: Into<String>,
    {
        SnafuOptionExt::whatever_context::<S, snafu::Whatever>(self, context).benign_err()
    }

    #[cfg(feature = "kompact-runtime")]
    fn with_whatever_benign<F, S>(self, context: F) -> Result<T, HandlerError>
    where
        F: FnOnce() -> S,
        S: Into<String>,
    {
        SnafuOptionExt::with_whatever_context::<F, S, snafu::Whatever>(self, context).benign_err()
    }

    #[cfg(feature = "kompact-runtime")]
    fn whatever_recoverable<S>(self, context: S) -> Result<T, HandlerError>
    where
        S: Into<String>,
    {
        SnafuOptionExt::whatever_context::<S, snafu::Whatever>(self, context).recoverable_err()
    }

    #[cfg(feature = "kompact-runtime")]
    fn with_whatever_recoverable<F, S>(self, context: F) -> Result<T, HandlerError>
    where
        F: FnOnce() -> S,
        S: Into<String>,
    {
        SnafuOptionExt::with_whatever_context::<F, S, snafu::Whatever>(self, context)
            .recoverable_err()
    }

    #[cfg(feature = "kompact-runtime")]
    fn whatever_unrecoverable<S>(self, context: S) -> Result<T, HandlerError>
    where
        S: Into<String>,
    {
        SnafuOptionExt::whatever_context::<S, snafu::Whatever>(self, context).unrecoverable_err()
    }

    #[cfg(feature = "kompact-runtime")]
    fn with_whatever_unrecoverable<F, S>(self, context: F) -> Result<T, HandlerError>
    where
        F: FnOnce() -> S,
        S: Into<String>,
    {
        SnafuOptionExt::with_whatever_context::<F, S, snafu::Whatever>(self, context)
            .unrecoverable_err()
    }
}

#[macro_export]
macro_rules! option_when {
    ($cond:expr, $then:expr) => {
        if $cond { Some($then) } else { None }
    };
}

#[macro_export]
macro_rules! require {
    ($cond:expr, $err:expr) => {
        if !$cond {
            return Err($err);
        }
    };
}

/// An immutable wrapper around strings.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IString(Box<str>);

impl IString {
    #[must_use]
    pub fn new(s: String) -> Self {
        Self(s.into_boxed_str())
    }

    /// Returns the length of `self`.
    ///
    /// The length is in bytes, like `String`.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns whether `self` contains no bytes.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<String> for IString {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl From<&str> for IString {
    fn from(value: &str) -> Self {
        Self(Box::<str>::from(value))
    }
}
impl fmt::Debug for IString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // A bit shorter than the full generate Debug.
        write!(f, "i\"{}\"", self.0)
    }
}
impl fmt::Display for IString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl AsRef<str> for IString {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn coerce_infallible_adapts_infallible_results() {
        let result: Result<u8, String> = Ok::<u8, Infallible>(7).map_err(coerce_infallible);

        assert_eq!(result, Ok(7));
    }

    #[test]
    fn ceil_to_millis_preserves_whole_milliseconds() {
        let whole_millis = Duration::from_millis(1_234);

        assert_eq!(Duration::ZERO.ceil_to_millis(), Duration::ZERO);
        assert_eq!(whole_millis.ceil_to_millis(), whole_millis);
    }

    #[test]
    fn ceil_to_millis_rounds_up_fractional_milliseconds() {
        assert_eq!(
            Duration::from_nanos(1).ceil_to_millis(),
            Duration::from_millis(1)
        );
        assert_eq!(
            Duration::from_micros(999_001).ceil_to_millis(),
            Duration::from_secs(1)
        );
        assert_eq!(
            Duration::new(u64::MAX, 1_000_001).ceil_to_millis(),
            Duration::new(u64::MAX, 2_000_000)
        );
    }

    #[test]
    fn ceil_to_millis_saturates_when_rounding_overflows() {
        let just_below_max = Duration::new(u64::MAX, 999_999_998);

        assert_eq!(just_below_max.ceil_to_millis(), Duration::MAX);
        assert_eq!(Duration::MAX.ceil_to_millis(), Duration::MAX);
    }

    proptest! {
        #[test]
        fn istring_invariants(s in "\\PC*") {
            let s_ref: &str = &s;
            let istring = IString::from(s_ref);

            assert_eq!(istring, istring);
            assert_eq!(istring.as_ref(), s_ref);
            assert_eq!(istring.to_string(), s.clone());
        }
    }
}

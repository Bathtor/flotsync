//! Replication-store failures and access to the classification of a store source.

use super::{ErrorClassification, ErrorClassificationSource, ErrorOperation, STORE_UNKNOWN};
use flotsync_utils::BoxError;
use snafu::prelude::*;

/// Failure reported through the project-wide replication-store API.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
#[non_exhaustive]
pub enum StoreError {
    /// A backend failure carrying a project-wide typed classification.
    ///
    /// Construct with [`Self::new`] to set the attempted operation to `Store`.
    #[non_exhaustive]
    #[snafu(display("Replication store failed [{classification}]: {source}"))]
    StoreExternal {
        /// Typed failure classification preserved across the store boundary.
        classification: ErrorClassification,
        /// Concrete backend error retained for diagnostics and downcasting.
        source: BoxError,
    },
}

impl StoreError {
    /// Construct a classified store error from any boxed-error-compatible source.
    ///
    /// The scope, class and resolution come from the input. The attempted operation
    /// is set to [`ErrorOperation::Store`] at this boundary.
    pub fn new<E>(classification: ErrorClassification, source: E) -> Self
    where
        E: Into<BoxError>,
    {
        Self::StoreExternal {
            classification: classification.with_operation(ErrorOperation::Store),
            source: source.into(),
        }
    }

    /// Construct a store error by extracting the classification retained by `source`.
    ///
    /// A source returning `None` leaves scope, class and resolution unknown.
    pub fn from_classification_source<E>(source: E) -> Self
    where
        E: ErrorClassificationSource + Into<BoxError>,
    {
        let classification = source.error_classification().unwrap_or(STORE_UNKNOWN);
        Self::new(classification, source)
    }

    /// Return this failure's authoritative typed classification.
    #[must_use]
    pub const fn classification(&self) -> ErrorClassification {
        match self {
            Self::StoreExternal { classification, .. } => *classification,
        }
    }
}

impl ErrorClassificationSource for StoreError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        Some(self.classification())
    }
}

/// Snafu context for a store failure without a recognised classification.
#[cfg(test)]
pub(crate) const STORE_EXTERNAL_UNCLASSIFIED_SNAFU: StoreExternalSnafu<ErrorClassification> =
    StoreExternalSnafu {
        classification: STORE_UNKNOWN,
    };

#[cfg(test)]
mod tests {
    //! Classification and source preservation at the store boundary.

    use super::*;
    use crate::api::{ErrorClass, ErrorResolution, ErrorScope};
    use std::{error::Error as StdError, fmt};

    /// Test source exposing an optional store classification.
    #[derive(Debug)]
    struct TestClassificationSource {
        classification: Option<ErrorClassification>,
    }

    impl fmt::Display for TestClassificationSource {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("injected classification source")
        }
    }

    impl StdError for TestClassificationSource {}

    impl ErrorClassificationSource for TestClassificationSource {
        fn error_classification(&self) -> Option<ErrorClassification> {
            self.classification
        }
    }

    #[test]
    fn store_error_preserves_typed_classification_and_prints_its_code() {
        let classification = STORE_UNKNOWN
            .with_scope(ErrorScope::Record)
            .with_class(ErrorClass::InvalidData)
            .with_resolution(ErrorResolution::Repair);
        let error = StoreError::new(
            classification,
            std::io::Error::other("injected invalid record"),
        );
        let classified: &dyn ErrorClassificationSource = &error;

        assert_eq!(classified.error_classification(), Some(classification));
        assert_eq!(
            error.to_string(),
            format!("Replication store failed [{classification}]: injected invalid record")
        );
        assert!(error.source().is_some());
    }

    #[test]
    fn classification_source_conversion_preserves_a_retained_classification() {
        let classification = STORE_UNKNOWN
            .with_scope(ErrorScope::Store)
            .with_class(ErrorClass::Configuration)
            .with_resolution(ErrorResolution::Reconfigure);
        let source = TestClassificationSource {
            classification: Some(classification),
        };

        let error = StoreError::from_classification_source(source);

        assert_eq!(error.classification(), classification);
    }

    #[test]
    fn classification_source_conversion_maps_none_to_unknown() {
        let source = TestClassificationSource {
            classification: None,
        };

        let error = StoreError::from_classification_source(source);

        assert_eq!(error.classification(), STORE_UNKNOWN);
    }
}

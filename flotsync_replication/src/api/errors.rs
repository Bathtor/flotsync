use super::{
    ErrorClass,
    ErrorClassification,
    ErrorClassificationSource,
    ErrorOperation,
    ErrorResolution,
    ErrorScope,
    StoreError,
    StoreSecretKeyId,
};
use flotsync_core::{ApplicationId, GroupId, MemberIdentity, membership::GroupMembersError};
use flotsync_security::LocalStoreSecretError;
pub use flotsync_utils::BoxError;
use snafu::prelude::*;
use std::{convert::Infallible, error::Error as StdError, fmt};

/// Returns a runtime API result with the operation's failure type.
pub type ApiResult<T, E = ApiOperationFailure> = Result<T, ApiError<E>>;

/// Invalid replication dataset identifier.
#[derive(Debug, Snafu)]
pub enum DatasetIdError {
    /// The supplied identifier contains no characters.
    #[snafu(display("Dataset identifier must not be empty."))]
    Empty,
    /// The supplied identifier does not begin with an ASCII letter or underscore.
    #[snafu(display(
        "Dataset identifier '{value}' has an invalid first character. Use [A-Za-z_]."
    ))]
    InvalidStartCharacter {
        /// Complete invalid identifier supplied by the caller.
        value: String,
    },
    /// The supplied identifier contains an invalid character after its first character.
    #[snafu(display(
        "Dataset identifier '{value}' contains invalid character '{character}' at byte index {index}. Only [A-Za-z0-9_] are allowed."
    ))]
    InvalidCharacter {
        /// Complete invalid identifier supplied by the caller.
        value: String,
        /// Byte index of `character` within `value`.
        index: usize,
        /// Character rejected by dataset identifier validation.
        character: char,
    },
}

/// Failure to prepare or read rows through a replication provider.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum RowProviderError {
    /// A provider operation failed for reasons unrelated to replication storage.
    #[snafu(display("Row provider failed: {source}"))]
    ProviderExternal { source: BoxError },
    /// A non-store failure with recovery advice for the provider's caller.
    #[snafu(display("Row provider failed [{classification}]: {source}"))]
    ClassifiedProviderFailure {
        /// Classification for the caller's operation.
        classification: ErrorClassification,
        /// Original failure.
        source: BoxError,
    },
    /// A provider operation failed while accessing replication storage.
    #[snafu(display("Row provider store operation failed [{classification}]: {source}"))]
    Store {
        /// Classification for the caller's operation. The source retains the store classification.
        classification: ErrorClassification,
        /// Concrete store error retained for diagnostics and downcasting.
        source: BoxError,
    },
    /// An earlier terminal provider operation left the provider invalid.
    #[snafu(display("Row provider is invalid after an earlier terminal error."))]
    ProviderFailed,
}

impl RowProviderError {
    /// Retain a store error and its classification for translation at the provider boundary.
    pub(crate) fn from_store_error(source: StoreError) -> Self {
        Self::Store {
            classification: source.classification(),
            source: source.into(),
        }
    }

    /// Set recovery advice for the original failure at the caller's boundary.
    ///
    /// The sticky failure marker carries no new advice. The first failure carries
    /// any prerequisite the caller needs to address.
    pub(crate) fn with_classification(self, classification: ErrorClassification) -> Self {
        match self {
            Self::Store { source, .. } => Self::Store {
                classification,
                source,
            },
            Self::ProviderExternal { source } | Self::ClassifiedProviderFailure { source, .. } => {
                Self::ClassifiedProviderFailure {
                    classification,
                    source,
                }
            }
            Self::ProviderFailed => Self::ProviderFailed,
        }
    }
}

impl ErrorClassificationSource for RowProviderError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::Store { classification, .. }
            | Self::ClassifiedProviderFailure { classification, .. } => Some(*classification),
            Self::ProviderExternal { .. } | Self::ProviderFailed => None,
        }
    }
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub enum ListenerError {
    #[snafu(display("Listener rejected event: {message}"))]
    Rejected { message: String },
    #[snafu(display("Listener failed: {source}"))]
    ListenerExternal { source: BoxError },
}

impl From<BoxError> for ListenerError {
    fn from(source: BoxError) -> Self {
        Self::ListenerExternal { source }
    }
}

/// Records what is known about commit when an API operation fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CommitStatus {
    /// The operation never attempted commit, including when it was read-only.
    NotAttempted,
    /// The commit call returned an error and the changes may have been committed.
    Uncertain,
}

impl fmt::Display for CommitStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let description = match self {
            Self::NotAttempted => "commit was not attempted",
            Self::Uncertain => "commit outcome is uncertain",
        };
        formatter.write_str(description)
    }
}

/// Reports a runtime API failure with an operation-specific error source.
///
/// The default source type preserves boxed diagnostics for APIs that report
/// store and external failures without a dedicated error type.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)))]
pub enum ApiError<E: StdError + 'static = ApiOperationFailure> {
    /// The runtime could not handle the operation or became unavailable while it was in flight.
    ///
    /// Restore a usable runtime. An operation that reports unavailability after dispatch may
    /// have already committed. Resynchronise group and row state before repeating such a write.
    #[snafu(display(
        "{}Replication runtime component became unavailable.",
        Self::dispatch_failure_prefix(*classification)
    ))]
    RuntimeUnavailable {
        /// The operation supplies recovery advice when its contract classifies this outcome.
        classification: Option<ErrorClassification>,
    },
    /// Access to the runtime's lifecycle state failed.
    #[snafu(display(
        "{}Replication runtime lifecycle state was poisoned.",
        Self::dispatch_failure_prefix(*classification)
    ))]
    RuntimeLifecyclePoisoned {
        /// The operation supplies recovery advice when its contract classifies this outcome.
        classification: Option<ErrorClassification>,
    },
    /// The request was dispatched and the runtime did not return the result.
    ///
    /// For a write, the operation may already have committed.
    #[snafu(display("{}", Self::reply_lost_message(classification.operation)))]
    ReplyLost {
        /// This classification gives recovery advice for the dispatched operation.
        classification: ErrorClassification,
    },
    /// The runtime does not implement the requested operation.
    #[snafu(display("Replication runtime operation '{operation}' is not implemented yet."))]
    UnsupportedOperation {
        /// This identifies the unsupported operation.
        operation: &'static str,
    },
    /// The operation reported its own failure.
    #[snafu(display("{source}"))]
    OperationFailed {
        /// This error describes the operation-specific outcome.
        source: E,
    },
}

impl<E: StdError + 'static> ApiError<E> {
    /// Identify requests whose dispatch failures are reported separately from lost replies.
    fn dispatch_failure_prefix(classification: Option<ErrorClassification>) -> &'static str {
        match classification.map(|classification| classification.operation) {
            Some(ErrorOperation::Publish) => "Publication was not submitted: ",
            Some(ErrorOperation::RequestSummary) => "Summary request was not submitted: ",
            Some(ErrorOperation::CreateGroup) => "Group creation was not submitted: ",
            _ => "",
        }
    }

    /// Describe what losing the runtime reply means for the attempted operation.
    fn reply_lost_message(operation: ErrorOperation) -> &'static str {
        match operation {
            ErrorOperation::Publish => {
                "Publication outcome is unknown: The dispatched request did not return a reply. It may have committed."
            }
            ErrorOperation::RequestSummary => {
                "The dispatched summary request did not return a runtime reply."
            }
            ErrorOperation::CreateGroup => {
                "Group creation outcome is unknown: The dispatched request did not return a reply. Reload and reconcile from the store before creating again."
            }
            ErrorOperation::RespondToGroupDecision => {
                "Group decision outcome is unknown: The dispatched response did not return a runtime reply. It may have committed."
            }
            _ => "The dispatched request did not return a runtime reply.",
        }
    }
}

impl<E: StdError + 'static> From<E> for ApiError<E> {
    fn from(source: E) -> Self {
        Self::OperationFailed { source }
    }
}

impl<E: ErrorClassificationSource + 'static> ErrorClassificationSource for ApiError<E> {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::RuntimeUnavailable { classification }
            | Self::RuntimeLifecyclePoisoned { classification } => *classification,
            Self::ReplyLost { classification } => Some(*classification),
            Self::UnsupportedOperation { .. } => None,
            Self::OperationFailed { source } => source.error_classification(),
        }
    }
}

impl ErrorClassificationSource for Infallible {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match *self {}
    }
}

/// A runtime operation failure whose concrete diagnostic cause is boxed.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum ApiOperationFailure {
    /// The operation failed without a store classification.
    #[snafu(display("Replication API operation failed: {source}"))]
    ApiExternal { source: BoxError },
    /// A replication API operation failed due to a store error.
    /// The error chain supplied a classification for this error.
    #[snafu(display("Replication API store operation failed [{classification}]: {source}"))]
    StoreExternal {
        /// Typed store classification retained before boxing the concrete source.
        classification: ErrorClassification,
        /// Concrete operation error retained for diagnostics and downcasting.
        source: BoxError,
    },
}

impl ApiError {
    /// Box one error while preserving an explicitly exposed store classification.
    ///
    /// Store-classified sources use [`ApiOperationFailure::StoreExternal`].
    pub(crate) fn from_store_classification_source<E>(source: E) -> Self
    where
        E: ErrorClassificationSource + Into<BoxError>,
    {
        let store_classification = source
            .error_classification()
            .filter(|classification| classification.operation == ErrorOperation::Store);
        let failure = if let Some(classification) = store_classification {
            // Snapshot the small classification at this type-erasure boundary so this variant is
            // always classified while `BoxError` retains ordinary Snafu sourcing and downcasting.
            ApiOperationFailure::StoreExternal {
                classification,
                source: source.into(),
            }
        } else {
            ApiOperationFailure::ApiExternal {
                source: source.into(),
            }
        };
        failure.into()
    }
}

impl ErrorClassificationSource for ApiOperationFailure {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::StoreExternal { classification, .. } => Some(*classification),
            Self::ApiExternal { .. } => None,
        }
    }
}

/// Reports a failure of the summary API.
pub type SummaryError = ApiError<SummaryFailure>;

/// Explains why the runtime could not obtain a group version-vector observation.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum SummaryFailure {
    /// The runtime does not host the requested group. Check the group ID before retrying.
    #[snafu(display("Group {group_id} is not hosted by this runtime."))]
    UnknownGroup { group_id: GroupId },
    /// The group is closed to application summary requests. Refresh local group state.
    #[snafu(display("Group {group_id} is closed to application summary requests."))]
    GroupClosed { group_id: GroupId },
    /// The target is outside the group's membership. Choose a member of the group.
    #[snafu(display("Summary target {target} is not a member of group {group_id}."))]
    TargetNotInGroup {
        group_id: GroupId,
        target: MemberIdentity,
    },
    /// Local membership lists the group, but its required store record is missing.
    #[snafu(display("Hosted group {group_id} has no replication-store record."))]
    MissingStoredGroup { group_id: GroupId },
    /// Opening, reading or releasing the local read transaction failed.
    #[snafu(display("Replication-store access failed: {source}"))]
    StoreAccess {
        /// The store reported this failure during the summary request.
        source: StoreError,
    },
    /// No matching remote reply arrived before the response deadline.
    ///
    /// The query can be retried. Keep any earlier frontier observation at its original freshness.
    #[snafu(display("Timed out waiting for summary from member {target} in group {group_id}."))]
    TimedOut {
        group_id: GroupId,
        target: MemberIdentity,
    },
}

impl SummaryFailure {
    /// Return recovery advice for the summary request, including any store prerequisite.
    #[must_use]
    pub const fn classification(&self) -> ErrorClassification {
        const REQUEST: ErrorClassification =
            ErrorClassification::UNKNOWN.with_operation(ErrorOperation::RequestSummary);
        const INVALID_REQUEST: ErrorClassification = REQUEST
            .with_class(ErrorClass::InvalidRequest)
            .with_resolution(ErrorResolution::CorrectRequest);
        match self {
            Self::UnknownGroup { .. } => INVALID_REQUEST.with_scope(ErrorScope::Group),
            Self::TargetNotInGroup { .. } => INVALID_REQUEST.with_scope(ErrorScope::Request),
            Self::GroupClosed { .. } => REQUEST
                .with_scope(ErrorScope::Group)
                .with_class(ErrorClass::ConflictingState)
                .with_resolution(ErrorResolution::Reconcile),
            Self::MissingStoredGroup { .. } => REQUEST
                .with_scope(ErrorScope::Record)
                .with_class(ErrorClass::InvalidData)
                .with_resolution(ErrorResolution::Repair),
            Self::StoreAccess { source } => source
                .classification()
                .with_operation(ErrorOperation::RequestSummary),
            Self::TimedOut { .. } => REQUEST
                .with_scope(ErrorScope::Operation)
                .with_class(ErrorClass::Unavailable)
                .with_resolution(ErrorResolution::Retry),
        }
    }
}

impl ErrorClassificationSource for SummaryFailure {
    fn error_classification(&self) -> Option<ErrorClassification> {
        Some(self.classification())
    }
}

/// Security setup failures reported by public replication runtime loading.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)), module(load_security_error))]
pub enum LoadSecurityError {
    /// Replication-store access failed while loading security state.
    #[snafu(display("Failed to access replication security records [{classification}]: {source}"))]
    StoreAccess {
        /// Typed classification retained before boxing the internal security wrapper.
        classification: ErrorClassification,
        /// Concrete security-loading error retained for diagnostics and downcasting.
        source: BoxError,
    },
    /// Device-local store-secret profile loading failed before store records could be opened.
    #[snafu(display("Failed to load local store secret: {source}"))]
    LocalStoreSecret {
        #[snafu(source(from(LocalStoreSecretError, Box::new)))]
        source: Box<LocalStoreSecretError>,
    },
    /// The local private-key record exists but cannot be used with the provided setup.
    #[snafu(display("Local private keys for member {member_id} are invalid: {source}"))]
    InvalidLocalPrivateKeys {
        member_id: MemberIdentity,
        source: BoxError,
    },
    /// A persisted group record no longer satisfies canonical member invariants.
    #[snafu(display("Stored replication group {group_id} has invalid members: {source}"))]
    StoredGroupInvalidMembers {
        group_id: GroupId,
        source: GroupMembersError,
    },
    /// A persisted group references a member without a permitted public key bundle.
    #[snafu(display(
        "Stored replication group {group_id} does not have permitted public keys for member {member_id}."
    ))]
    StoredGroupMissingPermittedPublicKeys {
        group_id: GroupId,
        member_id: MemberIdentity,
    },
    /// A persisted group references a member with multiple permitted public key bundles.
    #[snafu(display(
        "Stored replication group {group_id} has {permitted_count} permitted public keys for member {member_id}."
    ))]
    StoredGroupAmbiguousPermittedPublicKeys {
        group_id: GroupId,
        member_id: MemberIdentity,
        permitted_count: usize,
    },
    /// A persisted group references member public-key bytes with the wrong fixed length.
    #[snafu(display(
        "Stored replication group {group_id} has public-key bytes for member {member_id} with invalid length {actual}; expected {expected}."
    ))]
    StoredGroupInvalidMemberPublicKeyLength {
        group_id: GroupId,
        member_id: MemberIdentity,
        expected: usize,
        actual: usize,
    },
    /// A persisted group references member public keys that cannot be decoded.
    #[snafu(display(
        "Stored replication group {group_id} has invalid public keys for member {member_id}: {source}"
    ))]
    StoredGroupInvalidMemberPublicKeys {
        group_id: GroupId,
        member_id: MemberIdentity,
        source: BoxError,
    },
    /// A persisted group was sealed under a different store-secret key id.
    #[snafu(display(
        "Stored replication group {group_id} uses store-secret key id {actual}; expected {expected}."
    ))]
    StoredGroupKeyIdMismatch {
        group_id: GroupId,
        expected: StoreSecretKeyId,
        actual: StoreSecretKeyId,
    },
    /// A persisted group uses a store-secret crypto version this runtime cannot load.
    #[snafu(display(
        "Stored replication group {group_id} uses unsupported store-secret crypto version {version}; supported version is {supported}."
    ))]
    StoredGroupUnsupportedStoreSecretVersion {
        group_id: GroupId,
        version: u16,
        supported: u16,
    },
    /// A persisted group's encrypted group secret has a nonce with the wrong fixed length.
    #[snafu(display(
        "Stored replication group {group_id} has encrypted group-secret nonce length {actual}; expected {expected}."
    ))]
    StoredGroupInvalidGroupSecretNonceLength {
        group_id: GroupId,
        expected: usize,
        actual: usize,
    },
    /// Security loading failed for an internal reason that is not caller-actionable.
    #[snafu(display("Replication security loading failed: {source}"))]
    Other {
        /// The original failure provides diagnostic details.
        source: BoxError,
    },
}

impl ErrorClassificationSource for LoadSecurityError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::StoreAccess { classification, .. } => Some(*classification),
            Self::LocalStoreSecret { .. }
            | Self::InvalidLocalPrivateKeys { .. }
            | Self::StoredGroupInvalidMembers { .. }
            | Self::StoredGroupMissingPermittedPublicKeys { .. }
            | Self::StoredGroupAmbiguousPermittedPublicKeys { .. }
            | Self::StoredGroupInvalidMemberPublicKeyLength { .. }
            | Self::StoredGroupInvalidMemberPublicKeys { .. }
            | Self::StoredGroupKeyIdMismatch { .. }
            | Self::StoredGroupUnsupportedStoreSecretVersion { .. }
            | Self::StoredGroupInvalidGroupSecretNonceLength { .. }
            | Self::Other { .. } => None,
        }
    }
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)), module(load_error))]
pub enum LoadError {
    /// Required application inputs were omitted from the runtime builder.
    #[snafu(display(
        "Cannot load replication for application '{application_id}'; missing required builder inputs: {}.",
        missing_fields.join(", ")
    ))]
    MissingBuilderInputs {
        application_id: ApplicationId,
        /// Builder setter names which must be supplied before loading.
        missing_fields: Box<[&'static str]>,
    },
    /// Replication-store access failed before the runtime could start.
    #[snafu(display(
        "Failed to access the replication store for application '{application_id}': {source}"
    ))]
    StoreAccess {
        application_id: ApplicationId,
        source: StoreError,
    },
    #[snafu(display("Failed to load replication for application '{application_id}': {source}"))]
    Runtime {
        application_id: ApplicationId,
        source: BoxError,
    },
    #[snafu(display(
        "Failed to load replication security for application '{application_id}': {source}"
    ))]
    Security {
        application_id: ApplicationId,
        source: Box<LoadSecurityError>,
    },
    #[snafu(display("Replication runtime is not available for application '{application_id}'."))]
    Unavailable { application_id: ApplicationId },
    /// Startup completion was requested before every prepared group reconciliation was consumed.
    #[snafu(display(
        "Application startup synchronisation for '{application_id}' was not fully consumed."
    ))]
    SynchronisationIncomplete { application_id: ApplicationId },
}

impl ErrorClassificationSource for LoadError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::StoreAccess { source, .. } => source.error_classification(),
            Self::Security { source, .. } => source.error_classification(),
            Self::MissingBuilderInputs { .. }
            | Self::Runtime { .. }
            | Self::Unavailable { .. }
            | Self::SynchronisationIncomplete { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{ErrorClass, ErrorResolution, ErrorScope, STORE_UNKNOWN};
    use std::{error::Error as StdError, fmt};

    /// Test error which explicitly reports that it has no store classification.
    #[derive(Debug)]
    struct UnclassifiedError;

    impl fmt::Display for UnclassifiedError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("unclassified test error")
        }
    }

    impl StdError for UnclassifiedError {}

    impl ErrorClassificationSource for UnclassifiedError {
        fn error_classification(&self) -> Option<ErrorClassification> {
            None
        }
    }

    /// Return one distinctive classification used to verify wrapper delegation.
    fn test_classification() -> ErrorClassification {
        STORE_UNKNOWN
            .with_scope(ErrorScope::Record)
            .with_class(ErrorClass::InvalidData)
            .with_resolution(ErrorResolution::Repair)
    }

    /// Build one classified store source without depending on a concrete backend.
    fn test_store_error() -> StoreError {
        StoreError::new(
            test_classification(),
            std::io::Error::other("injected classified store failure"),
        )
    }

    #[test]
    fn explicit_api_conversion_preserves_classification_and_concrete_source() {
        let source = test_store_error();
        let classification = source.classification();
        let expected_display =
            format!("Replication API store operation failed [{classification}]: {source}");
        let error = ApiError::from_store_classification_source(source);

        assert_eq!(error.error_classification(), Some(test_classification()));
        assert_eq!(error.to_string(), expected_display);
        match error {
            ApiError::OperationFailed {
                source:
                    ApiOperationFailure::StoreExternal {
                        classification,
                        source,
                    },
            } => {
                assert_eq!(classification, test_classification());
                assert!(source.downcast_ref::<StoreError>().is_some());
            }
            other => panic!("unexpected API error: {other:?}"),
        }
    }

    #[test]
    fn explicit_api_conversion_does_not_invent_an_unknown_classification() {
        let error = ApiError::from_store_classification_source(UnclassifiedError);

        assert_eq!(error.error_classification(), None);
        match error {
            ApiError::OperationFailed {
                source: ApiOperationFailure::ApiExternal { source },
            } => {
                assert!(source.downcast_ref::<UnclassifiedError>().is_some());
            }
            other => panic!("unexpected API error: {other:?}"),
        }
    }

    #[test]
    fn row_provider_store_conversion_exposes_classification_and_source() {
        let error = RowProviderError::from_store_error(test_store_error());

        assert_eq!(error.error_classification(), Some(test_classification()));
        match error {
            RowProviderError::Store {
                classification,
                source,
            } => {
                assert_eq!(classification, test_classification());
                assert!(source.downcast_ref::<StoreError>().is_some());
            }
            other => panic!("unexpected row-provider error: {other:?}"),
        }
    }

    #[test]
    fn public_load_errors_delegate_through_security_store_access() {
        let security_error = LoadSecurityError::StoreAccess {
            classification: test_classification(),
            source: test_store_error().into(),
        };
        let error = LoadError::Security {
            application_id: ApplicationId::from_array(["test-application"]),
            source: Box::new(security_error),
        };

        assert_eq!(error.error_classification(), Some(test_classification()));
    }
}

use crate::{
    api::{
        CreateGroupFailure,
        DatasetId,
        ErrorClassification,
        ErrorClassificationSource,
        ListenerError,
        PublicationFailure,
        PublishFailure,
        PublishFieldRejection,
        PublishGroupFailure,
        PublishGroupRejection,
        PublishRejection,
        ReplicationGroupLifecycle,
        ReplicationUpdateRecord,
        RowId,
        StoreError,
        SummaryFailure,
        create_group_failure,
    },
    codecs::messages::RuntimeMessageError,
    delivery::security::DeliverySecurityError,
    security_store::SecurityStoreError,
};
use flotsync_core::{
    GroupId,
    MemberIdentity,
    MemberIndex,
    membership::GroupMembersError,
    versions::{UpdateId, VersionVector},
};
use flotsync_data_types::{
    InMemoryValueDataError,
    OperationError,
    schema::datamodel::{DataModelValueError, InitialValueRowsEmbeddingError, SchemaValueError},
};
use flotsync_messages::codecs::datamodel::OperationCodecError;
use kompact::prelude::PromiseErr;
use snafu::{IntoError, Location, NoneError, prelude::*};
use std::fmt;
use uuid::Uuid;

/// Boxed source for errors that do not expose a useful typed runtime boundary.
pub type BoxedError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Expected scheduling metadata and the payload observed by an exact store lookup.
///
/// This is boxed in mismatch variants so ordinary runtime errors remain small.
#[derive(Debug)]
pub(crate) struct ExactUpdateMismatch {
    expected_group_id: GroupId,
    expected_update_id: UpdateId,
    expected_read_versions: VersionVector,
    expected_applied_locally: bool,
    actual_group_id: GroupId,
    actual_update_id: UpdateId,
    actual_read_versions: VersionVector,
    actual_applied_locally: bool,
}

impl ExactUpdateMismatch {
    /// Copy details only after an exact lookup has been found inconsistent.
    pub(crate) fn new(
        expected_group_id: GroupId,
        expected_update_id: UpdateId,
        expected_read_versions: &VersionVector,
        expected_applied_locally: bool,
        actual: &ReplicationUpdateRecord,
    ) -> Self {
        Self {
            expected_group_id,
            expected_update_id,
            expected_read_versions: expected_read_versions.clone(),
            expected_applied_locally,
            actual_group_id: actual.group_id,
            actual_update_id: actual.update_id,
            actual_read_versions: actual.read_versions.clone(),
            actual_applied_locally: actual.applied_locally,
        }
    }
}

impl fmt::Display for ExactUpdateMismatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "expected update {} in group {} at {} (applied locally: {}), but loaded update {} in group {} at {} (applied locally: {})",
            self.expected_update_id,
            self.expected_group_id,
            self.expected_read_versions,
            self.expected_applied_locally,
            self.actual_update_id,
            self.actual_group_id,
            self.actual_read_versions,
            self.actual_applied_locally,
        )
    }
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)), module(group_lifecycle))]
pub(crate) enum GroupLifecycleTransitionError {
    #[snafu(display("Old migration group {group_id} is not hosted by this runtime."))]
    UnknownGroup { group_id: GroupId },
    #[snafu(display(
        "Old migration group {group_id} cannot accept a new direction from lifecycle {lifecycle:?}."
    ))]
    NotOpen {
        group_id: GroupId,
        lifecycle: ReplicationGroupLifecycle,
    },
    #[snafu(display(
        "Old migration group {group_id} lifecycle does not match the accepted migration cut."
    ))]
    AcceptedCutMismatch { group_id: GroupId },
    #[snafu(display(
        "Migration cut for group {group_id} has {final_member_count} members, but the old group has {group_member_count}."
    ))]
    MemberCountMismatch {
        group_id: GroupId,
        final_member_count: usize,
        group_member_count: usize,
    },
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)), module(accept_migration))]
pub(crate) enum AcceptMigrationError {
    #[snafu(display("Target group material could not be prepared: {source}"))]
    PrepareTarget {
        #[snafu(source(from(GroupActivationError, Box::new)))]
        source: Box<GroupActivationError>,
    },
    #[snafu(display("Replication-store access failed while accepting migration: {source}"))]
    StoreAccess { source: StoreError },
    #[snafu(display("Old-group lifecycle rejected migration acceptance: {source}"))]
    Lifecycle {
        source: GroupLifecycleTransitionError,
    },
}

impl ErrorClassificationSource for AcceptMigrationError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::PrepareTarget { source } => source.error_classification(),
            Self::StoreAccess { source } => source.error_classification(),
            Self::Lifecycle { .. } => None,
        }
    }
}

/// Reports failures shared by creation and membership change during bootstrap preparation.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(in crate::runtime)), module)]
pub(super) enum GroupSetupError {
    /// Key selection or cryptographic preparation failed.
    #[snafu(display("Failed to prepare secure group bootstrap material: {source}"))]
    Security {
        #[snafu(source(from(DeliverySecurityError, Box::new)))]
        source: Box<DeliverySecurityError>,
    },
    /// The bootstrap material could not be represented in a group-setup message.
    #[snafu(display("Failed to build the group-setup runtime message: {source}"))]
    BuildGroupSetup { source: RuntimeMessageError },
}

impl From<GroupSetupError> for ChangeGroupMembershipError {
    fn from(error: GroupSetupError) -> Self {
        match error {
            GroupSetupError::Security { source } => Self::Security { source },
            GroupSetupError::BuildGroupSetup { source } => Self::BuildGroupSetup { source },
        }
    }
}

/// Translate shared bootstrap errors while exposing actionable sources to creation callers.
pub(super) struct GroupCreationSetupContext;

impl IntoError<CreateGroupFailure> for GroupCreationSetupContext {
    type Source = GroupSetupError;

    fn into_error(self, source: GroupSetupError) -> CreateGroupFailure {
        use create_group_failure::{KeySelectionSnafu, PreparationSnafu, StoreAccessSnafu};

        match source {
            GroupSetupError::Security { source } => match *source {
                DeliverySecurityError::SecurityStore {
                    source: SecurityStoreError::PermittedKeySelection { source },
                } => KeySelectionSnafu.into_error(source),
                DeliverySecurityError::StoreAccess { source, location }
                | DeliverySecurityError::SecurityStore {
                    source: SecurityStoreError::StoreAccess { source, location },
                } => {
                    log::warn!("Group setup store access failed at {location}: {source}");
                    StoreAccessSnafu.into_error(source)
                }
                DeliverySecurityError::SecurityStore {
                    source: SecurityStoreError::InvalidKeyMaterial { source },
                } => PreparationSnafu {
                    source_classification: source.error_classification(),
                }
                .into_error(source.into()),
                source => PreparationSnafu {
                    source_classification: source.error_classification(),
                }
                .into_error(source.into()),
            },
            GroupSetupError::BuildGroupSetup { source } => PreparationSnafu {
                source_classification: None,
            }
            .into_error(source.into()),
        }
    }
}

/// Add the allocated group ID only when the installation outcome is uncertain.
pub(super) struct GroupCreationInstallContext;

impl IntoError<CreateGroupFailure> for GroupCreationInstallContext {
    type Source = GroupInstallError;

    fn into_error(self, source: GroupInstallError) -> CreateGroupFailure {
        use create_group_failure::{CommitUncertainSnafu, InstallationSnafu, StoreAccessSnafu};

        match source {
            GroupInstallError::StoreGroup {
                group_id,
                source,
                location,
            } => {
                log::warn!(
                    "Store access failed while installing group {group_id} at {location}: {source}"
                );
                StoreAccessSnafu.into_error(source)
            }
            GroupInstallError::CommitGroup {
                group_id,
                source,
                location,
            } => {
                log::warn!(
                    "Commit failed while installing group {group_id} at {location}: {source}"
                );
                CommitUncertainSnafu { group_id }.into_error(source)
            }
            source => InstallationSnafu.into_error(source.into()),
        }
    }
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub(crate) enum GroupInstallError {
    #[snafu(display("Group {group_id} already exists with a different group definition."))]
    ConflictingExistingGroup { group_id: GroupId },
    #[snafu(display("Persisted group registry contains duplicate group {group_id}."))]
    DuplicateStoredGroup { group_id: GroupId },
    #[snafu(display("Group members do not include the local member {local_member}."))]
    InstallMissingLocalMember { local_member: MemberIdentity },
    #[snafu(display(
        "Persisted group {group_id} carried an invalid canonical member set: {source}"
    ))]
    InvalidPersistedMembers {
        group_id: GroupId,
        source: GroupMembersError,
    },
    #[snafu(display(
        "Persisted group {group_id} stored local member {local_member} at index {persisted_local_member_index}, but the canonical member order resolves it to {actual_local_member_index}.",
    ))]
    PersistedLocalMemberIndexMismatch {
        group_id: GroupId,
        local_member: MemberIdentity,
        persisted_local_member_index: MemberIndex,
        actual_local_member_index: MemberIndex,
    },
    #[snafu(display(
        "Persisted group {group_id} stored {persisted_member_count} version-vector members, but the canonical member set has {actual_member_count}.",
    ))]
    PersistedVersionVectorMemberCountMismatch {
        group_id: GroupId,
        persisted_member_count: usize,
        actual_member_count: usize,
    },
    #[snafu(display(
        "Persisted group {group_id} stored a final vector with {final_member_count} members, but the canonical member set has {actual_member_count}."
    ))]
    PersistedFinalVersionVectorMemberCountMismatch {
        group_id: GroupId,
        final_member_count: usize,
        actual_member_count: usize,
    },
    #[snafu(display(
        "Replication-store access failed while installing group {group_id} at {location}: {source}"
    ))]
    StoreGroup {
        group_id: GroupId,
        source: StoreError,
        #[snafu(implicit)]
        location: Location,
    },
    /// The commit returned an error after the live group state was prepared.
    #[snafu(display(
        "Replication-store commit failed while installing group {group_id} at {location}: {source}"
    ))]
    CommitGroup {
        group_id: GroupId,
        source: StoreError,
        #[snafu(implicit)]
        location: Location,
    },
    #[cfg(any(test, feature = "test-support"))]
    #[snafu(display("Test group {group_id} security material could not be prepared: {source}"))]
    TestGroupSecurity {
        group_id: GroupId,
        source: DeliverySecurityError,
    },
}

impl ErrorClassificationSource for GroupInstallError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::StoreGroup { source, .. } | Self::CommitGroup { source, .. } => {
                source.error_classification()
            }
            #[cfg(any(test, feature = "test-support"))]
            Self::TestGroupSecurity { source, .. } => source.error_classification(),
            Self::ConflictingExistingGroup { .. }
            | Self::DuplicateStoredGroup { .. }
            | Self::InstallMissingLocalMember { .. }
            | Self::InvalidPersistedMembers { .. }
            | Self::PersistedLocalMemberIndexMismatch { .. }
            | Self::PersistedVersionVectorMemberCountMismatch { .. }
            | Self::PersistedFinalVersionVectorMemberCountMismatch { .. } => None,
        }
    }
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(super)))]
pub(super) enum RuntimeStartupError {
    #[snafu(display(
        "Replication-store access failed while hydrating runtime state at {location}: {source}"
    ))]
    StoreStartup {
        source: StoreError,
        #[snafu(implicit)]
        location: Location,
    },
    #[snafu(display(
        "Persisted replication group {group_id} could not be rebuilt into the runtime read model: {source}"
    ))]
    InvalidGroup {
        group_id: GroupId,
        #[snafu(source(from(GroupInstallError, Box::new)))]
        source: Box<GroupInstallError>,
    },
    #[snafu(display("Listener rejected one pending group decision replay event: {source}"))]
    ReplayPendingDecision { source: ListenerError },
    #[snafu(display(
        "Pending group activation resume is not implemented; found {activation_count} activation record(s)."
    ))]
    PendingGroupActivationResumeUnsupported { activation_count: usize },
    #[snafu(display("Pending group activation resume failed: {source}"))]
    PendingGroupActivationResume {
        #[snafu(source(from(GroupActivationError, Box::new)))]
        source: Box<GroupActivationError>,
    },
}

impl ErrorClassificationSource for RuntimeStartupError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::StoreStartup { source, .. } => source.error_classification(),
            Self::InvalidGroup { source, .. } => source.error_classification(),
            Self::PendingGroupActivationResume { source } => source.error_classification(),
            Self::ReplayPendingDecision { .. }
            | Self::PendingGroupActivationResumeUnsupported { .. } => None,
        }
    }
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)), module(change_membership))]
pub(crate) enum ChangeGroupMembershipError {
    #[snafu(display("Successor group name must not be empty after trimming."))]
    EmptyGroupName,
    #[snafu(display("A membership change requires a non-nil group id."))]
    NilGroupId,
    #[snafu(display("Group {group_id} is not hosted by this runtime."))]
    UnknownGroup { group_id: GroupId },
    #[snafu(display("Group {group_id} no longer accepts membership changes."))]
    GroupNotWritable { group_id: GroupId },
    #[snafu(display("New group members were invalid: {source}"))]
    InvalidMembers { source: GroupMembersError },
    #[snafu(display("New group members must include the local member {local_member}."))]
    LocalMemberMissing { local_member: MemberIdentity },
    #[snafu(display("Persisted group {group_id} was invalid at {location}: {source}"))]
    InvalidPersistedGroup {
        group_id: GroupId,
        #[snafu(source(from(GroupInstallError, Box::new)))]
        source: Box<GroupInstallError>,
        #[snafu(implicit)]
        location: Location,
    },
    #[snafu(display("Replication-store access failed at {location}: {source}"))]
    StoreAccess {
        source: StoreError,
        #[snafu(implicit)]
        location: Location,
    },
    #[snafu(display("Migration inline snapshot could not project row {row_id}: {source}"))]
    SnapshotRowValue {
        row_id: RowId,
        #[snafu(source(from(InMemoryValueDataError, Box::new)))]
        source: Box<InMemoryValueDataError>,
    },
    #[snafu(display(
        "Migration inline snapshot scan for dataset '{dataset_id}' in group {group_id} did not exhaust in one storage call."
    ))]
    IncompleteInitialSnapshotScan {
        group_id: GroupId,
        dataset_id: DatasetId,
    },
    #[snafu(display("Failed to prepare secure migration bootstrap material: {source}"))]
    Security {
        #[snafu(source(from(DeliverySecurityError, Box::new)))]
        source: Box<DeliverySecurityError>,
    },
    #[snafu(display("Failed to build the migration group-setup runtime message: {source}"))]
    BuildGroupSetup { source: RuntimeMessageError },
    #[snafu(display("Failed to activate locally prepared membership state: {source}"))]
    ActivateGroup {
        #[snafu(source(from(GroupActivationError, Box::new)))]
        source: Box<GroupActivationError>,
    },
    #[snafu(display("Listener rejected one local migration data-change event: {source}"))]
    NotifyListener { source: ListenerError },
}

impl ErrorClassificationSource for ChangeGroupMembershipError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::InvalidPersistedGroup { source, .. } => source.error_classification(),
            Self::StoreAccess { source, .. } => source.error_classification(),
            Self::Security { source } => source.error_classification(),
            Self::ActivateGroup { source } => source.error_classification(),
            Self::EmptyGroupName
            | Self::NilGroupId
            | Self::UnknownGroup { .. }
            | Self::GroupNotWritable { .. }
            | Self::InvalidMembers { .. }
            | Self::LocalMemberMissing { .. }
            | Self::SnapshotRowValue { .. }
            | Self::IncompleteInitialSnapshotScan { .. }
            | Self::BuildGroupSetup { .. }
            | Self::NotifyListener { .. } => None,
        }
    }
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)), module(activation))]
pub(crate) enum GroupActivationError {
    #[snafu(display("Accepted group activation {group_id} has no stored group material."))]
    MissingGroupMaterial { group_id: GroupId },
    #[snafu(display(
        "Accepted group activation {group_id} carries metadata-only snapshot state, which this slice cannot fetch."
    ))]
    UnsupportedInitialSnapshot { group_id: GroupId },
    #[snafu(display("Activation group members were invalid: {source}"))]
    InvalidMembers { source: GroupMembersError },
    #[snafu(display("Activation group members must include the local member {local_member}."))]
    LocalMemberMissing { local_member: MemberIdentity },
    #[snafu(display("Persisted group {group_id} was invalid at {location}: {source}"))]
    InvalidPersistedGroup {
        group_id: GroupId,
        #[snafu(source(from(GroupInstallError, Box::new)))]
        source: Box<GroupInstallError>,
        #[snafu(implicit)]
        location: Location,
    },
    #[snafu(display(
        "Stored group material {group_id} does not match the membership or schema accepted for activation."
    ))]
    ConflictingGroupMaterial { group_id: GroupId },
    #[snafu(display(
        "Migration from group {old_group_id} to group {new_group_id} changes dataset schema definitions."
    ))]
    MigrationSchemaMismatch {
        old_group_id: GroupId,
        new_group_id: GroupId,
    },
    #[snafu(display(
        "Accepted activation snapshot for group {group_id} referenced unknown dataset '{dataset_id}'."
    ))]
    MissingInitialDatasetSchema {
        group_id: GroupId,
        dataset_id: DatasetId,
    },
    #[snafu(display(
        "Accepted activation snapshot for dataset '{dataset_id}' in group {group_id} could not be embedded: {source}"
    ))]
    EmbedInitialRows {
        group_id: GroupId,
        dataset_id: DatasetId,
        source: InitialValueRowsEmbeddingError<Uuid>,
    },
    #[snafu(display("Replication-store access failed at {location}: {source}"))]
    StoreAccess {
        source: StoreError,
        #[snafu(implicit)]
        location: Location,
    },
    #[snafu(display("Activation for group {group_id} failed to commit at {location}: {source}"))]
    Commit {
        group_id: GroupId,
        source: StoreError,
        #[snafu(implicit)]
        location: Location,
    },
    #[snafu(display(
        "Activation for group {group_id} committed, but its listener row transaction could not be opened at {location}: {source}"
    ))]
    PostCommitStoreAccess {
        group_id: GroupId,
        source: StoreError,
        #[snafu(implicit)]
        location: Location,
    },
    #[snafu(display("Failed to install activated group {group_id}: {source}"))]
    InstallGroup {
        group_id: GroupId,
        #[snafu(source(from(GroupInstallError, Box::new)))]
        source: Box<GroupInstallError>,
    },
    #[snafu(display("Failed to close the old migration group: {source}"))]
    CloseOldGroup {
        source: GroupLifecycleTransitionError,
    },
    #[snafu(display("Listener rejected one activation data-change event: {source}"))]
    NotifyListener { source: ListenerError },
}

impl GroupActivationError {
    /// Return whether the runtime component cannot safely continue after this error.
    pub(crate) const fn is_unrecoverable(&self) -> bool {
        matches!(self, Self::PostCommitStoreAccess { .. })
    }
}

impl ErrorClassificationSource for GroupActivationError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::InvalidPersistedGroup { source, .. } | Self::InstallGroup { source, .. } => {
                source.error_classification()
            }
            Self::StoreAccess { source, .. }
            | Self::Commit { source, .. }
            | Self::PostCommitStoreAccess { source, .. } => source.error_classification(),
            Self::MissingGroupMaterial { .. }
            | Self::UnsupportedInitialSnapshot { .. }
            | Self::InvalidMembers { .. }
            | Self::LocalMemberMissing { .. }
            | Self::ConflictingGroupMaterial { .. }
            | Self::MigrationSchemaMismatch { .. }
            | Self::MissingInitialDatasetSchema { .. }
            | Self::EmbedInitialRows { .. }
            | Self::CloseOldGroup { .. }
            | Self::NotifyListener { .. } => None,
        }
    }
}

/// Select the public error for a failed publication check or missing request context.
pub(super) struct PublishContext(PublicationFailure);

impl PublishContext {
    /// Reject a publication request for the given reason.
    pub(super) fn rejected(reason: PublishRejection) -> Self {
        Self(PublicationFailure::Rejected { reason })
    }

    /// Attach the addressed group to a request rejection.
    pub(super) fn group_rejection(group_id: GroupId, reason: PublishGroupRejection) -> Self {
        Self::rejected(PublishRejection::Group { group_id, reason })
    }

    /// Attach the row and field identities to a field rejection.
    pub(super) fn field_rejection(
        row_id: &RowId,
        field_name: String,
        reason: PublishFieldRejection,
    ) -> Self {
        Self::rejected(PublishRejection::Field {
            row_id: row_id.clone(),
            field_name,
            reason,
        })
    }

    /// Identify the group whose local state prevented publication.
    pub(super) fn group_failure(group_id: GroupId, reason: PublishGroupFailure) -> Self {
        Self(PublicationFailure::FailedBeforeCommit {
            reason: PublishFailure::Group { group_id, reason },
        })
    }

    /// Return the selected error after the caller has logged any internal details.
    pub(super) fn build(self) -> PublicationFailure {
        self.0
    }

    /// Return the selected error from a failed Snafu guard.
    pub(super) fn fail<T>(self) -> Result<T, PublicationFailure> {
        Err(self.build())
    }
}

impl IntoError<PublicationFailure> for PublishContext {
    type Source = NoneError;

    fn into_error(self, _: Self::Source) -> PublicationFailure {
        self.build()
    }
}

/// Identifies the group and call site of a summary transaction failure.
#[derive(Debug, Snafu)]
#[snafu(
    visibility(pub(super)),
    display("Summary store access for group {group_id} failed at {location}: {source}")
)]
pub(super) struct SummaryStoreAccessError {
    group_id: GroupId,
    source: StoreError,
    #[snafu(implicit)]
    location: Location,
}

impl From<SummaryStoreAccessError> for SummaryFailure {
    fn from(error: SummaryStoreAccessError) -> Self {
        log::warn!("{error}");
        Self::StoreAccess {
            source: error.source,
        }
    }
}

/// Context for a store operation that failed before the publication attempted commit.
pub(super) struct PublishStoreContext {
    group_id: GroupId,
    /// Runtime call site to report in the internal log.
    location: Location,
}

impl PublishStoreContext {
    /// Record where the store operation is checked for failure.
    #[track_caller]
    pub(super) fn new(group_id: GroupId) -> Self {
        Self {
            group_id,
            location: snafu::location!(),
        }
    }
}

impl IntoError<PublicationFailure> for PublishStoreContext {
    type Source = StoreError;

    fn into_error(self, source: StoreError) -> PublicationFailure {
        let Self { group_id, location } = self;
        log::warn!("Publication store access for group {group_id} failed at {location}: {source}");
        PublicationFailure::FailedBeforeCommit {
            reason: PublishFailure::Store { source },
        }
    }
}

/// Log a row operation failure that callers cannot resolve through the publication API.
#[track_caller]
pub(super) fn publish_internal_failure(
    row_id: &RowId,
    source: impl fmt::Debug,
) -> PublicationFailure {
    let location = snafu::location!();
    log::error!("Publication failed for row {row_id} at {location}: {source:?}");
    PublicationFailure::FailedBeforeCommit {
        reason: PublishFailure::Internal,
    }
}

/// Expose actionable write-base failures and log unexpected preparation failures.
#[track_caller]
pub(super) fn publish_mutation_failure(
    row_id: &RowId,
    source: OperationError,
) -> PublicationFailure {
    use PublishFieldRejection as Field;

    let (field_name, build_reason): (&String, fn(BoxedError) -> Field) = match &source {
        OperationError::BackwardFiniteStateTransition { field_name, .. } => {
            (field_name, |source| Field::BackwardFiniteStateTransition {
                source,
            })
        }
        OperationError::LosingTotalOrderRegisterWrite { field_name, .. } => {
            (field_name, |source| Field::LosingTotalOrderRegisterWrite {
                source,
            })
        }
        OperationError::DecreasingMonotonicCounter { field_name, .. } => (field_name, |source| {
            Field::DecreasingMonotonicCounter { source }
        }),
        OperationError::ModifyDeletedRow { .. } => {
            return PublicationFailure::Rejected {
                reason: PublishRejection::ModifyDeletedRow {
                    row_id: row_id.clone(),
                },
            };
        }
        OperationError::SchemaValue {
            source: SchemaValueError::MissingField { field_name },
        } => {
            return PublishContext::field_rejection(
                row_id,
                field_name.clone(),
                Field::MissingField,
            )
            .build();
        }
        OperationError::SchemaValue {
            source:
                SchemaValueError::InvalidOperationFieldValue {
                    field_name,
                    source: DataModelValueError::FiniteStateValueNotInSchema,
                },
        } => (field_name, |source| Field::InvalidFieldValue { source }),
        _ => return publish_internal_failure(row_id, source),
    };
    let field_name = field_name.clone();
    PublishContext::field_rejection(row_id, field_name, build_reason(source.into())).build()
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)), module(replay))]
pub(crate) enum ReplayError {
    /// Requested historical frontier has a different group member count.
    #[snafu(display(
        "Replay for group {group_id} expected {expected} target versions, but received {actual}."
    ))]
    InvalidTargetVersions {
        group_id: GroupId,
        expected: usize,
        actual: usize,
    },
    /// A stored update has a producer or causal frontier outside this group.
    #[snafu(display(
        "Replay for group {group_id} found invalid causal metadata in update {update_id}."
    ))]
    InvalidUpdateDependencies {
        group_id: GroupId,
        update_id: UpdateId,
    },
    #[snafu(display(
        "Replay for group {group_id} could not resolve a causal order up to the target read token."
    ))]
    Incomplete { group_id: GroupId },
    /// A scheduled update disappeared from the same store transaction.
    #[snafu(display("Replay for group {group_id} could not load scheduled update {update_id}."))]
    MissingUpdate {
        group_id: GroupId,
        update_id: UpdateId,
    },
    /// An exact lookup disagreed with the selected applied update's identity or causal position.
    #[snafu(display("Replay loaded inconsistent update metadata: {mismatch}."))]
    MismatchedUpdate { mismatch: Box<ExactUpdateMismatch> },
    #[snafu(display("Decoding replay operation for dataset '{dataset_id}' failed: {source}"))]
    DecodeOperation {
        dataset_id: DatasetId,
        source: OperationCodecError,
    },
    #[snafu(display("Applying replay operation for row {row_id} failed: {source}"))]
    ApplyOperation {
        row_id: RowId,
        source: OperationError,
    },
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)), module(inbound))]
pub(crate) enum InboundDeliveryError {
    #[snafu(display("Failed to decode inbound runtime message: {source}"))]
    DecodeMessage { source: RuntimeMessageError },
    #[snafu(display("Inbound group setup failed security checks: {source}"))]
    GroupSetupSecurity {
        #[snafu(source(from(DeliverySecurityError, Box::new)))]
        source: Box<DeliverySecurityError>,
    },
    #[snafu(display("Inbound migration acceptance failed: {source}"))]
    AcceptMigration {
        #[snafu(source(from(AcceptMigrationError, Box::new)))]
        source: Box<AcceptMigrationError>,
    },
    #[snafu(display("Reliable delivery unexpectedly carried a group-broadcast update message."))]
    UnexpectedReliableMessage,
    #[snafu(display(
        "Reliable envelope group {envelope_group_id} did not match runtime message scope {message_group_id}."
    ))]
    ReliableMessageGroupMismatch {
        envelope_group_id: GroupId,
        message_group_id: GroupId,
    },
    #[snafu(display(
        "Reliable runtime message for group {message_group_id} arrived without group scope."
    ))]
    ReliableMessageMissingGroupScope { message_group_id: GroupId },
    #[snafu(display("Group broadcast unexpectedly carried a reliable pending-group message."))]
    UnexpectedGroupMessage,
    #[snafu(display("Inbound group setup carried an invalid group member set: {source}"))]
    InvalidGroupSetupMembers { source: GroupMembersError },
    #[snafu(display(
        "Inbound group setup for group {group_id} did not include the local member {local_member}.",
    ))]
    GroupSetupMissingLocalMember {
        group_id: GroupId,
        local_member: MemberIdentity,
    },
    #[snafu(display(
        "Inbound group setup for group {group_id} was signed by {sender}, which is not a group member.",
    ))]
    GroupSetupSenderNotInGroup {
        group_id: GroupId,
        sender: MemberIdentity,
    },
    #[snafu(display(
        "Inbound group setup for group {group_id} was signed by {sender} at member index {sender_index:?}, but new group creators must occupy member index 0.",
    ))]
    GroupSetupSenderNotFirstMember {
        group_id: GroupId,
        sender: MemberIdentity,
        sender_index: Option<MemberIndex>,
    },
    #[snafu(display("Failed to reconcile inbound group setup {group_id} locally: {source}"))]
    InstallGroupSetup {
        group_id: GroupId,
        #[snafu(source(from(GroupInstallError, Box::new)))]
        source: Box<GroupInstallError>,
    },
    #[snafu(display("Failed to complete the processed promise for group {group_id}: {source}"))]
    CompleteProcessedPromise {
        group_id: GroupId,
        source: PromiseErr,
    },
    #[snafu(display("Inbound update targeted unknown hosted group {group_id}."))]
    UnknownHostedGroup { group_id: GroupId },
    #[snafu(display(
        "Inbound migration from group {old_group_id} to group {new_group_id} changes dataset schema definitions."
    ))]
    MigrationSchemaMismatch {
        old_group_id: GroupId,
        new_group_id: GroupId,
    },
    #[snafu(display("Inbound pending group work carried an invalid group member set: {source}"))]
    InvalidPendingGroupMembers { source: GroupMembersError },
    #[snafu(display(
        "Inbound pending group work for group {group_id} did not include the local member {local_member}."
    ))]
    PendingGroupMissingLocalMember {
        group_id: GroupId,
        local_member: MemberIdentity,
    },
    #[snafu(display("Persisted group {group_id} was invalid at {location}: {source}"))]
    InvalidPersistedGroup {
        group_id: GroupId,
        #[snafu(source(from(GroupInstallError, Box::new)))]
        source: Box<GroupInstallError>,
        #[snafu(implicit)]
        location: Location,
    },
    #[snafu(display("Replication-store access failed at {location}: {source}"))]
    StoreAccess {
        source: StoreError,
        #[snafu(implicit)]
        location: Location,
    },
    #[snafu(display(
        "No schema was available for inbound dataset '{dataset_id}' in group {group_id}."
    ))]
    MissingDatasetSchema {
        group_id: GroupId,
        dataset_id: DatasetId,
    },
    /// A dataset identifier from a projected update could not be converted.
    #[snafu(display(
        "Could not convert dataset id {dataset} from update {update} in group {group}: {source}"
    ))]
    InvalidProjectedDatasetId {
        group: GroupId,
        update: UpdateId,
        dataset: String,
        source: crate::api::DatasetIdError,
    },
    /// A scheduled update was absent from the same transaction's projected scan or exact lookup.
    #[snafu(display("Scheduled update {update_id} in group {group_id} disappeared from storage."))]
    MissingScheduledUpdate {
        group_id: GroupId,
        update_id: UpdateId,
    },
    /// An exact lookup disagreed with the scheduling projection or was already applied.
    #[snafu(display("Scheduled update lookup returned inconsistent metadata: {mismatch}."))]
    MismatchedScheduledUpdate { mismatch: Box<ExactUpdateMismatch> },
    #[snafu(display(
        "Inbound update for group {group_id} came from sender {sender}, which is not a group member.",
    ))]
    UpdateSenderNotInGroup {
        group_id: GroupId,
        sender: MemberIdentity,
    },
    #[snafu(display(
        "Inbound update for group {group_id} claimed sender index {actual_index}, but sender {sender} is canonically at {expected_index}.",
    ))]
    UpdateSenderIndexMismatch {
        group_id: GroupId,
        sender: MemberIdentity,
        expected_index: MemberIndex,
        actual_index: MemberIndex,
    },
    #[snafu(display(
        "Inbound update for group {group_id} claimed producer index {producer_index}, which is outside the group member range.",
    ))]
    UpdateProducerIndexNotInGroup {
        group_id: GroupId,
        producer_index: MemberIndex,
    },
    #[snafu(display(
        "Inbound update {update_id} for group {group_id} carried read versions that already include producer version {producer_read_version}.",
    ))]
    SelfDependentReadVersions {
        group_id: GroupId,
        update_id: UpdateId,
        producer_read_version: u64,
    },
    #[snafu(display(
        "Persisted inbound update collision in group {group}: update id {update} already exists with a different payload.",
    ))]
    ConflictingPersistedUpdate { group: GroupId, update: UpdateId },
    #[snafu(display(
        "Inbound update {update} for group {group} carried a schema operation for dataset '{dataset}' with change id {operation_change}.",
    ))]
    UpdateOperationIdMismatch {
        group: GroupId,
        update: UpdateId,
        dataset: DatasetId,
        operation_change: UpdateId,
    },
    #[snafu(display(
        "Failed to decode inbound schema operation for dataset '{dataset_id}': {source}"
    ))]
    DecodeSchemaOperation {
        dataset_id: DatasetId,
        source: OperationCodecError,
    },
    #[snafu(display("Applying inbound mutation for row {row_id} failed: {source}"))]
    ApplyInboundMutation {
        row_id: RowId,
        source: OperationError,
    },
    #[snafu(display("Inbound pending group activation failed: {source}"))]
    PendingGroupActivation {
        #[snafu(source(from(GroupActivationError, Box::new)))]
        source: Box<GroupActivationError>,
    },
    #[snafu(display("Listener rejected one inbound pending group decision event: {source}"))]
    NotifyPendingGroupDecision { source: ListenerError },
    #[snafu(display("Listener rejected one inbound data-change event: {source}"))]
    NotifyListener { source: ListenerError },
}

impl ErrorClassificationSource for InboundDeliveryError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::GroupSetupSecurity { source } => source.error_classification(),
            Self::AcceptMigration { source } => source.error_classification(),
            Self::InstallGroupSetup { source, .. } | Self::InvalidPersistedGroup { source, .. } => {
                source.error_classification()
            }
            Self::StoreAccess { source, .. } => source.error_classification(),
            Self::PendingGroupActivation { source } => source.error_classification(),
            Self::DecodeMessage { .. }
            | Self::UnexpectedReliableMessage
            | Self::ReliableMessageGroupMismatch { .. }
            | Self::ReliableMessageMissingGroupScope { .. }
            | Self::UnexpectedGroupMessage
            | Self::InvalidGroupSetupMembers { .. }
            | Self::GroupSetupMissingLocalMember { .. }
            | Self::GroupSetupSenderNotInGroup { .. }
            | Self::GroupSetupSenderNotFirstMember { .. }
            | Self::UnknownHostedGroup { .. }
            | Self::MigrationSchemaMismatch { .. }
            | Self::InvalidPendingGroupMembers { .. }
            | Self::PendingGroupMissingLocalMember { .. }
            | Self::MissingDatasetSchema { .. }
            | Self::InvalidProjectedDatasetId { .. }
            | Self::MissingScheduledUpdate { .. }
            | Self::MismatchedScheduledUpdate { .. }
            | Self::UpdateSenderNotInGroup { .. }
            | Self::UpdateSenderIndexMismatch { .. }
            | Self::UpdateProducerIndexNotInGroup { .. }
            | Self::SelfDependentReadVersions { .. }
            | Self::ConflictingPersistedUpdate { .. }
            | Self::UpdateOperationIdMismatch { .. }
            | Self::DecodeSchemaOperation { .. }
            | Self::ApplyInboundMutation { .. }
            | Self::CompleteProcessedPromise { .. }
            | Self::NotifyPendingGroupDecision { .. }
            | Self::NotifyListener { .. } => None,
        }
    }
}

impl InboundDeliveryError {
    /// Return whether the runtime component cannot safely continue after this error.
    pub(crate) fn is_unrecoverable(&self) -> bool {
        matches!(
            self,
            Self::PendingGroupActivation { source }
                if source.is_unrecoverable()
        )
    }

    pub(crate) fn failure_action(&self) -> InboundFailureAction {
        match self {
            Self::StoreAccess { .. }
            | Self::InvalidPersistedGroup { .. }
            | Self::InstallGroupSetup { .. }
            | Self::AcceptMigration { .. }
            | Self::PendingGroupActivation { .. }
            | Self::CompleteProcessedPromise { .. }
            | Self::NotifyPendingGroupDecision { .. }
            | Self::NotifyListener { .. }
            | Self::MissingScheduledUpdate { .. }
            | Self::MismatchedScheduledUpdate { .. } => InboundFailureAction::Fatal,
            Self::DecodeMessage { .. }
            | Self::GroupSetupSecurity { .. }
            | Self::UnexpectedReliableMessage
            | Self::ReliableMessageGroupMismatch { .. }
            | Self::ReliableMessageMissingGroupScope { .. }
            | Self::UnexpectedGroupMessage
            | Self::InvalidGroupSetupMembers { .. }
            | Self::GroupSetupMissingLocalMember { .. }
            | Self::GroupSetupSenderNotInGroup { .. }
            | Self::GroupSetupSenderNotFirstMember { .. }
            | Self::UnknownHostedGroup { .. }
            | Self::MigrationSchemaMismatch { .. }
            | Self::InvalidPendingGroupMembers { .. }
            | Self::PendingGroupMissingLocalMember { .. }
            | Self::MissingDatasetSchema { .. }
            | Self::InvalidProjectedDatasetId { .. }
            | Self::UpdateSenderNotInGroup { .. }
            | Self::UpdateSenderIndexMismatch { .. }
            | Self::UpdateProducerIndexNotInGroup { .. }
            | Self::SelfDependentReadVersions { .. }
            | Self::ConflictingPersistedUpdate { .. }
            | Self::UpdateOperationIdMismatch { .. }
            | Self::DecodeSchemaOperation { .. }
            | Self::ApplyInboundMutation { .. } => InboundFailureAction::Drop,
        }
    }
}

/// Runtime action selected after classifying an inbound delivery failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum InboundFailureAction {
    /// Ignore the offending delivery without applying it.
    Drop,
    /// Treat the failure as a component fault and let Kompact supervision handle it.
    Fatal,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{ErrorClass, ErrorOperation, ErrorResolution, ErrorScope, STORE_UNKNOWN};

    /// Build one classified store error for wrapper-delegation tests.
    fn test_store_error() -> StoreError {
        let classification = STORE_UNKNOWN
            .with_scope(ErrorScope::Connection)
            .with_class(ErrorClass::Unavailable)
            .with_resolution(ErrorResolution::WaitForResume);
        StoreError::new(
            classification,
            std::io::Error::other("injected runtime store failure"),
        )
    }

    #[test]
    fn group_setup_preserves_store_classification_for_creation_and_membership_change() {
        let setup_error = || {
            Err::<(), _>(test_store_error())
                .context(crate::delivery::security::StoreAccessSnafu)
                .expect_err("injected store failure should remain an error")
        };
        let create_error = Err::<(), _>(setup_error())
            .context(group_setup_error::SecuritySnafu)
            .context(GroupCreationSetupContext)
            .expect_err("group creation should preserve the store failure");
        let membership_error = Err::<(), _>(setup_error())
            .context(group_setup_error::SecuritySnafu)
            .map_err(ChangeGroupMembershipError::from)
            .expect_err("membership change should preserve the store failure");
        let store_classification = test_store_error().classification();

        assert!(
            matches!(&create_error, CreateGroupFailure::StoreAccess { source } if
                source.classification() == store_classification
            )
        );
        assert_eq!(
            create_error.error_classification(),
            Some(store_classification.with_operation(ErrorOperation::CreateGroup))
        );
        assert_eq!(
            membership_error.error_classification(),
            Some(store_classification)
        );
    }

    #[test]
    fn publication_handles_unclassified_write_base_error_conservatively() {
        let row_id = RowId {
            group_id: GroupId(Uuid::from_u128(1)),
            dataset_id: "docs".parse().expect("dataset identifier should be valid"),
            row_key: crate::api::RowKey(Uuid::from_u128(2)),
        };
        let error = publish_mutation_failure(
            &row_id,
            OperationError::UnsupportedOperationVariant {
                explanation: "unclassified operation failure".into(),
                location: std::panic::Location::caller(),
            },
        );
        assert_eq!(
            error.error_classification(),
            Some(ErrorClassification::UNKNOWN.with_operation(ErrorOperation::Publish))
        );
        assert!(matches!(
            error,
            PublicationFailure::FailedBeforeCommit {
                reason: PublishFailure::Internal,
            }
        ));
    }
}

use crate::{
    api::{
        ChangeGroupMembershipFailure,
        CommitStatus,
        CreateGroupFailure,
        DatasetId,
        ErrorClassification,
        ErrorClassificationSource,
        GroupDecisionError,
        ListenerError,
        MigrationId,
        PendingGroupWorkKey,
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
        change_group_membership_failure,
        create_group_failure,
        security::PermittedKeySelectionFailure,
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
    OperationError,
    schema::datamodel::{DataModelValueError, InitialValueRowsEmbeddingError, SchemaValueError},
};
use flotsync_messages::codecs::datamodel::OperationCodecError;
use flotsync_utils::NonOwningPhantomData;
use kompact::prelude::PromiseErr;
use snafu::{IntoError, Location, NoneError, prelude::*};
use std::{fmt, marker::PhantomData};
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
    #[snafu(display(
        "Replication-store access failed while accepting migration at {location}: {source}"
    ))]
    StoreAccess {
        source: StoreError,
        #[snafu(implicit)]
        location: Location,
    },
    #[snafu(display("Old-group lifecycle rejected migration acceptance: {source}"))]
    Lifecycle {
        source: GroupLifecycleTransitionError,
    },
}

impl ErrorClassificationSource for AcceptMigrationError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::StoreAccess { source, .. } => source.error_classification(),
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

/// Translate shared bootstrap errors while exposing actionable sources to creation callers.
pub(super) struct GroupCreationSetupContext;

impl IntoError<CreateGroupFailure> for GroupCreationSetupContext {
    type Source = GroupSetupError;

    fn into_error(self, source: GroupSetupError) -> CreateGroupFailure {
        use create_group_failure::{KeySelectionSnafu, PreparationSnafu, StoreAccessSnafu};

        match source.into_api_cause() {
            GroupSetupCause::KeySelection(source) => KeySelectionSnafu.into_error(source),
            GroupSetupCause::StoreAccess(source) => StoreAccessSnafu.into_error(source),
            GroupSetupCause::Preparation {
                source_classification,
                source,
            } => PreparationSnafu {
                source_classification,
            }
            .into_error(source),
        }
    }
}

/// Expose the causes of bootstrap preparation failures to membership replacement callers.
pub(super) struct MembershipSetupContext;

impl IntoError<ChangeGroupMembershipFailure> for MembershipSetupContext {
    type Source = GroupSetupError;

    fn into_error(self, source: GroupSetupError) -> ChangeGroupMembershipFailure {
        use change_group_membership_failure::{
            KeySelectionSnafu,
            PreparationSnafu,
            StoreAccessSnafu,
        };

        match source.into_api_cause() {
            GroupSetupCause::KeySelection(source) => KeySelectionSnafu.into_error(source),
            GroupSetupCause::StoreAccess(source) => StoreAccessSnafu.into_error(source),
            GroupSetupCause::Preparation {
                source_classification,
                source,
            } => PreparationSnafu {
                source_classification,
            }
            .into_error(source),
        }
    }
}

impl GroupSetupError {
    /// Separate actionable sources from diagnostic failures common to group setup operations.
    fn into_api_cause(self) -> GroupSetupCause {
        match self {
            Self::Security { source } => match *source {
                DeliverySecurityError::SecurityStore {
                    source: SecurityStoreError::PermittedKeySelection { source },
                } => GroupSetupCause::KeySelection(source),
                DeliverySecurityError::StoreAccess { source, location }
                | DeliverySecurityError::SecurityStore {
                    source: SecurityStoreError::StoreAccess { source, location },
                } => {
                    log::warn!("Group setup store access failed at {location}: {source}");
                    GroupSetupCause::StoreAccess(source)
                }
                DeliverySecurityError::SecurityStore {
                    source: SecurityStoreError::InvalidKeyMaterial { source },
                } => GroupSetupCause::Preparation {
                    source_classification: source.error_classification(),
                    source: source.into(),
                },
                source => GroupSetupCause::Preparation {
                    source_classification: source.error_classification(),
                    source: source.into(),
                },
            },
            Self::BuildGroupSetup { source } => GroupSetupCause::Preparation {
                source_classification: None,
                source: source.into(),
            },
        }
    }
}

/// Carries the shared causes selected for a public group setup operation.
enum GroupSetupCause {
    /// Policy could not select a permitted member key.
    KeySelection(PermittedKeySelectionFailure),
    /// Access to setup data in the store failed.
    StoreAccess(StoreError),
    /// The setup could not be prepared for another reason.
    Preparation {
        /// This is the source's recovery advice, or `None` if it supplies no classification.
        source_classification: Option<ErrorClassification>,
        source: BoxedError,
    },
}

/// Attach available source advice to an error before acceptance is committed.
pub(super) struct MembershipPreparationContext<E> {
    /// This selects the source type supplied by the operation.
    source: NonOwningPhantomData<E>,
}

impl<E> MembershipPreparationContext<E> {
    /// Select the available recovery advice from the source.
    pub(super) const fn new() -> Self {
        Self {
            source: PhantomData,
        }
    }
}

impl<E> IntoError<ChangeGroupMembershipFailure> for MembershipPreparationContext<E>
where
    E: ErrorClassificationSource + Into<BoxedError>,
{
    type Source = E;

    fn into_error(self, source: E) -> ChangeGroupMembershipFailure {
        change_group_membership_failure::PreparationSnafu {
            source_classification: source.error_classification(),
        }
        .into_error(source.into())
    }
}

/// Translate store and group state errors that occur while accepting a replacement.
pub(super) struct MembershipAcceptanceContext;

impl IntoError<ChangeGroupMembershipFailure> for MembershipAcceptanceContext {
    type Source = AcceptMigrationError;

    fn into_error(self, source: AcceptMigrationError) -> ChangeGroupMembershipFailure {
        use change_group_membership_failure::{
            GroupNotWritableSnafu,
            StoreAccessSnafu,
            UnknownGroupSnafu,
        };

        match source {
            AcceptMigrationError::StoreAccess { source, location } => {
                log_membership_store_failure(&source, location);
                StoreAccessSnafu.into_error(source)
            }
            AcceptMigrationError::Lifecycle {
                source: GroupLifecycleTransitionError::UnknownGroup { group_id },
            } => UnknownGroupSnafu { group_id }.build(),
            AcceptMigrationError::Lifecycle {
                source: GroupLifecycleTransitionError::NotOpen { group_id, .. },
            } => GroupNotWritableSnafu { group_id }.build(),
            source @ AcceptMigrationError::Lifecycle { .. } => {
                MembershipPreparationContext::new().into_error(source)
            }
        }
    }
}

/// Preserve the accepted replacement ID and distinguish an unconfirmed activation commit.
pub(super) struct MembershipActivationContext {
    /// This identifies the accepted replacement whose activation failed.
    pub(super) migration_id: MigrationId,
}

impl IntoError<ChangeGroupMembershipFailure> for MembershipActivationContext {
    type Source = GroupActivationError;

    fn into_error(self, source: GroupActivationError) -> ChangeGroupMembershipFailure {
        let commit_status = source.commit_status();
        let source_classification = source.error_classification();
        let source: BoxedError = match source {
            GroupActivationError::StoreAccess { source, location }
            | GroupActivationError::Commit {
                source, location, ..
            } => {
                log_membership_store_failure(&source, location);
                source.into()
            }
            GroupActivationError::InvalidPersistedGroup {
                group_id,
                source,
                location,
            } => {
                log::warn!("Persisted group {group_id} was invalid at {location}: {source}");
                source
            }
            source => source.into(),
        };
        change_group_membership_failure::ActivationSnafu {
            migration_id: self.migration_id,
            commit_status,
            source_classification,
        }
        .into_error(source)
    }
}

/// Classify a store failure while preparing or accepting a replacement.
pub(super) struct MembershipStoreContext {
    /// This identifies the replacement when its acceptance commit outcome is unresolved.
    migration_id: Option<MigrationId>,
    /// This identifies the internal call site that encountered the failure.
    location: Location,
}

impl MembershipStoreContext {
    /// Record a call site where acceptance has not committed.
    #[track_caller]
    pub(super) fn before_commit() -> Self {
        Self {
            migration_id: None,
            location: snafu::location!(),
        }
    }

    /// Record the acceptance commit call site and the ID that may have been accepted.
    #[track_caller]
    pub(super) fn acceptance_commit(migration_id: MigrationId) -> Self {
        Self {
            migration_id: Some(migration_id),
            location: snafu::location!(),
        }
    }
}

impl IntoError<ChangeGroupMembershipFailure> for MembershipStoreContext {
    type Source = StoreError;

    fn into_error(self, source: StoreError) -> ChangeGroupMembershipFailure {
        use change_group_membership_failure::{AcceptanceUncertainSnafu, StoreAccessSnafu};

        log_membership_store_failure(&source, self.location);
        match self.migration_id {
            Some(migration_id) => AcceptanceUncertainSnafu { migration_id }.into_error(source),
            None => StoreAccessSnafu.into_error(source),
        }
    }
}

/// Record an underlying membership replacement store fault at its runtime call site.
fn log_membership_store_failure(source: &StoreError, location: Location) {
    log::warn!("Membership replacement store access failed at {location}: {source}");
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

/// Report an opening failure for a group that already committed.
pub(super) struct GroupDistributionOpeningContext {
    /// Identifies the committed group whose opening failed or could not be confirmed.
    pub(super) group_id: GroupId,
}

impl IntoError<CreateGroupFailure> for GroupDistributionOpeningContext {
    type Source = GroupInstallError;

    fn into_error(self, source: GroupInstallError) -> CreateGroupFailure {
        use create_group_failure::{
            OpeningCommitUncertainSnafu,
            OpeningInstallationSnafu,
            OpeningStoreAccessSnafu,
        };

        match source {
            GroupInstallError::StoreGroup {
                group_id,
                source,
                location,
            } => {
                log::warn!(
                    "Store access failed while opening group {group_id} at {location}: {source}"
                );
                OpeningStoreAccessSnafu { group_id }.into_error(source)
            }
            GroupInstallError::CommitGroup {
                group_id,
                source,
                location,
            } => {
                log::warn!("Commit failed while opening group {group_id} at {location}: {source}");
                OpeningCommitUncertainSnafu { group_id }.into_error(source)
            }
            source => OpeningInstallationSnafu {
                group_id: self.group_id,
            }
            .into_error(source.into()),
        }
    }
}

/// Report a failure while opening the successor of an accepted replacement.
pub(super) struct MembershipDistributionOpeningContext {
    /// This identifies the replacement whose opening failed or could not be confirmed.
    pub(super) migration_id: MigrationId,
}

impl IntoError<ChangeGroupMembershipFailure> for MembershipDistributionOpeningContext {
    type Source = GroupInstallError;

    fn into_error(self, source: GroupInstallError) -> ChangeGroupMembershipFailure {
        use change_group_membership_failure::{
            OpeningInstallationSnafu,
            OpeningStoreAccessSnafu,
            OpeningUncertainSnafu,
        };

        let migration_id = self.migration_id;
        match source {
            GroupInstallError::StoreGroup {
                source, location, ..
            } => {
                log_membership_store_failure(&source, location);
                OpeningStoreAccessSnafu { migration_id }.into_error(source)
            }
            GroupInstallError::CommitGroup {
                source, location, ..
            } => {
                log_membership_store_failure(&source, location);
                OpeningUncertainSnafu { migration_id }.into_error(source)
            }
            source => OpeningInstallationSnafu { migration_id }.into_error(source.into()),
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
    /// The store omitted the active group the runtime expected to install in its live state.
    #[snafu(display("The active group records omit installed group {group_id}."))]
    MissingInstalledGroup {
        /// Identifies the active group expected to be present.
        group_id: GroupId,
    },
    /// The stored group or its setup work did not match the expected distribution checkpoint.
    #[snafu(display(
        "The store has an unexpected distribution checkpoint for group {group_id} at {location}."
    ))]
    InconsistentDistribution {
        /// Identifies the target of the distribution.
        group_id: GroupId,
        /// Identifies the validation call site that found the unexpected checkpoint.
        #[snafu(implicit)]
        location: snafu::Location,
    },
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
        #[snafu(source(from(DeliverySecurityError, Box::new)))]
        source: Box<DeliverySecurityError>,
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
            | Self::MissingInstalledGroup { .. }
            | Self::InconsistentDistribution { .. }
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
    /// The runtime could not classify stored undecided work under the current policy.
    #[snafu(display(
        "Could not classify pending group decision {key:?} on startup at {location}: {source}"
    ))]
    PendingGroupPolicy {
        /// Identifies the unresolved work being classified.
        key: PendingGroupWorkKey,
        #[snafu(source(from(InboundDeliveryError, Box::new)))]
        source: Box<InboundDeliveryError>,
        #[snafu(implicit)]
        location: Location,
    },
    /// Applying the policy failed or the commit outcome is uncertain.
    #[snafu(display(
        "Could not apply policy to pending group decision {key:?} on startup at {location}: {source}"
    ))]
    PendingGroupResolution {
        /// Identifies the work whose resolution transaction failed.
        key: PendingGroupWorkKey,
        #[snafu(source(from(GroupDecisionError, Box::new)))]
        source: Box<GroupDecisionError>,
        #[snafu(implicit)]
        location: Location,
    },
    /// The listener failed while handling the invitation replay event.
    #[snafu(display(
        "Listener failed while handling pending group decision {key:?} on startup at {location}: {source}"
    ))]
    ReplayPendingDecision {
        /// Identifies the invitation the listener was asked to resolve.
        key: PendingGroupWorkKey,
        source: ListenerError,
        #[snafu(implicit)]
        location: Location,
    },
    /// The listener failed while handling the replay event for one source group's proposals.
    #[snafu(display(
        "Listener failed while handling pending migration proposals for group {old_group_id} on startup at {location}: {source}"
    ))]
    ReplayPendingMigrationProposals {
        /// Identifies the group that each proposal would replace.
        old_group_id: GroupId,
        source: ListenerError,
        #[snafu(implicit)]
        location: Location,
    },
    /// The runtime could not finish activation or notify the listener about it.
    #[snafu(display(
        "Could not resume accepted group activation {key:?} on startup at {location}: {source}"
    ))]
    PendingGroupActivationResume {
        /// Identifies the accepted work being activated.
        key: PendingGroupWorkKey,
        #[snafu(source(from(GroupActivationError, Box::new)))]
        source: Box<GroupActivationError>,
        #[snafu(implicit)]
        location: Location,
    },
}

impl ErrorClassificationSource for RuntimeStartupError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::StoreStartup { source, .. } => source.error_classification(),
            Self::InvalidGroup { source, .. } => source.error_classification(),
            Self::PendingGroupPolicy { source, .. } => source.error_classification(),
            Self::PendingGroupResolution { source, .. } => source.error_classification(),
            Self::PendingGroupActivationResume { source, .. } => source.error_classification(),
            Self::ReplayPendingDecision { .. } | Self::ReplayPendingMigrationProposals { .. } => {
                None
            }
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

    /// Return the commit status of an activation failure reported before post-commit work.
    pub(super) const fn commit_status(&self) -> CommitStatus {
        if matches!(self, Self::Commit { .. }) {
            CommitStatus::Uncertain
        } else {
            CommitStatus::NotAttempted
        }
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
            .context(MembershipSetupContext)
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
            Some(store_classification.with_operation(ErrorOperation::ChangeGroupMembership))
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

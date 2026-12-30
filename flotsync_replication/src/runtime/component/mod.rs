//! Main replication runtime component and its group, update, and API workflows.

use super::{
    DEFAULT_GROUP_DISTRIBUTION_RETRY_DELAY,
    DEFAULT_MAX_INLINE_BOOTSTRAP_PUBLIC_KEY_BUNDLES,
    catch_up_manager::{
        CatchUpManagerMessage,
        NeedVersions,
        ObservedAvailable,
        subtract_available_ranges,
    },
    config_keys,
    errors::{
        AcceptMigrationError,
        CommitGroupSnafu,
        ConflictingExistingGroupSnafu,
        GroupActivationError,
        GroupCreationInstallContext,
        GroupCreationSetupContext,
        GroupDistributionOpeningContext,
        GroupInstallError,
        GroupLifecycleTransitionError,
        GroupSetupError,
        InboundDeliveryError,
        InboundFailureAction,
        InconsistentDistributionSnafu,
        MembershipAcceptanceContext,
        MembershipActivationContext,
        MembershipDistributionOpeningContext,
        MembershipPreparationContext,
        MembershipSetupContext,
        MembershipStoreContext,
        MissingInstalledGroupSnafu,
        PendingGroupActivationResumeSnafu,
        PendingGroupPolicySnafu,
        PendingGroupResolutionSnafu,
        PublishContext,
        PublishStoreContext,
        ReplayPendingDecisionSnafu,
        ReplayPendingMigrationProposalsSnafu,
        RuntimeStartupError,
        StoreGroupSnafu,
        StoreStartupSnafu,
        SummaryStoreAccessSnafu,
        accept_migration,
        activation,
        group_lifecycle,
        group_setup_error,
        inbound,
    },
    group_state::{RuntimeGroupStateSnapshot, SharedGroupState},
    in_memory::{
        LoadedGroupMeta,
        PendingUpdateSet,
        PreparedLocalChanges,
        TouchedGroupRows,
        apply_one_update,
        collect_group_row_scope,
        load_ready_row_scope,
        load_scheduled_pending_update,
        load_update_dependencies,
        validate_inbound_update_read_versions,
        validate_update_mapping,
    },
    pending_group,
    replay,
    reply_api,
    summary_request_manager::{SummaryRequestManagerMessage, validate_summary_membership},
};
#[cfg(any(test, feature = "test-support"))]
use crate::test_support::{test_group_key, test_group_member_keys};
use crate::{
    MAX_VERSION_VALUE,
    api::{
        ApiError,
        BatchProvider,
        ChangeGroupMembershipError,
        ChangeGroupMembershipFailure,
        ChangeGroupMembershipRequest,
        CommitStatus,
        CreateGroupError,
        CreateGroupFailure,
        CreateGroupRequest,
        DataChangeLineage,
        DataChangeReadPosition,
        DatasetId,
        DatasetRowStatePatch,
        DatasetRowStateWrite,
        DatasetUpdateRecord,
        EncryptedGroupSecurityMaterial,
        GroupActivationMode,
        GroupDatasetSchemaRef,
        GroupDecisionError,
        GroupDecisionFailure,
        GroupInvitation,
        GroupInvitationResponder,
        GroupMemberKeys,
        GroupMigrationPolicy,
        GroupNameUpdate,
        GroupReadToken,
        GroupSchema,
        InitialSnapshot,
        ListenerError,
        MemberKeyId,
        MigrationCandidateProposal,
        MigrationId,
        MigrationProposal,
        MigrationProposalResponder,
        OwnedPageBatchInput,
        PageCursor,
        PendingGroupActivationRecord,
        PendingGroupDecisionRecord,
        PendingGroupWorkKey,
        PolicyDecision,
        ProviderExternalSnafu,
        PublicationFailure,
        PublishChangesRequest,
        PublishError,
        PublishGroupFailure,
        PublishGroupRejection,
        PublishReceipt,
        PublishUncertainty,
        RejectionReason,
        ReplicationConfig,
        ReplicationEvent,
        ReplicationEventListener,
        ReplicationGroupLifecycle,
        ReplicationGroupMaterialRecord,
        ReplicationGroupRecord,
        ReplicationGroupSnapshot,
        ReplicationGroupView,
        ReplicationStore,
        ReplicationStoreReadTransaction,
        ReplicationStoreTransaction,
        ReplicationUpdateFilter,
        ReplicationUpdateRecord,
        ReplicationUpdatesQuery,
        RowChange,
        RowId,
        RowKey,
        RowMutation,
        RowProvider,
        RowProviderError,
        StoreError,
        Summary,
        SummaryError,
        SummaryFailure,
        SummaryRequest,
        VecPageBatch,
        change_group_membership_failure as membership_failure,
        create_group_failure,
        group_decision_failure,
        providers::VecRowProvider,
        requires_setup_distribution,
        security::{
            AssessPublicKeyBundleRequest,
            KnownMemberKeysError,
            KnownMemberKeysReport,
            KnownPublicKeyBundleError,
            PublicKeyBundleAssessmentError,
            PublicKeyBundleFeedbackError,
            PublicKeyBundleReport,
            RecordPublicKeyBundleFeedbackRequest,
        },
        summary_failure,
    },
    codecs::messages::{
        BootstrapMemberKeyMessage,
        GroupSetupMessage,
        RuntimeMessage,
        RuntimeMessageDecodeContext,
        SummaryMessage,
        SummaryRequestMessage,
        UpdateBatchMessage,
        UpdateMessage,
        UpdateRangeMessage,
    },
    delivery::{
        contracts::{
            GroupBroadcastPort,
            GroupBroadcastPortIndication,
            GroupBroadcastPortRequest,
            ReliableDeliveryPort,
            ReliableDeliveryPortIndication,
            ReliableDeliveryPortRequest,
            ReliableDeliveryStageResult,
        },
        group_broadcast::{GroupBroadcastDeliver, GroupMessageHeader},
        reliable_delivery::{
            ReliableDeliveryBatchError,
            ReliableDeliveryBatchHandle,
            ReliableDeliveryDeliver,
        },
        security::DeliverySecurity,
        shared::{DeliveryClass, ReliableMessageScope},
    },
};
use flotsync_core::{
    GroupId,
    MemberIdentity,
    MemberIndex,
    membership::{GroupMembers, SharedGroupMemberships},
    versions::{UpdateId, VersionVector},
};
#[cfg(any(test, feature = "test-support"))]
use flotsync_data_types::schema::datamodel::SchemaSource;
use flotsync_messages::proto::{DecodeProtoViewWith, EncodeProto};
use flotsync_security::PublicKeyBundle;
use flotsync_utils::{
    BoxError,
    BoxFuture,
    KClaimablePromise,
    OptionExt as _,
    ResultExt as _,
    kompact_config::ConfigReadExt as _,
    option_when,
};
use futures_util::FutureExt;
use itertools::Itertools;
use kompact::prelude::*;
use smallvec::{SmallVec, smallvec};
use snafu::{IntoError as _, prelude::*};
use std::{
    assert_matches,
    collections::{HashMap, HashSet, hash_map::Entry},
    convert::Infallible,
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};
#[cfg(test)]
use uuid::Uuid;

mod activation_provider;
mod distribution;
mod group_dispatch;
mod group_work;
mod inbound_support;
mod listeners;
mod replacement;

use activation_provider::StoreActivationRowProvider;
use distribution::{
    GroupCreationReply,
    GroupDistributionAttempt,
    GroupDistributionContinuation,
    GroupDistributionIntroduction,
    GroupDistributionOpeningCause,
    GroupDistributionOpeningFailure,
    GroupDistributionReconciliation,
    GroupDistributionRetry,
    GroupDistributionStageOutcome,
    GroupReplacementReply,
    PendingGroupDistributionFirstStage,
    PreparedLocalGroupCreation,
    group_distribution_batch_can_retry,
    group_distribution_can_retry,
    recover_group_distribution,
    stage_remaining_group_distribution,
};
use group_dispatch::{
    PreparedCreationDispatch,
    PreparedGroupDispatch,
    PreparedReplacementDispatch,
    group_submission,
};
use group_work::{
    CommittedPendingGroupActivation,
    ComponentBackedPendingGroupResponder,
    DecisionContext,
    MigrationProposalArrival,
    PendingGroupActivationOutcome,
    PendingGroupDecisionOutcome,
    PendingGroupDeliveryOutcome,
    PreparedCreatedGroup,
    PreparedGroupSetup,
    PreparedMembershipMigration,
    ValidatedInboundGroupSetup,
    creator_first_member_order,
};
use inbound_support::{
    InboundDeliveryContext,
    InboundDeliveryFailure,
    InboundUpdateOrigin,
    InboundUpdateOutcome,
    SummaryCatchUpObservation,
    handled_after_inbound_failure,
    panic_if_fatal_inbound_failure,
    summary_from_message,
};
use listeners::{
    ListenerDataChangeBatches,
    ListenerDataChanges,
    notify_listener_batches,
    notify_listener_data_change,
    notify_listener_data_changes,
    notify_pending_activation_data_changes,
};
use replacement::{
    LocalReplacementRetry,
    PreparedLocalReplacement,
    ReplacementCheckpoint,
    load_replacement_checkpoint,
    recover_accepted_replacement,
};

/// One local publish batch after local apply, encoding, and delivery-envelope preparation.
struct PreparedLocalPublish {
    group_id: GroupId,
    update_id: UpdateId,
    read_token: GroupReadToken,
    payload: bytes::Bytes,
    row_changes: Vec<RowChange>,
}

/// Application response to one pending group decision replayed through the listener.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingGroupDecisionResponse {
    /// Stable idempotence key of the pending decision being resolved.
    key: PendingGroupWorkKey,
    /// Requested resolution for the pending decision.
    response: PendingGroupDecisionResponseKind,
}

/// Resolution requested by a listener-facing pending group responder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PendingGroupDecisionResponseKind {
    /// Accept the pending decision and move it into activation work.
    Accept,
    /// Reject the pending decision and discard it.
    Reject {
        /// Application-supplied reason for the rejection.
        reason: RejectionReason,
    },
}

/// Local-actor messages understood by [`ReplicationRuntimeComponent`].
///
/// This is the imperative bridge surface between the public async runtime
/// handle and the Kompact-hosted replication component.
#[derive(Debug)]
pub enum ReplicationRuntimeMessage {
    /// Return the local member's shareable public key bundle through the component interface.
    LocalPublicKeyBundle(Ask<(), Result<PublicKeyBundle, ApiError<Infallible>>>),
    /// Return stored member-key bindings and local trust through the component interface.
    KnownMemberKeys(Ask<(), Result<KnownMemberKeysReport, KnownMemberKeysError>>),
    /// Look up the local public key bundle for the exact member and fingerprint.
    ///
    /// `Some` contains the bundle regardless of trust or block state. `None` means the binding
    /// is absent.
    KnownPublicKeyBundle(
        Ask<MemberKeyId, Result<Option<PublicKeyBundle>, KnownPublicKeyBundleError>>,
    ),
    /// Assess one decoded public key bundle through the component interface.
    AssessPublicKeyBundle(
        Ask<
            AssessPublicKeyBundleRequest,
            Result<PublicKeyBundleReport, PublicKeyBundleAssessmentError>,
        >,
    ),
    /// Record public key bundle feedback through the component interface.
    RecordPublicKeyBundleFeedback(
        Ask<RecordPublicKeyBundleFeedbackRequest, Result<(), PublicKeyBundleFeedbackError>>,
    ),
    /// Submit one local publish request through the component interface.
    PublishChanges(Ask<PublishChangesRequest, Result<PublishReceipt, PublishError>>),
    /// Ask one group member for its current group version vector.
    RequestSummary(Ask<SummaryRequest, Result<Summary, SummaryError>>),
    /// Create one new fixed-membership group through the component interface.
    CreateGroup(Ask<CreateGroupRequest, Result<GroupId, CreateGroupError>>),
    /// Reports success or failure of a distribution attempt's first staged write.
    ///
    /// This message is reserved for the delivery provider replying to the private recipient
    /// supplied with its stage request. The runtime panics on an unexpected or duplicate reply.
    GroupDistributionFirstStageReply(ReliableDeliveryStageResult),
    /// Request one group-membership change through the component interface.
    ChangeGroupMembership(
        Ask<ChangeGroupMembershipRequest, Result<MigrationId, ChangeGroupMembershipError>>,
    ),
    /// Resolve one listener-mediated pending group decision through the component.
    PendingGroupDecisionResponse(Ask<PendingGroupDecisionResponse, Result<(), GroupDecisionError>>),
    /// Test-support command channel for runtime fixture setup and assertions.
    #[cfg(any(test, feature = "test-support"))]
    Test(ReplicationRuntimeTestMessage),
}

/// Delivery path that should carry one inbound summary response.
enum SummaryReplyRoute {
    /// Reply to a recipient-addressed reliable request and acknowledge it after
    /// the response is submitted.
    Reliable {
        recipient: MemberIdentity,
        processed: KClaimablePromise<()>,
    },
    /// Reply to a group-broadcast request by publishing the summary to the group.
    GroupBroadcast,
}

/// Test-only pending-group input kept boxed to avoid inflating the command enum.
#[cfg(test)]
type PendingGroupTestInput = (
    MemberIdentity,
    Box<PendingGroupDecisionRecord>,
    Arc<GroupSetupMessage>,
);

/// Test-only request used to inject pending-group work without transport.
#[cfg(test)]
type PendingGroupTestAsk = Ask<PendingGroupTestInput, Result<(), InboundDeliveryError>>;

#[cfg(any(test, feature = "test-support"))]
#[derive(Debug)]
#[allow(
    private_interfaces,
    reason = "test-only ask plumbing reuses internal error types"
)]
pub enum ReplicationRuntimeTestMessage {
    /// Confirm that the runtime component is alive and able to process one
    /// mailbox turn after startup.
    #[cfg(test)]
    Ping(Ask<(), ()>),
    /// Install a group directly in runtime state for integration scenarios that
    /// need pre-existing group membership until production group setup exists.
    InstallGroup(Ask<(GroupId, GroupMembers), Result<(), GroupInstallError>>),
    /// Read one group's current store position for publication-oriented unit tests.
    #[cfg(test)]
    ReadGroupToken(Ask<GroupId, Result<Option<GroupReadToken>, StoreError>>),
    /// Apply one inbound update directly to runtime logic tests.
    #[cfg(test)]
    ApplyUpdate(Ask<(MemberIdentity, UpdateMessage), Result<(), InboundDeliveryError>>),
    /// Apply one inbound update batch directly to runtime logic tests.
    #[cfg(test)]
    ApplyUpdateBatch(Ask<(MemberIdentity, UpdateBatchMessage), Result<(), InboundDeliveryError>>),
    /// Apply one inbound pending-group message directly to runtime logic tests.
    #[cfg(test)]
    ApplyPendingGroup(PendingGroupTestAsk),
}

#[cfg(any(test, feature = "test-support"))]
impl ReplicationRuntimeMessage {
    #[cfg(test)]
    pub(super) fn test_ping(promise: KPromise<()>) -> Self {
        Self::Test(ReplicationRuntimeTestMessage::Ping(Ask::new(promise, ())))
    }

    pub(super) fn test_install_group(
        promise: KPromise<Result<(), GroupInstallError>>,
        group_id: GroupId,
        members: GroupMembers,
    ) -> Self {
        Self::Test(ReplicationRuntimeTestMessage::InstallGroup(Ask::new(
            promise,
            (group_id, members),
        )))
    }

    #[cfg(test)]
    pub(super) fn test_read_group_token(
        promise: KPromise<Result<Option<GroupReadToken>, StoreError>>,
        group_id: GroupId,
    ) -> Self {
        Self::Test(ReplicationRuntimeTestMessage::ReadGroupToken(Ask::new(
            promise, group_id,
        )))
    }

    #[cfg(test)]
    pub(super) fn test_apply_update(
        promise: KPromise<Result<(), InboundDeliveryError>>,
        sender: MemberIdentity,
        message: UpdateMessage,
    ) -> Self {
        Self::Test(ReplicationRuntimeTestMessage::ApplyUpdate(Ask::new(
            promise,
            (sender, message),
        )))
    }

    #[cfg(test)]
    pub(super) fn test_apply_update_batch(
        promise: KPromise<Result<(), InboundDeliveryError>>,
        sender: MemberIdentity,
        message: UpdateBatchMessage,
    ) -> Self {
        Self::Test(ReplicationRuntimeTestMessage::ApplyUpdateBatch(Ask::new(
            promise,
            (sender, message),
        )))
    }

    #[cfg(test)]
    pub(super) fn test_apply_pending_group(
        promise: KPromise<Result<(), InboundDeliveryError>>,
        sender: MemberIdentity,
        record: PendingGroupDecisionRecord,
        group_setup: Arc<GroupSetupMessage>,
    ) -> Self {
        Self::Test(ReplicationRuntimeTestMessage::ApplyPendingGroup(Ask::new(
            promise,
            (sender, Box::new(record), group_setup),
        )))
    }

    /// Send an acceptance for stored work without first asking the listener.
    #[cfg(test)]
    pub(super) fn test_accept_pending_group(
        promise: KPromise<Result<(), GroupDecisionError>>,
        key: PendingGroupWorkKey,
    ) -> Self {
        let response = PendingGroupDecisionResponse {
            key,
            response: PendingGroupDecisionResponseKind::Accept,
        };
        Self::PendingGroupDecisionResponse(Ask::new(promise, response))
    }
}

/// Stateful Kompact component that hosts one replication runtime.
///
/// Durable replication state now lives entirely in `ReplicationStore`. This
/// component owns the authoritative runtime group-state snapshot plus the
/// imperative bridge from public API calls and delivery events into
/// transactional store work.
#[derive(ComponentDefinition)]
pub struct ReplicationRuntimeComponent {
    ctx: ComponentContext<Self>,
    group_broadcast: RequiredPort<GroupBroadcastPort>,
    reliable_delivery: RequiredPort<ReliableDeliveryPort>,
    local_member: MemberIdentity,
    store: Arc<dyn ReplicationStore>,
    listener: Arc<dyn ReplicationEventListener>,
    config: ReplicationConfig,
    security: DeliverySecurity,
    group_memberships: Arc<SharedGroupState>,
    summary_request_manager: ActorRefStrong<SummaryRequestManagerMessage>,
    catch_up_manager: ActorRefStrong<CatchUpManagerMessage>,
    /// Records each group's outstanding distribution attempt until the attempt finishes.
    group_distribution_attempts: HashMap<GroupId, GroupDistributionAttempt>,
    /// Delay used for retries of committed setup distribution.
    group_distribution_retry_delay: Duration,
    /// Resolved group-size limit for including inline public key bundles in bootstrap messages.
    max_inline_bootstrap_public_key_bundles: usize,
}

/// Identity and membership views shared by runtime logic components.
#[derive(Clone)]
pub(super) struct RuntimeIdentityContext {
    pub(super) local_member: MemberIdentity,
    pub(super) group_memberships: Arc<SharedGroupState>,
}

/// Application-facing services consumed by the replication runtime component.
#[derive(Clone)]
pub(super) struct RuntimeApplicationServices {
    pub(super) store: Arc<dyn ReplicationStore>,
    pub(super) listener: Arc<dyn ReplicationEventListener>,
    pub(super) config: ReplicationConfig,
}

/// Security services used for delivery and bootstrap material handling.
#[derive(Clone)]
pub(super) struct RuntimeSecurityContext {
    pub(super) security: DeliverySecurity,
}

/// Actor dependencies created by the runtime logic topology.
pub(super) struct RuntimeComponentActors {
    pub(super) summary_request_manager: ActorRefStrong<SummaryRequestManagerMessage>,
    pub(super) catch_up_manager: ActorRefStrong<CatchUpManagerMessage>,
}

impl ReplicationRuntimeComponent {
    /// Construct one replication runtime component for one local member.
    pub(super) fn new(
        identity: RuntimeIdentityContext,
        services: RuntimeApplicationServices,
        security: RuntimeSecurityContext,
        actors: RuntimeComponentActors,
    ) -> Self {
        Self {
            ctx: ComponentContext::uninitialised(),
            group_broadcast: RequiredPort::uninitialised(),
            reliable_delivery: RequiredPort::uninitialised(),
            local_member: identity.local_member,
            store: services.store,
            listener: services.listener,
            config: services.config,
            security: security.security,
            group_memberships: identity.group_memberships,
            summary_request_manager: actors.summary_request_manager,
            catch_up_manager: actors.catch_up_manager,
            group_distribution_attempts: HashMap::new(),
            group_distribution_retry_delay: DEFAULT_GROUP_DISTRIBUTION_RETRY_DELAY,
            max_inline_bootstrap_public_key_bundles:
                DEFAULT_MAX_INLINE_BOOTSTRAP_PUBLIC_KEY_BUNDLES,
        }
    }

    /// Replace the listener while this component is still inactive.
    ///
    /// This method does not inspect Kompact lifecycle state. Calling it after
    /// activation can redirect callbacks while an event is already in flight
    /// and therefore violates the runtime's ordered-listener delivery contract.
    pub(super) fn replace_listener_before_start(
        &mut self,
        listener: Arc<dyn ReplicationEventListener>,
    ) {
        self.listener = listener;
    }

    /// Load one current group position without restoring the removed snapshot API.
    #[cfg(test)]
    async fn load_group_read_token_for_test(
        &mut self,
        group_id: GroupId,
    ) -> Result<Option<GroupReadToken>, StoreError> {
        let mut transaction = self.store.begin_read_transaction().await?;
        let group = transaction.load_replication_group(&group_id).await?;
        transaction.release().await?;
        Ok(group.map(|group| GroupReadToken::from_group_version(group_id, group.version_vector)))
    }

    fn record_inbound_failure(&self, failure: &InboundDeliveryFailure) -> InboundFailureAction {
        let action = failure.error.failure_action();
        match action {
            InboundFailureAction::Drop => {
                trace!(
                    self.log(),
                    "dropping inbound {} after recoverable error: {}",
                    failure.context,
                    failure.error
                );
            }
            InboundFailureAction::Fatal => {
                error!(
                    self.log(),
                    "fatal inbound {} failure: {}", failure.context, failure.error
                );
            }
        }
        action
    }

    /// Validate stored material against the members and schema from accepted work.
    fn validate_activation_group_material(
        &self,
        group_id: GroupId,
        proposed_members: Vec<MemberIdentity>,
        group_schema: &GroupSchema,
        material: &ReplicationGroupMaterialRecord,
    ) -> Result<ReplicationGroupRecord, GroupActivationError> {
        let expected_members = GroupMembers::from_ordered_members(proposed_members)
            .context(activation::InvalidMembersSnafu)?;
        ensure!(
            expected_members.contains(&self.local_member),
            activation::LocalMemberMissingSnafu {
                local_member: self.local_member.clone(),
            }
        );
        let initial_versions = VersionVector::initial(material.member_count());
        let group_record = material.clone().activate(initial_versions);
        let local_group = LoadedGroupMeta::from_replication_group_record(
            &self.local_member,
            group_record.clone(),
        )
        .context(activation::InvalidPersistedGroupSnafu { group_id })?;
        ensure!(
            local_group.members.ordered_members() == expected_members.ordered_members()
                && group_record
                    .group_schema
                    .has_same_schema_definitions(group_schema),
            activation::ConflictingGroupMaterialSnafu { group_id }
        );
        Ok(group_record)
    }

    /// Enforce the unchanged-schema invariant for one hosted group replacement.
    fn validate_migration_activation_schema(
        old_group: &ReplicationGroupRecord,
        new_group_id: GroupId,
        new_group_schema: &GroupSchema,
    ) -> Result<(), GroupActivationError> {
        ensure!(
            old_group
                .group_schema
                .has_same_schema_definitions(new_group_schema),
            activation::MigrationSchemaMismatchSnafu {
                old_group_id: old_group.group_id,
                new_group_id,
            }
        );
        Ok(())
    }

    /// Persist one set of explicit row patches back into the replication store.
    async fn apply_dataset_row_patches(
        transaction: &mut dyn ReplicationStoreTransaction,
        group_schema: &GroupSchema,
        patches: Vec<DatasetRowStatePatch>,
    ) -> Result<(), StoreError> {
        for patch in patches {
            let schema = group_schema
                .schema(&patch.dataset_id)
                .expect("prepared row patches must belong to the hosted group");
            let dataset = GroupDatasetSchemaRef {
                group_id: &patch.group_id,
                dataset_id: &patch.dataset_id,
                schema: schema.as_schema(),
            };
            transaction.apply_dataset_row_patch(dataset, &patch).await?;
        }
        Ok(())
    }

    /// Build the canonical persisted record for one group definition whose
    /// exact member keys have already passed local membership validation.
    fn build_replication_group_record(
        &self,
        group_id: GroupId,
        group_name: Option<String>,
        member_keys: GroupMemberKeys,
        group_schema: GroupSchema,
        security_material: crate::api::EncryptedGroupSecurityMaterial,
    ) -> ReplicationGroupRecord {
        let material = self.build_replication_group_material_record(
            group_id,
            group_name,
            member_keys,
            group_schema,
            security_material,
        );
        let version_vector = VersionVector::initial(material.member_count());
        material.activate(version_vector)
    }

    /// Build stored group material without making the group active.
    fn build_replication_group_material_record(
        &self,
        group_id: GroupId,
        group_name: Option<String>,
        member_keys: GroupMemberKeys,
        group_schema: GroupSchema,
        security_material: crate::api::EncryptedGroupSecurityMaterial,
    ) -> ReplicationGroupMaterialRecord {
        NonZeroUsize::new(member_keys.len())
            .expect("group installation must keep members non-empty");
        let local_member_index = member_keys
            .member_index(&self.local_member)
            .expect("group installation validates the local member before persistence");
        ReplicationGroupMaterialRecord {
            group_id,
            group_name,
            member_keys,
            local_member_index,
            group_schema,
            security_material,
        }
    }

    /// Build one opaque group read token from currently stored group progress.
    fn group_read_token_from_groups(
        groups: &[ReplicationGroupRecord],
        group_id: GroupId,
    ) -> Result<GroupReadToken, GroupInstallError> {
        let group = groups
            .iter()
            .find(|group| group.group_id == group_id)
            .context(MissingInstalledGroupSnafu { group_id })?;
        Ok(GroupReadToken::from_group_version(
            group_id,
            group.version_vector.clone(),
        ))
    }

    /// Return catch-up ranges required before an inbound update can apply.
    ///
    /// The update can be blocked both by versions in its read frontier and by
    /// earlier versions from the same producer. The latter are not present in
    /// the read frontier because producer updates do not read themselves.
    fn missing_ranges_for_update_frontier(
        local_versions: &VersionVector,
        group_id: GroupId,
        update_id: UpdateId,
        read_versions: &VersionVector,
    ) -> Result<Vec<UpdateRangeMessage>, InboundDeliveryError> {
        let mut ranges = local_versions
            .missing_version_ranges_to(read_versions)
            .into_iter()
            .map(UpdateRangeMessage::from)
            .collect_vec();
        let producer_index = update_id.node_index as usize;
        ensure!(
            producer_index < local_versions.num_members().get(),
            inbound::UpdateProducerIndexNotInGroupSnafu {
                group_id,
                producer_index: MemberIndex::new(update_id.node_index),
            }
        );
        let expected_producer_version = local_versions.version_at(producer_index) + 1;
        if update_id.version > expected_producer_version {
            ranges.push(UpdateRangeMessage {
                producer_index: update_id.node_index,
                start_version: expected_producer_version,
                end_version: update_id.version - 1,
            });
        }
        Ok(ranges)
    }

    /// Clamp producer ranges to the immutable replay cut if the group has accepted a successor.
    fn bound_update_ranges(
        lifecycle: &ReplicationGroupLifecycle,
        ranges: Vec<UpdateRangeMessage>,
    ) -> Vec<UpdateRangeMessage> {
        let Some(final_versions) = lifecycle.final_versions() else {
            return ranges;
        };
        ranges
            .into_iter()
            .filter_map(|mut range| {
                let producer_index = range.producer_index as usize;
                if producer_index >= final_versions.num_members().get() {
                    return None;
                }
                let final_version = final_versions.version_at(producer_index);
                if range.start_version > final_version {
                    return None;
                }
                range.end_version = range.end_version.min(final_version);
                Some(range)
            })
            .collect()
    }

    /// Validate an open old group and build its accepted read-only lifecycle.
    fn accepted_read_only_lifecycle(
        group: &ReplicationGroupRecord,
        successor_group_id: GroupId,
        final_versions: &VersionVector,
    ) -> Result<ReplicationGroupLifecycle, GroupLifecycleTransitionError> {
        ensure!(
            group.version_vector.num_members() == final_versions.num_members(),
            group_lifecycle::MemberCountMismatchSnafu {
                group_id: group.group_id,
                final_member_count: final_versions.num_members().get(),
                group_member_count: group.version_vector.num_members().get(),
            }
        );
        ensure!(
            group.lifecycle.is_writable(),
            group_lifecycle::NotOpenSnafu {
                group_id: group.group_id,
                lifecycle: group.lifecycle.clone(),
            }
        );
        Ok(ReplicationGroupLifecycle::ReadOnly {
            successor_group_id,
            final_versions: final_versions.clone(),
        })
    }

    /// Validate accepted old-group state before completing target activation.
    fn accepted_closed_lifecycle(
        group: &ReplicationGroupRecord,
        successor_group_id: GroupId,
        final_versions: &VersionVector,
    ) -> Result<ReplicationGroupLifecycle, GroupLifecycleTransitionError> {
        ensure!(
            group.version_vector.num_members() == final_versions.num_members(),
            group_lifecycle::MemberCountMismatchSnafu {
                group_id: group.group_id,
                final_member_count: final_versions.num_members().get(),
                group_member_count: group.version_vector.num_members().get(),
            }
        );
        match &group.lifecycle {
            ReplicationGroupLifecycle::ReadOnly {
                successor_group_id: accepted_successor,
                final_versions: accepted_versions,
            }
            | ReplicationGroupLifecycle::Closed {
                successor_group_id: accepted_successor,
                final_versions: accepted_versions,
            } if *accepted_successor == successor_group_id
                && accepted_versions == final_versions =>
            {
                Ok(ReplicationGroupLifecycle::Closed {
                    successor_group_id,
                    final_versions: final_versions.clone(),
                })
            }
            _ => group_lifecycle::AcceptedCutMismatchSnafu {
                group_id: group.group_id,
            }
            .fail(),
        }
    }

    /// Validate the envelope sender for one inbound update and return the producer identity.
    ///
    /// Direct producer sends must come from the canonical producer index.
    /// Forwarded catch-up updates only require the envelope sender to be a
    /// group member; the persisted sender remains the canonical producer.
    fn validated_inbound_update_producer(
        local_group: &LoadedGroupMeta,
        group_id: GroupId,
        origin: InboundUpdateOrigin,
        update_id: UpdateId,
    ) -> Result<MemberIdentity, InboundDeliveryError> {
        let producer_index = MemberIndex::new(update_id.node_index);
        let producer = local_group
            .members
            .member_at_index(producer_index)
            .context(inbound::UpdateProducerIndexNotInGroupSnafu {
                group_id,
                producer_index,
            })?;
        match origin {
            InboundUpdateOrigin::Producer { sender } => {
                let expected_sender_index = local_group.members.member_index(&sender).context(
                    inbound::UpdateSenderNotInGroupSnafu {
                        group_id,
                        sender: sender.clone(),
                    },
                )?;
                ensure!(
                    expected_sender_index == producer_index,
                    inbound::UpdateSenderIndexMismatchSnafu {
                        group_id,
                        sender: sender.clone(),
                        expected_index: expected_sender_index,
                        actual_index: producer_index,
                    }
                );
                Ok(sender)
            }
            InboundUpdateOrigin::Forwarder { sender } => {
                local_group
                    .members
                    .member_index(&sender)
                    .context(inbound::UpdateSenderNotInGroupSnafu { group_id, sender })?;
                Ok(producer)
            }
        }
    }

    /// Validate that group setup authorises both its sender and the local member.
    fn validate_group_setup_membership(
        group_id: GroupId,
        members: &GroupMembers,
        local_member: &MemberIdentity,
        sender: &MemberIdentity,
    ) -> Result<(), InboundDeliveryError> {
        let Some(sender_index) = members.member_index(sender) else {
            return Err(InboundDeliveryError::GroupSetupSenderNotInGroup {
                group_id,
                sender: sender.clone(),
            });
        };
        if sender_index != MemberIndex::new(0) {
            return Err(InboundDeliveryError::GroupSetupSenderNotFirstMember {
                group_id,
                sender: sender.clone(),
                sender_index: Some(sender_index),
            });
        }
        if !members.contains(local_member) {
            return Err(InboundDeliveryError::GroupSetupMissingLocalMember {
                group_id,
                local_member: local_member.clone(),
            });
        }
        Ok(())
    }

    /// Validate that pending work names a coherent member set including this runtime.
    fn validate_pending_group_members(
        &self,
        group_id: GroupId,
        proposed_members: &[MemberIdentity],
    ) -> Result<GroupMembers, InboundDeliveryError> {
        let members = GroupMembers::from_ordered_members(proposed_members.iter().cloned())
            .context(inbound::InvalidPendingGroupMembersSnafu)?;
        ensure!(
            members.contains(&self.local_member),
            inbound::PendingGroupMissingLocalMemberSnafu {
                group_id,
                local_member: self.local_member.clone(),
            }
        );
        Ok(members)
    }

    /// Resolve local policy for one validated group invitation.
    fn invitation_policy_decision(
        &self,
        invitation: &GroupInvitation,
    ) -> Result<PolicyDecision, InboundDeliveryError> {
        self.validate_pending_group_members(invitation.group_id, &invitation.proposed_members)?;
        Ok(match invitation.source {
            crate::api::GroupInvitationSource::Creation => {
                self.config.group_invitation_policy.creation
            }
            crate::api::GroupInvitationSource::Migration { .. } => {
                self.config.group_invitation_policy.migration_added_member
            }
        })
    }

    /// Resolve local policy for one migration proposal by comparing old and proposed members.
    async fn migration_policy_decision(
        &mut self,
        proposal: &MigrationProposal,
    ) -> Result<PolicyDecision, InboundDeliveryError> {
        let group_id = proposal.migration_id.new_group_id;
        let proposed_members =
            self.validate_pending_group_members(group_id, &proposal.proposed_members)?;
        let mut transaction = self
            .store
            .begin_read_transaction()
            .await
            .context(inbound::StoreAccessSnafu)?;
        let old_group_id = proposal.migration_id.old_group_id;
        let persisted_group = transaction
            .load_replication_group(&old_group_id)
            .await
            .context(inbound::StoreAccessSnafu)?
            .context(inbound::UnknownHostedGroupSnafu {
                group_id: old_group_id,
            })?;
        let schema_matches = persisted_group
            .group_schema
            .has_same_schema_definitions(&proposal.group_schema);
        transaction
            .release()
            .await
            .context(inbound::StoreAccessSnafu)?;
        ensure!(
            schema_matches,
            inbound::MigrationSchemaMismatchSnafu {
                old_group_id,
                new_group_id: proposal.migration_id.new_group_id,
            }
        );
        let local_group =
            LoadedGroupMeta::from_replication_group_record(&self.local_member, persisted_group)
                .context(inbound::InvalidPersistedGroupSnafu {
                    group_id: old_group_id,
                })?;
        Ok(Self::migration_policy_decision_for_members(
            &self.config.group_migration_policy,
            &local_group.members,
            &proposed_members,
        ))
    }

    /// Derive the configured migration policy from top-level membership differences.
    fn migration_policy_decision_for_members(
        policy: &GroupMigrationPolicy,
        old_members: &GroupMembers,
        proposed_members: &GroupMembers,
    ) -> PolicyDecision {
        let mut decision = policy.epoch_change;
        if old_members
            .iter()
            .any(|member| !proposed_members.contains(&member))
        {
            decision = decision.most_restrictive(policy.member_removed);
        }
        if proposed_members
            .iter()
            .any(|member| !old_members.contains(&member))
        {
            decision = decision.most_restrictive(policy.member_added);
        }
        decision
    }

    /// Resolve local policy for pending group work before accepting activation.
    async fn pending_group_policy_decision(
        &mut self,
        record: &PendingGroupDecisionRecord,
    ) -> Result<PolicyDecision, InboundDeliveryError> {
        if record.requires_snapshot_fetch() {
            return Ok(PolicyDecision::AutoReject);
        }
        match record {
            PendingGroupDecisionRecord::GroupInvitation(invitation) => {
                self.invitation_policy_decision(invitation)
            }
            PendingGroupDecisionRecord::MigrationProposal(proposal) => {
                self.migration_policy_decision(proposal).await
            }
        }
    }

    /// Notify the listener about already stored pending work.
    async fn notify_pending_group_decision_listener(
        &mut self,
        record: PendingGroupDecisionRecord,
    ) -> Result<(), InboundDeliveryError> {
        let runtime_ref = self
            .ctx
            .actor_ref()
            .hold()
            .expect("replication runtime actor ref must be available while running");
        match record {
            invitation @ PendingGroupDecisionRecord::GroupInvitation(_) => self
                .emit_pending_group_decision(runtime_ref, invitation)
                .await
                .context(inbound::NotifyPendingGroupDecisionSnafu),
            PendingGroupDecisionRecord::MigrationProposal(proposal) => {
                self.notify_migration_proposal_candidates(
                    runtime_ref,
                    proposal.migration_id.old_group_id,
                )
                .await
            }
        }
    }

    /// Ask the listener to resolve a single stored decision.
    async fn emit_pending_group_decision(
        &mut self,
        runtime_ref: ActorRefStrong<ReplicationRuntimeMessage>,
        work: PendingGroupDecisionRecord,
    ) -> Result<(), ListenerError> {
        let responder = ComponentBackedPendingGroupResponder::new(runtime_ref, work.key());
        self.listener.on_event(work.to_event(responder)).await
    }

    /// Load and emit the complete undecided candidate set for one old group.
    async fn notify_migration_proposal_candidates(
        &mut self,
        runtime_ref: ActorRefStrong<ReplicationRuntimeMessage>,
        old_group_id: GroupId,
    ) -> Result<(), InboundDeliveryError> {
        let mut transaction = self
            .store
            .begin_read_transaction()
            .await
            .context(inbound::StoreAccessSnafu)?;
        let pending_decisions = transaction
            .load_pending_group_decisions()
            .await
            .context(inbound::StoreAccessSnafu)?;
        transaction
            .release()
            .await
            .context(inbound::StoreAccessSnafu)?;
        let proposals = pending_decisions
            .into_iter()
            .filter_map(|record| match record {
                PendingGroupDecisionRecord::MigrationProposal(proposal)
                    if proposal.migration_id.old_group_id == old_group_id =>
                {
                    Some(proposal)
                }
                _ => None,
            });
        self.emit_migration_proposals(runtime_ref, proposals)
            .await
            .context(inbound::NotifyPendingGroupDecisionSnafu)
    }

    /// Ask the listener to resolve the supplied candidates for one old group.
    async fn emit_migration_proposals(
        &mut self,
        runtime_ref: ActorRefStrong<ReplicationRuntimeMessage>,
        proposals: impl IntoIterator<Item = MigrationProposal>,
    ) -> Result<(), ListenerError> {
        let proposals = proposals
            .into_iter()
            .map(|proposal| {
                let key = PendingGroupWorkKey::MigrationProposal {
                    migration_id: proposal.migration_id,
                };
                let responder = ComponentBackedPendingGroupResponder::new(runtime_ref.clone(), key);
                MigrationCandidateProposal {
                    proposal,
                    respond: Box::new(responder),
                }
            })
            .collect::<SmallVec<[_; 1]>>();
        if !proposals.is_empty() {
            self.listener
                .on_event(ReplicationEvent::MigrationProposals { proposals })
                .await?;
        }
        Ok(())
    }

    fn notify_catch_up_needed(&self, group_id: GroupId, ranges: Vec<UpdateRangeMessage>) {
        if ranges.is_empty() {
            return;
        }
        self.catch_up_manager
            .tell(CatchUpManagerMessage::NeedVersions(NeedVersions {
                group_id,
                ranges,
            }));
    }

    fn notify_catch_up_available(&self, group_id: GroupId, ranges: Vec<UpdateRangeMessage>) {
        if ranges.is_empty() {
            return;
        }
        self.catch_up_manager
            .tell(CatchUpManagerMessage::ObservedAvailable(
                ObservedAvailable { group_id, ranges },
            ));
    }

    /// Bound old-group catch-up traffic after one migration direction is accepted.
    fn notify_catch_up_finalised(&self, group_id: GroupId, final_versions: VersionVector) {
        self.catch_up_manager
            .tell(CatchUpManagerMessage::FinaliseGroup {
                group_id,
                final_versions,
            });
    }

    /// Publishes committed group state and notifies the summary manager of newly open groups.
    fn publish_group_state(&self, mut next_group_state: RuntimeGroupStateSnapshot) {
        for (group_id, attempt) in &self.group_distribution_attempts {
            if matches!(
                attempt,
                GroupDistributionAttempt::Retry(_) | GroupDistributionAttempt::AwaitRestart
            ) {
                next_group_state.defer_distribution_opening(group_id);
            }
        }
        let previous = self.group_memberships.application_snapshot();
        let opened_groups = Self::newly_opened_groups(previous.as_ref(), &next_group_state);
        // The summary manager reads the published lifecycle before submitting requests.
        self.group_memberships.replace(next_group_state);
        for (group_id, reason) in opened_groups {
            info!(self.log(), "Published newly open group";
                "group" => %group_id, "reason" => reason);
            self.summary_request_manager
                .tell(SummaryRequestManagerMessage::GroupOpened { group_id });
        }
    }

    /// Returns each group newly installed as open or opened after distribution, with its opening reason.
    fn newly_opened_groups(
        previous: &dyn ReplicationGroupSnapshot,
        next: &dyn ReplicationGroupSnapshot,
    ) -> Vec<(GroupId, &'static str)> {
        next.groups()
            .filter(|group| matches!(group.lifecycle(), ReplicationGroupLifecycle::Open))
            .filter_map(|group| {
                let group_id = group.group_id();
                let previous_lifecycle = previous
                    .group(&group_id)
                    .map(ReplicationGroupView::lifecycle);
                match previous_lifecycle {
                    None => Some((group_id, "newly installed")),
                    Some(ReplicationGroupLifecycle::Distributing) => {
                        Some((group_id, "distribution completed"))
                    }
                    Some(_) => None,
                }
            })
            .collect_vec()
    }

    async fn load_summary_versions_from_store(
        store: Arc<dyn ReplicationStore>,
        group_id: GroupId,
    ) -> Result<Option<VersionVector>, StoreError> {
        let mut transaction = store.begin_read_transaction().await?;
        let group = transaction.load_replication_group(&group_id).await?;
        Ok(group.map(|group| group.lifecycle.bound_versions(&group.version_vector)))
    }

    fn summary_message_for_request(
        message: SummaryRequestMessage,
        has_versions: VersionVector,
    ) -> RuntimeMessage {
        RuntimeMessage::Summary(SummaryMessage::new(
            message.group_id,
            message.correlation_id,
            has_versions,
        ))
    }

    async fn load_summary_message_from_store(
        store: Arc<dyn ReplicationStore>,
        message: SummaryRequestMessage,
    ) -> Result<RuntimeMessage, InboundDeliveryError> {
        let has_versions = Self::load_summary_versions_from_store(store, message.group_id)
            .await
            .context(inbound::StoreAccessSnafu)?;
        let has_versions = has_versions.context(inbound::UnknownHostedGroupSnafu {
            group_id: message.group_id,
        })?;
        Ok(Self::summary_message_for_request(message, has_versions))
    }

    fn summary_for_request(
        group_id: GroupId,
        responder: MemberIdentity,
        has_versions: VersionVector,
    ) -> Summary {
        Summary {
            group_id,
            responder,
            has_versions,
        }
    }

    /// Commit a group definition and install its live access state.
    ///
    /// An invitation requires a fresh group and makes it distributing. Without an
    /// invitation, the group opens immediately or preserves a matching existing record.
    async fn store_new_replication_group(
        &mut self,
        record: ReplicationGroupRecord,
        distribution: Option<GroupInvitation>,
    ) -> Result<GroupReadToken, GroupInstallError> {
        let group_id = record.group_id;
        let mut transaction = self
            .store
            .begin_transaction()
            .await
            .context(StoreGroupSnafu { group_id })?;
        let existing = transaction
            .load_replication_group(&group_id)
            .await
            .context(StoreGroupSnafu { group_id })?;
        if let Some(existing) = existing {
            ensure!(
                distribution.is_none() && existing.matches_definition(&record),
                ConflictingExistingGroupSnafu { group_id }
            );
        } else if let Some(invitation) = distribution {
            let (material, active_state) = record.into_parts();
            transaction
                .ensure_replication_group_material(material)
                .await
                .context(StoreGroupSnafu { group_id })?;
            transaction
                .activate_replication_group(
                    group_id,
                    active_state.version_vector,
                    GroupActivationMode::Distributing,
                )
                .await
                .context(StoreGroupSnafu { group_id })?;
            // Locally created groups have an empty initial snapshot.
            transaction
                .insert_pending_group_creation_distribution(invitation)
                .await
                .context(StoreGroupSnafu { group_id })?;
        } else {
            transaction
                .insert_replication_group(record)
                .await
                .context(StoreGroupSnafu { group_id })?;
        }
        self.commit_group_installation(transaction, group_id).await
    }

    /// Open a group after its distribution batch was published.
    async fn complete_group_distribution(
        &mut self,
        key: PendingGroupWorkKey,
    ) -> Result<GroupReadToken, GroupInstallError> {
        let group_id = key.group_id();
        let mut transaction = self
            .store
            .begin_transaction()
            .await
            .context(StoreGroupSnafu { group_id })?;
        transaction
            .complete_pending_group_distribution(key)
            .await
            .context(StoreGroupSnafu { group_id })?;
        self.commit_group_installation(transaction, group_id).await
    }

    /// Prepare a live group snapshot and publish it only after the transaction commits.
    async fn commit_group_installation(
        &mut self,
        mut transaction: Box<dyn ReplicationStoreTransaction>,
        group_id: GroupId,
    ) -> Result<GroupReadToken, GroupInstallError> {
        let (next_group_state, read_token) = self
            .prepare_group_installation(transaction.as_mut(), group_id)
            .await?;
        transaction
            .commit()
            .await
            .context(CommitGroupSnafu { group_id })?;
        self.publish_group_state(next_group_state);
        Ok(read_token)
    }

    /// Build the complete live state and installed group's read token from one store view.
    async fn prepare_group_installation(
        &mut self,
        transaction: &mut dyn ReplicationStoreReadTransaction,
        group_id: GroupId,
    ) -> Result<(RuntimeGroupStateSnapshot, GroupReadToken), GroupInstallError> {
        let active_groups = transaction
            .load_replication_groups()
            .await
            .context(StoreGroupSnafu { group_id })?;
        let read_token = Self::group_read_token_from_groups(&active_groups, group_id)?;
        let next_group_state = self
            .group_memberships
            .build_runtime_state_from_active_records(&self.local_member, active_groups)?;
        Ok((next_group_state, read_token))
    }

    /// Install an already committed checkpoint from a fresh consistent store view.
    ///
    /// Returns the installed group's read token, or `None` if the intended commit
    /// did not take effect. An incompatible checkpoint or failed verification is an error.
    async fn reconcile_group_installation(
        &mut self,
        checkpoint: GroupDistributionReconciliation<'_>,
    ) -> Result<Option<GroupReadToken>, GroupInstallError> {
        let group_id = checkpoint.group_id();
        let mut transaction = self
            .store
            .begin_read_transaction()
            .await
            .context(StoreGroupSnafu { group_id })?;
        let installation = if checkpoint.committed(transaction.as_mut()).await? {
            let prepared = self
                .prepare_group_installation(transaction.as_mut(), group_id)
                .await?;
            Some(prepared)
        } else {
            None
        };
        transaction
            .release()
            .await
            .context(StoreGroupSnafu { group_id })?;
        match installation {
            Some((next_group_state, read_token)) => {
                self.publish_group_state(next_group_state);
                Ok(Some(read_token))
            }
            None => Ok(None),
        }
    }

    /// Apply current policy to unresolved decisions before resuming accepted activations.
    async fn reevaluate_pending_group_decisions(
        &mut self,
        runtime_ref: ActorRefStrong<ReplicationRuntimeMessage>,
    ) -> Result<(), RuntimeStartupError> {
        let mut transaction = self
            .store
            .begin_read_transaction()
            .await
            .context(StoreStartupSnafu)?;
        let pending_work_items = transaction
            .load_pending_group_decisions()
            .await
            .context(StoreStartupSnafu)?;
        transaction.release().await.context(StoreStartupSnafu)?;

        let mut migration_groups =
            HashMap::<GroupId, Vec<(MigrationProposal, PolicyDecision)>>::new();
        for work in pending_work_items {
            let key = work.key();
            let policy = self
                .pending_group_policy_decision(&work)
                .await
                .context(PendingGroupPolicySnafu { key })?;
            if policy == PolicyDecision::AutoReject {
                self.apply_startup_group_decision(
                    key,
                    PendingGroupDecisionResponseKind::Reject {
                        reason: RejectionReason::PolicyDenied,
                    },
                )
                .await?;
                continue;
            }

            match work {
                invitation @ PendingGroupDecisionRecord::GroupInvitation(_) => {
                    if policy == PolicyDecision::AutoAccept {
                        self.apply_startup_group_decision(
                            key,
                            PendingGroupDecisionResponseKind::Accept,
                        )
                        .await?;
                    } else {
                        self.emit_pending_group_decision(runtime_ref.clone(), invitation)
                            .await
                            .context(ReplayPendingDecisionSnafu { key })?;
                    }
                }
                PendingGroupDecisionRecord::MigrationProposal(proposal) => {
                    migration_groups
                        .entry(proposal.migration_id.old_group_id)
                        .or_default()
                        .push((proposal, policy));
                }
            }
        }

        for (old_group_id, proposals) in migration_groups {
            // A policy may approve multiple candidates, but only the listener may pick among them.
            if let [(proposal, PolicyDecision::AutoAccept)] = proposals.as_slice() {
                let key = PendingGroupWorkKey::MigrationProposal {
                    migration_id: proposal.migration_id,
                };
                self.apply_startup_group_decision(key, PendingGroupDecisionResponseKind::Accept)
                    .await?;
            } else {
                let candidates = proposals.into_iter().map(|(proposal, _)| proposal);
                self.emit_migration_proposals(runtime_ref.clone(), candidates)
                    .await
                    .context(ReplayPendingMigrationProposalsSnafu { old_group_id })?;
            }
        }
        Ok(())
    }

    /// Resolve stored work by policy and leave any resulting activation for the next startup phase.
    async fn apply_startup_group_decision(
        &mut self,
        key: PendingGroupWorkKey,
        response: PendingGroupDecisionResponseKind,
    ) -> Result<(), RuntimeStartupError> {
        self.apply_pending_group_decision_response(PendingGroupDecisionResponse { key, response })
            .await
            .context(PendingGroupResolutionSnafu { key })?;
        Ok(())
    }

    /// Resume accepted group activations without re-asking the listener.
    async fn resume_pending_group_activations(&mut self) -> Result<(), RuntimeStartupError> {
        let mut transaction = self
            .store
            .begin_read_transaction()
            .await
            .context(StoreStartupSnafu)?;
        let pending_activations = transaction
            .load_pending_group_activations()
            .await
            .context(StoreStartupSnafu)?;
        let mut outgoing_replacements = Vec::new();
        let mut direct_activations = Vec::new();
        for activation in pending_activations {
            let group_id = activation.group_id();
            if let PendingGroupWorkKey::MigrationProposal { migration_id } = activation.key()
                && transaction
                    .load_replication_group_material(&group_id)
                    .await
                    .context(StoreStartupSnafu)?
                    .is_some_and(|material| {
                        requires_setup_distribution(
                            material.local_member_index,
                            material.member_keys.len(),
                        )
                    })
            {
                outgoing_replacements.push(migration_id);
            } else {
                direct_activations.push(activation);
            }
        }
        transaction.release().await.context(StoreStartupSnafu)?;

        for activation in direct_activations {
            let key = activation.key();
            let outcome = self
                .activate_pending_group_record(activation)
                .await
                .context(PendingGroupActivationResumeSnafu { key })?;
            notify_pending_activation_data_changes(self.listener.clone(), outcome)
                .await
                .context(activation::NotifyListenerSnafu)
                .context(PendingGroupActivationResumeSnafu { key })?;
        }
        for migration_id in outgoing_replacements {
            self.schedule_group_distribution_retry(
                migration_id.new_group_id,
                GroupDistributionIntroduction::Reconciled,
                GroupDistributionRetry::Replacement(LocalReplacementRetry::Recover(migration_id)),
                Duration::ZERO,
            );
        }
        Ok(())
    }

    /// Accept one migration direction and discard all still-undecided competitors.
    async fn accept_migration_proposal(
        transaction: &mut dyn ReplicationStoreTransaction,
        proposal: MigrationProposal,
    ) -> Result<PendingGroupActivationRecord, AcceptMigrationError> {
        let old_group_id = proposal.migration_id.old_group_id;
        let old_group = transaction
            .load_replication_group(&old_group_id)
            .await
            .context(accept_migration::StoreAccessSnafu)?
            .context(group_lifecycle::UnknownGroupSnafu {
                group_id: old_group_id,
            })
            .context(accept_migration::LifecycleSnafu)?;
        Self::save_accepted_migration_proposal(transaction, &old_group, proposal.clone()).await?;
        Ok(PendingGroupActivationRecord::MigrationProposal(proposal))
    }

    /// Save a proposal and remove competing work after loading its predecessor in this transaction.
    async fn save_accepted_migration_proposal(
        transaction: &mut dyn ReplicationStoreTransaction,
        old_group: &ReplicationGroupRecord,
        proposal: MigrationProposal,
    ) -> Result<(), AcceptMigrationError> {
        let old_group_id = proposal.migration_id.old_group_id;
        let read_only = Self::accepted_read_only_lifecycle(
            old_group,
            proposal.migration_id.new_group_id,
            &proposal.final_versions,
        )
        .context(accept_migration::LifecycleSnafu)?;

        let pending_decisions = transaction
            .load_pending_group_decisions()
            .await
            .context(accept_migration::StoreAccessSnafu)?;
        for candidate in pending_decisions {
            let PendingGroupDecisionRecord::MigrationProposal(candidate) = candidate else {
                continue;
            };
            if candidate.migration_id.old_group_id != old_group_id
                || candidate.migration_id == proposal.migration_id
            {
                continue;
            }
            transaction
                .remove_pending_group_decision(candidate.work_key())
                .await
                .context(accept_migration::StoreAccessSnafu)?;
            transaction
                .remove_inactive_replication_group_material(candidate.migration_id.new_group_id)
                .await
                .context(accept_migration::StoreAccessSnafu)?;
        }
        transaction
            .update_replication_group_lifecycle(&old_group_id, read_only)
            .await
            .context(accept_migration::StoreAccessSnafu)?;
        let activation = PendingGroupActivationRecord::MigrationProposal(proposal);
        transaction
            .upsert_pending_group_activation(activation)
            .await
            .context(accept_migration::StoreAccessSnafu)
    }

    /// Transition one matching listener decision into its accepted store state.
    async fn accept_pending_group_work(
        transaction: &mut dyn ReplicationStoreTransaction,
        key: PendingGroupWorkKey,
    ) -> Result<PendingGroupDecisionOutcome, GroupDecisionError> {
        let group_id = key.group_id();
        let pending_work = transaction
            .load_pending_group_decision(&group_id)
            .await
            .context(DecisionContext::new(key, CommitStatus::NotAttempted))?;
        let work = pending_work
            .filter(|value| value.key() == key)
            .context(group_decision_failure::AlreadyResolvedSnafu { key })?;
        if work.requires_snapshot_fetch() {
            Self::remove_pending_group_work(transaction, key).await?;
            return Ok(PendingGroupDecisionOutcome::UnsupportedSnapshot);
        }
        let activation = match work {
            PendingGroupDecisionRecord::GroupInvitation(invitation) => {
                let activation = PendingGroupActivationRecord::GroupInvitation(invitation);
                transaction
                    .upsert_pending_group_activation(activation.clone())
                    .await
                    .context(DecisionContext::new(key, CommitStatus::NotAttempted))?;
                activation
            }
            PendingGroupDecisionRecord::MigrationProposal(proposal) => {
                Self::accept_migration_proposal(transaction, proposal)
                    .await
                    .context(DecisionContext::new(key, CommitStatus::NotAttempted))?
            }
        };
        Ok(PendingGroupDecisionOutcome::Activation(Box::new(
            activation,
        )))
    }

    /// Remove inactive material only after the exact addressed decision was removed.
    async fn remove_pending_group_work(
        transaction: &mut dyn ReplicationStoreTransaction,
        key: PendingGroupWorkKey,
    ) -> Result<(), GroupDecisionError> {
        let removed = transaction
            .remove_pending_group_decision(key)
            .await
            .context(DecisionContext::new(key, CommitStatus::NotAttempted))?;
        ensure!(
            removed,
            group_decision_failure::AlreadyResolvedSnafu { key }
        );
        transaction
            .remove_inactive_replication_group_material(key.group_id())
            .await
            .context(DecisionContext::new(key, CommitStatus::NotAttempted))?;
        Ok(())
    }

    /// Commit one response from policy or the listener and return its effect on pending work.
    async fn apply_pending_group_decision_response(
        &mut self,
        response: PendingGroupDecisionResponse,
    ) -> Result<PendingGroupDecisionOutcome, GroupDecisionError> {
        let key = response.key;
        let mut transaction = self
            .store
            .begin_transaction()
            .await
            .context(DecisionContext::new(key, CommitStatus::NotAttempted))?;
        let outcome = match response.response {
            PendingGroupDecisionResponseKind::Accept => {
                Self::accept_pending_group_work(transaction.as_mut(), key).await?
            }
            PendingGroupDecisionResponseKind::Reject { .. } => {
                Self::remove_pending_group_work(transaction.as_mut(), key).await?;
                PendingGroupDecisionOutcome::Rejected
            }
        };
        let active_groups = transaction
            .load_replication_groups()
            .await
            .context(DecisionContext::new(key, CommitStatus::NotAttempted))?;
        let next_group_state = self
            .group_memberships
            .build_runtime_state_from_active_records(&self.local_member, active_groups)
            .context(DecisionContext::new(key, CommitStatus::NotAttempted))?;
        transaction
            .commit()
            .await
            .context(DecisionContext::new(key, CommitStatus::Uncertain))?;
        self.publish_group_state(next_group_state);
        if let PendingGroupDecisionOutcome::Activation(activation) = &outcome
            && let PendingGroupActivationRecord::MigrationProposal(proposal) = activation.as_ref()
        {
            self.notify_catch_up_finalised(
                proposal.migration_id.old_group_id,
                proposal.final_versions.clone(),
            );
        }
        Ok(outcome)
    }

    /// Submit one encoded live update to the group-broadcast layer.
    fn submit_group_update(&mut self, prepared_publish: &PreparedLocalPublish) {
        self.group_broadcast.trigger(
            GroupBroadcastPortRequest::build_submit(DeliveryClass::BestEffort)
                .for_member_in_group(self.local_member.clone(), prepared_publish.group_id)
                .with_payload(prepared_publish.payload.clone()),
        );
    }

    /// Submit one runtime envelope through reliable delivery using its authority scope.
    fn submit_reliable_runtime_message(
        &mut self,
        recipient: MemberIdentity,
        message: &RuntimeMessage,
    ) {
        let payload = message.encode_proto_to_bytes();
        let submission =
            group_submission(&self.local_member, recipient, message.group_id(), payload);
        self.reliable_delivery
            .trigger(ReliableDeliveryPortRequest::Submit {
                submit: submission,
                reply_to: None,
            });
    }

    /// Register a staging attempt and request its first delivery write.
    ///
    /// The dispatch must have remote recipients and the target must have no outstanding attempt.
    fn start_group_distribution_staging(
        &mut self,
        dispatch: PreparedGroupDispatch,
        continuation: GroupDistributionContinuation,
    ) -> HandlerResult {
        let group_id = dispatch.target_group_id();
        let Entry::Vacant(attempt) = self.group_distribution_attempts.entry(group_id) else {
            panic!("duplicate group distribution attempt for {group_id}");
        };
        let submit = dispatch
            .submissions()
            .next()
            .expect("group distribution requires a remote recipient");
        attempt.insert(GroupDistributionAttempt::First(Box::new(
            PendingGroupDistributionFirstStage {
                dispatch,
                continuation,
            },
        )));
        let reply_to = self
            .ctx
            .actor_ref()
            .recipient_with(ReplicationRuntimeMessage::GroupDistributionFirstStageReply);
        self.reliable_delivery
            .trigger(ReliableDeliveryPortRequest::SubmitStaged {
                submit,
                correlation_id: group_id.0,
                reply_to,
            });
        Handled::OK
    }

    /// Pipeline the remaining writes when the private first-stage reply succeeds.
    fn handle_group_distribution_first_stage_reply(
        &mut self,
        reply: ReliableDeliveryStageResult,
    ) -> HandlerResult {
        let group_id = GroupId(reply.correlation_id);
        let state = self
            .group_distribution_attempts
            .get_mut(&group_id)
            .unwrap_or_else(|| panic!("unexpected first-stage reply for group {group_id}"));
        let GroupDistributionAttempt::First(pending) =
            std::mem::replace(state, GroupDistributionAttempt::Remaining)
        else {
            panic!("duplicate first-stage reply for group {group_id}");
        };
        let PendingGroupDistributionFirstStage {
            dispatch,
            continuation,
        } = *pending;
        match reply.result {
            Ok(batch) => {
                let staged = stage_remaining_group_distribution(&dispatch, batch);
                self.spawn_local(async move |mut async_self| {
                    let result = staged.await;
                    async_self.handle_group_distribution_staged(group_id, continuation, result)
                });
                Handled::OK
            }
            Err(error) => self.handle_group_distribution_staged(group_id, continuation, Err(error)),
        }
    }

    /// Pass the staging outcome to the local continuation while keeping the attempt registered.
    fn handle_group_distribution_staged(
        &mut self,
        group_id: GroupId,
        continuation: GroupDistributionContinuation,
        result: GroupDistributionStageOutcome,
    ) -> HandlerResult {
        let attempt = self
            .group_distribution_attempts
            .get_mut(&group_id)
            .unwrap_or_else(|| panic!("unexpected staging completion for group {group_id}"));
        assert_matches!(
            attempt,
            GroupDistributionAttempt::Remaining,
            "duplicate staging completion for group {group_id}"
        );
        *attempt = GroupDistributionAttempt::Finishing;
        match continuation {
            GroupDistributionContinuation::Create { creation, reply } => match result {
                Ok(batch) => self.handle_staged_group_creation(*creation, reply, batch),
                Err(source) => self.finish_group_distribution(
                    group_id,
                    GroupDistributionIntroduction::Created(Some(reply)),
                    Err(create_group_failure::StagingSnafu.into_error(source)),
                ),
            },
            GroupDistributionContinuation::AcceptReplacement { replacement, reply } => match result
            {
                Ok(batch) => Handled::block_on(self, async move |mut async_self| {
                    async_self
                        .accept_local_replacement(replacement, reply, Some(batch))
                        .await
                }),
                Err(source) => {
                    self.remove_finishing_group_distribution_attempt(group_id);
                    reply_api(
                        self.log(),
                        reply,
                        Err(membership_failure::StagingSnafu.into_error(source).into()),
                    );
                    Handled::OK
                }
            },
            GroupDistributionContinuation::ActivateReplacement(replacement) => match result {
                Ok(batch) => Handled::block_on(self, async move |mut async_self| {
                    async_self
                        .activate_local_replacement(replacement, None, Some(batch), false)
                        .await
                }),
                Err(error) => {
                    let migration_id = replacement.proposal.migration_id;
                    let retry = group_distribution_batch_can_retry(&error);
                    warn!(
                        self.log(),
                        "Could not stage accepted replacement {migration_id}: {error}"
                    );
                    self.defer_group_distribution(
                        group_id,
                        GroupDistributionIntroduction::Reconciled,
                        option_when!(
                            retry,
                            GroupDistributionRetry::Replacement(LocalReplacementRetry::Recover(
                                migration_id
                            ))
                        ),
                    );
                    Handled::OK
                }
            },
            GroupDistributionContinuation::Publish { key, introduction } => match result {
                Ok(batch) => {
                    self.publish_group_distribution(key, introduction, batch);
                    Handled::OK
                }
                Err(error) => self.fail_group_distribution_publication(key, introduction, error),
            },
        }
    }

    /// Validate creation input and allocate the ID used to prepare the new group.
    fn prepare_created_group(
        &self,
        req: CreateGroupRequest,
    ) -> Result<PreparedCreatedGroup, CreateGroupFailure> {
        let CreateGroupRequest {
            group_name,
            message,
            members,
            group_schema,
        } = req;
        let group_name = group_name.map(|name| name.trim().to_owned());
        ensure!(
            group_name.as_ref().is_none_or(|name| !name.is_empty()),
            create_group_failure::EmptyGroupNameSnafu
        );
        let requested_members = creator_first_member_order(members, &self.local_member)?;
        let members = GroupMembers::from_ordered_members(requested_members)
            .context(create_group_failure::InvalidMembersSnafu)?;

        Ok(PreparedCreatedGroup {
            group_id: GroupId::new_random(),
            group_name,
            message,
            members,
            group_schema,
        })
    }

    /// Read the maximum group size for inlining bootstrap public key bundles.
    fn read_max_inline_bootstrap_public_key_bundles(&self) -> usize {
        self.ctx.config().read_or_default_warn(
            self.log(),
            &config_keys::BOOTSTRAP_MAX_INLINE_PUBLIC_KEY_BUNDLES,
        )
    }

    /// Prepare a store-encrypted group secret and the setup message for bootstrap recipients.
    ///
    /// The setup message carries full public key bundles up to and including the configured
    /// member-count limit. Larger groups carry key fingerprints.
    pub(super) async fn prepare_group_setup(
        security: &DeliverySecurity,
        max_inline_public_key_bundles: usize,
        group_id: GroupId,
        members: &GroupMembers,
    ) -> Result<PreparedGroupSetup, GroupSetupError> {
        let group_key =
            DeliverySecurity::generate_group_key().context(group_setup_error::SecuritySnafu)?;
        let public_keys = security
            .public_keys_for_members(members)
            .await
            .context(group_setup_error::SecuritySnafu)?;
        let inline_public_bundles = DeliverySecurity::should_inline_bootstrap_keys(
            members.len(),
            max_inline_public_key_bundles,
        );
        let setup_member_keys = public_keys.map_values(|public_keys| {
            BootstrapMemberKeyMessage::from_selected_key(public_keys, inline_public_bundles)
        });
        let security_material = security
            .seal_group_secret(group_id.0, &group_key)
            .context(group_setup_error::SecuritySnafu)?;
        let group_setup = GroupSetupMessage::from_group_key(
            members.ordered_members(),
            setup_member_keys,
            group_key,
        )
        .context(group_setup_error::BuildGroupSetupSnafu)?;
        Ok(PreparedGroupSetup {
            security_material,
            group_setup: Arc::new(group_setup),
        })
    }

    /// Compute canonical proposed membership, with the local initiator first.
    fn proposed_members_for_change(
        &self,
        current_members: &GroupMembers,
        req: &ChangeGroupMembershipRequest,
    ) -> Result<GroupMembers, ChangeGroupMembershipFailure> {
        let mut final_members = current_members.iter().collect::<HashSet<_>>();
        for member in &req.remove_members {
            final_members.remove(member);
        }
        final_members.extend(req.add_members.iter().cloned());
        let includes_local_member = final_members.remove(&self.local_member);
        ensure!(
            includes_local_member,
            membership_failure::LocalMemberMissingSnafu {
                local_member: self.local_member.clone(),
            }
        );

        let mut proposed_member_list = Vec::with_capacity(final_members.len() + 1);
        proposed_member_list.push(self.local_member.clone());
        proposed_member_list.extend(final_members);
        GroupMembers::from_ordered_members(proposed_member_list)
            .context(membership_failure::InvalidMembersSnafu)
    }

    /// Prepare local state and outbound payloads for a membership change request.
    async fn prepare_membership_migration(
        &mut self,
        req: ChangeGroupMembershipRequest,
    ) -> Result<PreparedMembershipMigration, ChangeGroupMembershipFailure> {
        let old_group_id = req.group_id;
        ensure!(
            old_group_id != GroupId::NIL,
            membership_failure::NilGroupIdSnafu
        );
        let mut transaction = self
            .store
            .begin_read_transaction()
            .await
            .with_context(|_| MembershipStoreContext::before_commit())?;
        let persisted_group = transaction
            .load_replication_group(&old_group_id)
            .await
            .with_context(|_| MembershipStoreContext::before_commit())?
            .context(membership_failure::UnknownGroupSnafu {
                group_id: old_group_id,
            })?;
        ensure!(
            persisted_group.lifecycle.is_writable()
                && !self.group_distribution_attempts.contains_key(&old_group_id),
            membership_failure::GroupNotWritableSnafu {
                group_id: old_group_id,
            }
        );
        let group_schema = persisted_group.group_schema.clone();
        let inherited_group_name = persisted_group.group_name.clone();
        let local_group =
            LoadedGroupMeta::from_replication_group_record(&self.local_member, persisted_group)
                .context(MembershipPreparationContext::new())?;
        let proposed_members = self.proposed_members_for_change(&local_group.members, &req)?;
        let group_name = match req.group_name {
            GroupNameUpdate::Clear => None,
            GroupNameUpdate::Inherit => inherited_group_name,
            GroupNameUpdate::Set(name) => {
                let name = name.trim().to_owned();
                ensure!(!name.is_empty(), membership_failure::EmptyGroupNameSnafu);
                Some(name)
            }
        };
        let initial_snapshot = pending_group::build_inline_initial_snapshot(
            transaction.as_mut(),
            old_group_id,
            &group_schema,
        )
        .await?;
        transaction
            .release()
            .await
            .with_context(|_| MembershipStoreContext::before_commit())?;

        let new_group_id = GroupId::new_random();
        let prepared_setup = Self::prepare_group_setup(
            &self.security,
            self.max_inline_bootstrap_public_key_bundles,
            new_group_id,
            &proposed_members,
        )
        .await
        .context(MembershipSetupContext)?;
        let migration_id = MigrationId {
            old_group_id,
            new_group_id,
        };
        let proposal = MigrationProposal {
            migration_id,
            final_versions: local_group.version_vector,
            proposed_members: prepared_setup.group_setup.members().to_vec(),
            group_schema,
            initial_snapshot,
            group_name,
            message: req.message,
        };
        Ok(PreparedMembershipMigration {
            proposal,
            prepared_setup,
            predecessor_members: local_group.members,
        })
    }

    /// Accept locally prepared work if the predecessor is still writable at the prepared cut.
    async fn commit_local_replacement_acceptance(
        &mut self,
        replacement: &PreparedLocalReplacement,
    ) -> Result<(), ChangeGroupMembershipFailure> {
        let migration_id = replacement.proposal.migration_id;
        let final_versions = &replacement.proposal.final_versions;
        let mut transaction = self
            .store
            .begin_transaction()
            .await
            .with_context(|_| MembershipStoreContext::before_commit())?;
        let old_group = transaction
            .load_replication_group(&migration_id.old_group_id)
            .await
            .with_context(|_| MembershipStoreContext::before_commit())?
            .context(membership_failure::AcceptanceConflictSnafu { migration_id })?;
        ensure!(
            old_group.lifecycle.is_writable() && old_group.version_vector == *final_versions,
            membership_failure::AcceptanceConflictSnafu { migration_id }
        );
        transaction
            .ensure_replication_group_material(replacement.material.clone())
            .await
            .with_context(|_| MembershipStoreContext::before_commit())?;
        Self::save_accepted_migration_proposal(
            transaction.as_mut(),
            &old_group,
            replacement.proposal.clone(),
        )
        .await
        .context(MembershipAcceptanceContext)?;
        let active_groups = transaction
            .load_replication_groups()
            .await
            .with_context(|_| MembershipStoreContext::before_commit())?;
        let next_group_state = self
            .group_memberships
            .build_runtime_state_from_active_records(&self.local_member, active_groups)
            .context(MembershipPreparationContext::new())?;
        transaction
            .commit()
            .await
            .with_context(|_| MembershipStoreContext::acceptance_commit(migration_id))?;
        self.publish_group_state(next_group_state);
        self.notify_catch_up_finalised(migration_id.old_group_id, final_versions.clone());
        Ok(())
    }

    /// Activate accepted pending work and prepare its listener event.
    async fn activate_pending_group_record(
        &mut self,
        record: PendingGroupActivationRecord,
    ) -> Result<PendingGroupActivationOutcome, GroupActivationError> {
        let committed = self
            .commit_pending_group_activation(record, GroupActivationMode::Open)
            .await?;
        let group_id = committed.key.group_id();
        self.build_pending_activation_outcome(committed)
            .await
            .context(activation::PostCommitStoreAccessSnafu { group_id })
    }

    /// Activate accepted work using its stored group material and install the new live state.
    async fn commit_pending_group_activation(
        &mut self,
        record: PendingGroupActivationRecord,
        mode: GroupActivationMode,
    ) -> Result<CommittedPendingGroupActivation, GroupActivationError> {
        let activation_record = record.into_activation_record();
        let key = activation_record.key;
        let group_id = activation_record.group_id;
        let migration_cutover = activation_record.migration_cutover;
        let group_schema = activation_record.group_schema;
        let mut transaction = self
            .store
            .begin_transaction()
            .await
            .context(activation::StoreAccessSnafu)?;
        let mut material = transaction
            .load_replication_group_material(&group_id)
            .await
            .context(activation::StoreAccessSnafu)?
            .context(activation::MissingGroupMaterialSnafu { group_id })?;
        material.group_name = activation_record.group_name;
        transaction
            .ensure_replication_group_material(material.clone())
            .await
            .context(activation::StoreAccessSnafu)?;
        let group_record = self.validate_activation_group_material(
            group_id,
            activation_record.proposed_members,
            &group_schema,
            &material,
        )?;
        let member_count = group_record.member_count();
        transaction
            .activate_replication_group(group_id, group_record.version_vector.clone(), mode)
            .await
            .context(activation::StoreAccessSnafu)?;
        pending_group::embed_initial_snapshot(
            transaction.as_mut(),
            group_id,
            member_count,
            &group_schema,
            activation_record.initial_snapshot,
        )
        .await?;
        let mut hosted_predecessor = None;
        if let Some(cutover) = &migration_cutover {
            let old_group = transaction
                .load_replication_group(&cutover.old_group_id)
                .await
                .context(activation::StoreAccessSnafu)?
                .context(group_lifecycle::UnknownGroupSnafu {
                    group_id: cutover.old_group_id,
                })
                .context(activation::CloseOldGroupSnafu)?;
            Self::validate_migration_activation_schema(&old_group, group_id, &group_schema)?;
            let closed =
                Self::accepted_closed_lifecycle(&old_group, group_id, &cutover.final_versions)
                    .context(activation::CloseOldGroupSnafu)?;
            hosted_predecessor =
                Some((old_group.local_member_index, cutover.final_versions.clone()));
            transaction
                .update_replication_group_lifecycle(&cutover.old_group_id, closed)
                .await
                .context(activation::StoreAccessSnafu)?;
        }
        match mode {
            GroupActivationMode::Open => {
                transaction
                    .remove_pending_group_activation(key)
                    .await
                    .context(activation::StoreAccessSnafu)?;
            }
            GroupActivationMode::Distributing => {
                transaction
                    .promote_pending_group_replacement_distribution(key)
                    .await
                    .context(activation::StoreAccessSnafu)?;
            }
        }
        let active_groups = transaction
            .load_replication_groups()
            .await
            .context(activation::StoreAccessSnafu)?;
        let next_group_state = self
            .group_memberships
            .build_runtime_state_from_active_records(
                &self.local_member,
                active_groups.iter().cloned(),
            )
            .context(activation::InstallGroupSnafu { group_id })?;
        let read_token = Self::group_read_token_from_groups(&active_groups, group_id)
            .context(activation::InstallGroupSnafu { group_id })?;
        transaction
            .commit()
            .await
            .context(activation::CommitSnafu { group_id })?;
        self.publish_group_state(next_group_state);
        Ok(CommittedPendingGroupActivation {
            key,
            group_schema,
            hosted_predecessor,
            read_token,
        })
    }

    /// Build the listener event payload after the accepted activation has committed.
    ///
    /// Failure to open the provider transaction occurs after pending work has
    /// been removed. Callers must turn that error into an unrecoverable runtime
    /// fault so the application can restart and explicitly resynchronise rows.
    async fn build_pending_activation_outcome(
        &mut self,
        committed: CommittedPendingGroupActivation,
    ) -> Result<PendingGroupActivationOutcome, StoreError> {
        let CommittedPendingGroupActivation {
            key,
            group_schema,
            hosted_predecessor,
            read_token,
        } = committed;
        let read_transaction = self.store.begin_read_transaction().await?;
        let (read_position, rows): (DataChangeReadPosition, Box<RowProvider>) = match key {
            PendingGroupWorkKey::GroupInvitation {
                group_id,
                source: crate::api::GroupInvitationSource::Creation,
            } => (
                DataChangeReadPosition::new(DataChangeLineage::GroupIntroduced, read_token),
                Box::new(StoreActivationRowProvider::for_creation(
                    read_transaction,
                    group_id,
                    &group_schema,
                )),
            ),
            PendingGroupWorkKey::GroupInvitation {
                source: crate::api::GroupInvitationSource::Migration { migration_id },
                ..
            } => (
                DataChangeReadPosition::new(
                    DataChangeLineage::GroupReplacement { migration_id },
                    read_token,
                ),
                Box::new(StoreActivationRowProvider::unavailable_replacement(
                    read_transaction,
                    migration_id,
                    &group_schema,
                )),
            ),
            PendingGroupWorkKey::MigrationProposal { migration_id } => {
                let (local_member_index, final_versions) = hosted_predecessor
                    .expect("migration proposal activation must close its hosted predecessor");
                (
                    DataChangeReadPosition::new(
                        DataChangeLineage::GroupReplacement { migration_id },
                        read_token,
                    ),
                    Box::new(StoreActivationRowProvider::hosted_replacement(
                        read_transaction,
                        migration_id,
                        &group_schema,
                        local_member_index,
                        final_versions,
                    )),
                )
            }
        };
        Ok(PendingGroupActivationOutcome {
            read_position,
            rows,
        })
    }

    fn next_local_update_id(
        local_group: &LoadedGroupMeta,
        group_id: GroupId,
    ) -> Result<UpdateId, PublicationFailure> {
        let applied_version = local_group.applied_version(local_group.local_member_index);
        ensure!(
            applied_version < MAX_VERSION_VALUE,
            PublishContext::group_failure(group_id, PublishGroupFailure::ExhaustedUpdateIds)
        );
        let next_local_version = applied_version + 1;
        Ok(UpdateId {
            version: next_local_version,
            node_index: local_group.local_member_index.as_u32(),
        })
    }

    /// Stage local row mutations as schema operations for one replication update.
    ///
    /// This is the local `SchemaOperation -> Update(ReadVV)` boundary: the
    /// caller supplies the freshly allocated `UpdateId`, and every effective
    /// schema operation produced for the publish batch is encoded with exactly
    /// that change id. The surrounding publish transaction captures `ReadVV`
    /// before applying the mutations, persists the same `UpdateId` and `ReadVV`,
    /// and sends both values in the outbound `Update`.
    ///
    /// `last_changed_versions` is the causal frontier of the new update and is
    /// stored on every row image affected by the publish.
    fn build_local_dataset_updates(
        group_id: GroupId,
        dataset_state: &mut replay::PublishDatasetState,
        changes: Vec<RowMutation>,
        update_id: UpdateId,
        last_changed_versions: &VersionVector,
    ) -> Result<PreparedLocalChanges, PublicationFailure> {
        let mut encoded_operations: HashMap<
            DatasetId,
            Vec<flotsync_messages::datamodel::SchemaOperation>,
        > = HashMap::new();
        let mut row_writes: HashMap<DatasetId, Vec<DatasetRowStateWrite>> = HashMap::new();
        let mut row_changes = Vec::new();

        'changes: for mutation in changes {
            let row_id = mutation.row_id().clone();
            let applied_operation = match mutation {
                RowMutation::Upsert { row, .. } => {
                    dataset_state.apply_upsert(&row_id, row, update_id)?
                }
                RowMutation::Delete { .. } => {
                    let applied_delete = dataset_state.apply_delete(&row_id, update_id)?;
                    Some(applied_delete)
                }
            };
            let Some(applied_operation) = applied_operation else {
                continue 'changes;
            };
            encoded_operations
                .entry(row_id.dataset_id.clone())
                .or_default()
                .push(applied_operation.encoded_operation);
            if let Some(row_change) = applied_operation.row_change {
                row_changes.push(row_change);
            }
            row_writes
                .entry(row_id.dataset_id.clone())
                .or_default()
                .push(applied_operation.row_write);
        }

        ensure!(
            !encoded_operations.is_empty(),
            PublishContext::group_rejection(group_id, PublishGroupRejection::NoEffectiveChanges)
        );
        let dataset_updates = encoded_operations
            .into_iter()
            .map(|(dataset_id, operations)| DatasetUpdateRecord {
                dataset_id,
                operations,
            })
            .collect();
        let row_patches = row_writes
            .into_iter()
            .map(|(dataset_id, actions)| DatasetRowStatePatch {
                group_id,
                dataset_id,
                actions,
                change_id: update_id,
                last_changed_versions: last_changed_versions.clone(),
            })
            .collect();
        Ok(PreparedLocalChanges {
            dataset_updates,
            row_patches,
            row_changes,
        })
    }

    /// Convert one runtime update message into the stored update-record shape.
    fn build_replication_update_record(
        sender: MemberIdentity,
        message: UpdateMessage,
        applied_locally: bool,
    ) -> ReplicationUpdateRecord {
        ReplicationUpdateRecord {
            group_id: message.group_id,
            update_id: message.update_id,
            sender,
            read_versions: message.read_versions,
            dataset_updates: message
                .dataset_updates
                .into_iter()
                .map(DatasetUpdateRecord::from)
                .collect(),
            applied_locally,
        }
    }

    /// Publish one local change batch through one store transaction.
    #[allow(
        clippy::too_many_lines,
        reason = "Keep request validation, store writes and the commit boundary in one flow."
    )]
    async fn publish_changes_transactionally(
        &mut self,
        request: PublishChangesRequest,
    ) -> Result<PreparedLocalPublish, PublicationFailure> {
        let PublishChangesRequest {
            read_token,
            changes,
        } = request;
        let TouchedGroupRows {
            group_id,
            dataset_rows,
        } = collect_group_row_scope(&changes)?;
        let group_schema = self.group_memberships.group_schema(&group_id).context(
            PublishContext::group_rejection(group_id, PublishGroupRejection::UnknownGroup),
        )?;
        let mut transaction = self
            .store
            .begin_transaction()
            .await
            .context(PublishStoreContext::new(group_id))?;
        let persisted_group = transaction
            .load_replication_group(&group_id)
            .await
            .context(PublishStoreContext::new(group_id))?;
        let persisted_group = persisted_group.with_context(|| {
            error!(
                self.log(),
                "Hosted publication group {group_id} is missing from the store"
            );
            PublishContext::group_failure(group_id, PublishGroupFailure::InconsistentGroupState)
        })?;
        ensure!(
            persisted_group.lifecycle.is_writable()
                && !self.group_distribution_attempts.contains_key(&group_id),
            PublishContext::group_rejection(group_id, PublishGroupRejection::GroupNotWritable)
        );
        for dataset_id in dataset_rows.keys() {
            ensure!(
                group_schema.schema(dataset_id).is_some(),
                PublishContext::group_rejection(
                    group_id,
                    PublishGroupRejection::UnknownDataset {
                        dataset_id: dataset_id.clone(),
                    }
                )
            );
        }
        let mut local_group =
            LoadedGroupMeta::from_replication_group_record(&self.local_member, persisted_group)
                .map_err(|source| {
                    error!(
                        self.log(),
                        "Invalid stored metadata for publication group {group_id}: {source:?}"
                    );
                    PublishContext::group_failure(
                        group_id,
                        PublishGroupFailure::InconsistentGroupState,
                    )
                    .build()
                })?;
        ensure!(
            read_token.group_id() == group_id,
            PublishContext::group_rejection(
                group_id,
                PublishGroupRejection::ReadTokenGroupMismatch {
                    read_token_group_id: read_token.group_id(),
                }
            )
        );
        let read_versions = read_token.version().clone();
        ensure!(
            read_versions.num_members() == local_group.member_count(),
            PublishContext::group_rejection(
                group_id,
                PublishGroupRejection::ReadTokenMemberCountMismatch {
                    read_token_member_count: read_versions.num_members().get(),
                    persisted_member_count: local_group.member_count().get(),
                }
            )
        );
        ensure!(
            matches!(
                local_group.version_vector.partial_cmp(&read_versions),
                Some(std::cmp::Ordering::Equal | std::cmp::Ordering::Greater)
            ),
            PublishContext::group_rejection(
                group_id,
                PublishGroupRejection::ReadTokenIncludesUnappliedUpdates,
            )
        );
        let mut dataset_state = replay::load_publish_dataset_state(
            transaction.as_mut(),
            group_schema.as_ref(),
            group_id,
            local_group.member_count(),
            dataset_rows,
            &read_versions,
        )
        .await?;
        let update_id = Self::next_local_update_id(&local_group, group_id)?;
        let last_changed_versions = read_versions.with_update_applied(update_id);
        let prepared_local_changes = Self::build_local_dataset_updates(
            group_id,
            &mut dataset_state,
            changes,
            update_id,
            &last_changed_versions,
        )?;
        local_group.mark_applied(update_id);

        let persisted_update = ReplicationUpdateRecord {
            group_id,
            update_id,
            sender: self.local_member.clone(),
            read_versions: read_versions.clone(),
            dataset_updates: prepared_local_changes.dataset_updates.clone(),
            applied_locally: true,
        };
        Self::apply_dataset_row_patches(
            transaction.as_mut(),
            group_schema.as_ref(),
            prepared_local_changes.row_patches,
        )
        .await
        .context(PublishStoreContext::new(group_id))?;
        transaction
            .append_replication_update(persisted_update)
            .await
            .context(PublishStoreContext::new(group_id))?;
        transaction
            .update_replication_group_version_vector(&group_id, local_group.version_vector)
            .await
            .context(PublishStoreContext::new(group_id))?;
        let read_token = read_token.with_update_applied(update_id);
        transaction.commit().await.map_err(|source| {
            let location = snafu::location!();
            error!(
                self.log(),
                "Commit for publication group {group_id} failed at {location}: {source:?}"
            );
            PublicationFailure::OutcomeUnknown {
                source: PublishUncertainty::Commit { source },
            }
        })?;

        let message = RuntimeMessage::Update(Box::new(UpdateMessage {
            group_id,
            update_id,
            read_versions,
            dataset_updates: prepared_local_changes
                .dataset_updates
                .into_iter()
                .map(Into::into)
                .collect(),
        }));
        let payload = message.encode_proto_to_bytes();
        Ok(PreparedLocalPublish {
            group_id,
            update_id,
            read_token,
            payload,
            row_changes: prepared_local_changes.row_changes,
        })
    }

    fn submit_summary_reply(
        &mut self,
        route: SummaryReplyRoute,
        message: SummaryRequestMessage,
        summary: &RuntimeMessage,
    ) -> Result<(), InboundDeliveryError> {
        match route {
            SummaryReplyRoute::Reliable {
                recipient,
                processed,
            } => {
                self.submit_reliable_runtime_message(recipient, summary);
                processed
                    .complete()
                    .context(inbound::CompleteProcessedPromiseSnafu {
                        group_id: message.group_id,
                    })?;
            }
            SummaryReplyRoute::GroupBroadcast => {
                self.group_broadcast.trigger(
                    GroupBroadcastPortRequest::build_submit(DeliveryClass::BestEffort)
                        .for_member_in_group(self.local_member.clone(), message.group_id)
                        .with_payload(summary.encode_proto_to_bytes()),
                );
            }
        }
        Ok(())
    }

    fn handle_inbound_summary_request(
        &mut self,
        context: InboundDeliveryContext,
        route: SummaryReplyRoute,
        message: SummaryRequestMessage,
    ) -> HandlerResult {
        let store = self.store.clone();
        trace!(self.log(), "Received replication summary request";
            "delivery" => %context, "group" => %message.group_id, "operation" => %message.correlation_id);
        Handled::block_on(self, async move |mut async_self| {
            let reply = async {
                let summary = Self::load_summary_message_from_store(store, message).await?;
                async_self.submit_summary_reply(route, message, &summary)
            }
            .await;
            if let Err(error) = reply {
                let failure = InboundDeliveryFailure::new(context, error);
                let action = async_self.record_inbound_failure(&failure);
                panic_if_fatal_inbound_failure(action, &failure);
            } else {
                trace!(async_self.log(), "Submitted replication summary response";
                    "delivery" => %context, "group" => %message.group_id, "operation" => %message.correlation_id);
            }
            Handled::OK
        })
    }

    fn handle_inbound_pending_group_decision(
        &mut self,
        context: InboundDeliveryContext,
        deliver: ReliableDeliveryDeliver,
        record: PendingGroupDecisionRecord,
        group_setup: Arc<GroupSetupMessage>,
    ) -> HandlerResult {
        let group_id = record.group_id();
        let sender = deliver.envelope.header.sender.clone();
        let processed = deliver.processed;
        Handled::block_on(self, async move |mut async_self| {
            let reply = async {
                let outcome = async_self
                    .install_pending_group_delivery(record, group_setup, sender)
                    .await?;
                match outcome {
                    PendingGroupDeliveryOutcome::Processed => processed
                        .complete()
                        .context(inbound::CompleteProcessedPromiseSnafu { group_id }),
                    PendingGroupDeliveryOutcome::DeferredWhileDistributing => {
                        drop(processed);
                        Ok(())
                    }
                }
            }
            .await;
            if let Err(error) = reply {
                if error.is_unrecoverable() {
                    return Err(error)
                        .whatever_unrecoverable("inbound group activation failed after commit");
                }
                let failure = InboundDeliveryFailure::new(context, error);
                let action = async_self.record_inbound_failure(&failure);
                panic_if_fatal_inbound_failure(action, &failure);
            }
            Handled::OK
        })
    }

    /// Classify a proposal using cheap persisted ids and cuts before setup decryption.
    async fn classify_migration_proposal_arrival(
        &mut self,
        proposal: &MigrationProposal,
    ) -> Result<MigrationProposalArrival, InboundDeliveryError> {
        let old_group_id = proposal.migration_id.old_group_id;
        let mut transaction = self
            .store
            .begin_read_transaction()
            .await
            .context(inbound::StoreAccessSnafu)?;
        let old_group = transaction
            .load_replication_group(&old_group_id)
            .await
            .context(inbound::StoreAccessSnafu)?
            .context(inbound::UnknownHostedGroupSnafu {
                group_id: old_group_id,
            })?;
        let arrival = if self.group_distribution_attempts.contains_key(&old_group_id) {
            MigrationProposalArrival::DeferredWhileDistributing
        } else {
            Self::classify_migration_proposal_lifecycle(&old_group.lifecycle, proposal)
        };
        transaction
            .release()
            .await
            .context(inbound::StoreAccessSnafu)?;
        if arrival != MigrationProposalArrival::DeferredWhileDistributing {
            ensure!(
                old_group
                    .group_schema
                    .has_same_schema_definitions(&proposal.group_schema),
                inbound::MigrationSchemaMismatchSnafu {
                    old_group_id,
                    new_group_id: proposal.migration_id.new_group_id,
                }
            );
        }
        Ok(arrival)
    }

    /// Compare one proposal with the accepted target and cut of an old group.
    fn classify_migration_proposal_lifecycle(
        lifecycle: &ReplicationGroupLifecycle,
        proposal: &MigrationProposal,
    ) -> MigrationProposalArrival {
        let new_group_id = proposal.migration_id.new_group_id;
        match lifecycle {
            ReplicationGroupLifecycle::Distributing => {
                MigrationProposalArrival::DeferredWhileDistributing
            }
            ReplicationGroupLifecycle::Open => MigrationProposalArrival::Candidate,
            ReplicationGroupLifecycle::ReadOnly {
                successor_group_id,
                final_versions,
            }
            | ReplicationGroupLifecycle::Closed {
                successor_group_id,
                final_versions,
            } if *successor_group_id == new_group_id
                && *final_versions == proposal.final_versions =>
            {
                MigrationProposalArrival::AcceptedReplay
            }
            _ => MigrationProposalArrival::RejectedConflict,
        }
    }

    /// Validate inbound setup and reuse matching encrypted material on replay.
    ///
    /// Validation intentionally finishes its read transaction before security
    /// checks because those checks may perform independent security-store
    /// operations. Kompact serialises work through this component, so its group
    /// state cannot change through the runtime between this phase and pending
    /// persistence. The later write transaction remains authoritative: it
    /// ensures compatible group material, refreshes metadata, and rejects
    /// conflicting target-keyed work.
    async fn validate_inbound_group_setup(
        &mut self,
        record: &PendingGroupDecisionRecord,
        group_setup: &GroupSetupMessage,
        sender: &MemberIdentity,
    ) -> Result<ValidatedInboundGroupSetup, InboundDeliveryError> {
        let group_id = record.group_id();
        let group_name = record.group_name().map(str::to_owned);
        let members = GroupMembers::from_ordered_members(group_setup.members().to_vec())
            .context(inbound::InvalidGroupSetupMembersSnafu)?;
        Self::validate_group_setup_membership(group_id, &members, &self.local_member, sender)?;
        let member_keys =
            GroupMemberKeys::from_ordered_member_keys(group_setup.ordered_member_key_ids())
                .context(inbound::InvalidGroupSetupMembersSnafu)?;
        let local_member_index = member_keys
            .member_index(&self.local_member)
            .expect("group setup membership validation requires the local member");
        let group_schema = record.group_schema().clone();
        let mut read_transaction = self
            .store
            .begin_read_transaction()
            .await
            .context(inbound::StoreAccessSnafu)?;
        let existing_material = read_transaction
            .load_replication_group_material(&group_id)
            .await
            .context(inbound::StoreAccessSnafu)?;
        let already_active = read_transaction
            .load_replication_group(&group_id)
            .await
            .context(inbound::StoreAccessSnafu)?
            .is_some();
        read_transaction
            .release()
            .await
            .context(inbound::StoreAccessSnafu)?;

        let material = if let Some(mut existing_material) = existing_material {
            let definition_matches = existing_material.matches_definition(
                group_id,
                &member_keys,
                local_member_index,
                &group_schema,
            );
            if !definition_matches {
                let result: Result<(), GroupInstallError> =
                    ConflictingExistingGroupSnafu { group_id }.fail();
                result.context(inbound::InstallGroupSetupSnafu { group_id })?;
            }
            self.security
                .validate_existing_group_setup_security(
                    group_id,
                    group_setup,
                    sender,
                    &existing_material.security_material,
                )
                .await
                .context(inbound::GroupSetupSecuritySnafu)?;
            existing_material.group_name = group_name;
            existing_material
        } else {
            let security_material = self
                .security
                .prepare_security_material_from_group_setup(group_id, group_setup, sender)
                .await
                .context(inbound::GroupSetupSecuritySnafu)?;
            ReplicationGroupMaterialRecord {
                group_id,
                group_name,
                member_keys,
                local_member_index,
                group_schema,
                security_material,
            }
        };
        Ok(ValidatedInboundGroupSetup {
            material,
            already_active,
        })
    }

    /// Remove any inactive state for work rejected by current policy.
    async fn reject_pending_group_delivery(
        &mut self,
        key: PendingGroupWorkKey,
        group_id: GroupId,
    ) -> Result<(), InboundDeliveryError> {
        let mut transaction = self
            .store
            .begin_transaction()
            .await
            .context(inbound::StoreAccessSnafu)?;
        transaction
            .remove_pending_group_decision(key)
            .await
            .context(inbound::StoreAccessSnafu)?;
        transaction
            .remove_pending_group_activation(key)
            .await
            .context(inbound::StoreAccessSnafu)?;
        transaction
            .remove_inactive_replication_group_material(group_id)
            .await
            .context(inbound::StoreAccessSnafu)?;
        transaction
            .commit()
            .await
            .context(inbound::StoreAccessSnafu)
    }

    /// Atomically persist verified material and unresolved listener work.
    async fn persist_pending_group_listener_decision(
        &mut self,
        material: ReplicationGroupMaterialRecord,
        record: PendingGroupDecisionRecord,
    ) -> Result<(), InboundDeliveryError> {
        let mut transaction = self
            .store
            .begin_transaction()
            .await
            .context(inbound::StoreAccessSnafu)?;
        transaction
            .ensure_replication_group_material(material)
            .await
            .context(inbound::StoreAccessSnafu)?;
        transaction
            .upsert_pending_group_decision(record)
            .await
            .context(inbound::StoreAccessSnafu)?;
        transaction
            .commit()
            .await
            .context(inbound::StoreAccessSnafu)
    }

    /// Atomically persist verified material and accepted activation work.
    async fn persist_pending_group_auto_activation(
        &mut self,
        material: ReplicationGroupMaterialRecord,
        record: PendingGroupDecisionRecord,
    ) -> Result<PendingGroupActivationRecord, InboundDeliveryError> {
        let mut transaction = self
            .store
            .begin_transaction()
            .await
            .context(inbound::StoreAccessSnafu)?;
        transaction
            .ensure_replication_group_material(material)
            .await
            .context(inbound::StoreAccessSnafu)?;
        let activation = match record {
            PendingGroupDecisionRecord::GroupInvitation(invitation) => {
                let activation = PendingGroupActivationRecord::GroupInvitation(invitation);
                transaction
                    .upsert_pending_group_activation(activation.clone())
                    .await
                    .context(inbound::StoreAccessSnafu)?;
                activation
            }
            PendingGroupDecisionRecord::MigrationProposal(proposal) => {
                Self::accept_migration_proposal(transaction.as_mut(), proposal)
                    .await
                    .context(inbound::AcceptMigrationSnafu)?
            }
        };
        let next_group_state =
            if let PendingGroupActivationRecord::MigrationProposal(proposal) = &activation {
                let group_id = proposal.migration_id.old_group_id;
                let active_groups = transaction
                    .load_replication_groups()
                    .await
                    .context(inbound::StoreAccessSnafu)?;
                let snapshot = self
                    .group_memberships
                    .build_runtime_state_from_active_records(&self.local_member, active_groups)
                    .context(inbound::InvalidPersistedGroupSnafu { group_id })?;
                Some(snapshot)
            } else {
                None
            };
        transaction
            .commit()
            .await
            .context(inbound::StoreAccessSnafu)?;
        if let Some(next_group_state) = next_group_state {
            self.publish_group_state(next_group_state);
        }
        if let PendingGroupActivationRecord::MigrationProposal(proposal) = &activation {
            self.notify_catch_up_finalised(
                proposal.migration_id.old_group_id,
                proposal.final_versions.clone(),
            );
        }
        Ok(activation)
    }

    /// Verify and persist one invitation or admissible migration candidate.
    ///
    /// Once a target is active, source and consumed-snapshot replay validation
    /// is optional; this implementation still validates material and security
    /// before refreshing metadata without reopening the decision.
    async fn install_pending_group_candidate(
        &mut self,
        record: PendingGroupDecisionRecord,
        group_setup: Arc<GroupSetupMessage>,
        sender: MemberIdentity,
    ) -> Result<(), InboundDeliveryError> {
        let group_id = record.group_id();
        let validated = self
            .validate_inbound_group_setup(&record, group_setup.as_ref(), &sender)
            .await?;
        if validated.already_active {
            let mut transaction = self
                .store
                .begin_transaction()
                .await
                .context(inbound::StoreAccessSnafu)?;
            transaction
                .ensure_replication_group_material(validated.material)
                .await
                .context(inbound::StoreAccessSnafu)?;
            let active_groups = transaction
                .load_replication_groups()
                .await
                .context(inbound::StoreAccessSnafu)?;
            let next_group_state = self
                .group_memberships
                .build_runtime_state_from_active_records(&self.local_member, active_groups)
                .context(inbound::InvalidPersistedGroupSnafu { group_id })?;
            transaction
                .commit()
                .await
                .context(inbound::StoreAccessSnafu)?;
            self.publish_group_state(next_group_state);
            return Ok(());
        }

        match self.pending_group_policy_decision(&record).await? {
            PolicyDecision::AutoReject => {
                self.reject_pending_group_delivery(record.key(), group_id)
                    .await
            }
            PolicyDecision::AskListener => {
                self.persist_pending_group_listener_decision(validated.material, record.clone())
                    .await?;
                self.notify_pending_group_decision_listener(record).await
            }
            PolicyDecision::AutoAccept => {
                let activation = self
                    .persist_pending_group_auto_activation(validated.material, record)
                    .await?;
                let outcome = self
                    .activate_pending_group_record(activation)
                    .await
                    .context(inbound::PendingGroupActivationSnafu)?;
                notify_pending_activation_data_changes(self.listener.clone(), outcome)
                    .await
                    .context(inbound::NotifyListenerSnafu)
            }
        }
    }

    /// Refresh metadata carried by a replay of an already accepted migration.
    ///
    /// The accepted old-group direction validates the target and cut. The
    /// consumed initial snapshot is intentionally not revalidated.
    async fn refresh_accepted_migration_replay(
        &mut self,
        record: PendingGroupDecisionRecord,
        group_setup: Arc<GroupSetupMessage>,
        sender: MemberIdentity,
    ) -> Result<(), InboundDeliveryError> {
        let validated = self
            .validate_inbound_group_setup(&record, group_setup.as_ref(), &sender)
            .await?;
        let group_id = record.group_id();
        let already_active = validated.already_active;
        let mut transaction = self
            .store
            .begin_transaction()
            .await
            .context(inbound::StoreAccessSnafu)?;
        if validated.material.local_member_index == MemberIndex::new(0)
            && (!already_active
                || transaction
                    .load_pending_group_distribution(&group_id)
                    .await
                    .context(inbound::StoreAccessSnafu)?
                    .is_some())
        {
            // Local staged delivery must keep the original proposal and its group name.
            return Ok(());
        }
        transaction
            .ensure_replication_group_material(validated.material)
            .await
            .context(inbound::StoreAccessSnafu)?;
        if !already_active {
            transaction
                .upsert_pending_group_activation(record.into_activation())
                .await
                .context(inbound::StoreAccessSnafu)?;
        }
        let next_group_state = if already_active {
            let active_groups = transaction
                .load_replication_groups()
                .await
                .context(inbound::StoreAccessSnafu)?;
            let snapshot = self
                .group_memberships
                .build_runtime_state_from_active_records(&self.local_member, active_groups)
                .context(inbound::InvalidPersistedGroupSnafu { group_id })?;
            Some(snapshot)
        } else {
            None
        };
        transaction
            .commit()
            .await
            .context(inbound::StoreAccessSnafu)?;
        if let Some(next_group_state) = next_group_state {
            self.publish_group_state(next_group_state);
        }
        Ok(())
    }

    /// Classify migration arrivals before installing admissible pending work.
    async fn install_pending_group_delivery(
        &mut self,
        record: PendingGroupDecisionRecord,
        group_setup: Arc<GroupSetupMessage>,
        sender: MemberIdentity,
    ) -> Result<PendingGroupDeliveryOutcome, InboundDeliveryError> {
        let migration_arrival = match &record {
            PendingGroupDecisionRecord::GroupInvitation(_) => None,
            PendingGroupDecisionRecord::MigrationProposal(proposal) => {
                let arrival = self.classify_migration_proposal_arrival(proposal).await?;
                Some((proposal.migration_id, arrival))
            }
        };
        match migration_arrival {
            None | Some((_, MigrationProposalArrival::Candidate)) => {
                self.install_pending_group_candidate(record, group_setup, sender)
                    .await?;
            }
            Some((_, MigrationProposalArrival::AcceptedReplay)) => {
                self.refresh_accepted_migration_replay(record, group_setup, sender)
                    .await?;
            }
            Some((_, MigrationProposalArrival::DeferredWhileDistributing)) => {
                return Ok(PendingGroupDeliveryOutcome::DeferredWhileDistributing);
            }
            Some((migration_id, MigrationProposalArrival::RejectedConflict)) => {
                trace!(
                    self.log(),
                    "rejecting migration proposal from old group {} to target {} because another direction was already accepted",
                    migration_id.old_group_id,
                    migration_id.new_group_id,
                );
                // Retrying cannot change the immutable accepted direction, so
                // successful processing lets reliable delivery retire it.
            }
        }
        Ok(PendingGroupDeliveryOutcome::Processed)
    }

    fn handle_reliable_delivery(
        &mut self,
        deliver: ReliableDeliveryDeliver,
    ) -> Result<HandlerResult, InboundDeliveryFailure> {
        let context = InboundDeliveryContext::reliable(&deliver.envelope.header);
        let memberships = self.group_memberships.snapshot();
        let decode_context = RuntimeMessageDecodeContext::new(memberships.as_ref());
        let message_res = RuntimeMessage::decode_proto_view_from_slice_with(
            &deliver.envelope.payload.bytes,
            decode_context,
        )
        .context(inbound::DecodeMessageSnafu);
        let message = match message_res {
            Ok(message) => message,
            Err(error) => return Err(InboundDeliveryFailure::new(context, error)),
        };
        let message_group_id = message.group_id();
        let ReliableMessageScope::Group {
            group_id: envelope_group_id,
        } = deliver.envelope.header.scope
        else {
            let error = InboundDeliveryError::ReliableMessageMissingGroupScope { message_group_id };
            return Err(InboundDeliveryFailure::new(context, error));
        };
        if envelope_group_id != message_group_id {
            let error = InboundDeliveryError::ReliableMessageGroupMismatch {
                envelope_group_id,
                message_group_id,
            };
            return Err(InboundDeliveryFailure::new(context, error));
        }
        match message {
            RuntimeMessage::GroupInvitation(message) => {
                let (invitation, group_setup) = message.into_parts();
                Ok(self.handle_inbound_pending_group_decision(
                    context,
                    deliver,
                    PendingGroupDecisionRecord::GroupInvitation(invitation),
                    group_setup,
                ))
            }
            RuntimeMessage::MigrationProposal(message) => {
                let (proposal, group_setup) = message.into_parts();
                Ok(self.handle_inbound_pending_group_decision(
                    context,
                    deliver,
                    PendingGroupDecisionRecord::MigrationProposal(proposal),
                    group_setup,
                ))
            }
            RuntimeMessage::Update(_) => Err(InboundDeliveryFailure::new(
                context,
                InboundDeliveryError::UnexpectedReliableMessage,
            )),
            RuntimeMessage::NeedRange(_) | RuntimeMessage::UpdateBatch(_) => {
                Err(InboundDeliveryFailure::new(
                    context,
                    InboundDeliveryError::UnexpectedReliableMessage,
                ))
            }
            RuntimeMessage::SummaryRequest(message) => {
                let sender = deliver.envelope.header.sender.clone();
                Ok(self.handle_inbound_summary_request(
                    context,
                    SummaryReplyRoute::Reliable {
                        recipient: sender,
                        processed: deliver.processed,
                    },
                    message,
                ))
            }
            RuntimeMessage::Summary(message) => {
                let sender = deliver.envelope.header.sender.clone();
                let summary = summary_from_message(sender, message);
                Ok(self.handle_observed_summary(summary))
            }
        }
    }

    fn handle_group_delivery(
        &mut self,
        deliver: &GroupBroadcastDeliver,
    ) -> Result<HandlerResult, InboundDeliveryFailure> {
        let context = InboundDeliveryContext::group(&deliver.envelope.header);
        let sender = deliver.envelope.header.sender.clone();
        let memberships = self.group_memberships.snapshot();
        let decode_context = RuntimeMessageDecodeContext::new(memberships.as_ref());
        let message = match RuntimeMessage::decode_proto_view_from_slice_with(
            &deliver.envelope.payload.bytes,
            decode_context,
        )
        .context(inbound::DecodeMessageSnafu)
        {
            Ok(message) => message,
            Err(error) => return Err(InboundDeliveryFailure::new(context, error)),
        };
        match message {
            RuntimeMessage::GroupInvitation(_) | RuntimeMessage::MigrationProposal(_) => Err(
                InboundDeliveryFailure::new(context, InboundDeliveryError::UnexpectedGroupMessage),
            ),
            RuntimeMessage::Update(message) => Ok(self.handle_update(context, sender, *message)),
            RuntimeMessage::UpdateBatch(message) => {
                Ok(self.handle_update_batch(context, sender, message))
            }
            RuntimeMessage::NeedRange(_) => {
                // CatchUpManagerComponent owns NeedRange processing on group broadcast.
                Ok(Handled::OK)
            }
            RuntimeMessage::Summary(message) => {
                let summary = summary_from_message(sender, message);
                Ok(self.handle_observed_summary(summary))
            }
            RuntimeMessage::SummaryRequest(message) => Ok(self.handle_inbound_summary_request(
                context,
                SummaryReplyRoute::GroupBroadcast,
                message,
            )),
        }
    }

    /// Persist one inbound update and apply every newly-ready successor inside
    /// the same store transaction.
    #[allow(
        clippy::too_many_lines,
        reason = "The inbound transaction is intentionally linear to keep causality checks and rollback handling auditable."
    )]
    async fn persist_and_apply_update(
        &mut self,
        origin: InboundUpdateOrigin,
        message: UpdateMessage,
    ) -> Result<InboundUpdateOutcome, InboundDeliveryError> {
        let group_id = message.group_id;
        let group_schema = self
            .group_memberships
            .group_schema(&group_id)
            .context(inbound::UnknownHostedGroupSnafu { group_id })?;
        let mut transaction = self
            .store
            .begin_transaction()
            .await
            .context(inbound::StoreAccessSnafu)?;
        let persisted_group = transaction
            .load_replication_group(&group_id)
            .await
            .context(inbound::StoreAccessSnafu)?;
        let persisted_group =
            persisted_group.context(inbound::UnknownHostedGroupSnafu { group_id })?;
        if !persisted_group.lifecycle.accepts_inbound_replication()
            || self.group_distribution_attempts.contains_key(&group_id)
        {
            transaction
                .commit()
                .await
                .context(inbound::StoreAccessSnafu)?;
            return Ok(InboundUpdateOutcome::default());
        }
        let lifecycle = persisted_group.lifecycle.clone();
        let local_group =
            LoadedGroupMeta::from_replication_group_record(&self.local_member, persisted_group)
                .context(inbound::InvalidPersistedGroupSnafu { group_id })?;
        let producer = Self::validated_inbound_update_producer(
            &local_group,
            group_id,
            origin,
            message.update_id,
        )?;
        let exceeds_final_versions = lifecycle.final_versions().is_some_and(|final_versions| {
            message.update_id.version
                > final_versions.version_at(message.update_id.node_index as usize)
        });
        if exceeds_final_versions {
            transaction
                .commit()
                .await
                .context(inbound::StoreAccessSnafu)?;
            return Ok(InboundUpdateOutcome::default());
        }
        let incoming_available_range = UpdateRangeMessage::from(message.update_id);
        let needed_ranges = Self::missing_ranges_for_update_frontier(
            &local_group.version_vector,
            message.group_id,
            message.update_id,
            &message.read_versions,
        )?;
        let mut needed_ranges = Self::bound_update_ranges(&lifecycle, needed_ranges);
        let inbound_update = Self::build_replication_update_record(producer, message, false);
        validate_inbound_update_read_versions(&inbound_update)?;
        if local_group.has_applied(inbound_update.update_id) {
            transaction
                .commit()
                .await
                .context(inbound::StoreAccessSnafu)?;
            return Ok(InboundUpdateOutcome {
                event_batches: ListenerDataChangeBatches::new(),
                needed_ranges,
                observed_available: vec![incoming_available_range],
            });
        }

        if let Some(existing_update) = transaction
            .load_replication_update(&group_id, inbound_update.update_id)
            .await
            .context(inbound::StoreAccessSnafu)?
        {
            ensure!(
                existing_update == inbound_update,
                inbound::ConflictingPersistedUpdateSnafu {
                    group: group_id,
                    update: inbound_update.update_id,
                }
            );
        } else {
            let touched_dataset_ids = inbound_update
                .dataset_updates
                .iter()
                .map(|dataset_update| dataset_update.dataset_id.clone())
                .collect::<HashSet<_>>();
            for dataset_id in touched_dataset_ids {
                ensure!(
                    group_schema.schema(&dataset_id).is_some(),
                    inbound::MissingDatasetSchemaSnafu {
                        group_id,
                        dataset_id,
                    }
                );
            }
            validate_update_mapping(&inbound_update, group_schema.as_ref())?;
            transaction
                .append_replication_update(inbound_update.clone())
                .await
                .context(inbound::StoreAccessSnafu)?;
        }

        let pending_updates = load_update_dependencies(
            transaction.as_mut(),
            group_id,
            ReplicationUpdateFilter::PendingApply,
        )
        .await
        .context(inbound::StoreAccessSnafu)?;
        let mut observed_available = vec![incoming_available_range];
        observed_available.extend(
            pending_updates
                .iter()
                .map(|update| UpdateRangeMessage::from(update.update_id)),
        );
        let mut pending_updates = PendingUpdateSet::from_updates(pending_updates);
        let mut local_group = local_group;
        let apply_plan = pending_updates.plan_apply_chain(&local_group);
        for applied_update_id in &apply_plan.already_applied {
            transaction
                .mark_replication_update_applied(&group_id, *applied_update_id)
                .await
                .context(inbound::StoreAccessSnafu)?;
        }
        if apply_plan.ready_chain.is_empty() {
            for blocked_update in &apply_plan.blocked_updates {
                let blocked_ranges = Self::missing_ranges_for_update_frontier(
                    &local_group.version_vector,
                    group_id,
                    blocked_update.update_id,
                    &blocked_update.read_versions,
                )?;
                needed_ranges.extend(Self::bound_update_ranges(&lifecycle, blocked_ranges));
            }
            transaction
                .commit()
                .await
                .context(inbound::StoreAccessSnafu)?;
            return Ok(InboundUpdateOutcome {
                event_batches: ListenerDataChangeBatches::new(),
                needed_ranges,
                observed_available,
            });
        }

        let ready_ids = apply_plan
            .ready_chain
            .iter()
            .map(|update| update.update_id)
            .collect::<HashSet<_>>();
        let touched_dataset_rows = load_ready_row_scope(
            transaction.as_mut(),
            group_id,
            group_schema.as_ref(),
            &ready_ids,
        )
        .await?;
        let touched_dataset_slices = replay::load_touched_dataset_slices(
            transaction.as_mut(),
            group_schema.as_ref(),
            group_id,
            &touched_dataset_rows,
        )
        .await
        .context(inbound::StoreAccessSnafu)?;
        let mut working_datasets =
            replay::materialise_dataset_slices(group_schema.as_ref(), touched_dataset_slices);
        let mut event_batches = ListenerDataChangeBatches::new();
        for scheduled_update in &apply_plan.ready_chain {
            let ready_update =
                load_scheduled_pending_update(transaction.as_mut(), group_id, scheduled_update)
                    .await?;
            let applied_batch =
                apply_one_update(&mut local_group, &mut working_datasets, &ready_update)?;
            if lifecycle.emits_data_changes() && !applied_batch.row_changes.is_empty() {
                let read_token = GroupReadToken::from_group_version(
                    group_id,
                    local_group.version_vector.clone(),
                );
                event_batches.push(ListenerDataChanges {
                    read_token,
                    row_changes: applied_batch.row_changes,
                });
            }
            Self::apply_dataset_row_patches(
                transaction.as_mut(),
                group_schema.as_ref(),
                applied_batch.row_patches,
            )
            .await
            .context(inbound::StoreAccessSnafu)?;
            transaction
                .mark_replication_update_applied(&group_id, scheduled_update.update_id)
                .await
                .context(inbound::StoreAccessSnafu)?;
        }
        for blocked_update in &apply_plan.blocked_updates {
            let blocked_ranges = Self::missing_ranges_for_update_frontier(
                &local_group.version_vector,
                group_id,
                blocked_update.update_id,
                &blocked_update.read_versions,
            )?;
            needed_ranges.extend(Self::bound_update_ranges(&lifecycle, blocked_ranges));
        }
        let applied_versions = local_group.version_vector.clone();
        transaction
            .update_replication_group_version_vector(&group_id, applied_versions)
            .await
            .context(inbound::StoreAccessSnafu)?;
        transaction
            .commit()
            .await
            .context(inbound::StoreAccessSnafu)?;
        Ok(InboundUpdateOutcome {
            event_batches,
            needed_ranges,
            observed_available,
        })
    }

    /// Persist one catch-up batch before emitting catch-up notifications.
    ///
    /// Each update is still processed in its own store transaction, but the
    /// derived catch-up notifications are accumulated until the batch finishes
    /// or fails. Listener notifications still follow each committed update so a
    /// later batch failure does not hide already-applied data changes.
    async fn persist_apply_and_notify_update_batch(
        &mut self,
        batch_sender: MemberIdentity,
        message: UpdateBatchMessage,
    ) -> Result<(), InboundDeliveryError> {
        let group_id = message.group_id;
        let mut observed_available = Vec::new();
        let mut needed_ranges = Vec::new();
        for update in message.updates {
            let outcome = match self
                .persist_and_apply_update(
                    InboundUpdateOrigin::Forwarder {
                        sender: batch_sender.clone(),
                    },
                    update,
                )
                .await
            {
                Ok(outcome) => outcome,
                Err(error) => {
                    self.notify_catch_up_available(group_id, observed_available);
                    self.notify_catch_up_needed(group_id, needed_ranges);
                    return Err(error);
                }
            };
            observed_available.extend(outcome.observed_available);
            needed_ranges.extend(outcome.needed_ranges);
            if let Err(error) =
                notify_listener_batches(self.listener.clone(), outcome.event_batches).await
            {
                self.notify_catch_up_available(group_id, observed_available);
                self.notify_catch_up_needed(group_id, needed_ranges);
                return Err(error);
            }
        }
        self.notify_catch_up_available(group_id, observed_available);
        self.notify_catch_up_needed(group_id, needed_ranges);
        Ok(())
    }

    fn handle_update(
        &mut self,
        context: InboundDeliveryContext,
        sender: MemberIdentity,
        message: UpdateMessage,
    ) -> HandlerResult {
        Handled::block_on(self, async move |mut async_self| {
            let group_id = message.group_id;
            let reply = async_self
                .persist_and_apply_update(InboundUpdateOrigin::Producer { sender }, message)
                .await;
            let error = match reply {
                Ok(outcome) => {
                    async_self.notify_catch_up_available(group_id, outcome.observed_available);
                    async_self.notify_catch_up_needed(group_id, outcome.needed_ranges);
                    notify_listener_batches(async_self.listener.clone(), outcome.event_batches)
                        .await
                        .err()
                }
                Err(error) => Some(error),
            };
            if let Some(error) = error {
                let failure = InboundDeliveryFailure::new(context, error);
                let action = async_self.record_inbound_failure(&failure);
                panic_if_fatal_inbound_failure(action, &failure);
            }
            Handled::OK
        })
    }

    fn handle_update_batch(
        &mut self,
        context: InboundDeliveryContext,
        batch_sender: MemberIdentity,
        message: UpdateBatchMessage,
    ) -> HandlerResult {
        trace!(self.log(), "Received peer catch-up batch";
            "peer" => %batch_sender, "group" => %message.group_id, "updates" => message.updates.len());
        // Keep batch application on the component's blocking path. These
        // helpers borrow component state mutably across awaits, and the
        // component is intentionally not Sync, so the future cannot be safely
        // detached with spawn_local. Blocking also prevents live updates or
        // publishes from interleaving between batch elements and making
        // listener ordering or catch-up notifications reflect an artificial
        // intermediate state.
        Handled::block_on(self, async move |mut async_self| {
            let error = async_self
                .persist_apply_and_notify_update_batch(batch_sender, message)
                .await
                .err();
            if let Some(error) = error {
                let failure = InboundDeliveryFailure::new(context, error);
                let action = async_self.record_inbound_failure(&failure);
                panic_if_fatal_inbound_failure(action, &failure);
            }
            Handled::OK
        })
    }

    fn handle_publish_changes(
        &mut self,
        ask: Ask<PublishChangesRequest, Result<PublishReceipt, PublishError>>,
    ) -> HandlerResult {
        let (promise, request) = ask.take();
        Handled::block_on(self, async move |mut async_self| {
            let reply = match async_self.publish_changes_transactionally(request).await {
                Ok(prepared_publish) => {
                    let update_id = prepared_publish.update_id;
                    let read_token = prepared_publish.read_token.clone();
                    async_self.submit_group_update(&prepared_publish);
                    async_self.notify_catch_up_available(
                        prepared_publish.group_id,
                        vec![UpdateRangeMessage::from(update_id)],
                    );
                    let notification = notify_listener_data_changes(
                        async_self.listener.clone(),
                        smallvec![ListenerDataChanges {
                            read_token: read_token.clone(),
                            row_changes: prepared_publish.row_changes,
                        }],
                    )
                    .await;
                    match notification {
                        Ok(()) => Ok(PublishReceipt {
                            update_id,
                            read_token,
                        }),
                        Err(source) => Err(PublicationFailure::CommittedListenerFailed {
                            update_id,
                            read_token,
                            source,
                        }),
                    }
                }
                Err(error) => Err(error),
            };
            reply_api(async_self.log(), promise, reply.map_err(ApiError::from));
            Handled::OK
        })
    }

    fn handle_assess_public_key_bundle(
        &mut self,
        ask: Ask<
            AssessPublicKeyBundleRequest,
            Result<PublicKeyBundleReport, PublicKeyBundleAssessmentError>,
        >,
    ) -> HandlerResult {
        let (promise, request) = ask.take();
        let security = self.security.clone();
        self.spawn_local(move |async_self| async move {
            let reply = security
                .assess_public_key_bundle(request)
                .await
                .map_err(ApiError::from);
            reply_api(async_self.log(), promise, reply);
            Handled::OK
        });
        Handled::OK
    }

    fn handle_record_public_key_bundle_feedback(
        &mut self,
        ask: Ask<RecordPublicKeyBundleFeedbackRequest, Result<(), PublicKeyBundleFeedbackError>>,
    ) -> HandlerResult {
        let (promise, request) = ask.take();
        let security = self.security.clone();
        self.spawn_local(move |async_self| async move {
            let reply = security
                .record_public_key_bundle_feedback(request)
                .await
                .map_err(ApiError::from);
            reply_api(async_self.log(), promise, reply);
            Handled::OK
        });
        Handled::OK
    }

    fn handle_local_public_key_bundle(
        &mut self,
        ask: Ask<(), Result<PublicKeyBundle, ApiError<Infallible>>>,
    ) -> HandlerResult {
        let (promise, ()) = ask.take();
        let reply = Ok(self.security.local_public_key_bundle());
        reply_api(self.log(), promise, reply);
        Handled::OK
    }

    fn handle_known_member_keys(
        &mut self,
        ask: Ask<(), Result<KnownMemberKeysReport, KnownMemberKeysError>>,
    ) -> HandlerResult {
        let (promise, ()) = ask.take();
        let security = self.security.clone();
        self.spawn_local(move |async_self| async move {
            let reply = security
                .known_member_keys_report()
                .await
                .map_err(ApiError::from);
            reply_api(async_self.log(), promise, reply);
            Handled::OK
        });
        Handled::OK
    }

    /// Look up a stored bundle and reply to the application without evaluating local trust.
    fn handle_known_public_key_bundle(
        &mut self,
        ask: Ask<MemberKeyId, Result<Option<PublicKeyBundle>, KnownPublicKeyBundleError>>,
    ) -> HandlerResult {
        let (promise, key_id) = ask.take();
        self.spawn_local(move |async_self| async move {
            let reply = async_self
                .security
                .known_public_key_bundle(key_id)
                .await
                .map_err(ApiError::from);
            reply_api(async_self.log(), promise, reply);
            Handled::OK
        });
        Handled::OK
    }

    fn handle_request_summary(
        &mut self,
        ask: Ask<SummaryRequest, Result<Summary, SummaryError>>,
    ) -> HandlerResult {
        let (promise, request) = ask.take();
        if let Err(error) = validate_summary_membership(self.group_memberships.as_ref(), &request) {
            reply_api(self.log(), promise, Err(error.into()));
            return Handled::OK;
        }
        Handled::block_on(self, async move |async_self| {
            let store = async_self.store.clone();
            let local_member = async_self.local_member.clone();
            let group_id = request.group_id;
            let reply = async move {
                let mut transaction = store
                    .begin_read_transaction()
                    .await
                    .context(SummaryStoreAccessSnafu { group_id })?;
                let group = transaction
                    .load_replication_group(&group_id)
                    .await
                    .context(SummaryStoreAccessSnafu { group_id })?;
                transaction
                    .release()
                    .await
                    .context(SummaryStoreAccessSnafu { group_id })?;
                let group = group.context(summary_failure::MissingStoredGroupSnafu { group_id })?;
                ensure!(
                    group.lifecycle.is_readable(),
                    summary_failure::GroupClosedSnafu { group_id }
                );
                Ok::<_, SummaryFailure>(group.version_vector)
            }
            .await;
            match reply {
                Ok(has_versions) if request.target == local_member => {
                    let summary =
                        Self::summary_for_request(request.group_id, local_member, has_versions);
                    reply_api(async_self.log(), promise, Ok(summary));
                }
                Ok(_) => {
                    // Temporary glue: public runtime API requests currently enter through
                    // this component and are then routed to the dedicated summary manager.
                    // See flotsync-ozi for revisiting this component boundary.
                    async_self.summary_request_manager.tell(
                        SummaryRequestManagerMessage::RequestSummary(Ask::new(promise, request)),
                    );
                }
                Err(error) => {
                    reply_api(async_self.log(), promise, Err(error.into()));
                }
            }
            Handled::OK
        })
    }

    /// Inspect local progress after a peer summary and derive catch-up notifications.
    ///
    /// Returns `Some` for a group that accepts replication and `None` for a missing or
    /// distributing group.
    async fn inspect_summary_catch_up(
        store: Arc<dyn ReplicationStore>,
        local_member: MemberIdentity,
        summary: Summary,
    ) -> Result<Option<SummaryCatchUpObservation>, InboundDeliveryError> {
        let mut transaction = store
            .begin_read_transaction()
            .await
            .context(inbound::StoreAccessSnafu)?;
        let Some(persisted_group) = transaction
            .load_replication_group(&summary.group_id)
            .await
            .context(inbound::StoreAccessSnafu)?
        else {
            return Ok(None);
        };
        if !persisted_group.lifecycle.accepts_inbound_replication() {
            return Ok(None);
        }
        let mut pending_cursor = PageCursor::new(ReplicationUpdatesQuery::new(
            summary.group_id,
            ReplicationUpdateFilter::PendingApply,
        ));
        let mut pending_batch = VecPageBatch::<
            UpdateRangeMessage,
            (),
            OwnedPageBatchInput<UpdateId>,
            _,
        >::unlimited_with(|update_id| {
            Ok::<_, BoxError>(UpdateRangeMessage::from(update_id))
        });
        transaction
            .load_replication_update_ids_into(&mut pending_cursor, &mut pending_batch)
            .await
            .map_err(StoreError::from)
            .context(inbound::StoreAccessSnafu)?;
        let lifecycle = persisted_group.lifecycle.clone();
        let bounded_summary_versions = lifecycle.bound_versions(&summary.has_versions);
        let local_group =
            LoadedGroupMeta::from_replication_group_record(&local_member, persisted_group)
                .context(inbound::InvalidPersistedGroupSnafu {
                    group_id: summary.group_id,
                })?;
        let summary_needed_ranges = local_group
            .version_vector
            .missing_version_ranges_to(&bounded_summary_versions)
            .into_iter()
            .map(UpdateRangeMessage::from)
            .collect_vec();
        let observed_available = Self::bound_update_ranges(&lifecycle, pending_batch.into_values());
        let needed_ranges = subtract_available_ranges(&summary_needed_ranges, &observed_available);
        Ok(Some(SummaryCatchUpObservation {
            group_id: summary.group_id,
            observed_available,
            needed_ranges,
        }))
    }

    /// Completes the peer summary read before admitting another runtime operation.
    fn handle_observed_summary(&mut self, summary: Summary) -> HandlerResult {
        // Defer catch-up while distribution is in progress. When the group opens,
        // GroupOpened prompts the summary manager to request fresh peer summaries.
        if self
            .group_distribution_attempts
            .contains_key(&summary.group_id)
        {
            trace!(self.log(), "Deferred peer catch-up while local group distribution is in progress";
                "peer" => %summary.responder, "group" => %summary.group_id);
            return Handled::OK;
        }
        // A blocking update suspends this component's spawned tasks. If a
        // spawned summary read holds SQLite locks that the update needs, the
        // update waits for a read that cannot resume. Complete the read in the
        // blocking turn so its transaction ends before an update can start.
        Handled::block_on(self, async move |async_self| {
            let store = async_self.store.clone();
            let local_member = async_self.local_member.clone();
            let group_id = summary.group_id;
            let peer = summary.responder.clone();
            if let Some(observation) = Self::inspect_summary_catch_up(store, local_member, summary)
                .await
                .whatever_benign("failed to inspect local progress for summary catch-up")?
            {
                trace!(async_self.log(), "Compared peer summary with local replication progress";
                    "peer" => %peer, "group" => %group_id, "missing_ranges" => observation.needed_ranges.len());
                async_self.notify_catch_up_available(
                    observation.group_id,
                    observation.observed_available,
                );
                async_self.notify_catch_up_needed(observation.group_id, observation.needed_ranges);
            } else {
                trace!(async_self.log(), "Peer summary did not start catch-up because the local group is missing or does not yet accept replication";
                    "peer" => %peer, "group" => %group_id);
            }
            Handled::OK
        })
    }

    /// Prepare a local creation and encode its original invitation for staging.
    async fn prepare_local_group_creation(
        &mut self,
        request: CreateGroupRequest,
    ) -> Result<(PreparedLocalGroupCreation, PreparedGroupDispatch), CreateGroupFailure> {
        let PreparedCreatedGroup {
            group_id,
            group_name,
            message,
            members,
            group_schema,
        } = self.prepare_created_group(request)?;
        let PreparedGroupSetup {
            security_material,
            group_setup,
        } = Self::prepare_group_setup(
            &self.security,
            self.max_inline_bootstrap_public_key_bundles,
            group_id,
            &members,
        )
        .await
        .context(GroupCreationSetupContext)?;
        let preparation = create_group_failure::PreparationSnafu {
            source_classification: None,
        };
        let member_keys =
            GroupMemberKeys::from_ordered_member_keys(group_setup.ordered_member_key_ids())
                .boxed()
                .context(preparation)?;
        let invitation = GroupInvitation::new_creation(
            group_id,
            group_setup.members().to_vec(),
            group_schema.clone(),
            InitialSnapshot::Empty,
            group_name.clone(),
            message,
        );
        let PreparedCreationDispatch {
            dispatch,
            invitation,
        } = PreparedGroupDispatch::creation(invitation, group_setup)
            .boxed()
            .context(preparation)?;
        let record = self.build_replication_group_record(
            group_id,
            group_name,
            member_keys,
            group_schema,
            security_material,
        );
        Ok((PreparedLocalGroupCreation { record, invitation }, dispatch))
    }

    /// Commit a fresh distributing group after staging and start publication.
    fn handle_staged_group_creation(
        &mut self,
        creation: PreparedLocalGroupCreation,
        reply: GroupCreationReply,
        batch: ReliableDeliveryBatchHandle,
    ) -> HandlerResult {
        let key = creation.invitation.work_key();
        let group_id = key.group_id();
        Handled::block_on(self, async move |mut async_self| {
            let introduction = GroupDistributionIntroduction::Created(Some(reply));
            // A commit error requires comparing the group and work with the original inputs.
            let committed = async_self
                .store_new_replication_group(
                    creation.record.clone(),
                    Some(creation.invitation.clone()),
                )
                .await;
            match committed {
                Ok(_) => {
                    async_self.publish_group_distribution(key, introduction, batch);
                    Handled::OK
                }
                Err(GroupInstallError::CommitGroup { source, .. }) => {
                    async_self
                        .confirm_staged_group_creation(creation, introduction, batch, Some(source))
                        .await
                }
                Err(error) => {
                    async_self.discard_group_distribution_batch(group_id, batch);
                    async_self.finish_group_distribution(
                        group_id,
                        introduction,
                        Err(GroupCreationInstallContext.into_error(error)),
                    )
                }
            }
        })
    }

    /// Decide whether to publish, discard, or preserve a batch after a creation commit error.
    async fn confirm_staged_group_creation(
        &mut self,
        creation: PreparedLocalGroupCreation,
        introduction: GroupDistributionIntroduction,
        batch: ReliableDeliveryBatchHandle,
        commit_error: Option<StoreError>,
    ) -> HandlerResult {
        let key = creation.invitation.work_key();
        let group_id = key.group_id();
        let checkpoint = GroupDistributionReconciliation::Creation(&creation);
        match self.reconcile_group_installation(checkpoint).await {
            Ok(Some(_)) => {
                self.publish_group_distribution(key, introduction, batch);
                Handled::OK
            }
            Ok(None) => {
                self.discard_group_distribution_batch(group_id, batch);
                self.remove_finishing_group_distribution_attempt(group_id);
                if let GroupDistributionIntroduction::Created(Some(reply)) = introduction
                    && let Some(error) = commit_error
                {
                    let error = create_group_failure::StoreAccessSnafu.into_error(error);
                    reply_api(self.log(), reply, Err(ApiError::from(error)));
                }
                Handled::OK
            }
            Err(error) => {
                warn!(
                    self.log(),
                    "Cannot confirm creation of group {group_id}: {error}"
                );
                let retry = option_when!(
                    group_distribution_can_retry(&error),
                    GroupDistributionRetry::ConfirmCreation {
                        creation: Box::new(creation),
                        batch,
                    }
                );
                if let Some(source) = commit_error {
                    self.fail_group_distribution(
                        group_id,
                        introduction,
                        create_group_failure::CommitUncertainSnafu { group_id }.into_error(source),
                        retry,
                    )
                } else {
                    self.defer_group_distribution(group_id, introduction, retry);
                    Handled::OK
                }
            }
        }
    }

    /// Publish a committed group's batch while keeping the component available for other work.
    fn publish_group_distribution(
        &mut self,
        key: PendingGroupWorkKey,
        introduction: GroupDistributionIntroduction,
        batch: ReliableDeliveryBatchHandle,
    ) {
        let published = batch.publish();
        self.spawn_local(async move |mut async_self| {
            let result = published.await;
            async_self.handle_group_distribution_publication(key, introduction, result)
        });
    }

    /// Open a successfully published group and serialise its application introduction.
    fn handle_group_distribution_publication(
        &mut self,
        key: PendingGroupWorkKey,
        introduction: GroupDistributionIntroduction,
        published: Result<(), ReliableDeliveryBatchError>,
    ) -> HandlerResult {
        match published {
            Ok(()) => self.handle_group_distribution_opening(key, introduction, false),
            Err(source) => self.fail_group_distribution_publication(key, introduction, source),
        }
    }

    /// Report a publication failure and arrange a new batch for retryable failures.
    fn fail_group_distribution_publication(
        &mut self,
        key: PendingGroupWorkKey,
        introduction: GroupDistributionIntroduction,
        source: ReliableDeliveryBatchError,
    ) -> HandlerResult {
        let group_id = key.group_id();
        let retry = option_when!(
            group_distribution_batch_can_retry(&source),
            GroupDistributionRetry::Restage(Some(key))
        );
        match key {
            PendingGroupWorkKey::MigrationProposal { migration_id } => self
                .fail_local_replacement_distribution(
                    group_id,
                    introduction,
                    membership_failure::DistributionPublicationSnafu { migration_id }
                        .into_error(source),
                    retry,
                ),
            PendingGroupWorkKey::GroupInvitation { .. } => self.fail_group_distribution(
                group_id,
                introduction,
                create_group_failure::DistributionPublicationSnafu { group_id }.into_error(source),
                retry,
            ),
        }
    }

    /// Serialise opening and any application introduction with later updates.
    fn handle_group_distribution_opening(
        &mut self,
        key: PendingGroupWorkKey,
        introduction: GroupDistributionIntroduction,
        retrying: bool,
    ) -> HandlerResult {
        Handled::block_on(self, async move |mut async_self| {
            async_self
                .open_group_distribution(key, introduction, retrying)
                .await
        })
    }

    /// Open an already published group and deliver any outstanding listener event.
    async fn open_group_distribution(
        &mut self,
        key: PendingGroupWorkKey,
        introduction: GroupDistributionIntroduction,
        retrying: bool,
    ) -> HandlerResult {
        let group_id = key.group_id();
        match self.open_published_group(key, retrying).await {
            Ok(read_token) => match introduction {
                GroupDistributionIntroduction::Created(_) => {
                    let result = self.introduce_created_group(read_token).await;
                    self.finish_group_distribution(group_id, introduction, result)
                }
                GroupDistributionIntroduction::Replacement {
                    mut activation,
                    reply,
                } => {
                    activation.read_token = read_token;
                    self.finish_local_replacement(*activation, reply).await
                }
                GroupDistributionIntroduction::Reconciled => {
                    self.remove_finishing_group_distribution_attempt(group_id);
                    Handled::OK
                }
            },
            Err(error) => self.fail_group_distribution_opening(key, introduction, error),
        }
    }

    /// Select the operation-specific opening failure and retry only local completion.
    fn fail_group_distribution_opening(
        &mut self,
        key: PendingGroupWorkKey,
        introduction: GroupDistributionIntroduction,
        error: GroupDistributionOpeningFailure,
    ) -> HandlerResult {
        use GroupDistributionOpeningCause as Cause;
        let group_id = key.group_id();
        let retry = option_when!(error.retry, GroupDistributionRetry::Open(key));
        match key {
            PendingGroupWorkKey::MigrationProposal { migration_id } => {
                let failure = match error.cause {
                    Cause::Checkpoint(error) => {
                        MembershipDistributionOpeningContext { migration_id }.into_error(error)
                    }
                    Cause::Uncommitted(error) => {
                        membership_failure::OpeningStoreAccessSnafu { migration_id }
                            .into_error(error)
                    }
                    Cause::Uncertain(error) => {
                        membership_failure::OpeningUncertainSnafu { migration_id }.into_error(error)
                    }
                };
                self.fail_local_replacement_distribution(group_id, introduction, failure, retry)
            }
            PendingGroupWorkKey::GroupInvitation { .. } => {
                let failure = match error.cause {
                    Cause::Checkpoint(error) => {
                        GroupDistributionOpeningContext { group_id }.into_error(error)
                    }
                    Cause::Uncommitted(error) => {
                        create_group_failure::OpeningStoreAccessSnafu { group_id }.into_error(error)
                    }
                    Cause::Uncertain(error) => {
                        create_group_failure::OpeningCommitUncertainSnafu { group_id }
                            .into_error(error)
                    }
                };
                self.fail_group_distribution(group_id, introduction, failure, retry)
            }
        }
    }

    /// Complete a published distribution and reconcile an ambiguous opening commit.
    ///
    /// A retry must first check whether an earlier attempt already opened the group.
    async fn open_published_group(
        &mut self,
        key: PendingGroupWorkKey,
        retrying: bool,
    ) -> Result<GroupReadToken, GroupDistributionOpeningFailure> {
        let group_id = key.group_id();
        if retrying {
            match self
                .reconcile_group_installation(GroupDistributionReconciliation::Opening(key))
                .await
            {
                Ok(Some(read_token)) => return Ok(read_token),
                Ok(None) => {
                    // The matching work is still pending, so completion can proceed.
                }
                Err(error) => {
                    return Err(GroupDistributionOpeningFailure {
                        retry: group_distribution_can_retry(&error),
                        cause: GroupDistributionOpeningCause::Checkpoint(error),
                    });
                }
            }
        }
        match self.complete_group_distribution(key).await {
            Ok(read_token) => Ok(read_token),
            Err(GroupInstallError::CommitGroup { source, .. }) => {
                let checkpoint = GroupDistributionReconciliation::Opening(key);
                match self.reconcile_group_installation(checkpoint).await {
                    Ok(Some(read_token)) => Ok(read_token),
                    Ok(None) => Err(GroupDistributionOpeningFailure {
                        retry: group_distribution_can_retry(&source),
                        cause: GroupDistributionOpeningCause::Uncommitted(source),
                    }),
                    Err(error) => {
                        warn!(
                            self.log(),
                            "Cannot confirm opening of group {group_id}: {error}"
                        );
                        Err(GroupDistributionOpeningFailure {
                            retry: group_distribution_can_retry(&error),
                            cause: GroupDistributionOpeningCause::Uncertain(source),
                        })
                    }
                }
            }
            Err(error) => Err(GroupDistributionOpeningFailure {
                retry: group_distribution_can_retry(&error),
                cause: GroupDistributionOpeningCause::Checkpoint(error),
            }),
        }
    }

    /// Request cleanup of unpublished work after a definite local precommit failure.
    fn discard_group_distribution_batch(
        &mut self,
        group_id: GroupId,
        batch: ReliableDeliveryBatchHandle,
    ) {
        let discarded = batch.discard();
        self.spawn_local(async move |async_self| {
            if let Err(error) = discarded.await {
                warn!(
                    async_self.log(),
                    "Failed to discard unpublished setup for group {group_id}: {error}"
                );
            }
            Handled::OK
        });
    }

    /// Notify the listener of the new open group before processing more updates.
    async fn introduce_created_group(
        &mut self,
        read_token: GroupReadToken,
    ) -> Result<GroupId, CreateGroupFailure> {
        let group_id = read_token.group_id();
        notify_listener_data_change(
            self.listener.clone(),
            DataChangeLineage::GroupIntroduced,
            ListenerDataChanges {
                read_token,
                row_changes: Vec::new(),
            },
        )
        .await
        .context(create_group_failure::ListenerSnafu { group_id })?;
        Ok(group_id)
    }

    /// Release the attempt and complete a still-waiting creation observer.
    fn finish_group_distribution(
        &mut self,
        group_id: GroupId,
        introduction: GroupDistributionIntroduction,
        result: Result<GroupId, CreateGroupFailure>,
    ) -> HandlerResult {
        self.remove_finishing_group_distribution_attempt(group_id);
        match introduction {
            GroupDistributionIntroduction::Created(Some(reply)) => {
                reply_api(self.log(), reply, result.map_err(ApiError::from));
            }
            GroupDistributionIntroduction::Created(None)
            | GroupDistributionIntroduction::Reconciled => {
                if let Err(error) = result {
                    warn!(
                        self.log(),
                        "Group {group_id} opened but introduction failed: {error}"
                    );
                }
            }
            GroupDistributionIntroduction::Replacement { .. } => {
                unreachable!("replacement does not finish with a creation result")
            }
        }
        Handled::OK
    }

    /// Report a failure for an active group before scheduling further work.
    fn fail_group_distribution(
        &mut self,
        group_id: GroupId,
        mut introduction: GroupDistributionIntroduction,
        failure: CreateGroupFailure,
        retry: Option<GroupDistributionRetry>,
    ) -> HandlerResult {
        warn!(
            self.log(),
            "Distribution for group {group_id} failed: {failure}"
        );
        if let GroupDistributionIntroduction::Created(reply) = &mut introduction
            && let Some(reply) = reply.take()
        {
            reply_api(self.log(), reply, Err(failure.into()));
        }
        self.defer_group_distribution(group_id, introduction, retry);
        Handled::OK
    }

    /// Complete a replacement observer on its first distribution failure while keeping its event owed.
    fn fail_local_replacement_distribution(
        &mut self,
        group_id: GroupId,
        mut introduction: GroupDistributionIntroduction,
        failure: ChangeGroupMembershipFailure,
        retry: Option<GroupDistributionRetry>,
    ) -> HandlerResult {
        warn!(
            self.log(),
            "Distribution for replacement group {group_id} failed: {failure}"
        );
        if let GroupDistributionIntroduction::Replacement { reply, .. } = &mut introduction
            && let Some(reply) = reply.take()
        {
            reply_api(self.log(), reply, Err(failure.into()));
        }
        self.defer_group_distribution(group_id, introduction, retry);
        Handled::OK
    }

    /// Release a finishing attempt before exiting or scheduling a retry.
    fn remove_finishing_group_distribution_attempt(&mut self, group_id: GroupId) {
        let attempt = self.group_distribution_attempts.remove(&group_id);
        assert_matches!(
            attempt,
            Some(GroupDistributionAttempt::Finishing),
            "unexpected distribution completion for group {group_id}"
        );
    }

    /// Replace the attempt with a single timer, or leave permanent failures for restart.
    fn defer_group_distribution(
        &mut self,
        group_id: GroupId,
        introduction: GroupDistributionIntroduction,
        retry: Option<GroupDistributionRetry>,
    ) {
        self.remove_finishing_group_distribution_attempt(group_id);
        if let Some(retry) = retry {
            self.schedule_group_distribution_retry(
                group_id,
                introduction,
                retry,
                self.group_distribution_retry_delay,
            );
        } else {
            error!(
                self.log(),
                "Stopping automatic distribution retries for group {group_id} until restart"
            );
            self.group_distribution_attempts
                .insert(group_id, GroupDistributionAttempt::AwaitRestart);
        }
    }

    /// Schedule one local turn for a group without an outstanding attempt.
    fn schedule_group_distribution_retry(
        &mut self,
        group_id: GroupId,
        introduction: GroupDistributionIntroduction,
        retry: GroupDistributionRetry,
        delay: Duration,
    ) {
        let timer = self.schedule_once(delay, move |component, expected| {
            component.retry_group_distribution(group_id, introduction, retry, &expected)
        });
        let previous = self
            .group_distribution_attempts
            .insert(group_id, GroupDistributionAttempt::Retry(timer));
        assert_matches!(previous, None, "duplicate retry for group {group_id}");
    }

    /// Resume the operation of the matching distribution retry timer.
    fn retry_group_distribution(
        &mut self,
        group_id: GroupId,
        introduction: GroupDistributionIntroduction,
        retry: GroupDistributionRetry,
        expected: &ScheduledTimer,
    ) -> HandlerResult {
        if matches!(self.group_distribution_attempts.get(&group_id),
            Some(GroupDistributionAttempt::Retry(timer)) if timer == expected)
        {
            self.group_distribution_attempts.remove(&group_id);
            match retry {
                GroupDistributionRetry::ConfirmCreation { creation, batch } => {
                    self.group_distribution_attempts
                        .insert(group_id, GroupDistributionAttempt::Finishing);
                    Handled::block_on(self, async move |mut async_self| {
                        async_self
                            .confirm_staged_group_creation(*creation, introduction, batch, None)
                            .await
                    })
                }
                GroupDistributionRetry::Restage(key) => {
                    self.start_group_distribution_recovery(group_id, key, introduction)
                }
                GroupDistributionRetry::Replacement(retry) => {
                    self.group_distribution_attempts
                        .insert(group_id, GroupDistributionAttempt::Finishing);
                    self.retry_local_replacement(retry)
                }
                GroupDistributionRetry::Open(key) => {
                    self.group_distribution_attempts
                        .insert(group_id, GroupDistributionAttempt::Finishing);
                    self.handle_group_distribution_opening(key, introduction, true)
                }
            }
        } else {
            // This timer no longer owns the attempt, so it has no work to resume.
            Handled::OK
        }
    }

    /// Reconstruct and stage one outstanding distribution without waiting for delivery.
    ///
    /// Serialise store loading so a later blocking handler cannot wait for connections
    /// held by suspended component futures.
    fn start_group_distribution_recovery(
        &mut self,
        group_id: GroupId,
        expected_key: Option<PendingGroupWorkKey>,
        introduction: GroupDistributionIntroduction,
    ) -> HandlerResult {
        let Entry::Vacant(attempt) = self.group_distribution_attempts.entry(group_id) else {
            panic!("duplicate recovery attempt for group {group_id}");
        };
        attempt.insert(GroupDistributionAttempt::Finishing);
        Handled::block_on(self, async move |mut async_self| {
            let runtime = &*async_self;
            let recovered = recover_group_distribution(
                runtime.store.as_ref(),
                &runtime.security,
                runtime.max_inline_bootstrap_public_key_bundles,
                group_id,
                expected_key,
            )
            .await;
            match recovered {
                Ok(Some((key, dispatch))) => {
                    async_self.remove_finishing_group_distribution_attempt(group_id);
                    async_self.start_group_distribution_staging(
                        dispatch,
                        GroupDistributionContinuation::Publish { key, introduction },
                    )
                }
                Ok(None) => {
                    if let Some(key) = expected_key {
                        async_self
                            .open_group_distribution(key, introduction, true)
                            .await
                    } else {
                        async_self.remove_finishing_group_distribution_attempt(group_id);
                        Handled::OK
                    }
                }
                Err(error) => {
                    warn!(
                        async_self.log(),
                        "Could not recover distribution for group {group_id}: {error}"
                    );
                    let retry = group_distribution_can_retry(&error);
                    async_self.defer_group_distribution(
                        group_id,
                        introduction,
                        option_when!(retry, GroupDistributionRetry::Restage(expected_key)),
                    );
                    Handled::OK
                }
            }
        })
    }

    /// Prepare and stage the creation independently of its optional observer.
    fn handle_create_group(
        &mut self,
        ask: Ask<CreateGroupRequest, Result<GroupId, CreateGroupError>>,
    ) -> HandlerResult {
        let (reply, request) = ask.take();
        Handled::block_on(self, async move |mut async_self| {
            match async_self.prepare_local_group_creation(request).await {
                Ok((creation, _dispatch)) if creation.record.member_count().get() == 1 => {
                    let committed = async_self
                        .store_new_replication_group(creation.record, None)
                        .await
                        .context(GroupCreationInstallContext);
                    let result = match committed {
                        Ok(read_token) => async_self.introduce_created_group(read_token).await,
                        Err(error) => Err(error),
                    };
                    reply_api(async_self.log(), reply, result.map_err(ApiError::from));
                    Handled::OK
                }
                Ok((creation, dispatch)) => async_self.start_group_distribution_staging(
                    dispatch,
                    GroupDistributionContinuation::Create {
                        creation: Box::new(creation),
                        reply,
                    },
                ),
                Err(error) => {
                    reply_api(async_self.log(), reply, Err(error.into()));
                    Handled::OK
                }
            }
        })
    }

    /// Prepare one snapshot, proposal, group setup and dispatch before submitting any writes.
    async fn prepare_local_replacement(
        &mut self,
        request: ChangeGroupMembershipRequest,
    ) -> Result<(PreparedLocalReplacement, PreparedGroupDispatch), ChangeGroupMembershipFailure>
    {
        let PreparedMembershipMigration {
            proposal,
            prepared_setup,
            predecessor_members,
        } = self.prepare_membership_migration(request).await?;
        let migration_id = proposal.migration_id;
        let PreparedReplacementDispatch { dispatch, proposal } =
            PreparedGroupDispatch::replacement(
                proposal,
                Arc::clone(&prepared_setup.group_setup),
                &predecessor_members,
            )
            .context(group_setup_error::BuildGroupSetupSnafu)
            .context(MembershipSetupContext)?;
        let member_keys = GroupMemberKeys::from_ordered_member_keys(
            prepared_setup.group_setup.ordered_member_key_ids(),
        )
        .context(activation::InvalidMembersSnafu)
        .context(MembershipPreparationContext::new())?;
        let material = self.build_replication_group_material_record(
            migration_id.new_group_id,
            proposal.group_name.clone(),
            member_keys,
            proposal.group_schema.clone(),
            prepared_setup.security_material,
        );
        Ok((PreparedLocalReplacement { proposal, material }, dispatch))
    }

    /// Start a replacement independently of its optional result observer.
    fn handle_change_group_membership(
        &mut self,
        ask: Ask<ChangeGroupMembershipRequest, Result<MigrationId, ChangeGroupMembershipError>>,
    ) -> HandlerResult {
        let (reply, request) = ask.take();
        Handled::block_on(self, async move |mut async_self| {
            match async_self.prepare_local_replacement(request).await {
                Ok((replacement, _)) if !replacement.requires_distribution() => {
                    let group_id = replacement.key().group_id();
                    let previous = async_self
                        .group_distribution_attempts
                        .insert(group_id, GroupDistributionAttempt::Finishing);
                    assert_matches!(previous, None, "duplicate replacement for group {group_id}");
                    async_self
                        .accept_local_replacement(Box::new(replacement), reply, None)
                        .await
                }
                Ok((replacement, dispatch)) => async_self.start_group_distribution_staging(
                    dispatch,
                    GroupDistributionContinuation::AcceptReplacement {
                        replacement: Box::new(replacement),
                        reply,
                    },
                ),
                Err(error) => {
                    reply_api(async_self.log(), reply, Err(error.into()));
                    Handled::OK
                }
            }
        })
    }

    /// Accept a prepared replacement and discard its unpublished batch on definite failure.
    async fn accept_local_replacement(
        &mut self,
        replacement: Box<PreparedLocalReplacement>,
        reply: GroupReplacementReply,
        batch: Option<ReliableDeliveryBatchHandle>,
    ) -> HandlerResult {
        let group_id = replacement.key().group_id();
        match self.commit_local_replacement_acceptance(&replacement).await {
            Ok(()) => {
                self.activate_local_replacement(replacement, Some(reply), batch, false)
                    .await
            }
            Err(ChangeGroupMembershipFailure::AcceptanceUncertain { source, .. }) => {
                self.confirm_local_replacement_acceptance(replacement, batch, Some((reply, source)))
                    .await
            }
            Err(error) => {
                if let Some(batch) = batch {
                    self.discard_group_distribution_batch(group_id, batch);
                }
                self.remove_finishing_group_distribution_attempt(group_id);
                reply_api(self.log(), reply, Err(error.into()));
                Handled::OK
            }
        }
    }

    /// Verify whether local acceptance committed before activating or discarding a staged batch.
    async fn confirm_local_replacement_acceptance(
        &mut self,
        replacement: Box<PreparedLocalReplacement>,
        batch: Option<ReliableDeliveryBatchHandle>,
        first_failure: Option<(GroupReplacementReply, StoreError)>,
    ) -> HandlerResult {
        let migration_id = replacement.proposal.migration_id;
        let group_id = migration_id.new_group_id;
        match self
            .reconcile_group_installation(GroupDistributionReconciliation::ReplacementAcceptance(
                &replacement,
            ))
            .await
        {
            Ok(Some(_)) => {
                self.notify_catch_up_finalised(
                    migration_id.old_group_id,
                    replacement.proposal.final_versions.clone(),
                );
                let reply = first_failure.map(|(reply, _)| reply);
                self.activate_local_replacement(replacement, reply, batch, false)
                    .await
            }
            Ok(None) => {
                if let Some(batch) = batch {
                    self.discard_group_distribution_batch(group_id, batch);
                }
                self.remove_finishing_group_distribution_attempt(group_id);
                if let Some((reply, source)) = first_failure {
                    reply_api(
                        self.log(),
                        reply,
                        Err(membership_failure::StoreAccessSnafu
                            .into_error(source)
                            .into()),
                    );
                }
                Handled::OK
            }
            Err(error) => {
                warn!(
                    self.log(),
                    "Cannot confirm acceptance of replacement {migration_id}: {error}"
                );
                if let Some((reply, source)) = first_failure {
                    let failure = membership_failure::AcceptanceUncertainSnafu { migration_id }
                        .into_error(source);
                    reply_api(self.log(), reply, Err(failure.into()));
                }
                self.defer_group_distribution(
                    group_id,
                    GroupDistributionIntroduction::Reconciled,
                    option_when!(
                        group_distribution_can_retry(&error),
                        GroupDistributionRetry::Replacement(
                            LocalReplacementRetry::ConfirmAcceptance { replacement, batch }
                        )
                    ),
                );
                Handled::OK
            }
        }
    }

    /// Activate accepted work, preserving the unpublished batch across retryable failures.
    async fn activate_local_replacement(
        &mut self,
        replacement: Box<PreparedLocalReplacement>,
        reply: Option<GroupReplacementReply>,
        batch: Option<ReliableDeliveryBatchHandle>,
        retrying: bool,
    ) -> HandlerResult {
        let migration_id = replacement.proposal.migration_id;
        let group_id = migration_id.new_group_id;
        let activation = self
            .try_local_replacement_activation(&replacement, retrying)
            .await;
        match activation {
            Ok(activation) => {
                if let Some(batch) = batch {
                    let introduction = GroupDistributionIntroduction::Replacement {
                        activation: Box::new(activation),
                        reply,
                    };
                    self.publish_group_distribution(replacement.key(), introduction, batch);
                    Handled::OK
                } else {
                    self.finish_local_replacement(activation, reply).await
                }
            }
            Err((error, can_retry)) => {
                warn!(
                    self.log(),
                    "Could not activate replacement {migration_id}: {error}"
                );
                if let Some(reply) = reply {
                    reply_api(self.log(), reply, Err(error.into()));
                }
                self.defer_group_distribution(
                    group_id,
                    GroupDistributionIntroduction::Reconciled,
                    option_when!(
                        can_retry,
                        GroupDistributionRetry::Replacement(LocalReplacementRetry::Activate {
                            replacement,
                            batch
                        })
                    ),
                );
                Handled::OK
            }
        }
    }

    /// Commit activation or confirm it after the store reports an ambiguous commit.
    /// The error includes whether the next attempt can proceed automatically.
    async fn try_local_replacement_activation(
        &mut self,
        replacement: &PreparedLocalReplacement,
        retrying: bool,
    ) -> Result<CommittedPendingGroupActivation, (ChangeGroupMembershipFailure, bool)> {
        let migration_id = replacement.proposal.migration_id;
        let group_id = migration_id.new_group_id;
        let activation_context = MembershipActivationContext { migration_id };
        if retrying {
            match self
                .reconcile_local_replacement_activation(replacement)
                .await
            {
                Ok(Some(activation)) => return Ok(activation),
                Ok(None) => {
                    // Acceptance is still pending, so proceed with activation.
                }
                Err(error) => {
                    let retry = group_distribution_can_retry(&error);
                    let error = activation::InstallGroupSnafu { group_id }.into_error(error);
                    return Err((activation_context.into_error(error), retry));
                }
            }
        }
        let mode = if replacement.requires_distribution() {
            GroupActivationMode::Distributing
        } else {
            GroupActivationMode::Open
        };
        match self
            .commit_pending_group_activation(replacement.activation(), mode)
            .await
        {
            Ok(activation) => Ok(activation),
            Err(error @ GroupActivationError::Commit { .. }) => {
                match self
                    .reconcile_local_replacement_activation(replacement)
                    .await
                {
                    Ok(Some(activation)) => Ok(activation),
                    Ok(None) => {
                        let GroupActivationError::Commit { source, .. } = error else {
                            unreachable!("only a commit failure needs reconciliation");
                        };
                        let retry = group_distribution_can_retry(&source);
                        let error = membership_failure::ActivationRolledBackSnafu { migration_id }
                            .into_error(source);
                        Err((error, retry))
                    }
                    Err(reconciliation_error) => {
                        warn!(
                            self.log(),
                            "Cannot confirm activation of replacement group {group_id}: {reconciliation_error}"
                        );
                        let retry = group_distribution_can_retry(&reconciliation_error);
                        Err((activation_context.into_error(error), retry))
                    }
                }
            }
            Err(error) => {
                let retry = group_distribution_can_retry(&error);
                Err((activation_context.into_error(error), retry))
            }
        }
    }

    /// Restore the committed live state and event position from the exact activation checkpoint.
    /// Returns `None` when the replacement is still accepted and pending activation.
    async fn reconcile_local_replacement_activation(
        &mut self,
        replacement: &PreparedLocalReplacement,
    ) -> Result<Option<CommittedPendingGroupActivation>, GroupInstallError> {
        let group_id = replacement.key().group_id();
        let mut transaction = self
            .store
            .begin_read_transaction()
            .await
            .context(StoreGroupSnafu { group_id })?;
        let checkpoint = load_replacement_checkpoint(transaction.as_mut(), replacement).await?;
        let installation = match checkpoint {
            ReplacementCheckpoint::Activated(predecessor_index) => {
                let (next_group_state, read_token) = self
                    .prepare_group_installation(transaction.as_mut(), group_id)
                    .await?;
                Some((predecessor_index, next_group_state, read_token))
            }
            ReplacementCheckpoint::Accepted => None,
            ReplacementCheckpoint::Unaccepted => {
                InconsistentDistributionSnafu { group_id }.fail()?
            }
        };
        transaction
            .release()
            .await
            .context(StoreGroupSnafu { group_id })?;
        Ok(
            installation.map(|(predecessor_index, next_group_state, read_token)| {
                self.publish_group_state(next_group_state);
                CommittedPendingGroupActivation {
                    key: replacement.key(),
                    group_schema: replacement.proposal.group_schema.clone(),
                    hosted_predecessor: Some((
                        predecessor_index,
                        replacement.proposal.final_versions.clone(),
                    )),
                    read_token,
                }
            }),
        )
    }

    /// Run one retry turn without holding up runtime loading or waiting for delivery.
    fn retry_local_replacement(&mut self, retry: LocalReplacementRetry) -> HandlerResult {
        Handled::block_on(self, async move |mut async_self| match retry {
            LocalReplacementRetry::Recover(migration_id) => {
                async_self
                    .start_accepted_replacement_recovery(migration_id)
                    .await
            }
            LocalReplacementRetry::ConfirmAcceptance { replacement, batch } => {
                async_self
                    .confirm_local_replacement_acceptance(replacement, batch, None)
                    .await
            }
            LocalReplacementRetry::Activate { replacement, batch } => {
                async_self
                    .activate_local_replacement(replacement, None, batch, true)
                    .await
            }
        })
    }

    /// Load the original accepted work and stage its delivery before resuming activation.
    async fn start_accepted_replacement_recovery(
        &mut self,
        migration_id: MigrationId,
    ) -> HandlerResult {
        let group_id = migration_id.new_group_id;
        let recovered = recover_accepted_replacement(
            self.store.as_ref(),
            &self.security,
            self.max_inline_bootstrap_public_key_bundles,
            migration_id,
        )
        .await;
        match recovered {
            Ok((replacement, dispatch)) => {
                self.remove_finishing_group_distribution_attempt(group_id);
                self.start_group_distribution_staging(
                    dispatch,
                    GroupDistributionContinuation::ActivateReplacement(Box::new(replacement)),
                )
            }
            Err(error) => {
                warn!(
                    self.log(),
                    "Could not recover accepted replacement {migration_id}: {error}"
                );
                self.defer_group_distribution(
                    group_id,
                    GroupDistributionIntroduction::Reconciled,
                    option_when!(
                        group_distribution_can_retry(&error),
                        GroupDistributionRetry::Replacement(LocalReplacementRetry::Recover(
                            migration_id
                        ))
                    ),
                );
                Handled::OK
            }
        }
    }

    /// Notify the listener once after opening and reply only after the listener completes.
    async fn finish_local_replacement(
        &mut self,
        activation: CommittedPendingGroupActivation,
        reply: Option<GroupReplacementReply>,
    ) -> HandlerResult {
        let PendingGroupWorkKey::MigrationProposal { migration_id } = activation.key else {
            unreachable!("a local replacement must come from a proposal");
        };
        self.remove_finishing_group_distribution_attempt(migration_id.new_group_id);
        let result = match self.build_pending_activation_outcome(activation).await {
            Ok(outcome) => notify_pending_activation_data_changes(self.listener.clone(), outcome)
                .await
                .context(membership_failure::ListenerSnafu { migration_id })
                .map(|()| migration_id),
            Err(source) => Err(
                membership_failure::ListenerPreparationSnafu { migration_id }.into_error(source),
            ),
        };
        let handled = match &result {
            Err(ChangeGroupMembershipFailure::ListenerPreparation { source, .. }) => Err(
                Arc::clone(source),
            )
            .whatever_unrecoverable(format!(
                "Could not open listener rows for committed membership replacement {migration_id}"
            )),
            _ => Handled::OK,
        };
        if let Some(reply) = reply {
            reply_api(self.log(), reply, result.map_err(ApiError::from));
        } else if let Err(error) = result {
            warn!(
                self.log(),
                "Replacement {migration_id} opened but listener notification failed: {error}"
            );
        }
        handled
    }

    fn handle_pending_group_decision_response(
        &mut self,
        ask: Ask<PendingGroupDecisionResponse, Result<(), GroupDecisionError>>,
    ) -> HandlerResult {
        let (promise, response) = ask.take();
        let key = response.key;
        Handled::block_on(self, async move |mut async_self| {
            let reply = match async_self
                .apply_pending_group_decision_response(response)
                .await
            {
                Ok(PendingGroupDecisionOutcome::Activation(activation)) => {
                    match async_self.activate_pending_group_record(*activation).await {
                        Ok(outcome) => {
                            let res = notify_pending_activation_data_changes(
                                async_self.listener.clone(),
                                outcome,
                            )
                            .await;
                            res.context(group_decision_failure::ListenerSnafu { key })
                                .map_err(ApiError::from)
                        }
                        Err(error) if error.is_unrecoverable() => {
                            return Err(error).whatever_unrecoverable(
                                "pending group activation failed after commit",
                            );
                        }
                        Err(source) => Err(group_work::activation_failure(key, source)),
                    }
                }
                Ok(PendingGroupDecisionOutcome::Rejected) => Ok(()),
                Ok(PendingGroupDecisionOutcome::UnsupportedSnapshot) => {
                    Err(GroupDecisionFailure::UnsupportedInitialSnapshot { key }.into())
                }
                Err(error) => Err(error),
            };
            reply_api(async_self.log(), promise, reply);
            Handled::OK
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    fn handle_test_install_group(
        &mut self,
        ask: Ask<(GroupId, GroupMembers), Result<(), GroupInstallError>>,
    ) -> HandlerResult {
        let (promise, (group_id, members)) = ask.take();
        // TODO(flotsync-sec.9): Remove this test-only message once production
        // group creation installs real group secrets through the normal API.
        let group_key = test_group_key(group_id);
        let security_material = match self.security.seal_group_secret(group_id.0, &group_key) {
            Ok(security_material) => security_material,
            Err(source) => {
                let error = super::errors::TestGroupSecuritySnafu { group_id }.into_error(source);
                let _ = promise.fulfil(Err(error));
                return Handled::OK;
            }
        };
        let member_keys = test_group_member_keys(members.ordered_members());
        let group_schema = GroupSchema::new(
            self.group_memberships
                .application_schemas()
                .iter()
                .map(|(dataset_id, schema)| (dataset_id, SchemaSource::Static(schema)))
                .collect(),
        );
        let record = self.build_replication_group_record(
            group_id,
            None,
            member_keys,
            group_schema,
            security_material,
        );
        Handled::block_on(self, async move |mut async_self| {
            let reply = async_self
                .store_new_replication_group(record, None)
                .await
                .map(|_read_token| ());
            let _ = promise.fulfil(reply);
            Handled::OK
        })
    }

    #[cfg(test)]
    fn handle_test_read_group_token(
        &mut self,
        ask: Ask<GroupId, Result<Option<GroupReadToken>, StoreError>>,
    ) -> HandlerResult {
        let (promise, group_id) = ask.take();
        self.spawn_local(async move |mut async_self| {
            let reply = async_self.load_group_read_token_for_test(group_id).await;
            if promise.fulfil(reply).is_err() {
                warn!(async_self.log(), "dropping test group read-token reply");
            }
            Handled::OK
        });
        Handled::OK
    }

    #[cfg(test)]
    #[allow(
        clippy::unused_self,
        reason = "Kompact test messages use the same component method shape as production handlers."
    )]
    fn handle_test_ping(&mut self, ask: Ask<(), ()>) -> HandlerResult {
        let (promise, ()) = ask.take();
        let _ = promise.fulfil(());
        Handled::OK
    }

    #[cfg(test)]
    fn handle_test_apply_update(
        &mut self,
        ask: Ask<(MemberIdentity, UpdateMessage), Result<(), InboundDeliveryError>>,
    ) -> HandlerResult {
        let (promise, (sender, message)) = ask.take();
        Handled::block_on(self, async move |mut async_self| {
            let reply = match async_self
                .persist_and_apply_update(InboundUpdateOrigin::Producer { sender }, message)
                .await
            {
                Ok(outcome) => {
                    notify_listener_batches(async_self.listener.clone(), outcome.event_batches)
                        .await
                }
                Err(error) => Err(error),
            };
            let _ = promise.fulfil(reply);
            Handled::OK
        })
    }

    #[cfg(test)]
    fn handle_test_apply_update_batch(
        &mut self,
        ask: Ask<(MemberIdentity, UpdateBatchMessage), Result<(), InboundDeliveryError>>,
    ) -> HandlerResult {
        let (promise, (batch_sender, message)) = ask.take();
        Handled::block_on(self, async move |mut async_self| {
            let reply = async_self
                .persist_apply_and_notify_update_batch(batch_sender, message)
                .await;
            let _ = promise.fulfil(reply);
            Handled::OK
        })
    }

    #[cfg(test)]
    fn handle_test_apply_pending_group(&mut self, ask: PendingGroupTestAsk) -> HandlerResult {
        let (promise, (sender, record, group_setup)) = ask.take();
        Handled::block_on(self, async move |mut async_self| {
            let reply = async_self
                .install_pending_group_delivery(*record, group_setup, sender)
                .await;
            let reply = match reply {
                Err(error) if error.is_unrecoverable() => {
                    return Err(error).whatever_unrecoverable(
                        "test pending group activation failed after commit",
                    );
                }
                // This helper reports processing errors. Acknowledgement tests use the port.
                reply => reply.map(|_outcome| ()),
            };
            let _ = promise.fulfil(reply);
            Handled::OK
        })
    }
}

impl ComponentLifecycle for ReplicationRuntimeComponent {
    fn on_start(&mut self) -> HandlerResult {
        self.max_inline_bootstrap_public_key_bundles =
            self.read_max_inline_bootstrap_public_key_bundles();
        self.group_distribution_retry_delay = self
            .ctx
            .config()
            .read_or_default_warn(self.log(), &config_keys::GROUP_DISTRIBUTION_RETRY_DELAY);
        Handled::block_on(self, async move |mut async_self| {
            let runtime_ref = async_self
                .ctx
                .actor_ref()
                .hold()
                .whatever_unrecoverable("replication runtime actor ref was unavailable")?;
            async_self
                .reevaluate_pending_group_decisions(runtime_ref)
                .await
                .whatever_unrecoverable("replication runtime startup failed")?;
            let distributing_group_ids = async_self
                .group_memberships
                .application_snapshot()
                .groups()
                .filter(|group| {
                    matches!(group.lifecycle(), ReplicationGroupLifecycle::Distributing)
                })
                .map(ReplicationGroupView::group_id)
                .collect_vec();
            async_self
                .resume_pending_group_activations()
                .await
                .whatever_unrecoverable("replication runtime startup failed")?;
            for group_id in distributing_group_ids {
                async_self.schedule_group_distribution_retry(
                    group_id,
                    GroupDistributionIntroduction::Reconciled,
                    GroupDistributionRetry::Restage(None),
                    Duration::ZERO,
                );
            }
            Handled::OK
        })
    }

    fn on_stop(&mut self) -> HandlerResult {
        for attempt in std::mem::take(&mut self.group_distribution_attempts).into_values() {
            if let GroupDistributionAttempt::Retry(timer) = attempt {
                self.cancel_timer(timer);
            }
        }
        Handled::OK
    }

    fn on_kill(&mut self) -> HandlerResult {
        self.on_stop()
    }
}

impl Require<ReliableDeliveryPort> for ReplicationRuntimeComponent {
    fn handle(&mut self, indication: ReliableDeliveryPortIndication) -> HandlerResult {
        let ReliableDeliveryPortIndication::Deliver(deliver) = indication;
        match self.handle_reliable_delivery(deliver) {
            Ok(handled) => handled,
            Err(failure) => {
                let action = self.record_inbound_failure(&failure);
                handled_after_inbound_failure(action, &failure)
            }
        }
    }
}

impl Require<GroupBroadcastPort> for ReplicationRuntimeComponent {
    fn handle(&mut self, indication: GroupBroadcastPortIndication) -> HandlerResult {
        let GroupBroadcastPortIndication::Deliver(deliver) = indication;
        match self.handle_group_delivery(&deliver) {
            Ok(handled) => handled,
            Err(failure) => {
                let action = self.record_inbound_failure(&failure);
                handled_after_inbound_failure(action, &failure)
            }
        }
    }
}

impl Actor for ReplicationRuntimeComponent {
    type Message = ReplicationRuntimeMessage;

    fn receive_local(&mut self, msg: Self::Message) -> HandlerResult {
        match msg {
            ReplicationRuntimeMessage::LocalPublicKeyBundle(ask) => {
                self.handle_local_public_key_bundle(ask)
            }
            ReplicationRuntimeMessage::KnownMemberKeys(ask) => self.handle_known_member_keys(ask),
            ReplicationRuntimeMessage::KnownPublicKeyBundle(ask) => {
                self.handle_known_public_key_bundle(ask)
            }
            ReplicationRuntimeMessage::AssessPublicKeyBundle(ask) => {
                self.handle_assess_public_key_bundle(ask)
            }
            ReplicationRuntimeMessage::RecordPublicKeyBundleFeedback(ask) => {
                self.handle_record_public_key_bundle_feedback(ask)
            }
            ReplicationRuntimeMessage::PublishChanges(ask) => self.handle_publish_changes(ask),
            ReplicationRuntimeMessage::RequestSummary(ask) => self.handle_request_summary(ask),
            ReplicationRuntimeMessage::CreateGroup(ask) => self.handle_create_group(ask),
            ReplicationRuntimeMessage::GroupDistributionFirstStageReply(reply) => {
                self.handle_group_distribution_first_stage_reply(reply)
            }
            ReplicationRuntimeMessage::ChangeGroupMembership(ask) => {
                self.handle_change_group_membership(ask)
            }
            ReplicationRuntimeMessage::PendingGroupDecisionResponse(ask) => {
                self.handle_pending_group_decision_response(ask)
            }
            #[cfg(test)]
            ReplicationRuntimeMessage::Test(ReplicationRuntimeTestMessage::Ping(ask)) => {
                self.handle_test_ping(ask)
            }
            #[cfg(any(test, feature = "test-support"))]
            ReplicationRuntimeMessage::Test(ReplicationRuntimeTestMessage::InstallGroup(ask)) => {
                self.handle_test_install_group(ask)
            }
            #[cfg(test)]
            ReplicationRuntimeMessage::Test(ReplicationRuntimeTestMessage::ReadGroupToken(ask)) => {
                self.handle_test_read_group_token(ask)
            }
            #[cfg(test)]
            ReplicationRuntimeMessage::Test(ReplicationRuntimeTestMessage::ApplyUpdate(ask)) => {
                self.handle_test_apply_update(ask)
            }
            #[cfg(test)]
            ReplicationRuntimeMessage::Test(ReplicationRuntimeTestMessage::ApplyUpdateBatch(
                ask,
            )) => self.handle_test_apply_update_batch(ask),
            #[cfg(test)]
            ReplicationRuntimeMessage::Test(ReplicationRuntimeTestMessage::ApplyPendingGroup(
                ask,
            )) => self.handle_test_apply_pending_group(ask),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{ApplicationSchemas, ListenerError};
    use flotsync_core::versions::PureVersionVector;
    use std::assert_matches;

    /// Build one valid member set for pure policy-derivation tests.
    fn policy_test_members(names: &[&str]) -> GroupMembers {
        GroupMembers::from_ordered_members(
            names
                .iter()
                .map(|name| MemberIdentity::from_array(["policy", *name])),
        )
        .expect("policy test members should be valid")
    }

    #[test]
    fn republishing_open_group_metadata_does_not_notify_summary_manager() {
        let local_member = MemberIdentity::from_array(["alice"]);
        let record = ReplicationGroupRecord {
            group_id: GroupId(Uuid::from_u128(1)),
            member_keys: test_group_member_keys([local_member.clone()]),
            local_member_index: MemberIndex::new(0),
            lifecycle: ReplicationGroupLifecycle::Open,
            ..Default::default()
        };
        let previous = RuntimeGroupStateSnapshot::from_records(
            &local_member,
            ApplicationSchemas::EMPTY,
            [record.clone()],
        )
        .expect("original group state should build");
        let next = RuntimeGroupStateSnapshot::from_records(
            &local_member,
            ApplicationSchemas::EMPTY,
            [ReplicationGroupRecord {
                group_name: Some("updated name".to_owned()),
                ..record
            }],
        )
        .expect("updated group state should build");

        assert_eq!(
            ReplicationRuntimeComponent::newly_opened_groups(&previous, &next),
            []
        );
    }

    #[test]
    fn migration_policy_classifies_top_level_membership_differences() {
        use PolicyDecision::{AskListener, AutoAccept, AutoReject};

        let alice_bob = policy_test_members(&["alice", "bob"]);
        let alice_bob_carol = policy_test_members(&["alice", "bob", "carol"]);
        let alice_carol = policy_test_members(&["alice", "carol"]);
        let changes = [
            ("unchanged", &alice_bob, &alice_bob),
            ("added", &alice_bob, &alice_bob_carol),
            ("removed", &alice_bob_carol, &alice_bob),
            ("mixed", &alice_bob, &alice_carol),
        ];

        for (epoch_change, member_added, member_removed, expected) in [
            (
                AutoAccept,
                AskListener,
                AutoReject,
                [AutoAccept, AskListener, AutoReject, AutoReject],
            ),
            (
                AutoAccept,
                AutoReject,
                AskListener,
                [AutoAccept, AutoReject, AskListener, AutoReject],
            ),
            (AskListener, AutoAccept, AutoAccept, [AskListener; 4]),
            (AutoReject, AutoAccept, AutoAccept, [AutoReject; 4]),
            (
                AskListener,
                AutoReject,
                AutoAccept,
                [AskListener, AutoReject, AskListener, AutoReject],
            ),
        ] {
            let policy = GroupMigrationPolicy {
                epoch_change,
                member_added,
                member_removed,
                ..GroupMigrationPolicy::default()
            };
            for ((change, current, proposed), expected) in changes.into_iter().zip(expected) {
                assert_eq!(
                    ReplicationRuntimeComponent::migration_policy_decision_for_members(
                        &policy, current, proposed,
                    ),
                    expected,
                    "{change} with epoch={epoch_change:?}, added={member_added:?}, removed={member_removed:?}",
                );
            }
        }
    }

    #[test]
    fn proposal_lifecycle_classification_accepts_only_exact_direction_replays() {
        let old_group_id = GroupId(Uuid::from_u128(90_001));
        let new_group_id = GroupId(Uuid::from_u128(90_002));
        let final_versions = VersionVector::Full(PureVersionVector::from([3, 1]));
        let proposal = MigrationProposal {
            migration_id: MigrationId {
                old_group_id,
                new_group_id,
            },
            final_versions: final_versions.clone(),
            proposed_members: Vec::new(),
            group_schema: GroupSchema::default(),
            initial_snapshot: InitialSnapshot::Empty,
            group_name: None,
            message: None,
        };

        assert_eq!(
            ReplicationRuntimeComponent::classify_migration_proposal_lifecycle(
                &ReplicationGroupLifecycle::Open,
                &proposal,
            ),
            MigrationProposalArrival::Candidate
        );
        for lifecycle in [
            ReplicationGroupLifecycle::ReadOnly {
                successor_group_id: new_group_id,
                final_versions: final_versions.clone(),
            },
            ReplicationGroupLifecycle::Closed {
                successor_group_id: new_group_id,
                final_versions: final_versions.clone(),
            },
        ] {
            assert_eq!(
                ReplicationRuntimeComponent::classify_migration_proposal_lifecycle(
                    &lifecycle, &proposal,
                ),
                MigrationProposalArrival::AcceptedReplay
            );
        }

        let conflicting_target = ReplicationGroupLifecycle::ReadOnly {
            successor_group_id: GroupId(Uuid::from_u128(90_003)),
            final_versions: final_versions.clone(),
        };
        assert_eq!(
            ReplicationRuntimeComponent::classify_migration_proposal_lifecycle(
                &conflicting_target,
                &proposal,
            ),
            MigrationProposalArrival::RejectedConflict,
        );
        let conflicting_cut = ReplicationGroupLifecycle::Closed {
            successor_group_id: new_group_id,
            final_versions: VersionVector::Full(PureVersionVector::from([2, 1])),
        };
        assert_eq!(
            ReplicationRuntimeComponent::classify_migration_proposal_lifecycle(
                &conflicting_cut,
                &proposal,
            ),
            MigrationProposalArrival::RejectedConflict,
        );
    }

    #[test]
    fn inbound_error_classification_matches_manual_slice_policy() {
        let group_id = GroupId(Uuid::from_u128(91));
        let update_id = UpdateId {
            version: 1,
            node_index: 0,
        };

        assert_eq!(
            InboundDeliveryError::UnknownHostedGroup { group_id }.failure_action(),
            InboundFailureAction::Drop
        );
        assert_eq!(
            InboundDeliveryError::UnexpectedGroupMessage.failure_action(),
            InboundFailureAction::Drop
        );
        assert_eq!(
            InboundDeliveryError::GroupSetupSenderNotInGroup {
                group_id,
                sender: MemberIdentity::from_array(["runtime", "sender"]),
            }
            .failure_action(),
            InboundFailureAction::Drop
        );
        assert_eq!(
            InboundDeliveryError::GroupSetupSenderNotFirstMember {
                group_id,
                sender: MemberIdentity::from_array(["runtime", "sender"]),
                sender_index: Some(MemberIndex::new(1)),
            }
            .failure_action(),
            InboundFailureAction::Drop
        );
        assert_eq!(
            InboundDeliveryError::ConflictingPersistedUpdate {
                group: group_id,
                update: update_id,
            }
            .failure_action(),
            InboundFailureAction::Drop
        );
        assert_eq!(
            InboundDeliveryError::NotifyListener {
                source: ListenerError::Rejected {
                    message: "listener closed permanently".to_owned(),
                },
            }
            .failure_action(),
            InboundFailureAction::Fatal
        );
    }

    #[test]
    fn group_setup_membership_validation_rejects_sender_outside_group() {
        let group_id = GroupId(Uuid::from_u128(92));
        let local_member = MemberIdentity::from_array(["runtime", "local"]);
        let sender = MemberIdentity::from_array(["runtime", "sender"]);
        let members = GroupMembers::from_ordered_members(vec![local_member.clone()])
            .expect("member set should build");

        let error = ReplicationRuntimeComponent::validate_group_setup_membership(
            group_id,
            &members,
            &local_member,
            &sender,
        )
        .expect_err("sender outside the group should be rejected");

        match error {
            InboundDeliveryError::GroupSetupSenderNotInGroup {
                group_id: rejected_group_id,
                sender: rejected_sender,
            } => {
                assert_eq!(rejected_group_id, group_id);
                assert_eq!(rejected_sender, sender);
            }
            other => panic!("unexpected bootstrap membership error: {other:?}"),
        }
    }

    #[test]
    fn creator_first_member_order_places_creator_at_zero() {
        let creator = MemberIdentity::from_array(["runtime", "creator"]);
        let bob = MemberIdentity::from_array(["runtime", "bob"]);
        let carol = MemberIdentity::from_array(["runtime", "carol"]);

        let ordered =
            creator_first_member_order(vec![bob.clone(), carol.clone(), creator.clone()], &creator)
                .expect("creator in member list should be reordered");

        assert_eq!(ordered, vec![creator, carol, bob]);
    }

    #[test]
    fn creator_first_member_order_rejects_absent_creator() {
        let creator = MemberIdentity::from_array(["runtime", "creator"]);
        let bob = MemberIdentity::from_array(["runtime", "bob"]);

        let error = creator_first_member_order(vec![bob], &creator)
            .expect_err("creator must be part of the requested member list");

        assert_matches!(
            error,
            CreateGroupFailure::CreatorNotInMembers {
                creator: rejected_creator,
            } if rejected_creator == creator
        );
    }

    #[test]
    fn group_setup_membership_validation_rejects_sender_not_first_member() {
        let group_id = GroupId(Uuid::from_u128(93));
        let local_member = MemberIdentity::from_array(["runtime", "local"]);
        let sender = MemberIdentity::from_array(["runtime", "sender"]);
        let members =
            GroupMembers::from_ordered_members(vec![local_member.clone(), sender.clone()])
                .expect("member set should build");

        let error = ReplicationRuntimeComponent::validate_group_setup_membership(
            group_id,
            &members,
            &local_member,
            &sender,
        )
        .expect_err("sender at non-zero member index should be rejected");

        match error {
            InboundDeliveryError::GroupSetupSenderNotFirstMember {
                group_id: rejected_group_id,
                sender: rejected_sender,
                sender_index,
            } => {
                assert_eq!(rejected_group_id, group_id);
                assert_eq!(rejected_sender, sender);
                assert_eq!(sender_index, Some(MemberIndex::new(1)));
            }
            other => panic!("unexpected bootstrap membership error: {other:?}"),
        }
    }
}

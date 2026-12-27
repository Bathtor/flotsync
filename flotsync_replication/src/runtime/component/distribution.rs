//! Operation state, store reconciliation and dispatch recovery for group setup distribution.

use super::{
    super::errors::{GroupInstallError, InconsistentDistributionSnafu, StoreGroupSnafu},
    group_dispatch::{GroupDispatchRecoveryError, PreparedGroupDispatch},
    group_work::CommittedPendingGroupActivation,
    replacement::{
        LocalReplacementRetry,
        PreparedLocalReplacement,
        ReplacementCheckpoint,
        load_replacement_checkpoint,
    },
};
use crate::{
    api::{
        ChangeGroupMembershipError,
        CreateGroupError,
        ErrorClassification,
        ErrorClassificationSource,
        ErrorResolution,
        GroupInvitation,
        MigrationId,
        PendingGroupDistribution,
        PendingGroupWorkKey,
        ReplicationGroupLifecycle,
        ReplicationGroupRecord,
        ReplicationStore,
        ReplicationStoreReadTransaction,
        StoreError,
    },
    delivery::{
        reliable_delivery::{ReliableDeliveryBatchError, ReliableDeliveryBatchHandle},
        security::DeliverySecurity,
    },
};
use flotsync_core::GroupId;
use kompact::prelude::{KPromise, ScheduledTimer};
use snafu::prelude::*;

/// Returns the publishable batch after confirming every required write, or the staging failure.
pub(super) type GroupDistributionStageOutcome =
    Result<ReliableDeliveryBatchHandle, ReliableDeliveryBatchError>;

/// Replies to the caller of a submitted creation request.
pub(super) type GroupCreationReply = KPromise<Result<GroupId, CreateGroupError>>;

/// Replies to the caller of a submitted replacement request.
pub(super) type GroupReplacementReply = KPromise<Result<MigrationId, ChangeGroupMembershipError>>;

/// Return whether a classified distribution failure permits a later attempt.
pub(super) fn group_distribution_can_retry(error: &impl ErrorClassificationSource) -> bool {
    error.error_classification().is_some_and(|classification| {
        matches!(
            classification.resolution,
            ErrorResolution::Retry | ErrorResolution::WaitForResume
        )
    })
}

/// Return whether failed staging or publication can be repeated with a new batch.
pub(super) fn group_distribution_batch_can_retry(error: &ReliableDeliveryBatchError) -> bool {
    matches!(error, ReliableDeliveryBatchError::ReplyLost { .. })
        || group_distribution_can_retry(error)
}

/// Recover a dispatch from a consistent view of the target and its predecessor.
///
/// Returns the work key and dispatch if distribution is still required, or `None` if
/// the group is already open. An absent target or inconsistent work is an error.
pub(super) async fn recover_group_distribution(
    store: &dyn ReplicationStore,
    security: &DeliverySecurity,
    max_inline_public_key_bundles: usize,
    group_id: GroupId,
    expected_key: Option<PendingGroupWorkKey>,
) -> Result<Option<(PendingGroupWorkKey, PreparedGroupDispatch)>, GroupDistributionRecoveryError> {
    let inputs = load_group_distribution_inputs(store, group_id, expected_key)
        .await
        .context(StoreCheckpointSnafu)?;
    if let Some(GroupDistributionInputs {
        pending,
        predecessor,
    }) = inputs
    {
        let PendingGroupDistributionCheckpoint { record, work } = *pending;
        let key = work.key();
        let (material, _) = record.into_parts();
        let dispatch = PreparedGroupDispatch::reconstruct_distribution(
            security,
            max_inline_public_key_bundles,
            work,
            &material,
            predecessor.as_ref(),
        )
        .await
        .context(ReconstructDispatchSnafu)?;
        Ok(Some((key, dispatch)))
    } else {
        Ok(None)
    }
}

/// Load the original distribution inputs and release the read transaction.
///
/// Returns `None` if the group is already open with no outstanding work.
async fn load_group_distribution_inputs(
    store: &dyn ReplicationStore,
    group_id: GroupId,
    expected_key: Option<PendingGroupWorkKey>,
) -> Result<Option<GroupDistributionInputs>, GroupInstallError> {
    let mut transaction = store
        .begin_read_transaction()
        .await
        .context(StoreGroupSnafu { group_id })?;
    let checkpoint = load_distribution_checkpoint(transaction.as_mut(), group_id).await?;
    let inputs = match checkpoint {
        GroupDistributionCheckpoint::Pending(pending) => {
            let key = pending.work.key();
            ensure!(
                expected_key.is_none_or(|expected| key == expected),
                InconsistentDistributionSnafu { group_id }
            );
            let predecessor = match key {
                PendingGroupWorkKey::MigrationProposal { migration_id } => transaction
                    .load_replication_group(&migration_id.old_group_id)
                    .await
                    .context(StoreGroupSnafu { group_id })?,
                PendingGroupWorkKey::GroupInvitation { .. } => None,
            };
            Some(GroupDistributionInputs {
                pending,
                predecessor,
            })
        }
        GroupDistributionCheckpoint::Open => None,
        GroupDistributionCheckpoint::Absent => InconsistentDistributionSnafu { group_id }.fail()?,
    };
    transaction
        .release()
        .await
        .context(StoreGroupSnafu { group_id })?;
    Ok(inputs)
}

/// Submit all remaining messages and return an observer for the complete batch.
///
/// The caller must pass the handle from a successful first write for this dispatch.
pub(super) fn stage_remaining_group_distribution(
    dispatch: &PreparedGroupDispatch,
    batch: ReliableDeliveryBatchHandle,
) -> impl Future<Output = GroupDistributionStageOutcome> + use<> {
    let mut stages = Vec::new();
    for submission in dispatch.submissions().skip(1) {
        stages.push(batch.stage(submission));
    }
    async move {
        let mut outcome = Ok(());
        for stage in stages {
            // Observe every submitted write even after recording the first failure.
            outcome = outcome.and(stage.await);
        }
        outcome.map(|()| batch)
    }
}

/// Load and check the active record and pending distribution within one storage view.
async fn load_distribution_checkpoint(
    transaction: &mut dyn ReplicationStoreReadTransaction,
    group_id: GroupId,
) -> Result<GroupDistributionCheckpoint, GroupInstallError> {
    let record = transaction
        .load_replication_group(&group_id)
        .await
        .context(StoreGroupSnafu { group_id })?;
    let work = transaction
        .load_pending_group_distribution(&group_id)
        .await
        .context(StoreGroupSnafu { group_id })?;
    match (record, work) {
        (Some(record), Some(work))
            if record.group_id == group_id
                && record.lifecycle == ReplicationGroupLifecycle::Distributing
                && work.group_id() == group_id =>
        {
            Ok(GroupDistributionCheckpoint::Pending(Box::new(
                PendingGroupDistributionCheckpoint { record, work },
            )))
        }
        (Some(record), None)
            if record.group_id == group_id
                && record.lifecycle == ReplicationGroupLifecycle::Open =>
        {
            Ok(GroupDistributionCheckpoint::Open)
        }
        (None, None) => Ok(GroupDistributionCheckpoint::Absent),
        _ => InconsistentDistributionSnafu { group_id }.fail(),
    }
}

/// Tracks which stage can next advance one group's attempt.
#[derive(Debug)]
pub(super) enum GroupDistributionAttempt {
    /// The delivery provider owes the runtime a direct first-stage reply.
    First(Box<PendingGroupDistributionFirstStage>),
    /// The runtime is observing the remaining staging writes.
    Remaining,
    /// The runtime is committing, publishing or introducing the group after staging.
    Finishing,
    /// The group has no in-flight work and its next attempt is scheduled.
    Retry(ScheduledTimer),
    /// The group remains pending without automatic retries until restart.
    AwaitRestart,
}

/// Holds a dispatch and its continuation until the first-stage reply arrives.
#[derive(Debug)]
pub(super) struct PendingGroupDistributionFirstStage {
    /// Supplies the remaining messages if the first write succeeds.
    pub(super) dispatch: PreparedGroupDispatch,
    /// Identifies the work to resume once staging finishes.
    pub(super) continuation: GroupDistributionContinuation,
}

/// Identifies the local work to perform after staging.
#[derive(Debug)]
pub(super) enum GroupDistributionContinuation {
    /// The runtime must commit a fresh group before it can publish its batch.
    Create {
        /// Contains the prepared creation inputs.
        creation: Box<PreparedLocalGroupCreation>,
        /// Replies when creation succeeds or first reports a failure.
        reply: GroupCreationReply,
    },
    /// Commits local acceptance before activating and publishing this replacement.
    AcceptReplacement {
        /// Identifies the exact proposal and material to accept.
        replacement: Box<PreparedLocalReplacement>,
        /// Replies when the replacement opens or first reports a failure.
        reply: GroupReplacementReply,
    },
    /// Activates a replacement whose acceptance committed before this runtime started.
    ActivateReplacement(Box<PreparedLocalReplacement>),
    /// The group is already active and the runtime can publish after staging.
    Publish {
        /// Identifies the work to complete after publication.
        key: PendingGroupWorkKey,
        /// Records whether the runtime owes a listener introduction.
        introduction: GroupDistributionIntroduction,
    },
}

/// Identifies the application notification still owed after opening.
#[derive(Debug)]
pub(super) enum GroupDistributionIntroduction {
    /// The runtime created the group in this session and must introduce it once.
    Created(Option<GroupCreationReply>),
    /// The runtime owes a replacement event when this activation becomes writable.
    Replacement {
        /// Supplies the activation inputs for the replacement event.
        activation: Box<CommittedPendingGroupActivation>,
        /// Is absent for startup activations and after reporting the first failure.
        reply: Option<GroupReplacementReply>,
    },
    /// Startup application reconciliation already includes the group.
    Reconciled,
}

/// Identifies the next operation after a retryable distribution failure.
#[derive(Debug)]
pub(super) enum GroupDistributionRetry {
    /// Reconcile initial creation while the original staged batch remains available.
    ConfirmCreation {
        /// Identifies the expected creation checkpoint.
        creation: Box<PreparedLocalGroupCreation>,
        /// Is still unpublished and may be published only after confirming local creation.
        batch: ReliableDeliveryBatchHandle,
    },
    /// Resume a local replacement whose activation has yet to be confirmed.
    Replacement(LocalReplacementRetry),
    /// Publication is unknown. Reload pending work and stage a new batch.
    Restage(Option<PendingGroupWorkKey>),
    /// Publication is confirmed. Reconcile local state before retrying opening.
    Open(PendingGroupWorkKey),
}

/// Reports an opening failure and whether local completion may be retried.
#[derive(Debug)]
pub(super) struct GroupDistributionOpeningFailure {
    /// Describes what failed while opening the group and whether its commit is unconfirmed.
    pub(super) cause: GroupDistributionOpeningCause,
    /// Indicates whether the runtime can try to open the published group again.
    pub(super) retry: bool,
}

/// Identifies what is known about the failed opening attempt.
#[derive(Debug)]
pub(super) enum GroupDistributionOpeningCause {
    /// A prerequisite failed before opening could be attempted.
    Checkpoint(GroupInstallError),
    /// The commit failed and the pending work was confirmed still present.
    Uncommitted(StoreError),
    /// The commit failed and its outcome could not be established.
    Uncertain(StoreError),
}

/// Selects the checkpoint to verify after a local commit error.
#[derive(Debug)]
pub(super) enum GroupDistributionReconciliation<'a> {
    /// Verify the original creation and its pending distribution.
    Creation(&'a PreparedLocalGroupCreation),
    /// Verify the original local acceptance and its still-pending activation.
    ReplacementAcceptance(&'a PreparedLocalReplacement),
    /// Verify opening of this exact distribution.
    Opening(PendingGroupWorkKey),
}

impl GroupDistributionReconciliation<'_> {
    /// Return the ID of the group affected by the uncertain commit.
    pub(super) const fn group_id(&self) -> GroupId {
        match self {
            Self::Creation(creation) => creation.record.group_id,
            Self::ReplacementAcceptance(replacement) => {
                replacement.proposal.migration_id.old_group_id
            }
            Self::Opening(key) => key.group_id(),
        }
    }

    /// Return `true` if the intended commit is present, or `false` if it did not take effect.
    ///
    /// Missing active state is valid only for a creation that did not commit.
    /// An incompatible checkpoint or failed verification is an error.
    pub(super) async fn committed(
        &self,
        transaction: &mut dyn ReplicationStoreReadTransaction,
    ) -> Result<bool, GroupInstallError> {
        let group_id = self.group_id();
        if let Self::ReplacementAcceptance(replacement) = self {
            return match load_replacement_checkpoint(transaction, replacement).await? {
                ReplacementCheckpoint::Accepted => Ok(true),
                ReplacementCheckpoint::Unaccepted => Ok(false),
                ReplacementCheckpoint::Activated(_) => {
                    InconsistentDistributionSnafu { group_id }.fail()
                }
            };
        }
        let checkpoint = load_distribution_checkpoint(transaction, group_id).await?;
        match (self, checkpoint) {
            (Self::Creation(creation), GroupDistributionCheckpoint::Pending(pending))
                if creation.matches_checkpoint(&pending.record, &pending.work) =>
            {
                Ok(true)
            }
            (Self::Opening(_), GroupDistributionCheckpoint::Open) => Ok(true),
            (Self::Opening(key), GroupDistributionCheckpoint::Pending(pending))
                if pending.work.key() == *key =>
            {
                Ok(false)
            }
            (Self::Creation(_), GroupDistributionCheckpoint::Absent) => {
                let material = transaction
                    .load_replication_group_material(&group_id)
                    .await
                    .context(StoreGroupSnafu { group_id })?;
                ensure!(
                    material.is_none(),
                    InconsistentDistributionSnafu { group_id }
                );
                Ok(false)
            }
            _ => InconsistentDistributionSnafu { group_id }.fail(),
        }
    }
}

/// Reports an error while loading or reconstructing a committed distribution.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(super)))]
pub(super) enum GroupDistributionRecoveryError {
    /// The stored checkpoint could not be loaded or verified.
    #[snafu(display("{source}"))]
    StoreCheckpoint {
        #[snafu(source(from(GroupInstallError, Box::new)))]
        source: Box<GroupInstallError>,
    },
    /// The original setup could not be reconstructed from the loaded records.
    #[snafu(display("{source}"))]
    ReconstructDispatch { source: GroupDispatchRecoveryError },
}

impl ErrorClassificationSource for GroupDistributionRecoveryError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::StoreCheckpoint { source } => source.error_classification(),
            Self::ReconstructDispatch { source } => source.error_classification(),
        }
    }
}

/// Holds the data prepared for committing a new group and its original invitation.
#[derive(Debug)]
pub(super) struct PreparedLocalGroupCreation {
    /// Contains the group's definition, security material and initial progress.
    pub(super) record: ReplicationGroupRecord,
    /// Contains the invitation stored for restart recovery when remote recipients exist.
    pub(super) invitation: GroupInvitation,
}

impl PreparedLocalGroupCreation {
    /// Return whether the stored target and work are this exact creation.
    fn matches_checkpoint(
        &self,
        record: &ReplicationGroupRecord,
        work: &PendingGroupDistribution,
    ) -> bool {
        let expected = &self.record;
        record.matches_definition(expected)
            && record.group_name == expected.group_name
            && record.security_material == expected.security_material
            && record.version_vector == expected.version_vector
            && matches!(
                work,
                PendingGroupDistribution::Creation(invitation)
                    if invitation.matches_definition(&self.invitation)
                        && invitation.group_name == self.invitation.group_name
                        && invitation.message == self.invitation.message
            )
    }
}

/// Describes the relationship of one active group and its distribution work.
#[derive(Debug)]
enum GroupDistributionCheckpoint {
    /// The store has no active group or pending distribution.
    Absent,
    /// The active group has matching distribution work.
    Pending(Box<PendingGroupDistributionCheckpoint>),
    /// The active group is open with no pending distribution.
    Open,
}

/// Holds the distributing group and its pending work from one storage view.
#[derive(Debug)]
struct PendingGroupDistributionCheckpoint {
    /// Supplies the target's stored group material.
    record: ReplicationGroupRecord,
    /// Supplies the original logical dispatch.
    work: PendingGroupDistribution,
}

/// Contains all stored inputs for reconstructing one pending distribution.
#[derive(Debug)]
struct GroupDistributionInputs {
    /// Supplies the target's stored group material and original logical dispatch.
    pending: Box<PendingGroupDistributionCheckpoint>,
    /// Supplies the predecessor for replacements and is absent for creations.
    predecessor: Option<ReplicationGroupRecord>,
}

#[cfg(test)]
mod tests;

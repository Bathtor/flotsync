//! Verifies stored checkpoints and keeps the inputs needed to resume a local replacement.

use super::{
    super::errors::{GroupInstallError, InconsistentDistributionSnafu, StoreGroupSnafu},
    distribution::{
        GroupDistributionRecoveryError,
        ReconstructDispatchSnafu,
        StoreCheckpointSnafu,
    },
    group_dispatch::PreparedGroupDispatch,
};
use crate::{
    api::{
        MigrationId,
        MigrationProposal,
        PendingGroupActivationRecord,
        PendingGroupDistribution,
        PendingGroupWorkKey,
        ReplicationGroupLifecycle,
        ReplicationGroupMaterialRecord,
        ReplicationGroupRecord,
        ReplicationStore,
        ReplicationStoreReadTransaction,
        requires_setup_distribution,
    },
    delivery::{reliable_delivery::ReliableDeliveryBatchHandle, security::DeliverySecurity},
};
use flotsync_core::{MemberIndex, versions::VersionVector};
use snafu::prelude::*;

/// Verify the exact acceptance or activation checkpoint within one storage view.
pub(super) async fn load_replacement_checkpoint(
    transaction: &mut dyn ReplicationStoreReadTransaction,
    expected: &PreparedLocalReplacement,
) -> Result<ReplacementCheckpoint, GroupInstallError> {
    let migration_id = expected.proposal.migration_id;
    let group_id = migration_id.new_group_id;
    let predecessor = load_predecessor(transaction, &expected.proposal).await?;
    let successor = transaction
        .load_replication_group(&group_id)
        .await
        .context(StoreGroupSnafu { group_id })?;
    let material = transaction
        .load_replication_group_material(&group_id)
        .await
        .context(StoreGroupSnafu { group_id })?;
    let activation = transaction
        .load_pending_group_activation(&group_id)
        .await
        .context(StoreGroupSnafu { group_id })?;
    let distribution = transaction
        .load_pending_group_distribution(&group_id)
        .await
        .context(StoreGroupSnafu { group_id })?;

    if successor.is_none() && material.is_none() && activation.is_none() && distribution.is_none() {
        // A different direction may have won after our failed commit. The absence
        // of any target material rules out our acceptance unless it is the recorded direction.
        ensure!(
            predecessor.lifecycle.successor_group_id() != Some(group_id),
            InconsistentDistributionSnafu { group_id }
        );
        return Ok(ReplacementCheckpoint::Unaccepted);
    }

    validate_predecessor(&predecessor, &expected.proposal)?;
    let material = material.context(InconsistentDistributionSnafu { group_id })?;
    expected.validate_material(&material)?;
    match predecessor.lifecycle {
        ReplicationGroupLifecycle::ReadOnly { .. } => {
            ensure!(
                successor.is_none(),
                InconsistentDistributionSnafu { group_id }
            );
            ensure!(
                distribution.is_none(),
                InconsistentDistributionSnafu { group_id }
            );
            let Some(PendingGroupActivationRecord::MigrationProposal(proposal)) = activation else {
                return InconsistentDistributionSnafu { group_id }.fail();
            };
            expected.validate_proposal(&proposal)?;
            Ok(ReplacementCheckpoint::Accepted)
        }
        ReplicationGroupLifecycle::Closed { .. } => {
            let successor = successor.context(InconsistentDistributionSnafu { group_id })?;
            ensure!(
                activation.is_none(),
                InconsistentDistributionSnafu { group_id }
            );
            expected.validate_activation(&successor, distribution.as_ref())?;
            Ok(ReplacementCheckpoint::Activated(
                predecessor.local_member_index,
            ))
        }
        ReplicationGroupLifecycle::Open | ReplicationGroupLifecycle::Distributing => {
            InconsistentDistributionSnafu { group_id }.fail()
        }
    }
}

/// Load and verify accepted work before rebuilding its dispatch outside the store transaction.
pub(super) async fn recover_accepted_replacement(
    store: &dyn ReplicationStore,
    security: &DeliverySecurity,
    max_inline_public_key_bundles: usize,
    migration_id: MigrationId,
) -> Result<(PreparedLocalReplacement, PreparedGroupDispatch), GroupDistributionRecoveryError> {
    let group_id = migration_id.new_group_id;
    let mut transaction = store
        .begin_read_transaction()
        .await
        .context(StoreGroupSnafu { group_id })
        .context(StoreCheckpointSnafu)?;
    let (replacement, predecessor) = load_accepted_replacement(transaction.as_mut(), migration_id)
        .await
        .context(StoreCheckpointSnafu)?;
    transaction
        .release()
        .await
        .context(StoreGroupSnafu { group_id })
        .context(StoreCheckpointSnafu)?;
    let dispatch = PreparedGroupDispatch::reconstruct_replacement(
        security,
        max_inline_public_key_bundles,
        replacement.proposal.clone(),
        &replacement.material,
        &predecessor,
    )
    .await
    .context(ReconstructDispatchSnafu)?;
    Ok((replacement, dispatch))
}

/// Load the original pending proposal, its setup and its predecessor for startup recovery.
async fn load_accepted_replacement(
    transaction: &mut dyn ReplicationStoreReadTransaction,
    migration_id: MigrationId,
) -> Result<(PreparedLocalReplacement, ReplicationGroupRecord), GroupInstallError> {
    let group_id = migration_id.new_group_id;
    let activation = transaction
        .load_pending_group_activation(&group_id)
        .await
        .context(StoreGroupSnafu { group_id })?;
    let Some(PendingGroupActivationRecord::MigrationProposal(proposal)) = activation else {
        return InconsistentDistributionSnafu { group_id }.fail();
    };
    ensure!(
        proposal.migration_id == migration_id,
        InconsistentDistributionSnafu { group_id }
    );
    let material = transaction
        .load_replication_group_material(&group_id)
        .await
        .context(StoreGroupSnafu { group_id })?;
    let material = material.context(InconsistentDistributionSnafu { group_id })?;
    let predecessor = load_predecessor(transaction, &proposal).await?;
    validate_predecessor(&predecessor, &proposal)?;
    ensure!(
        matches!(
            predecessor.lifecycle,
            ReplicationGroupLifecycle::ReadOnly { .. }
        ),
        InconsistentDistributionSnafu { group_id }
    );
    ensure!(
        material.group_id == group_id,
        InconsistentDistributionSnafu { group_id }
    );
    ensure!(
        requires_setup_distribution(material.local_member_index, material.member_keys.len()),
        InconsistentDistributionSnafu { group_id }
    );
    ensure!(
        material
            .member_keys
            .member_ids()
            .eq(&proposal.proposed_members),
        InconsistentDistributionSnafu { group_id }
    );
    ensure!(
        material
            .group_schema
            .has_same_schema_definitions(&proposal.group_schema),
        InconsistentDistributionSnafu { group_id }
    );
    ensure!(
        material.group_name == proposal.group_name,
        InconsistentDistributionSnafu { group_id }
    );
    let replacement = PreparedLocalReplacement { proposal, material };
    Ok((replacement, predecessor))
}

/// Load the predecessor whose lifecycle records acceptance and activation progress.
async fn load_predecessor(
    transaction: &mut dyn ReplicationStoreReadTransaction,
    proposal: &MigrationProposal,
) -> Result<ReplicationGroupRecord, GroupInstallError> {
    let group_id = proposal.migration_id.old_group_id;
    transaction
        .load_replication_group(&group_id)
        .await
        .context(StoreGroupSnafu { group_id })?
        .context(InconsistentDistributionSnafu {
            group_id: proposal.migration_id.new_group_id,
        })
}

/// Verify that the predecessor records this exact direction and cut.
fn validate_predecessor(
    predecessor: &ReplicationGroupRecord,
    proposal: &MigrationProposal,
) -> Result<(), GroupInstallError> {
    let group_id = proposal.migration_id.new_group_id;
    ensure!(
        predecessor.group_id == proposal.migration_id.old_group_id,
        InconsistentDistributionSnafu { group_id }
    );
    ensure!(
        predecessor.version_vector == proposal.final_versions,
        InconsistentDistributionSnafu { group_id }
    );
    ensure!(
        predecessor.lifecycle.successor_group_id() == Some(group_id),
        InconsistentDistributionSnafu { group_id }
    );
    ensure!(
        predecessor.lifecycle.final_versions() == Some(&proposal.final_versions),
        InconsistentDistributionSnafu { group_id }
    );
    ensure!(
        predecessor
            .group_schema
            .has_same_schema_definitions(&proposal.group_schema),
        InconsistentDistributionSnafu { group_id }
    );
    Ok(())
}

/// Holds the setup and proposal that must survive stage, acceptance and activation.
#[derive(Debug)]
pub(super) struct PreparedLocalReplacement {
    /// Supplies the original cut, initial snapshot and proposal metadata.
    pub(super) proposal: MigrationProposal,
    /// Supplies the exact encrypted security material and ordered members for the target.
    pub(super) material: ReplicationGroupMaterialRecord,
}

impl PreparedLocalReplacement {
    /// Return the key identifying work for this replacement.
    pub(super) const fn key(&self) -> PendingGroupWorkKey {
        self.proposal.work_key()
    }

    /// Return whether local acceptance and activation must coordinate with delivery.
    pub(super) fn requires_distribution(&self) -> bool {
        requires_setup_distribution(
            self.material.local_member_index,
            self.material.member_keys.len(),
        )
    }

    /// Return the original accepted activation inputs, which the caller must have saved first.
    pub(super) fn activation(&self) -> PendingGroupActivationRecord {
        PendingGroupActivationRecord::MigrationProposal(self.proposal.clone())
    }

    /// Verify the proposal including metadata excluded from the store's definition check.
    fn validate_proposal(&self, proposal: &MigrationProposal) -> Result<(), GroupInstallError> {
        let group_id = self.proposal.migration_id.new_group_id;
        ensure!(
            self.proposal.matches_definition(proposal),
            InconsistentDistributionSnafu { group_id }
        );
        ensure!(
            self.proposal.group_name == proposal.group_name,
            InconsistentDistributionSnafu { group_id }
        );
        ensure!(
            self.proposal.message == proposal.message,
            InconsistentDistributionSnafu { group_id }
        );
        Ok(())
    }

    /// Verify exact setup independently of how the schema is represented after decoding.
    fn validate_material(
        &self,
        material: &ReplicationGroupMaterialRecord,
    ) -> Result<(), GroupInstallError> {
        let expected = &self.material;
        let group_id = self.proposal.migration_id.new_group_id;
        ensure!(
            material.matches_definition(
                expected.group_id,
                &expected.member_keys,
                expected.local_member_index,
                &expected.group_schema,
            ),
            InconsistentDistributionSnafu { group_id }
        );
        ensure!(
            material.security_material == expected.security_material,
            InconsistentDistributionSnafu { group_id }
        );
        ensure!(
            material.group_name == expected.group_name,
            InconsistentDistributionSnafu { group_id }
        );
        Ok(())
    }

    /// Verify the installed target and the expected state of its original proposal.
    fn validate_activation(
        &self,
        successor: &ReplicationGroupRecord,
        distribution: Option<&PendingGroupDistribution>,
    ) -> Result<(), GroupInstallError> {
        let group_id = self.proposal.migration_id.new_group_id;
        ensure!(
            successor.matches_group_material(&self.material),
            InconsistentDistributionSnafu { group_id }
        );
        ensure!(
            successor.group_name == self.material.group_name,
            InconsistentDistributionSnafu { group_id }
        );
        ensure!(
            successor.version_vector == VersionVector::initial(self.material.member_count()),
            InconsistentDistributionSnafu { group_id }
        );
        if self.requires_distribution() {
            ensure!(
                successor.lifecycle == ReplicationGroupLifecycle::Distributing,
                InconsistentDistributionSnafu { group_id }
            );
            let Some(PendingGroupDistribution::Replacement(proposal)) = distribution else {
                return InconsistentDistributionSnafu { group_id }.fail();
            };
            self.validate_proposal(proposal)
        } else {
            ensure!(
                successor.lifecycle == ReplicationGroupLifecycle::Open,
                InconsistentDistributionSnafu { group_id }
            );
            ensure!(
                distribution.is_none(),
                InconsistentDistributionSnafu { group_id }
            );
            Ok(())
        }
    }
}

/// Identifies the furthest committed step of this exact replacement.
pub(super) enum ReplacementCheckpoint {
    /// No state from the target was saved and the predecessor did not accept it.
    Unaccepted,
    /// The predecessor is read-only and the original activation work is pending.
    Accepted,
    /// The predecessor is closed and the successor is active. The index identifies the local predecessor member.
    Activated(MemberIndex),
}

/// Describes which local replacement operation must resume after a delay.
#[derive(Debug)]
pub(super) enum LocalReplacementRetry {
    /// Loads accepted work on startup and rebuilds any required dispatch.
    Recover(MigrationId),
    /// Checks the acceptance commit before deciding whether to reuse the batch.
    ConfirmAcceptance {
        /// Identifies the original acceptance inputs.
        replacement: Box<PreparedLocalReplacement>,
        /// Is absent when there were no remote recipients.
        batch: Option<ReliableDeliveryBatchHandle>,
    },
    /// Checks and resumes activation while preserving any unpublished batch.
    Activate {
        /// Identifies the accepted activation inputs.
        replacement: Box<PreparedLocalReplacement>,
        /// Is absent when there were no remote recipients.
        batch: Option<ReliableDeliveryBatchHandle>,
    },
}

#[cfg(test)]
mod tests {
    //! Checks diagnostics for inconsistent replacement records.

    use super::*;
    use crate::api::InitialSnapshot;
    use flotsync_core::GroupId;
    use std::{assert_matches, num::NonZeroUsize};

    #[test]
    fn inconsistent_predecessor_cuts_display_distinct_locations() {
        let migration_id = MigrationId {
            old_group_id: GroupId(uuid::Uuid::from_u128(1)),
            new_group_id: GroupId(uuid::Uuid::from_u128(2)),
        };
        let final_versions = VersionVector::initial(NonZeroUsize::MIN);
        let differing_versions = final_versions.clone().with_version_at(0, 1);
        let mut predecessor = ReplicationGroupRecord {
            group_id: migration_id.old_group_id,
            version_vector: final_versions.clone(),
            lifecycle: ReplicationGroupLifecycle::ReadOnly {
                successor_group_id: migration_id.new_group_id,
                final_versions: final_versions.clone(),
            },
            ..Default::default()
        };
        let proposal = MigrationProposal {
            migration_id,
            final_versions: final_versions.clone(),
            proposed_members: Vec::new(),
            group_schema: predecessor.group_schema.clone(),
            initial_snapshot: InitialSnapshot::Empty,
            group_name: None,
            message: None,
        };
        validate_predecessor(&predecessor, &proposal).unwrap();
        predecessor.version_vector = differing_versions.clone();
        let group_cut_error = validate_predecessor(&predecessor, &proposal).unwrap_err();
        predecessor.version_vector = final_versions;
        predecessor.lifecycle = ReplicationGroupLifecycle::ReadOnly {
            successor_group_id: migration_id.new_group_id,
            final_versions: differing_versions,
        };
        let lifecycle_cut_error = validate_predecessor(&predecessor, &proposal).unwrap_err();

        assert_matches!(
            &group_cut_error,
            GroupInstallError::InconsistentDistribution { group_id, .. }
                if *group_id == migration_id.new_group_id
        );
        assert_matches!(
            &lifecycle_cut_error,
            GroupInstallError::InconsistentDistribution { group_id, .. }
                if *group_id == migration_id.new_group_id
        );
        let group_cut_message = group_cut_error.to_string();
        let lifecycle_cut_message = lifecycle_cut_error.to_string();
        assert!(group_cut_message.contains("replacement.rs:"));
        assert!(lifecycle_cut_message.contains("replacement.rs:"));
        assert_ne!(group_cut_message, lifecycle_cut_message);
    }
}

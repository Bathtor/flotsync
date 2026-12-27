//! Prepares the reliable setup submissions for locally initiated group work.

use super::super::{errors::GroupInstallError, in_memory::LoadedGroupMeta};
use crate::{
    api::{
        ErrorClassification,
        ErrorClassificationSource,
        GroupInvitation,
        GroupInvitationSource,
        GroupSchema,
        MigrationProposal,
        PendingGroupDistribution,
        ReplicationGroupMaterialRecord,
        ReplicationGroupRecord,
    },
    codecs::messages::{
        GroupInvitationMessage,
        GroupSetupMessage,
        MigrationProposalMessage,
        RuntimeMessage,
        RuntimeMessageError,
    },
    delivery::{
        reliable_delivery::{
            ReliableDeliverySubmit,
            ReliableMessageEnvelope,
            ReliableMessageHeader,
        },
        security::{DeliverySecurity, DeliverySecurityError},
        shared::{MessageId, PlaintextPayload, ReliableMessageScope},
    },
};
use bytes::Bytes;
use flotsync_core::{GroupId, MemberIdentity, MemberIndex, membership::GroupMembers};
use flotsync_messages::proto::EncodeProto;
use roaring::RoaringBitmap;
use snafu::{Location, prelude::*};
use std::{fmt, sync::Arc};
use uuid::Uuid;

/// Build one group-scoped submission with a new reliable message identifier.
pub(super) fn group_submission(
    sender: &MemberIdentity,
    recipient: MemberIdentity,
    scope_group_id: GroupId,
    payload: Bytes,
) -> ReliableDeliverySubmit {
    ReliableDeliverySubmit {
        envelope: ReliableMessageEnvelope {
            header: ReliableMessageHeader {
                sender: sender.clone(),
                recipient,
                message_id: MessageId(Uuid::new_v4()),
                scope: ReliableMessageScope::Group {
                    group_id: scope_group_id,
                },
            },
            payload: PlaintextPayload { bytes: payload },
        },
    }
}

/// Holds one encoded invitation and, for replacement, a proposal for continuing members.
pub(in crate::runtime) struct PreparedGroupDispatch {
    /// This identifies the group being distributed, regardless of envelope scope.
    target_group_id: GroupId,
    /// This lists the intended membership in canonical order, with the initiator first.
    members: Vec<MemberIdentity>,
    /// This is the encoded invitation scoped to the target group.
    invitation_payload: Bytes,
    /// This is absent for ordinary creation invitations.
    replacement: Option<ReplacementDispatch>,
}

impl PreparedGroupDispatch {
    /// Return the group being distributed, which may differ from an envelope's authority scope.
    pub(super) fn target_group_id(&self) -> GroupId {
        self.target_group_id
    }

    /// Encode the shared invitation and return it for local storage.
    ///
    /// The caller must put the local initiator first in the member order.
    pub(super) fn creation(
        invitation: GroupInvitation,
        group_setup: Arc<GroupSetupMessage>,
    ) -> Result<PreparedCreationDispatch, RuntimeMessageError> {
        let target_group_id = invitation.group_id;
        let members = invitation.proposed_members.clone();
        let invitation_message = GroupInvitationMessage::try_new(invitation, group_setup)?;
        let message = RuntimeMessage::GroupInvitation(invitation_message);
        let invitation_payload = message.encode_proto_to_bytes();
        let RuntimeMessage::GroupInvitation(invitation_message) = message else {
            unreachable!("the encoded message is a group invitation");
        };
        let (invitation, _) = invitation_message.into_parts();
        let dispatch = Self {
            target_group_id,
            members,
            invitation_payload,
            replacement: None,
        };
        Ok(PreparedCreationDispatch {
            dispatch,
            invitation,
        })
    }

    /// Encode both replacement payloads and return the original proposal for local staging.
    ///
    /// The caller must put the local initiator first in the member order.
    pub(super) fn replacement(
        proposal: MigrationProposal,
        group_setup: Arc<GroupSetupMessage>,
        predecessor_members: &GroupMembers,
    ) -> Result<PreparedReplacementDispatch, RuntimeMessageError> {
        let migration_id = proposal.migration_id;
        let invitation = GroupInvitation::new_migration(
            migration_id,
            proposal.proposed_members.clone(),
            proposal.group_schema.clone(),
            proposal.initial_snapshot.clone(),
            proposal.group_name.clone(),
            proposal.message.clone(),
        );
        let PreparedCreationDispatch {
            dispatch: invitation_dispatch,
            ..
        } = Self::creation(invitation, Arc::clone(&group_setup))?;
        let mut added_member_indices = RoaringBitmap::new();
        for (index, member) in invitation_dispatch.members.iter().enumerate().skip(1) {
            if !predecessor_members.contains(member) {
                let index = u32::try_from(index).expect("group member indices fit into u32");
                added_member_indices.insert(index);
            }
        }

        let proposal_message = MigrationProposalMessage::try_new(proposal, group_setup)?;
        let message = RuntimeMessage::MigrationProposal(proposal_message);
        let proposal_payload = message.encode_proto_to_bytes();
        let RuntimeMessage::MigrationProposal(proposal_message) = message else {
            unreachable!("the encoded message is a migration proposal");
        };
        let (proposal, _) = proposal_message.into_parts();
        let dispatch = Self {
            replacement: Some(ReplacementDispatch {
                predecessor_group_id: migration_id.old_group_id,
                proposal_payload,
                added_member_indices,
            }),
            ..invitation_dispatch
        };
        Ok(PreparedReplacementDispatch { dispatch, proposal })
    }

    /// Yield submissions in canonical member order with a new identifier per recipient.
    pub(in crate::runtime) fn submissions(
        &self,
    ) -> impl Iterator<Item = ReliableDeliverySubmit> + '_ {
        self.members
            .iter()
            .enumerate()
            .skip(1)
            .map(|(index, member)| {
                let index = u32::try_from(index).expect("group member indices fit into u32");
                let (scope, payload) = match &self.replacement {
                    Some(replacement) if !replacement.added_member_indices.contains(index) => (
                        replacement.predecessor_group_id,
                        &replacement.proposal_payload,
                    ),
                    _ => (self.target_group_id, &self.invitation_payload),
                };
                group_submission(&self.members[0], member.clone(), scope, payload.clone())
            })
    }

    /// Reconstruct active distribution using its original work and matching group records.
    ///
    /// The caller must load a consistent view, release its read transaction, and
    /// check that the target still requires distribution before calling this method.
    /// Returns an error if the work kind, group records or recovered security do not match.
    pub(in crate::runtime) async fn reconstruct_distribution(
        security: &DeliverySecurity,
        max_inline_public_key_bundles: usize,
        work: PendingGroupDistribution,
        material: &ReplicationGroupMaterialRecord,
        predecessor: Option<&ReplicationGroupRecord>,
    ) -> Result<Self, GroupDispatchRecoveryError> {
        match work {
            PendingGroupDistribution::Creation(invitation) => {
                let group_id = invitation.group_id;
                ensure!(
                    invitation.source == GroupInvitationSource::Creation,
                    recovery_error::InvalidCreationSnafu { group_id }
                );
                let group_setup = Self::reopen_setup(
                    security,
                    max_inline_public_key_bundles,
                    material,
                    group_id,
                    &invitation.proposed_members,
                    &invitation.group_schema,
                )
                .await?;
                Self::creation(invitation, group_setup)
                    .map(|prepared| prepared.dispatch)
                    .context(recovery_error::BuildMessageSnafu { group_id })
            }
            PendingGroupDistribution::Replacement(proposal) => {
                let predecessor = predecessor.context(recovery_error::MissingPredecessorSnafu {
                    group_id: proposal.migration_id.new_group_id,
                    predecessor_group_id: proposal.migration_id.old_group_id,
                })?;
                Self::reconstruct_replacement(
                    security,
                    max_inline_public_key_bundles,
                    proposal,
                    material,
                    predecessor,
                )
                .await
            }
        }
    }

    /// Reconstruct a locally authored replacement from its accepted proposal.
    ///
    /// The caller must supply material and predecessor records from a consistent
    /// view and release the read transaction first. The predecessor must record
    /// the accepted successor and cut, whether it is read-only or closed.
    /// Returns an error if the records disagree with the original proposal or setup cannot reopen.
    pub(in crate::runtime) async fn reconstruct_replacement(
        security: &DeliverySecurity,
        max_inline_public_key_bundles: usize,
        proposal: MigrationProposal,
        material: &ReplicationGroupMaterialRecord,
        predecessor: &ReplicationGroupRecord,
    ) -> Result<Self, GroupDispatchRecoveryError> {
        let group_id = proposal.migration_id.new_group_id;
        let predecessor_group_id = proposal.migration_id.old_group_id;
        ensure!(
            group_id != predecessor_group_id
                && predecessor_group_id != GroupId::NIL
                && predecessor.group_id == predecessor_group_id
                && predecessor.lifecycle.successor_group_id() == Some(group_id)
                && predecessor.lifecycle.final_versions() == Some(&proposal.final_versions)
                && predecessor
                    .group_schema
                    .has_same_schema_definitions(&proposal.group_schema),
            recovery_error::PredecessorMismatchSnafu {
                group_id,
                predecessor_group_id
            }
        );
        let predecessor_members = LoadedGroupMeta::validated_members_from_replication_group_record(
            security.local_member(),
            predecessor,
        )
        .context(recovery_error::InvalidPredecessorSnafu {
            group_id,
            predecessor_group_id,
        })?;
        let group_setup = Self::reopen_setup(
            security,
            max_inline_public_key_bundles,
            material,
            group_id,
            &proposal.proposed_members,
            &proposal.group_schema,
        )
        .await?;
        let prepared = Self::replacement(proposal, group_setup, &predecessor_members)
            .context(recovery_error::BuildMessageSnafu { group_id })?;
        Ok(prepared.dispatch)
    }

    /// Reopen the target setup after validating its ID, local initiator, ordered members and schema.
    ///
    /// Returns an error if any check fails or the stored keys cannot be reopened.
    async fn reopen_setup(
        security: &DeliverySecurity,
        max_inline_public_key_bundles: usize,
        material: &ReplicationGroupMaterialRecord,
        group_id: GroupId,
        proposed_members: &[MemberIdentity],
        group_schema: &GroupSchema,
    ) -> Result<Arc<GroupSetupMessage>, GroupDispatchRecoveryError> {
        ensure!(
            material.group_id == group_id && group_id != GroupId::NIL,
            recovery_error::TargetMismatchSnafu {
                group_id,
                material_group_id: material.group_id
            }
        );
        ensure!(
            material.local_member_index == MemberIndex::new(0)
                && proposed_members.first() == Some(security.local_member()),
            recovery_error::NotLocalInitiatorSnafu { group_id }
        );
        ensure!(
            material.member_keys.member_ids().eq(proposed_members),
            recovery_error::MembershipMismatchSnafu { group_id }
        );
        ensure!(
            material
                .group_schema
                .has_same_schema_definitions(group_schema),
            recovery_error::SchemaMismatchSnafu { group_id }
        );
        let group_setup = security
            .reopen_group_setup(material, max_inline_public_key_bundles)
            .await
            .context(recovery_error::SecuritySnafu { group_id })?;
        Ok(Arc::new(group_setup))
    }
}

impl fmt::Debug for PreparedGroupDispatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PreparedGroupDispatch")
            .field("target_group_id", &self.target_group_id)
            .field("member_count", &self.members.len())
            .field("invitation_payload_len", &self.invitation_payload.len())
            .field("replacement", &self.replacement)
            .finish()
    }
}

/// Holds the original invitation and its prepared distribution.
pub(super) struct PreparedCreationDispatch {
    /// This creates a submission for each remote recipient when iterated.
    pub(super) dispatch: PreparedGroupDispatch,
    /// This is the original invitation to store for later distribution.
    pub(super) invitation: GroupInvitation,
}

/// Holds the original proposal and the payloads and recipient classification for its dispatch.
pub(super) struct PreparedReplacementDispatch {
    /// This creates a submission for each remote recipient when iterated.
    pub(super) dispatch: PreparedGroupDispatch,
    /// This is the original proposal used to stage the replacement locally.
    pub(super) proposal: MigrationProposal,
}

/// Reports an inconsistent input or a setup reconstruction failure.
#[derive(Debug, Snafu)]
#[snafu(module(recovery_error))]
pub(in crate::runtime) enum GroupDispatchRecoveryError {
    /// The supplied creation invitation names a different kind of work.
    #[snafu(display("The setup for group {group_id} is not a creation invitation."))]
    InvalidCreation { group_id: GroupId },
    /// The supplied target material belongs to another group or names a nil ID.
    #[snafu(display(
        "Setup target {group_id} does not match valid group material {material_group_id}."
    ))]
    TargetMismatch {
        group_id: GroupId,
        material_group_id: GroupId,
    },
    /// The target's first member is not the provisioned local initiator.
    #[snafu(display(
        "Group {group_id} setup does not identify this member as the local initiator."
    ))]
    NotLocalInitiator { group_id: GroupId },
    /// The original setup and target material disagree about ordered membership.
    #[snafu(display("Group {group_id} setup does not match the stored member order."))]
    MembershipMismatch { group_id: GroupId },
    /// The original setup and target material disagree about schema definitions.
    #[snafu(display("Group {group_id} setup does not match the stored schema definitions."))]
    SchemaMismatch { group_id: GroupId },
    /// No predecessor record was supplied for a replacement.
    #[snafu(display("Group {group_id} setup requires predecessor {predecessor_group_id}."))]
    MissingPredecessor {
        group_id: GroupId,
        predecessor_group_id: GroupId,
    },
    /// The supplied predecessor disagrees with the original proposal.
    #[snafu(display(
        "Group {group_id} setup does not match predecessor {predecessor_group_id}'s accepted replacement."
    ))]
    PredecessorMismatch {
        group_id: GroupId,
        predecessor_group_id: GroupId,
    },
    /// The predecessor's membership or progress is inconsistent for this runtime.
    #[snafu(display(
        "Group {group_id} setup has invalid predecessor {predecessor_group_id}: {source}"
    ))]
    InvalidPredecessor {
        group_id: GroupId,
        predecessor_group_id: GroupId,
        #[snafu(source(from(GroupInstallError, Box::new)))]
        source: Box<GroupInstallError>,
    },
    /// The group secret or exact key bindings could not be recovered.
    #[snafu(display("Failed to reopen group {group_id} setup at {location}: {source}"))]
    Security {
        group_id: GroupId,
        #[snafu(source(from(DeliverySecurityError, Box::new)))]
        source: Box<DeliverySecurityError>,
        #[snafu(implicit)]
        location: Location,
    },
    /// The reconstructed setup and original member order could not be combined into a message.
    #[snafu(display("Failed to build reconstructed group {group_id} setup message: {source}"))]
    BuildMessage {
        group_id: GroupId,
        source: RuntimeMessageError,
    },
}

impl ErrorClassificationSource for GroupDispatchRecoveryError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::InvalidPredecessor { source, .. } => source.error_classification(),
            Self::Security { source, .. } => source.error_classification(),
            _ => None,
        }
    }
}

/// Holds the alternate payload and recipient classification for a replacement.
struct ReplacementDispatch {
    /// Continuing members receive the proposal in this predecessor group scope.
    predecessor_group_id: GroupId,
    /// This is the encoded proposal shared by continuing remote members.
    proposal_payload: Bytes,
    /// These are the canonical indices of added remote members who receive invitations.
    added_member_indices: RoaringBitmap,
}

impl fmt::Debug for ReplacementDispatch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReplacementDispatch")
            .field("predecessor_group_id", &self.predecessor_group_id)
            .field("proposal_payload_len", &self.proposal_payload.len())
            .field("added_member_count", &self.added_member_indices.len())
            .finish()
    }
}

#[cfg(test)]
mod tests;

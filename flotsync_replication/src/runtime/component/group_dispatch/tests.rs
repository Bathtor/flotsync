//! Group setup reconstruction from original SQLite records and current permissions.

use super::*;
use crate::{
    SqliteReplicationStore,
    SqliteReplicationStoreProvisioner,
    api::{
        AuthorityScope,
        DatasetId,
        GroupActivationMode,
        GroupMemberKeys,
        InitialDatasetValueRows,
        InitialGroupValueRows,
        InitialSnapshot,
        InitialValueRow,
        MemberKeyId,
        MemberKeyTrustEvidenceKind,
        MemberKeyTrustEvidenceRecord,
        MemberPublicKeysRecord,
        MigrationId,
        PendingGroupActivationRecord,
        PendingGroupWorkKey,
        PermissionDenialReason,
        ReplicationGroupLifecycle,
        ReplicationStore,
        RowKey,
        StoreError,
    },
    codecs::messages::RuntimeMessageDecodeContext,
    delivery::{
        contracts::{ReliableDeliveryBatchId, ReliableDeliveryStore, StoredReliableDeliveryWork},
        reliable_delivery::tests::seal_test_submission,
    },
    runtime::{
        ReplicationRuntimeComponent,
        component::distribution::recover_group_distribution,
        group_state::RuntimeGroupStateSnapshot,
    },
    security_store::SecurityStoreError,
    test_support::{
        load_test_delivery_security,
        provision_test_identity,
        test_application_id,
        test_group_member_keys,
        test_member_key_id,
        test_public_member_keys,
        wait_for_test_future,
    },
};
use flotsync_core::versions::VersionVector;
use flotsync_data_types::{Field, RowValues, Schema};
use flotsync_messages::proto::DecodeProtoViewWith;
use std::{
    assert_matches,
    collections::{HashMap, HashSet},
    num::NonZeroUsize,
    path::Path,
};

#[test]
fn creation_dispatch_reconstructs_original_setup_after_sqlite_reopen() {
    let path = std::env::temp_dir().join(format!(
        "flotsync-creation-dispatch-{}.sqlite",
        Uuid::new_v4()
    ));
    wait_for_test_future(async {
        let local = member("creator");
        let first = member("first");
        let second = member("second");
        let store = create_store(&path, &local, [first.clone(), second.clone()]).await;
        let security = load_security(&store, &local).await;
        let group_id = GroupId::new_random();
        let members = vec![local.clone(), second.clone(), first.clone()];
        let (material, setup) =
            prepare_setup(&security, group_id, &members, 0, GroupSchema::default()).await;
        let original_keys = setup.ordered_member_key_ids();
        let invitation = GroupInvitation::new_creation(
            group_id,
            members,
            GroupSchema::default(),
            InitialSnapshot::Empty,
            Some("Our group".to_owned()),
            Some("Welcome".to_owned()),
        );
        let PreparedCreationDispatch {
            dispatch: original,
            invitation,
        } = PreparedGroupDispatch::creation(invitation, setup).unwrap();
        let mut transaction = store.begin_transaction().await.unwrap();
        transaction
            .ensure_replication_group_material(material)
            .await
            .unwrap();
        transaction
            .activate_replication_group(
                group_id,
                initial_versions(3),
                GroupActivationMode::Distributing,
            )
            .await
            .unwrap();
        transaction
            .insert_pending_group_creation_distribution(invitation)
            .await
            .unwrap();
        // The current selection is now ambiguous. Reconstruction must still use the stored binding.
        let alternate = test_public_member_keys(&member("alternate"))
            .public_key_bundle()
            .bind_member(first.clone());
        let alternate = MemberPublicKeysRecord::from_public_keys(&alternate);
        let alternate_trust = MemberKeyTrustEvidenceRecord {
            key_id: alternate.key_id.clone(),
            evidence_kind: MemberKeyTrustEvidenceKind::LocalExplicitTrust,
        };
        transaction
            .ensure_member_public_keys(alternate)
            .await
            .unwrap();
        transaction
            .ensure_member_key_trust_evidence(alternate_trust)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        drop(security);
        let store = reopen_store(store, &path).await;

        let checkpoint = load_checkpoint(&store, group_id, None).await;
        let stored_work = checkpoint.distribution.unwrap();
        let security = load_security(&store, &local).await;
        let original_messages: Vec<_> = original.submissions().collect();
        for limit in [0, 3] {
            let recovered = PreparedGroupDispatch::reconstruct_distribution(
                &security,
                limit,
                stored_work.clone(),
                &checkpoint.material,
                None,
            )
            .await
            .unwrap();
            let recovered_messages: Vec<_> = recovered.submissions().collect();
            assert_creation_fan_out(group_id, [&second, &first], &recovered_messages);
            assert_equivalent(
                &original_messages,
                &recovered_messages,
                &original_keys,
                limit == 3,
            );
        }
        store.close().await.unwrap();
    });
    std::fs::remove_file(path).unwrap();
}

/// Check canonical recipients, one shared invitation payload and distinct submission IDs.
fn assert_creation_fan_out(
    group_id: GroupId,
    members: [&MemberIdentity; 2],
    recovered: &[ReliableDeliverySubmit],
) {
    let [first, second] = recovered else {
        panic!("expected exactly two remote submissions");
    };
    assert_eq!(&first.envelope.header.recipient, members[0]);
    assert_eq!(&second.envelope.header.recipient, members[1]);
    for submission in recovered {
        assert_eq!(
            submission.envelope.header.scope,
            ReliableMessageScope::Group { group_id }
        );
    }
    assert_eq!(
        first.envelope.payload.bytes.as_ptr(),
        second.envelope.payload.bytes.as_ptr()
    );
    assert_ne!(
        first.envelope.header.message_id,
        second.envelope.header.message_id
    );
}

/// Read a consistent view of setup work and release it before running reconstruction.
async fn load_checkpoint(
    store: &SqliteReplicationStore,
    group_id: GroupId,
    predecessor_group_id: Option<GroupId>,
) -> LoadedCheckpoint {
    let mut read = store.begin_read_transaction().await.unwrap();
    let material = read
        .load_replication_group_material(&group_id)
        .await
        .unwrap()
        .unwrap();
    let predecessor = match predecessor_group_id {
        Some(group_id) => Some(
            read.load_replication_group(&group_id)
                .await
                .unwrap()
                .unwrap(),
        ),
        None => None,
    };
    let activation = read.load_pending_group_activation(&group_id).await.unwrap();
    let distribution = read
        .load_pending_group_distribution(&group_id)
        .await
        .unwrap();
    read.release().await.unwrap();
    LoadedCheckpoint {
        material,
        predecessor,
        activation,
        distribution,
    }
}

/// Holds one checkpoint's records after their read transaction has been released.
struct LoadedCheckpoint {
    material: ReplicationGroupMaterialRecord,
    /// This is absent for ordinary creation.
    predecessor: Option<ReplicationGroupRecord>,
    /// This is present while the replacement still awaits local activation.
    activation: Option<PendingGroupActivationRecord>,
    /// This is present after the target is active and distributing.
    distribution: Option<PendingGroupDistribution>,
}

#[test]
fn replacement_dispatch_reconstructs_at_both_sqlite_checkpoints() {
    let path = std::env::temp_dir().join(format!(
        "flotsync-replacement-dispatch-{}.sqlite",
        Uuid::new_v4()
    ));
    wait_for_test_future(async {
        let local = member("initiator");
        let (store, original) = create_mixed_replacement(&path, &local).await;
        let group_id = original.migration_id.new_group_id;
        let old_group_id = original.migration_id.old_group_id;
        let store = reopen_store(store, &path).await;
        let accepted = load_checkpoint(&store, group_id, Some(old_group_id)).await;
        let Some(PendingGroupActivationRecord::MigrationProposal(proposal)) = accepted.activation
        else {
            panic!("expected the original accepted replacement");
        };
        assert!(accepted.distribution.is_none());
        let predecessor = accepted.predecessor.unwrap();
        let security = load_security(&store, &local).await;
        let final_versions = proposal.final_versions.clone();
        let mut wrong_cut = proposal.clone();
        wrong_cut.final_versions = initial_versions(3);
        assert!(matches!(
            PreparedGroupDispatch::reconstruct_replacement(
                &security,
                3,
                wrong_cut,
                &accepted.material,
                &predecessor,
            )
            .await,
            Err(GroupDispatchRecoveryError::PredecessorMismatch { .. })
        ));
        let recovered = PreparedGroupDispatch::reconstruct_replacement(
            &security,
            0,
            proposal,
            &accepted.material,
            &predecessor,
        )
        .await
        .unwrap();
        original.assert_recovered(&recovered, false);

        make_test_replacement_distributing(&store, original.migration_id, final_versions)
            .await
            .unwrap();
        drop(security);
        let store = reopen_store(store, &path).await;
        let distributed = load_checkpoint(&store, group_id, Some(old_group_id)).await;
        assert!(distributed.activation.is_none());
        let security = load_security(&store, &local).await;
        let recovered = PreparedGroupDispatch::reconstruct_distribution(
            &security,
            3,
            distributed.distribution.unwrap(),
            &distributed.material,
            distributed.predecessor.as_ref(),
        )
        .await
        .unwrap();
        original.assert_recovered(&recovered, true);
        store.close().await.unwrap();
    });
    std::fs::remove_file(path).unwrap();
}

#[test]
fn replacement_distribution_recovers_after_each_delivery_checkpoint() {
    let path = std::env::temp_dir().join(format!(
        "flotsync-replacement-distribution-{}.sqlite",
        Uuid::new_v4()
    ));
    wait_for_test_future(async {
        let local = member("initiator");
        let (store, original) = create_mixed_replacement(&path, &local).await;
        let migration_id = original.migration_id;
        let group_id = migration_id.new_group_id;
        let key = PendingGroupWorkKey::MigrationProposal { migration_id };
        let security = load_security(&store, &local).await;
        let unrelated = ReliableDeliverySubmit {
            envelope: ReliableMessageEnvelope {
                header: ReliableMessageHeader {
                    sender: local.clone(),
                    recipient: member("removed"),
                    message_id: MessageId(Uuid::new_v4()),
                    scope: ReliableMessageScope::DirectMessage,
                },
                payload: PlaintextPayload {
                    bytes: Bytes::from_static(b"unrelated reliable delivery"),
                },
            },
        };
        let unrelated = seal_test_submission(&security, unrelated).await;
        store
            .store_reliable_delivery_work(unrelated.clone())
            .await
            .unwrap();

        let abandoned_batch = ReliableDeliveryBatchId(0);
        let abandoned = stage_submissions(
            &store,
            &security,
            abandoned_batch,
            original.original_messages.clone(),
        )
        .await;
        make_test_replacement_distributing(&store, migration_id, original.final_versions.clone())
            .await
            .unwrap();
        assert_published_work(&store, &unrelated, &[]).await;
        drop(security);

        let (mut store, security) = reopen_distribution_store(store, &path, &local).await;
        assert_eq!(
            store
                .discard_reliable_delivery_batch(abandoned_batch)
                .await
                .unwrap(),
            0
        );
        assert_published_work(&store, &unrelated, &[]).await;
        let mut used_ids: HashSet<_> = abandoned
            .iter()
            .map(|work| work.metadata.message_id)
            .collect();
        let recovered = original
            .recover_submissions(&store, &security, key, &mut used_ids)
            .await;
        let publication_batch = ReliableDeliveryBatchId(1);
        let published = stage_submissions(&store, &security, publication_batch, recovered).await;
        store
            .publish_reliable_delivery_batch(publication_batch, 2)
            .await
            .unwrap();
        drop(security);

        // Lose the publication confirmation, then restart with both, one, and neither
        // envelope awaiting acknowledgement. Each restart still needs the original setup.
        let mut outstanding = published.as_slice();
        for expected_count in [2, 1, 0] {
            let (reopened, security) = reopen_distribution_store(store, &path, &local).await;
            store = reopened;
            assert_eq!(outstanding.len(), expected_count);
            original
                .recover_submissions(&store, &security, key, &mut used_ids)
                .await;
            assert_published_work(&store, &unrelated, outstanding).await;
            if let [acknowledged, remaining @ ..] = outstanding {
                let removed = store
                    .remove_reliable_delivery_work(acknowledged.metadata.message_id)
                    .await
                    .unwrap();
                assert!(removed);
                outstanding = remaining;
            }
        }

        let mut write = store.begin_transaction().await.unwrap();
        write
            .complete_pending_group_distribution(key)
            .await
            .unwrap();
        write.commit().await.unwrap();
        let (store, security) = reopen_distribution_store(store, &path, &local).await;
        assert_matches!(
            recover_group_distribution(store.as_ref(), &security, 3, group_id, Some(key))
                .await
                .unwrap(),
            None
        );
        assert_published_work(&store, &unrelated, &[]).await;
        store.close().await.unwrap();
    });
    std::fs::remove_file(path).unwrap();
}

/// Reopen the store, discard abandoned staging and reload the delivery security.
async fn reopen_distribution_store(
    store: Arc<SqliteReplicationStore>,
    path: &Path,
    local: &MemberIdentity,
) -> (Arc<SqliteReplicationStore>, DeliverySecurity) {
    let store = reopen_store(store, path).await;
    store
        .discard_all_unpublished_reliable_delivery_work()
        .await
        .unwrap();
    let security = load_security(&store, local).await;
    (store, security)
}

/// Stage the sealed submissions and return the exact persisted values for later comparison.
async fn stage_submissions(
    store: &SqliteReplicationStore,
    security: &DeliverySecurity,
    batch: ReliableDeliveryBatchId,
    submissions: Vec<ReliableDeliverySubmit>,
) -> Vec<StoredReliableDeliveryWork> {
    let mut work = Vec::with_capacity(submissions.len());
    for submission in submissions {
        let sealed = seal_test_submission(security, submission).await;
        store
            .stage_reliable_delivery_work(batch, sealed.clone())
            .await
            .unwrap();
        work.push(sealed);
    }
    work
}

/// Check every live envelope and its metadata against the originally published values.
async fn assert_published_work(
    store: &SqliteReplicationStore,
    unrelated: &StoredReliableDeliveryWork,
    outstanding: &[StoredReliableDeliveryWork],
) {
    let metadata = store.load_reliable_delivery_work_metadata().await.unwrap();
    assert_eq!(metadata.len(), outstanding.len() + 1);
    for work in std::iter::once(unrelated).chain(outstanding) {
        let stored = store
            .load_reliable_delivery_work(work.metadata.message_id)
            .await
            .unwrap();
        assert_eq!(stored.as_ref(), Some(work));
    }
}

/// Create a replacement with an added, removed and continuing remote member.
async fn create_mixed_replacement(
    path: &Path,
    local: &MemberIdentity,
) -> (Arc<SqliteReplicationStore>, OriginalReplacement) {
    let removed = member("removed");
    let continuing = member("continuing");
    let added = member("added");
    let store = create_store(
        path,
        local,
        [removed.clone(), continuing.clone(), added.clone()],
    )
    .await;
    let predecessor = [removed, local.clone(), continuing.clone()];
    let successor = [local.clone(), added, continuing];
    let original = stage_test_replacement(&store, &predecessor, &successor).await;
    (store, original)
}

/// Prepare the original mixed dispatch and persist accepted replacement work.
async fn stage_test_replacement(
    store: &Arc<SqliteReplicationStore>,
    predecessor_members: &[MemberIdentity; 3],
    successor_members: &[MemberIdentity; 3],
) -> OriginalReplacement {
    let security = load_security(store, &successor_members[0]).await;
    let migration_id = MigrationId {
        old_group_id: GroupId::new_random(),
        new_group_id: GroupId::new_random(),
    };
    let (group_schema, initial_snapshot) = inline_snapshot(129);
    let (mut predecessor, _) = prepare_setup(
        &security,
        migration_id.old_group_id,
        predecessor_members,
        3,
        group_schema.clone(),
    )
    .await;
    predecessor.local_member_index = MemberIndex::new(1);
    let (successor, setup) = prepare_setup(
        &security,
        migration_id.new_group_id,
        successor_members,
        3,
        group_schema.clone(),
    )
    .await;
    let original_keys = setup.ordered_member_key_ids();
    let proposal = MigrationProposal {
        migration_id,
        final_versions: initial_versions(3).with_version_at(1, 7),
        proposed_members: successor_members.to_vec(),
        group_schema,
        initial_snapshot,
        group_name: Some("Resolved name".to_owned()),
        message: Some("Changing members".to_owned()),
    };
    let predecessor_members =
        GroupMembers::from_ordered_members(predecessor_members.iter().cloned()).unwrap();
    let PreparedReplacementDispatch { dispatch, proposal } =
        PreparedGroupDispatch::replacement(proposal, setup, &predecessor_members).unwrap();
    let original_messages: Vec<_> = dispatch.submissions().collect();
    let final_versions = proposal.final_versions.clone();
    assert_mixed_replacement(&original_messages, &proposal, successor_members);
    store_accepted_replacement(store, predecessor, successor, proposal)
        .await
        .unwrap();
    OriginalReplacement {
        migration_id,
        final_versions,
        original_keys,
        original_messages,
    }
}

/// Verify that each recipient gets the appropriate original message and scope.
fn assert_mixed_replacement(
    original: &[ReliableDeliverySubmit],
    proposal: &MigrationProposal,
    successor_members: &[MemberIdentity; 3],
) {
    let [invitation, continuing_proposal] = original else {
        panic!("expected submissions to one added and one continuing member");
    };
    let migration_id = proposal.migration_id;
    assert_eq!(invitation.envelope.header.recipient, successor_members[1]);
    assert_eq!(
        invitation.envelope.header.scope,
        ReliableMessageScope::Group {
            group_id: migration_id.new_group_id
        }
    );
    assert_eq!(
        continuing_proposal.envelope.header.recipient,
        successor_members[2]
    );
    assert_eq!(
        continuing_proposal.envelope.header.scope,
        ReliableMessageScope::Group {
            group_id: migration_id.old_group_id
        }
    );
    let RuntimeMessage::GroupInvitation(added_message) = decode(invitation) else {
        panic!("an added member must receive a migration invitation");
    };
    assert_eq!(
        added_message.invitation.source,
        GroupInvitationSource::Migration { migration_id }
    );
    assert_eq!(
        added_message.invitation.initial_snapshot,
        proposal.initial_snapshot
    );
    let RuntimeMessage::MigrationProposal(continuing_message) = decode(continuing_proposal) else {
        panic!("a continuing member must receive a migration proposal");
    };
    assert_eq!(&continuing_message.proposal, proposal);
}

/// Persist a read-only predecessor and an accepted, inactive successor.
async fn store_accepted_replacement(
    store: &SqliteReplicationStore,
    predecessor: ReplicationGroupMaterialRecord,
    successor: ReplicationGroupMaterialRecord,
    proposal: MigrationProposal,
) -> Result<(), StoreError> {
    let migration_id = proposal.migration_id;
    let mut write = store.begin_transaction().await?;
    write.ensure_replication_group_material(predecessor).await?;
    write
        .activate_replication_group(
            migration_id.old_group_id,
            proposal.final_versions.clone(),
            GroupActivationMode::Open,
        )
        .await?;
    write
        .update_replication_group_lifecycle(
            &migration_id.old_group_id,
            ReplicationGroupLifecycle::ReadOnly {
                successor_group_id: migration_id.new_group_id,
                final_versions: proposal.final_versions.clone(),
            },
        )
        .await?;
    write.ensure_replication_group_material(successor).await?;
    write
        .upsert_pending_group_activation(PendingGroupActivationRecord::MigrationProposal(proposal))
        .await?;
    write.commit().await
}

/// Activate the successor and promote accepted work to active distribution.
async fn make_test_replacement_distributing(
    store: &SqliteReplicationStore,
    migration_id: MigrationId,
    final_versions: VersionVector,
) -> Result<(), StoreError> {
    let mut write = store.begin_transaction().await?;
    write
        .activate_replication_group(
            migration_id.new_group_id,
            initial_versions(3),
            GroupActivationMode::Distributing,
        )
        .await?;
    write
        .update_replication_group_lifecycle(
            &migration_id.old_group_id,
            ReplicationGroupLifecycle::Closed {
                successor_group_id: migration_id.new_group_id,
                final_versions,
            },
        )
        .await?;
    write
        .promote_pending_group_replacement_distribution(PendingGroupWorkKey::MigrationProposal {
            migration_id,
        })
        .await?;
    write.commit().await
}

/// Holds the original replacement inputs for activation and dispatch recovery checks.
struct OriginalReplacement {
    migration_id: MigrationId,
    /// Supplies the predecessor cut recorded when closing the predecessor.
    final_versions: VersionVector,
    original_keys: Vec<MemberKeyId>,
    original_messages: Vec<ReliableDeliverySubmit>,
}

impl OriginalReplacement {
    fn assert_recovered(&self, recovered: &PreparedGroupDispatch, inline: bool) {
        assert_eq!(recovered.target_group_id, self.migration_id.new_group_id);
        let submissions: Vec<_> = recovered.submissions().collect();
        self.assert_submissions(&submissions, inline);
    }

    /// Recover the original setup and record its submission IDs to check later attempts.
    async fn recover_submissions(
        &self,
        store: &SqliteReplicationStore,
        security: &DeliverySecurity,
        expected_key: PendingGroupWorkKey,
        used_ids: &mut HashSet<MessageId>,
    ) -> Vec<ReliableDeliverySubmit> {
        let group_id = self.migration_id.new_group_id;
        let (key, recovered) =
            recover_group_distribution(store, security, 3, group_id, Some(expected_key))
                .await
                .unwrap()
                .expect("the replacement still needs distribution");
        assert_eq!(key, expected_key);
        assert_eq!(recovered.target_group_id, group_id);
        let submissions: Vec<_> = recovered.submissions().collect();
        self.assert_submissions(&submissions, true);
        for submission in &submissions {
            assert!(used_ids.insert(submission.envelope.header.message_id));
        }
        submissions
    }

    /// Check the original content, expecting inline keys if `inline` is true and fingerprints otherwise.
    fn assert_submissions(&self, submissions: &[ReliableDeliverySubmit], inline: bool) {
        assert_equivalent(
            &self.original_messages,
            submissions,
            &self.original_keys,
            inline,
        );
    }
}

#[test]
fn fingerprint_and_inline_reconstruction_require_the_exact_remote_key() {
    wait_for_test_future(async {
        let local = member("local");
        let remote = member("remote");
        let provisioner = SqliteReplicationStoreProvisioner::in_memory()
            .await
            .unwrap();
        let store = provision_store(provisioner, &local, [remote.clone()]).await;
        let security = load_security(&store, &local).await;
        let (material, _) = prepare_setup(
            &security,
            GroupId::new_random(),
            &[local.clone(), remote.clone()],
            2,
            GroupSchema::default(),
        )
        .await;
        let original = test_member_key_id(remote);
        let mut missing = original.clone();
        missing.fingerprint = test_public_member_keys(&member("missing")).fingerprint();
        let mut wrong_material = material.clone();
        wrong_material.member_keys = GroupMemberKeys::from_ordered_member_keys([
            test_member_key_id(local.clone()),
            missing.clone(),
        ])
        .unwrap();
        assert_remote_key_denied(
            &security,
            &wrong_material,
            &missing,
            PermissionDenialReason::MissingKeyMaterial,
        )
        .await;

        let mut transaction = store.begin_transaction().await.unwrap();
        transaction
            .ensure_blocked_key_fingerprint(original.fingerprint)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
        assert_remote_key_denied(
            &security,
            &material,
            &original,
            PermissionDenialReason::FingerprintBlocked,
        )
        .await;

        wrong_material.member_keys = GroupMemberKeys::from_ordered_member_keys([
            MemberKeyId {
                member_id: local,
                fingerprint: missing.fingerprint,
            },
            original,
        ])
        .unwrap();
        assert!(matches!(
            security.reopen_group_setup(&wrong_material, 0).await,
            Err(DeliverySecurityError::BootstrapKeyFingerprintMismatch { .. })
        ));
        wrong_material.local_member_index = MemberIndex::new(1);
        assert!(matches!(
            security.reopen_group_setup(&wrong_material, 2).await,
            Err(DeliverySecurityError::InvalidGroupSetupLocalMember { .. })
        ));
        store.close().await.unwrap();
    });
}

#[test]
fn singleton_dispatch_has_no_recipients_and_rejects_mismatched_target_records() {
    wait_for_test_future(async {
        let local = member("local");
        let provisioner = SqliteReplicationStoreProvisioner::in_memory()
            .await
            .unwrap();
        let store = provision_store(provisioner, &local, []).await;
        let security = load_security(&store, &local).await;
        let group_id = GroupId::new_random();
        let members = vec![local];
        let (material, setup) =
            prepare_setup(&security, group_id, &members, 1, GroupSchema::default()).await;
        let invitation = GroupInvitation::new_creation(
            group_id,
            members,
            GroupSchema::default(),
            InitialSnapshot::Empty,
            None,
            None,
        );
        let PreparedCreationDispatch {
            dispatch,
            invitation,
        } = PreparedGroupDispatch::creation(invitation, setup).unwrap();
        assert_eq!(dispatch.submissions().count(), 0);

        let wrong_id = ReplicationGroupMaterialRecord {
            group_id: GroupId::new_random(),
            ..material.clone()
        };
        let wrong_local = ReplicationGroupMaterialRecord {
            local_member_index: MemberIndex::new(1),
            ..material.clone()
        };
        let wrong_members = ReplicationGroupMaterialRecord {
            member_keys: test_group_member_keys([
                security.local_member().clone(),
                member("different"),
            ]),
            ..material.clone()
        };
        let wrong_schema = ReplicationGroupMaterialRecord {
            group_schema: inline_snapshot(1).0,
            ..material
        };
        let reconstruct = async |record: &ReplicationGroupMaterialRecord| {
            PreparedGroupDispatch::reconstruct_distribution(
                &security,
                1,
                PendingGroupDistribution::Creation(invitation.clone()),
                record,
                None,
            )
            .await
        };
        assert!(matches!(
            reconstruct(&wrong_id).await,
            Err(GroupDispatchRecoveryError::TargetMismatch { .. })
        ));
        assert!(matches!(
            reconstruct(&wrong_local).await,
            Err(GroupDispatchRecoveryError::NotLocalInitiator { .. })
        ));
        assert!(matches!(
            reconstruct(&wrong_members).await,
            Err(GroupDispatchRecoveryError::MembershipMismatch { .. })
        ));
        assert!(matches!(
            reconstruct(&wrong_schema).await,
            Err(GroupDispatchRecoveryError::SchemaMismatch { .. })
        ));
        store.close().await.unwrap();
    });
}

/// Check the exact denied reference and authority in both representations.
async fn assert_remote_key_denied(
    security: &DeliverySecurity,
    material: &ReplicationGroupMaterialRecord,
    expected: &MemberKeyId,
    denial: PermissionDenialReason,
) {
    let error = security.reopen_group_setup(material, 0).await.unwrap_err();
    assert!(
        matches!(error, DeliverySecurityError::MemberKeyPermissionDenied {
        member_id, fingerprint, authority_scope: AuthorityScope::ReplicationRuntime, reason,
    } if member_id == expected.member_id && fingerprint == expected.fingerprint && reason == denial)
    );
    let error = security.reopen_group_setup(material, 2).await.unwrap_err();
    assert!(matches!(error, DeliverySecurityError::SecurityStore {
        source: SecurityStoreError::MemberKeyPublicKeysUnavailable {
            key_id, authority_scope: AuthorityScope::ReplicationRuntime, denial_reasons,
        },
    } if key_id == *expected && denial_reasons == [denial]));
}

/// Compare decoded payload semantics and the exact setup across representation changes.
fn assert_equivalent(
    fresh: &[ReliableDeliverySubmit],
    recovered: &[ReliableDeliverySubmit],
    original_keys: &[MemberKeyId],
    inline: bool,
) {
    assert_eq!(fresh.len(), recovered.len());
    for (fresh, recovered) in fresh.iter().zip(recovered) {
        assert_equivalent_submission(fresh, recovered, original_keys, inline);
    }
}

fn assert_equivalent_submission(
    fresh: &ReliableDeliverySubmit,
    recovered: &ReliableDeliverySubmit,
    original_keys: &[MemberKeyId],
    inline: bool,
) {
    let fresh_header = &fresh.envelope.header;
    let recovered_header = &recovered.envelope.header;
    assert_eq!(fresh_header.sender, recovered_header.sender);
    assert_eq!(fresh_header.recipient, recovered_header.recipient);
    assert_eq!(fresh_header.scope, recovered_header.scope);
    assert_ne!(fresh_header.message_id, recovered_header.message_id);
    let (fresh_setup, recovered_setup) = match (decode(fresh), decode(recovered)) {
        (RuntimeMessage::GroupInvitation(fresh), RuntimeMessage::GroupInvitation(recovered)) => {
            let (fresh, fresh_setup) = fresh.into_parts();
            let (recovered, recovered_setup) = recovered.into_parts();
            assert_eq!(fresh, recovered);
            (fresh_setup, recovered_setup)
        }
        (
            RuntimeMessage::MigrationProposal(fresh),
            RuntimeMessage::MigrationProposal(recovered),
        ) => {
            let (fresh, fresh_setup) = fresh.into_parts();
            let (recovered, recovered_setup) = recovered.into_parts();
            assert_eq!(fresh, recovered);
            (fresh_setup, recovered_setup)
        }
        _ => panic!("expected matching setup messages"),
    };
    assert_eq!(fresh_setup.group_key(), recovered_setup.group_key());
    assert_eq!(recovered_setup.ordered_member_key_ids(), original_keys);
    for (member, entry) in recovered_setup.member_keys().owned_entries() {
        if inline {
            let member = MemberIdentity::from(member);
            assert_eq!(entry.public_keys(), Some(&test_public_member_keys(&member)));
        } else {
            assert!(entry.public_keys().is_none());
        }
    }
}

fn decode(submission: &ReliableDeliverySubmit) -> RuntimeMessage {
    let groups = RuntimeGroupStateSnapshot::new();
    RuntimeMessage::try_decode_proto_view_from_slice_with(
        &submission.envelope.payload.bytes,
        RuntimeMessageDecodeContext::new(&groups),
    )
    .unwrap()
}

fn inline_snapshot(row_count: u128) -> (GroupSchema, InitialSnapshot) {
    let dataset_id: DatasetId = "docs".parse().unwrap();
    let schema = Schema::from_fields([Field::linear_string("title")]);
    let mut rows = Vec::new();
    for row_number in 1..=row_count {
        let title = format!("Snapshot row {row_number}");
        let row = RowValues::try_from_fields(
            &schema,
            HashMap::from([("title".to_owned(), title.into())]),
        )
        .unwrap();
        rows.push(InitialValueRow {
            row_key: RowKey(Uuid::from_u128(row_number)),
            row,
        });
    }
    let group_schema = GroupSchema::new(HashMap::from([(dataset_id.clone(), schema.into())]));
    let initial_snapshot = InitialSnapshot::Inline(InitialGroupValueRows {
        datasets: vec![InitialDatasetValueRows { dataset_id, rows }],
    });
    (group_schema, initial_snapshot)
}

/// Build original setup and its matching encrypted target material.
async fn prepare_setup(
    security: &DeliverySecurity,
    group_id: GroupId,
    members: &[MemberIdentity],
    limit: usize,
    group_schema: GroupSchema,
) -> (ReplicationGroupMaterialRecord, Arc<GroupSetupMessage>) {
    let members = GroupMembers::from_ordered_members(members.iter().cloned()).unwrap();
    let prepared =
        ReplicationRuntimeComponent::prepare_group_setup(security, limit, group_id, &members)
            .await
            .unwrap();
    let material = ReplicationGroupMaterialRecord {
        group_id,
        member_keys: GroupMemberKeys::from_ordered_member_keys(
            prepared.group_setup.ordered_member_key_ids(),
        )
        .unwrap(),
        local_member_index: MemberIndex::new(0),
        group_schema,
        security_material: prepared.security_material,
        group_name: None,
    };
    (material, prepared.group_setup)
}

async fn load_security(
    store: &Arc<SqliteReplicationStore>,
    local: &MemberIdentity,
) -> DeliverySecurity {
    load_test_delivery_security(test_application_id(), store.clone(), local)
        .await
        .unwrap()
}

async fn create_store(
    path: &Path,
    local: &MemberIdentity,
    peers: impl IntoIterator<Item = MemberIdentity>,
) -> Arc<SqliteReplicationStore> {
    let provisioner = SqliteReplicationStoreProvisioner::create_file(path)
        .await
        .unwrap();
    provision_store(provisioner, local, peers).await
}

async fn provision_store(
    provisioner: SqliteReplicationStoreProvisioner,
    local: &MemberIdentity,
    peers: impl IntoIterator<Item = MemberIdentity>,
) -> Arc<SqliteReplicationStore> {
    provision_test_identity(test_application_id(), &provisioner, local, peers)
        .await
        .unwrap();
    Arc::new(provisioner.into_replication_store().await.unwrap())
}

async fn reopen_store(
    store: Arc<SqliteReplicationStore>,
    path: &Path,
) -> Arc<SqliteReplicationStore> {
    store.close().await.unwrap();
    drop(store);
    let provisioner = SqliteReplicationStoreProvisioner::open_file(path)
        .await
        .unwrap();
    Arc::new(provisioner.into_replication_store().await.unwrap())
}

fn initial_versions(count: usize) -> VersionVector {
    VersionVector::initial(NonZeroUsize::new(count).unwrap())
}

fn member(name: &str) -> MemberIdentity {
    MemberIdentity::from_array([name])
}

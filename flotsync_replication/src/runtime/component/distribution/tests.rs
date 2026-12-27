//! Exercises runtime group distribution with controlled delivery replies and real SQLite state.

use crate::{
    SqliteReplicationStore,
    SqliteReplicationStoreProvisioner,
    api::{
        ApiError,
        ApplicationSchemas,
        ChangeGroupMembershipError,
        ChangeGroupMembershipFailure,
        ChangeGroupMembershipRequest,
        CreateGroupError,
        CreateGroupFailure,
        CreateGroupRequest,
        DataChangeLineage,
        GroupCreationStatus,
        GroupInvitation,
        GroupInvitationSource,
        GroupReadToken,
        GroupSchema,
        MembershipReplacementStatus,
        MigrationId,
        PendingGroupDistribution,
        PublishChangesRequest,
        ReplicationConfig,
        ReplicationGroupLifecycle,
        ReplicationGroupRecord,
        ReplicationStore,
        RowId,
        RowKey,
        RowMutation,
    },
    codecs::messages::{RuntimeMessage, RuntimeMessageDecodeContext},
    delivery::{
        contracts::{
            ReliableDeliveryBatchId,
            ReliableDeliveryPortRequest,
            ReliableDeliveryStageResult,
        },
        reliable_delivery::{
            ReliableDeliveryBatchError,
            ReliableDeliverySubmit,
            tests::controlled_test_delivery::{
                ControlledDeliveryBatchOperation,
                ControlledDeliveryBatchRequest,
                ControlledDeliveryRequest,
                ControlledReliableDeliveryComponent,
            },
        },
        shared::ReliableMessageScope,
    },
    runtime::{
        catch_up_manager::CatchUpManagerComponent,
        component::{
            ReplicationRuntimeComponent,
            ReplicationRuntimeMessage,
            RuntimeApplicationServices,
            RuntimeComponentActors,
            RuntimeIdentityContext,
            RuntimeSecurityContext,
        },
        config_keys,
        group_state::{RuntimeGroupStateSnapshot, SharedGroupState},
        summary_request_manager::SummaryRequestManagerComponent,
        tests::{DistributionCommitFault, DistributionWrite, FailingStore},
    },
    test_support::{
        TestEventListener,
        load_test_delivery_security,
        provision_test_identity,
        test_application_id,
        wait_for_test_future,
        wait_for_test_reply,
    },
};
use flotsync_core::{GroupId, MemberIdentity};
use flotsync_data_types::{Field, Schema};
use flotsync_io::test_support::{WAIT_TIMEOUT, start_component};
use flotsync_messages::proto::DecodeProtoViewWith as _;
use futures_util::FutureExt as _;
use kompact::prelude::*;
use std::{
    assert_matches,
    collections::{HashMap, HashSet},
    sync::{Arc, mpsc},
    time::Duration,
};

#[test]
fn pending_first_stage_allows_other_groups_and_shutdown() {
    let test = DistributionTest::new();
    let mut blocked = test.create_group(1);
    let first = test.first_stage();
    let next = test.create_group(1);
    let second = test.first_stage();
    let second_id = second.group_id();
    assert_ne!(second_id, first.group_id());
    assert_eq!(
        second.submit.envelope.header.scope,
        ReliableMessageScope::Group {
            group_id: second_id,
        }
    );
    second.reply(Err(ReliableDeliveryBatchError::Stale {
        location: snafu::location!(),
    }));
    let error = creation_failure(next);
    assert_eq!(error.status(), GroupCreationStatus::NotCreated);
    let CreateGroupFailure::Staging { source } = error else {
        panic!("expected a creation staging failure");
    };
    assert_matches!(*source, ReliableDeliveryBatchError::Stale { .. });

    let local_only = wait_for_test_reply(test.create_group(0)).unwrap().unwrap();
    wait_for_test_future(async {
        let mut transaction = test.store.begin_read_transaction().await.unwrap();
        let groups = transaction.load_replication_groups().await.unwrap();
        transaction.release().await.unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].group_id, local_only);
        assert_eq!(groups[0].lifecycle, ReplicationGroupLifecycle::Open);
    });

    assert_matches!((&mut blocked).now_or_never(), None);
    test.shutdown();
}

#[test]
fn stages_are_pipelined_and_a_failure_waits_for_later_replies() {
    let test = DistributionTest::new();
    let mut creation = test.create_group(3);
    let first = test.first_stage();
    let group_id = first.group_id();
    let batch_id = ReliableDeliveryBatchId(1);
    test.confirm_first_stage(first, batch_id);
    // Both requests must reach delivery while their reply promises are still open.
    let earlier = test.batch_request(batch_id);
    let later = test.batch_request(batch_id);
    let ControlledDeliveryBatchOperation::Stage(earlier_submit) = earlier.operation else {
        panic!("expected the second stage");
    };
    let ControlledDeliveryBatchOperation::Stage(later_submit) = later.operation else {
        panic!("expected the third stage");
    };
    assert_ne!(
        earlier_submit.envelope.header.recipient,
        later_submit.envelope.header.recipient
    );
    let failed_message = earlier_submit.envelope.header.message_id;
    // The first ping lets the staging observer start polling. The second ping
    // is processed after the poll woken by the failed write.
    test.ping();
    earlier
        .reply
        .fulfil(Err(ReliableDeliveryBatchError::Duplicate {
            message_id: failed_message,
            location: snafu::location!(),
        }))
        .unwrap();
    test.ping();
    assert_matches!((&mut creation).now_or_never(), None);
    assert_eq!(test.checkpoint(group_id), (None, None));

    later
        .reply
        .fulfil(Err(ReliableDeliveryBatchError::Stale {
            location: snafu::location!(),
        }))
        .unwrap();
    let error = creation_failure(creation);
    assert_eq!(error.status(), GroupCreationStatus::NotCreated);
    let CreateGroupFailure::Staging { source } = error else {
        panic!("expected a creation staging failure");
    };
    assert_matches!(
        *source,
        ReliableDeliveryBatchError::Duplicate { message_id, .. } if message_id == failed_message
    );
    assert_eq!(test.checkpoint(group_id), (None, None));
    assert_eq!(test.listener.captured_data_changes(), []);
    test.shutdown();
}

#[test]
fn lost_publish_reply_reports_distributing_then_retries_the_original_invitation() {
    let test = DistributionTest::new();
    let creation = test.create_group(1);
    let first = test.first_stage();
    let group_id = first.group_id();
    let original = first.submit.clone().envelope;
    let batch_id = ReliableDeliveryBatchId(1);
    test.confirm_first_stage(first, batch_id);
    let publish = test.batch_request(batch_id);
    assert_matches!(publish.operation, ControlledDeliveryBatchOperation::Publish);
    let (distribution_group, work) = test.checkpoint(group_id);
    assert_eq!(
        distribution_group.unwrap().lifecycle,
        ReplicationGroupLifecycle::Distributing
    );
    let Some(PendingGroupDistribution::Creation(invitation)) = work else {
        panic!("expected the original invitation in pending work");
    };
    assert_eq!(invitation.group_id, group_id);
    assert_eq!(test.listener.captured_data_changes(), []);

    drop(publish.reply);
    let error = creation_failure(creation);
    assert_eq!(
        error.status(),
        GroupCreationStatus::Distributing { group_id }
    );
    let CreateGroupFailure::DistributionPublication { source, .. } = error else {
        panic!("expected a publication failure");
    };
    assert_matches!(*source, ReliableDeliveryBatchError::ReplyLost { .. });

    let retry = test.first_stage();
    assert_eq!(retry.group_id(), group_id);
    let repeated = &retry.submit.envelope;
    assert_eq!(repeated.header.scope, original.header.scope);
    assert_eq!(repeated.header.recipient, original.header.recipient);
    assert_eq!(repeated.payload, original.payload);
    assert_ne!(repeated.header.message_id, original.header.message_id);
    let retry_batch_id = ReliableDeliveryBatchId(2);
    test.confirm_first_stage(retry, retry_batch_id);
    let retry_publish = test.batch_request(retry_batch_id);
    assert_matches!(
        retry_publish.operation,
        ControlledDeliveryBatchOperation::Publish
    );
    retry_publish.reply.fulfil(Ok(())).unwrap();

    test.listener.wait_for_data_change_count(1);
    test.ping();
    let (open, work) = test.checkpoint(group_id);
    let open = open.unwrap();
    assert_eq!(open.lifecycle, ReplicationGroupLifecycle::Open);
    assert_matches!(work, None);
    assert_eq!(
        test.listener.captured_data_change_lineages(),
        [DataChangeLineage::GroupIntroduced]
    );
    let tokens = test.listener.captured_data_change_read_tokens();
    assert_eq!(tokens[0].group_id(), group_id);
    assert_eq!(tokens[0].version(), &open.version_vector);
    test.shutdown();
}

#[test]
fn replacement_stages_each_remote_with_its_scope_before_atomic_promotion() {
    let test = DistributionTest::new();
    let old_group_id = test.create_open_group(3);
    let [alice, bob, carol, david, elayne] = &test.members;
    let replacement = test.replace(ChangeGroupMembershipRequest {
        group_id: old_group_id,
        add_members: HashSet::from([elayne.clone()]),
        remove_members: HashSet::from([david.clone()]),
        message: Some("new membership".to_owned()),
        ..Default::default()
    });
    let first = test.first_stage();
    let migration_id = MigrationId {
        old_group_id,
        new_group_id: first.group_id(),
    };
    let first_submit = first.submit.clone();
    let batch_id = ReliableDeliveryBatchId(2);
    test.confirm_first_stage(first, batch_id);
    let (second_submit, second_reply) = test.staged_submission(batch_id);
    let (third_submit, third_reply) = test.staged_submission(batch_id);
    let submissions = [first_submit, second_submit, third_submit]
        .map(|submit| (submit.envelope.header.recipient.clone(), submit));
    let submissions = HashMap::from(submissions);
    assert_eq!(
        submissions.keys().collect::<HashSet<_>>(),
        HashSet::from([bob, carol, elayne])
    );
    let old = test.checkpoint(old_group_id).0.unwrap();
    assert_eq!(old.lifecycle, ReplicationGroupLifecycle::Open);
    assert_eq!(test.checkpoint(migration_id.new_group_id), (None, None));

    third_reply.fulfil(Ok(())).unwrap();
    second_reply.fulfil(Ok(())).unwrap();
    let publish = test.batch_request(batch_id);
    assert_matches!(publish.operation, ControlledDeliveryBatchOperation::Publish);
    let proposal = test.distributing_replacement(migration_id);
    assert_eq!(proposal.final_versions, old.version_vector);
    assert_eq!(proposal.proposed_members.first(), Some(alice));
    assert_eq!(
        proposal
            .proposed_members
            .iter()
            .skip(1)
            .collect::<HashSet<_>>(),
        HashSet::from([bob, carol, elayne])
    );
    assert_eq!(proposal.message.as_deref(), Some("new membership"));
    for (recipient, target) in [
        (bob, old_group_id),
        (carol, old_group_id),
        (elayne, migration_id.new_group_id),
    ] {
        let submission = &submissions[recipient];
        assert_eq!(&submission.envelope.header.sender, alice);
        assert_eq!(
            submission.envelope.header.scope,
            ReliableMessageScope::Group { group_id: target }
        );
        let groups = RuntimeGroupStateSnapshot::new();
        let message = RuntimeMessage::try_decode_proto_view_from_slice_with(
            &submission.envelope.payload.bytes,
            RuntimeMessageDecodeContext::new(&groups),
        )
        .unwrap();
        match message {
            RuntimeMessage::MigrationProposal(message) if target == old_group_id => {
                let (offered, _) = message.into_parts();
                assert_eq!(offered, proposal);
            }
            RuntimeMessage::GroupInvitation(message) if recipient == elayne => {
                let (offered, _) = message.into_parts();
                assert_eq!(
                    offered,
                    GroupInvitation {
                        group_id: migration_id.new_group_id,
                        source: GroupInvitationSource::Migration { migration_id },
                        proposed_members: proposal.proposed_members.clone(),
                        group_schema: proposal.group_schema.clone(),
                        initial_snapshot: proposal.initial_snapshot.clone(),
                        group_name: proposal.group_name.clone(),
                        message: proposal.message.clone(),
                    }
                );
            }
            other => panic!("unexpected setup for {recipient}: {other:?}"),
        }
    }

    assert_eq!(test.listener.captured_data_changes().len(), 1);
    publish.reply.fulfil(Ok(())).unwrap();
    assert_eq!(
        wait_for_test_reply(replacement).unwrap().unwrap(),
        migration_id
    );
    test.assert_open_replacement(migration_id);
    test.shutdown();
}

#[test]
fn replacement_lost_publish_reply_retries_the_original_setup() {
    let test = DistributionTest::new();
    let old_group_id = test.create_open_group(0);
    let replacement = test.replace(ChangeGroupMembershipRequest {
        group_id: old_group_id,
        add_members: HashSet::from([test.members[1].clone()]),
        message: Some("original message".to_owned()),
        ..Default::default()
    });
    let first = test.first_stage();
    let original = first.submit.envelope.clone();
    let migration_id = MigrationId {
        old_group_id,
        new_group_id: first.group_id(),
    };
    let batch_id = ReliableDeliveryBatchId(2);
    test.confirm_first_stage(first, batch_id);
    let publish = test.batch_request(batch_id);
    assert_matches!(publish.operation, ControlledDeliveryBatchOperation::Publish);
    test.distributing_replacement(migration_id);
    drop(publish.reply);
    let failure = replacement_failure(replacement);
    assert_matches!(
        &failure,
        ChangeGroupMembershipFailure::DistributionPublication { source, .. }
            if matches!(source.as_ref(), ReliableDeliveryBatchError::ReplyLost { .. })
    );
    assert_eq!(
        failure.status(),
        MembershipReplacementStatus::Distributing { migration_id }
    );
    assert_eq!(test.listener.captured_data_changes().len(), 1);

    let retry = test.first_stage();
    assert_eq!(retry.group_id(), migration_id.new_group_id);
    let repeated = &retry.submit.envelope;
    assert_eq!(repeated.header.scope, original.header.scope);
    assert_eq!(repeated.header.recipient, original.header.recipient);
    assert_eq!(repeated.payload, original.payload);
    assert_ne!(repeated.header.message_id, original.header.message_id);
    let batch_id = ReliableDeliveryBatchId(3);
    test.confirm_first_stage(retry, batch_id);
    let publish = test.batch_request(batch_id);
    assert_matches!(publish.operation, ControlledDeliveryBatchOperation::Publish);
    publish.reply.fulfil(Ok(())).unwrap();
    test.listener.wait_for_data_change_count(2);
    test.assert_open_replacement(migration_id);
    test.shutdown();
}

#[test]
fn replacement_staging_failure_waits_for_each_write_and_leaves_the_group_open() {
    let test = DistributionTest::new();
    let old_group_id = test.create_open_group(0);
    let mut replacement = test.replace(ChangeGroupMembershipRequest {
        group_id: old_group_id,
        add_members: test.members[1..4].iter().cloned().collect(),
        ..Default::default()
    });
    let first = test.first_stage();
    let successor_group_id = first.group_id();
    let batch_id = ReliableDeliveryBatchId(1);
    test.confirm_first_stage(first, batch_id);
    let (_, earlier) = test.staged_submission(batch_id);
    let (_, later) = test.staged_submission(batch_id);
    test.ping();
    earlier
        .fulfil(Err(ReliableDeliveryBatchError::Stale {
            location: snafu::location!(),
        }))
        .unwrap();
    test.ping();
    assert_matches!((&mut replacement).now_or_never(), None);
    later.fulfil(Ok(())).unwrap();

    let failure = replacement_failure(replacement);
    assert_matches!(
        &failure,
        ChangeGroupMembershipFailure::Staging { source }
            if matches!(source.as_ref(), ReliableDeliveryBatchError::Stale { .. })
    );
    assert_eq!(failure.status(), MembershipReplacementStatus::NotAccepted);
    assert_eq!(test.checkpoint(successor_group_id), (None, None));
    assert_eq!(
        test.checkpoint(old_group_id).0.unwrap().lifecycle,
        ReplicationGroupLifecycle::Open
    );
    test.shutdown();
}

#[test]
fn competing_replacement_discards_its_batch_and_other_groups_can_progress() {
    let test = DistributionTest::new();
    let old_group_id = test.create_open_group(0);
    let loser = test.replace_with_added_peer(old_group_id);
    let losing_stage = test.first_stage();
    let unrelated = test.create_open_group(0);
    assert_eq!(
        test.checkpoint(unrelated).0.unwrap().lifecycle,
        ReplicationGroupLifecycle::Open
    );

    let winner = test.replace_with_added_peer(old_group_id);
    let winner_stage = test.first_stage();
    assert_ne!(winner_stage.group_id(), losing_stage.group_id());
    let winning_batch = ReliableDeliveryBatchId(1);
    test.confirm_first_stage(winner_stage, winning_batch);
    let publish = test.batch_request(winning_batch);
    assert_matches!(publish.operation, ControlledDeliveryBatchOperation::Publish);
    publish.reply.fulfil(Ok(())).unwrap();
    let winner = wait_for_test_reply(winner).unwrap().unwrap();

    let losing_id = losing_stage.group_id();
    let losing_batch = ReliableDeliveryBatchId(2);
    test.confirm_first_stage(losing_stage, losing_batch);
    test.confirm_conflict_discard(losing_batch, loser, losing_id);
    assert_eq!(
        test.checkpoint(old_group_id)
            .0
            .unwrap()
            .lifecycle
            .successor_group_id(),
        Some(winner.new_group_id)
    );
    assert_eq!(test.listener.captured_data_changes().len(), 3);
    test.shutdown();
}

#[test]
fn predecessor_write_during_staging_invalidates_the_prepared_cut() {
    let test = DistributionTest::new();
    let dataset_id = "docs".parse().unwrap();
    let group_schema = GroupSchema::new(HashMap::from([(
        dataset_id,
        Schema::from_fields([Field::linear_string("title")]).into(),
    )]));
    let old_group_id = wait_for_test_reply(test.create(CreateGroupRequest {
        members: vec![test.members[0].clone()],
        group_schema,
        ..Default::default()
    }))
    .unwrap()
    .unwrap();
    let before = test.checkpoint(old_group_id).0.unwrap();
    let replacement = test.replace_with_added_peer(old_group_id);
    let first = test.first_stage();
    let losing_id = first.group_id();
    let request = PublishChangesRequest {
        read_token: GroupReadToken::from_group_version(old_group_id, before.version_vector.clone()),
        changes: vec![RowMutation::Upsert {
            row_id: RowId::new(
                old_group_id,
                "docs".parse().unwrap(),
                RowKey(uuid::Uuid::new_v4()),
            ),
            row: crate::row_values! { "title" => "write during staging" },
        }],
    };
    let published = test
        .runtime
        .actor_ref()
        .ask_with(move |reply| ReplicationRuntimeMessage::PublishChanges(Ask::new(reply, request)));
    let published = wait_for_test_reply(published).unwrap().unwrap();
    assert_ne!(published.read_token.version(), &before.version_vector);

    let batch = ReliableDeliveryBatchId(1);
    test.confirm_first_stage(first, batch);
    test.confirm_conflict_discard(batch, replacement, losing_id);
    let after = test.checkpoint(old_group_id).0.unwrap();
    assert_eq!(after.lifecycle, ReplicationGroupLifecycle::Open);
    assert_eq!(&after.version_vector, published.read_token.version());
    test.shutdown();
}

#[test]
fn replacement_acceptance_rollback_discards_the_batch_without_retrying() {
    let test = DistributionTest::new();
    let old_group_id = test.create_open_group(0);
    let predecessor = test.checkpoint(old_group_id);
    let replacement = test.replace_with_added_peer(old_group_id);
    let first = test.first_stage();
    let new_group_id = first.group_id();
    test.faults.fault_distribution_commit(
        DistributionWrite::Acceptance,
        DistributionCommitFault::Rollback,
    );

    let batch = ReliableDeliveryBatchId(1);
    test.confirm_first_stage(first, batch);
    let failure = test.confirm_replacement_discard(batch, replacement, new_group_id);
    assert_matches!(failure, ChangeGroupMembershipFailure::StoreAccess { .. });
    assert_eq!(test.checkpoint(old_group_id), predecessor);
    test.runtime.on_definition(|runtime| {
        assert!(
            !runtime
                .group_distribution_attempts
                .contains_key(&new_group_id)
        );
        let groups = runtime.group_memberships.application_snapshot();
        assert_eq!(
            groups.group(&old_group_id).unwrap().lifecycle(),
            &ReplicationGroupLifecycle::Open
        );
    });
    assert_eq!(
        test.listener.captured_data_change_lineages(),
        [DataChangeLineage::GroupIntroduced]
    );
    test.shutdown();
}

#[test]
fn replacement_activation_rollback_retries_with_the_original_batch() {
    let test = DistributionTest::new();
    let old_group_id = test.create_open_group(0);
    let replacement = test.replace_with_added_peer(old_group_id);
    let first = test.first_stage();
    let migration_id = MigrationId {
        old_group_id,
        new_group_id: first.group_id(),
    };
    test.faults.fault_distribution_commit(
        DistributionWrite::Activation,
        DistributionCommitFault::Rollback,
    );

    let batch = ReliableDeliveryBatchId(1);
    test.confirm_first_stage(first, batch);
    let failure = replacement_failure(replacement);
    assert_matches!(
        failure,
        ChangeGroupMembershipFailure::ActivationRolledBack { migration_id: actual, .. }
            if actual == migration_id
    );
    assert_eq!(
        failure.status(),
        MembershipReplacementStatus::ActivationPending { migration_id }
    );

    let publish = test.batch_request(batch);
    assert_matches!(publish.operation, ControlledDeliveryBatchOperation::Publish);
    test.distributing_replacement(migration_id);
    publish.reply.fulfil(Ok(())).unwrap();
    test.listener.wait_for_data_change_count(2);
    test.assert_open_replacement(migration_id);
    test.shutdown();
}

/// Checks that replacement reached its operation-specific failure reply.
fn replacement_failure(
    replacement: KFuture<Result<MigrationId, ChangeGroupMembershipError>>,
) -> ChangeGroupMembershipFailure {
    let Err(ApiError::OperationFailed { source }) = wait_for_test_reply(replacement).unwrap()
    else {
        panic!("expected a membership replacement failure");
    };
    source
}

/// Checks that creation reached its operation-specific failure reply.
fn creation_failure(creation: KFuture<Result<GroupId, CreateGroupError>>) -> CreateGroupFailure {
    let Err(ApiError::OperationFailed { source }) = wait_for_test_reply(creation).unwrap() else {
        panic!("expected a creation operation failure");
    };
    source
}

/// Holds one first-stage request until the test decides how delivery replies.
struct FirstStageRequest {
    submit: ReliableDeliverySubmit,
    correlation_id: uuid::Uuid,
    reply_to: Recipient<ReliableDeliveryStageResult>,
}

impl FirstStageRequest {
    fn group_id(&self) -> GroupId {
        GroupId(self.correlation_id)
    }

    fn reply(
        self,
        result: Result<
            crate::delivery::reliable_delivery::ReliableDeliveryBatchHandle,
            ReliableDeliveryBatchError,
        >,
    ) {
        self.reply_to.tell(ReliableDeliveryStageResult {
            correlation_id: self.correlation_id,
            result,
        });
    }
}

/// Runs the runtime with one controlled delivery provider and a real store.
struct DistributionTest {
    system: KompactSystem,
    runtime: Arc<Component<ReplicationRuntimeComponent>>,
    delivery: Arc<Component<ControlledReliableDeliveryComponent>>,
    requests: mpsc::Receiver<ControlledDeliveryRequest>,
    store: Arc<SqliteReplicationStore>,
    /// Supplies injectable faults to the runtime's connection to the SQLite store.
    faults: Arc<FailingStore<SqliteReplicationStore>>,
    listener: Arc<TestEventListener>,
    /// Lists the local member first, followed by trusted remote members.
    members: [MemberIdentity; 5],
}

impl DistributionTest {
    fn new() -> Self {
        let mut config = kompact::test_support::test_kompact_config();
        // Process one mailbox message per turn so queued local future polls run before the next ping.
        config.set_config_value(&kompact::config_keys::system::THROUGHPUT, 1);
        config.set_config_value(
            &config_keys::GROUP_DISTRIBUTION_RETRY_DELAY,
            Duration::from_millis(10),
        );
        let system = config.build().wait().unwrap();
        let members = ["alice", "bob", "carol", "david", "elayne"]
            .map(|name| MemberIdentity::from_array(["staging", name]));
        let [alice, remotes @ ..] = &members;
        let app = test_application_id();
        let provisioner =
            wait_for_test_future(SqliteReplicationStoreProvisioner::in_memory()).unwrap();
        wait_for_test_future(provision_test_identity(
            app.clone(),
            &provisioner,
            alice,
            remotes.iter().cloned(),
        ))
        .unwrap();
        let store = Arc::new(wait_for_test_future(provisioner.into_replication_store()).unwrap());
        let faults = Arc::new(FailingStore::new(store.clone()));
        let security =
            wait_for_test_future(load_test_delivery_security(app, store.clone(), alice)).unwrap();
        let group_memberships = Arc::new(SharedGroupState::new(ApplicationSchemas::EMPTY));
        let summary = system.create(|| {
            SummaryRequestManagerComponent::new(
                alice.clone(),
                group_memberships.clone(),
                WAIT_TIMEOUT,
            )
        });
        let catch_up = system.create(|| {
            CatchUpManagerComponent::new(alice.clone(), group_memberships.clone(), store.clone())
        });
        let listener = Arc::new(TestEventListener::default());
        let runtime = system.create(|| {
            ReplicationRuntimeComponent::new(
                RuntimeIdentityContext {
                    local_member: alice.clone(),
                    group_memberships,
                },
                RuntimeApplicationServices {
                    store: faults.clone(),
                    listener: listener.clone(),
                    config: ReplicationConfig::default(),
                },
                RuntimeSecurityContext { security },
                RuntimeComponentActors {
                    summary_request_manager: summary.actor_ref().hold().unwrap(),
                    catch_up_manager: catch_up.actor_ref().hold().unwrap(),
                },
            )
        });
        let (sender, requests) = mpsc::channel();
        let delivery = system.create(|| ControlledReliableDeliveryComponent::new(sender));
        let _connection = biconnect_components(&delivery, &runtime).unwrap();
        start_component(&system, &delivery);
        start_component(&system, &runtime);
        Self {
            system,
            runtime,
            delivery,
            requests,
            store,
            faults,
            listener,
            members,
        }
    }

    /// Submit creation using the local member and the requested number of remotes.
    fn create_group(&self, remote_count: usize) -> KFuture<Result<GroupId, CreateGroupError>> {
        let request = CreateGroupRequest {
            members: self.members[..=remote_count].to_vec(),
            ..CreateGroupRequest::default()
        };
        self.create(request)
    }

    fn create(&self, request: CreateGroupRequest) -> KFuture<Result<GroupId, CreateGroupError>> {
        self.runtime
            .actor_ref()
            .ask_with(move |reply| ReplicationRuntimeMessage::CreateGroup(Ask::new(reply, request)))
    }

    /// Creates an open predecessor and confirms each setup write when it has remote members.
    fn create_open_group(&self, remote_count: usize) -> GroupId {
        let creation = self.create_group(remote_count);
        if remote_count > 0 {
            let first = self.first_stage();
            let batch_id = ReliableDeliveryBatchId(1);
            self.confirm_first_stage(first, batch_id);
            for _ in 1..remote_count {
                let (_, reply) = self.staged_submission(batch_id);
                reply.fulfil(Ok(())).unwrap();
            }
            let publish = self.batch_request(batch_id);
            assert_matches!(publish.operation, ControlledDeliveryBatchOperation::Publish);
            publish.reply.fulfil(Ok(())).unwrap();
        }
        wait_for_test_reply(creation).unwrap().unwrap()
    }

    fn replace(
        &self,
        request: ChangeGroupMembershipRequest,
    ) -> KFuture<Result<MigrationId, ChangeGroupMembershipError>> {
        self.runtime.actor_ref().ask_with(move |reply| {
            ReplicationRuntimeMessage::ChangeGroupMembership(Ask::new(reply, request))
        })
    }

    /// Requests a replacement that adds the fixture's first remote member.
    fn replace_with_added_peer(
        &self,
        group_id: GroupId,
    ) -> KFuture<Result<MigrationId, ChangeGroupMembershipError>> {
        self.replace(ChangeGroupMembershipRequest {
            group_id,
            add_members: HashSet::from([self.members[1].clone()]),
            ..Default::default()
        })
    }

    fn first_stage(&self) -> FirstStageRequest {
        let request = self.requests.recv_timeout(WAIT_TIMEOUT).unwrap();
        let ControlledDeliveryRequest::Port(ReliableDeliveryPortRequest::SubmitStaged {
            submit,
            correlation_id,
            reply_to,
        }) = request
        else {
            panic!("expected first-stage request, got {request:?}");
        };
        FirstStageRequest {
            submit,
            correlation_id,
            reply_to,
        }
    }

    fn confirm_first_stage(&self, first: FirstStageRequest, batch_id: ReliableDeliveryBatchId) {
        let handle = self
            .delivery
            .on_definition(|delivery| delivery.batch_handle(batch_id));
        first.reply(Ok(handle));
    }

    fn batch_request(&self, batch_id: ReliableDeliveryBatchId) -> ControlledDeliveryBatchRequest {
        let request = self.requests.recv_timeout(WAIT_TIMEOUT).unwrap();
        let ControlledDeliveryRequest::Batch(request) = request else {
            panic!("expected batch request, got {request:?}");
        };
        assert_eq!(request.batch_id, batch_id);
        request
    }

    /// Takes the next staged write and leaves its completion in the test's control.
    fn staged_submission(
        &self,
        batch_id: ReliableDeliveryBatchId,
    ) -> (
        ReliableDeliverySubmit,
        KPromise<Result<(), ReliableDeliveryBatchError>>,
    ) {
        let request = self.batch_request(batch_id);
        let ControlledDeliveryBatchOperation::Stage(submission) = request.operation else {
            panic!("expected a staged write, got {:?}", request.operation);
        };
        (submission, request.reply)
    }

    /// Confirms the failed replacement reports an acceptance conflict and discards its batch.
    fn confirm_conflict_discard(
        &self,
        batch_id: ReliableDeliveryBatchId,
        reply: KFuture<Result<MigrationId, ChangeGroupMembershipError>>,
        successor_group_id: GroupId,
    ) {
        let failure = self.confirm_replacement_discard(batch_id, reply, successor_group_id);
        assert_matches!(
            failure,
            ChangeGroupMembershipFailure::AcceptanceConflict { migration_id }
                if migration_id.new_group_id == successor_group_id
        );
    }

    /// Confirms the failed replacement discards its batch and leaves no successor checkpoint.
    fn confirm_replacement_discard(
        &self,
        batch_id: ReliableDeliveryBatchId,
        reply: KFuture<Result<MigrationId, ChangeGroupMembershipError>>,
        successor_group_id: GroupId,
    ) -> ChangeGroupMembershipFailure {
        let discard = self.batch_request(batch_id);
        assert_matches!(discard.operation, ControlledDeliveryBatchOperation::Discard);
        discard.reply.fulfil(Ok(())).unwrap();
        let failure = replacement_failure(reply);
        assert_eq!(failure.status(), MembershipReplacementStatus::NotAccepted);
        assert_eq!(self.checkpoint(successor_group_id), (None, None));
        failure
    }

    /// Reads the two group records and pending work in one transaction at publication.
    fn distributing_replacement(&self, migration_id: MigrationId) -> crate::api::MigrationProposal {
        wait_for_test_future(async {
            let mut transaction = self.store.begin_read_transaction().await.unwrap();
            let activation = transaction
                .load_pending_group_activation(&migration_id.new_group_id)
                .await
                .unwrap();
            let work = transaction
                .load_pending_group_distribution(&migration_id.new_group_id)
                .await
                .unwrap();
            let old = transaction
                .load_replication_group(&migration_id.old_group_id)
                .await
                .unwrap()
                .unwrap();
            let new = transaction
                .load_replication_group(&migration_id.new_group_id)
                .await
                .unwrap()
                .unwrap();
            transaction.release().await.unwrap();
            let Some(PendingGroupDistribution::Replacement(proposal)) = work else {
                panic!("expected original replacement work");
            };
            assert_eq!(proposal.migration_id, migration_id);
            assert_matches!(activation, None);
            assert_eq!(
                old.lifecycle,
                ReplicationGroupLifecycle::Closed {
                    successor_group_id: migration_id.new_group_id,
                    final_versions: proposal.final_versions.clone(),
                }
            );
            assert_eq!(new.lifecycle, ReplicationGroupLifecycle::Distributing);
            proposal
        })
    }

    /// Verifies the final checkpoint and the replacement event's position.
    fn assert_open_replacement(&self, migration_id: MigrationId) {
        let (open, work) = self.checkpoint(migration_id.new_group_id);
        let open = open.unwrap();
        assert_eq!(open.lifecycle, ReplicationGroupLifecycle::Open);
        assert_matches!(work, None);
        assert_eq!(
            self.listener.captured_data_change_lineages(),
            [
                DataChangeLineage::GroupIntroduced,
                DataChangeLineage::GroupReplacement { migration_id },
            ]
        );
        let tokens = self.listener.captured_data_change_read_tokens();
        assert_eq!(tokens[1].group_id(), migration_id.new_group_id);
        assert_eq!(tokens[1].version(), &open.version_vector);
    }

    fn ping(&self) {
        wait_for_test_reply(
            self.runtime
                .actor_ref()
                .ask_with(ReplicationRuntimeMessage::test_ping),
        )
        .unwrap();
    }

    /// Read the target and its optional pending work in one store transaction.
    fn checkpoint(
        &self,
        group_id: GroupId,
    ) -> (
        Option<ReplicationGroupRecord>,
        Option<PendingGroupDistribution>,
    ) {
        wait_for_test_future(async {
            let mut transaction = self.store.begin_read_transaction().await.unwrap();
            let group = transaction.load_replication_group(&group_id).await.unwrap();
            let work = transaction
                .load_pending_group_distribution(&group_id)
                .await
                .unwrap();
            transaction.release().await.unwrap();
            (group, work)
        })
    }

    fn shutdown(self) {
        wait_for_test_reply(self.system.shutdown()).unwrap();
        wait_for_test_future(self.store.close()).unwrap();
    }
}

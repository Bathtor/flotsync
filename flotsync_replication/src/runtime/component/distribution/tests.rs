//! Exercises runtime group distribution with controlled delivery replies and real SQLite state.

use crate::{
    SqliteReplicationStore,
    SqliteReplicationStoreProvisioner,
    api::{
        ApiError,
        ApplicationSchemas,
        CreateGroupError,
        CreateGroupFailure,
        CreateGroupRequest,
        DataChangeLineage,
        GroupCreationStatus,
        PendingGroupDistribution,
        ReplicationConfig,
        ReplicationGroupLifecycle,
        ReplicationGroupRecord,
        ReplicationStore,
    },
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
        group_state::SharedGroupState,
        summary_request_manager::SummaryRequestManagerComponent,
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
use flotsync_io::test_support::{WAIT_TIMEOUT, start_component};
use futures_util::FutureExt as _;
use kompact::prelude::*;
use std::{
    assert_matches,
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
    listener: Arc<TestEventListener>,
    /// Lists the local member first, followed by three trusted remote members.
    members: [MemberIdentity; 4],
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
        let members = ["alice", "bob", "carol", "david"]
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
                    store: store.clone(),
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
        self.runtime
            .actor_ref()
            .ask_with(move |reply| ReplicationRuntimeMessage::CreateGroup(Ask::new(reply, request)))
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

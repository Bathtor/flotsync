//! Group-membership and pending-group workflow scenarios.

use super::*;
use crate::{
    api::{
        CommitStatus,
        ErrorClassificationSource,
        ErrorOperation,
        GroupDecisionError,
        GroupDecisionFailure,
        GroupMigrationPolicy,
        security::PermittedKeySelectionFailure,
    },
    codecs::messages::{MigrationProposalMessage, RuntimeMessage},
    delivery::{
        contracts::{ReliableDeliveryPort, ReliableDeliveryPortIndication},
        reliable_delivery::{
            ReliableDeliveryDeliver,
            ReliableMessageEnvelope,
            ReliableMessageHeader,
        },
        shared::{MessageId, PlaintextPayload, ReliableMessageScope},
    },
    runtime::ReplicationRuntimeMessage,
};
use flotsync_core::membership::GroupMembersError;
use flotsync_messages::proto::EncodeProto as _;
use flotsync_utils::{FutureResult, KClaimablePromise};
use kompact::prelude::{ActorRefFactory, CoreContainer as _, Fulfillable, LockingRequireRef as _};
use std::{assert_matches, collections::HashMap};

const CREATE_GROUP_CLASSIFICATION: ErrorClassification =
    ErrorClassification::UNKNOWN.with_operation(ErrorOperation::CreateGroup);
const MEMBERSHIP_CLASSIFICATION: ErrorClassification =
    ErrorClassification::UNKNOWN.with_operation(ErrorOperation::ChangeGroupMembership);

#[test]
fn runtime_group_state_projection_rejects_duplicate_group_ids() {
    let local_member = alice_member();
    let group_id = GroupId(Uuid::from_u128(30));
    let record = inactive_group_record(
        group_id,
        vec![local_member.clone(), bob_member()],
        GroupSchema::default(),
    );

    let result = RuntimeGroupStateSnapshot::from_records(
        &local_member,
        ApplicationSchemas::EMPTY,
        [record.clone(), record],
    );
    let Err(error) = result else {
        panic!("duplicate group identifiers should be rejected");
    };
    assert!(matches!(
        error,
        GroupInstallError::DuplicateStoredGroup {
            group_id: duplicate_group_id,
        } if duplicate_group_id == group_id
    ));
}

#[test]
fn runtime_group_state_filters_groups_by_member() {
    let local_member = alice_member();
    let bob = bob_member();
    let bob_group_id = GroupId(Uuid::from_u128(34));
    let other_group_id = GroupId(Uuid::from_u128(35));
    let bob_group = inactive_group_record(
        bob_group_id,
        vec![local_member.clone(), bob.clone()],
        GroupSchema::default(),
    );
    let other_group = inactive_group_record(
        other_group_id,
        vec![local_member.clone(), MemberIdentity::from_array(["carol"])],
        GroupSchema::default(),
    );
    let snapshot = RuntimeGroupStateSnapshot::from_records(
        &local_member,
        ApplicationSchemas::EMPTY,
        [bob_group, other_group],
    )
    .expect("runtime group state should build");

    let groups = flotsync_core::membership::GroupMemberships::groups_with_member(&snapshot, &bob)
        .collect::<Vec<_>>();

    assert_eq!(groups, vec![bob_group_id]);
}

#[test]
fn runtime_group_state_reuses_matching_process_static_schema() {
    let local_member = alice_member();
    let group_id = GroupId(Uuid::from_u128(31));
    let dataset_id = docs_dataset_id();
    let loaded_schema = title_schema_shared();
    let record = inactive_group_record(
        group_id,
        vec![local_member.clone(), bob_member()],
        docs_group_schema_from_schema(loaded_schema),
    );
    let snapshot = RuntimeGroupStateSnapshot::from_records(
        &local_member,
        &TITLE_APPLICATION_SCHEMAS,
        [record],
    )
    .expect("matching stored schema should resolve");
    let schema = snapshot
        .group(&group_id)
        .expect("group should be projected")
        .group_schema()
        .schema(&dataset_id)
        .expect("dataset should be projected");

    assert!(matches!(schema, SchemaSource::Static(_)));
    assert!(std::ptr::eq(schema.as_schema(), title_schema_static()));
}

#[test]
fn runtime_group_state_keeps_non_matching_loaded_schema() {
    let local_member = alice_member();
    let group_id = GroupId(Uuid::from_u128(32));
    let dataset_id = docs_dataset_id();
    let loaded_schema = title_note_schema_shared();
    let record = inactive_group_record(
        group_id,
        vec![local_member.clone(), bob_member()],
        docs_group_schema_from_schema(loaded_schema.clone()),
    );
    let snapshot = RuntimeGroupStateSnapshot::from_records(
        &local_member,
        &TITLE_APPLICATION_SCHEMAS,
        [record],
    )
    .expect("non-matching stored schema should remain usable");
    let schema = snapshot
        .group(&group_id)
        .expect("group should be projected")
        .group_schema()
        .schema(&dataset_id)
        .expect("dataset should be projected");

    let SchemaSource::Shared(resolved) = schema else {
        panic!("non-matching schema should retain shared ownership");
    };
    assert!(Arc::ptr_eq(resolved, &loaded_schema));
}

#[test]
fn runtime_group_state_reuses_resolved_schema_arc_for_hosted_group() {
    let local_member = alice_member();
    let group_id = GroupId(Uuid::from_u128(33));
    let state = SharedGroupState::new(ApplicationSchemas::EMPTY);
    let first_record = inactive_group_record(
        group_id,
        vec![local_member.clone(), bob_member()],
        docs_group_schema(),
    );
    let first_snapshot = state
        .build_runtime_state_from_active_records(&local_member, [first_record])
        .expect("first group projection should succeed");
    state.replace(first_snapshot);
    let first_schema = state
        .group_schema(&group_id)
        .expect("first projection should retain a schema");

    let second_record = inactive_group_record(
        group_id,
        vec![local_member.clone(), bob_member()],
        docs_group_schema(),
    );
    let second_snapshot = state
        .build_runtime_state_from_active_records(&local_member, [second_record])
        .expect("second group projection should succeed");
    state.replace(second_snapshot);
    let second_schema = state
        .group_schema(&group_id)
        .expect("second projection should retain a schema");

    assert!(Arc::ptr_eq(&first_schema, &second_schema));
}

#[test]
fn runtime_startup_hydrates_persisted_group_memberships_from_store() {
    let alice_member = alice_member();
    let dataset_id = docs_dataset_id();
    let store = sqlite_store(alice_member.clone());
    let group_id = GroupId(Uuid::from_u128(31));
    let members = GroupMembers::from_ordered_members(vec![alice_member.clone(), bob_member()])
        .expect("group should build");
    persist_group_in_store(
        store.as_ref(),
        ReplicationGroupRecord {
            group_id,
            member_keys: test_group_member_keys(members.ordered_members()),
            local_member_index: MemberIndex::new(0),
            group_schema: docs_group_schema(),
            version_vector: VersionVector::initial(
                NonZeroUsize::new(2).expect("group should have two members"),
            ),
            lifecycle: ReplicationGroupLifecycle::Open,
            security_material: current_slice_placeholder_group_security_material(group_id),
            ..Default::default()
        },
    );
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_alice_id(), store.clone(), listener)
        .application_schemas(&TITLE_APPLICATION_SCHEMAS);
    let runtime = load_runtime(builder);
    let row_id = test_row_id(group_id, dataset_id.clone(), 32);

    wait_for_group_install(&runtime, group_id);
    let group_state = runtime
        .group_state()
        .expect("startup group state should be available");
    let hydrated_group = group_state
        .group(&group_id)
        .expect("persisted group should be published at startup");
    assert_eq!(hydrated_group.group_id(), group_id);
    assert!(
        hydrated_group
            .group_schema()
            .has_same_schema_definitions(&docs_group_schema())
    );
    let hydrated_schema = hydrated_group
        .group_schema()
        .schema(&dataset_id)
        .expect("hydrated docs dataset should have a schema");
    assert!(matches!(hydrated_schema, SchemaSource::Static(_)));
    assert!(std::ptr::eq(
        hydrated_schema.as_schema(),
        title_schema_static()
    ));
    assert_eq!(hydrated_group.lifecycle(), &ReplicationGroupLifecycle::Open);
    assert!(hydrated_group.is_readable());
    assert!(hydrated_group.is_writable());
    assert_eq!(group_state.readable_groups().count(), 1);
    assert_eq!(
        hydrated_group.members().collect::<HashSet<_>>(),
        HashSet::from([alice_member.clone(), bob_member()])
    );
    let read_token = group_read_token(runtime.as_ref(), group_id);
    publish_changes(
        runtime.as_ref(),
        read_token,
        vec![RowMutation::Upsert {
            row_id,
            row: crate::row_values! {
                "title" => "hydrated on startup",
            },
        }],
    );
}

#[test]
fn local_group_introduction_commits_before_reply_and_precedes_updates() {
    let alice_member = alice_member();
    let group_schema = docs_group_schema();
    let store = sqlite_store(alice_member.clone());
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_alice_id(), store.clone(), listener.clone());
    let runtime = load_runtime(builder);
    let before_creation = runtime
        .group_state()
        .expect("initial group state should be available");

    let (group_id, introduced_token) = introduction_before_reply(&listener, store.as_ref(), || {
        runtime.create_group(CreateGroupRequest {
            group_name: Some("project notes".to_owned()),
            message: Some("discard after activation".to_owned()),
            members: vec![alice_member.clone()],
            group_schema: group_schema.clone(),
        })
    });
    assert_eq!(introduced_token.group_id(), group_id);
    assert_eq!(
        listener.captured_data_changes(),
        vec![CapturedDataChange { rows: Vec::new() }]
    );

    let after_creation = runtime
        .group_state()
        .expect("updated group state should be available");
    assert!(before_creation.group(&group_id).is_none());
    assert_eq!(before_creation.groups().count(), 0);
    let created_group = after_creation
        .group(&group_id)
        .expect("created group should be published");
    assert_eq!(created_group.group_id(), group_id);
    assert_eq!(created_group.group_name(), Some("project notes"));
    assert_eq!(created_group.group_schema(), &group_schema);
    assert_eq!(created_group.lifecycle(), &ReplicationGroupLifecycle::Open);
    assert_eq!(
        created_group.members().collect::<Vec<_>>(),
        vec![alice_member]
    );
    assert_eq!(after_creation.groups().count(), 1);

    let row_id = test_row_id(group_id, docs_dataset_id(), 35);
    let receipt = publish_changes(
        runtime.as_ref(),
        introduced_token.clone(),
        vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! { "title" => "first update" },
        }],
    );
    assert_eq!(
        listener.captured_data_change_lineages(),
        vec![
            DataChangeLineage::GroupIntroduced,
            DataChangeLineage::Update
        ]
    );
    assert_eq!(
        listener.captured_data_change_read_tokens(),
        vec![introduced_token, receipt.read_token]
    );
    assert_eq!(
        listener.captured_data_changes()[1].rows,
        vec![CapturedRowChange::Upsert {
            row_id,
            title: "first update".to_owned()
        }]
    );

    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
    assert!(matches!(
        runtime.group_state(),
        Err(ApiError::RuntimeUnavailable {
            classification: None
        })
    ));
    assert_eq!(
        after_creation
            .group(&group_id)
            .and_then(|group| group.group_name()),
        Some("project notes")
    );
}

/// Check that an introduction is committed while its callback still holds the API reply.
fn introduction_before_reply<T, E: std::fmt::Debug>(
    listener: &ListenerStub,
    store: &SqliteReplicationStore,
    request: impl FnOnce() -> FutureResult<T, E>,
) -> (T, GroupReadToken) {
    let release = listener.pause_next_data_change();
    let mut reply = std::pin::pin!(request());
    assert!(
        reply.as_mut().now_or_never().is_none(),
        "request must start without replying before the introduction"
    );
    listener.wait_for_data_change_count(1);
    assert!(
        reply.as_mut().now_or_never().is_none(),
        "request must still be pending while the listener callback is held"
    );
    assert_eq!(
        listener.captured_data_change_lineages(),
        vec![DataChangeLineage::GroupIntroduced]
    );
    let mut tokens = listener.captured_data_change_read_tokens();
    assert_eq!(tokens.len(), 1);
    let token = tokens.pop().expect("introduction should carry a token");
    let group = load_persisted_group(store, token.group_id());
    assert_eq!(token.version(), &group.version_vector);
    release
        .fulfil(())
        .expect("listener callback should be waiting");
    let outcome = wait_for_test_reply(reply).expect("request should succeed after callback");
    (outcome, token)
}

#[test]
#[deny(unused_must_use)]
fn create_group_proceeds_without_a_reply_observer() {
    let alice = alice_member();
    let store = sqlite_store(alice.clone());
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_alice_id(), store.clone(), listener.clone());
    let runtime = load_runtime(builder);
    let api: &dyn ReplicationApi = runtime.as_ref();

    api.create_group(CreateGroupRequest {
        group_name: Some("unobserved group".to_owned()),
        members: vec![alice],
        group_schema: docs_group_schema(),
        ..Default::default()
    });
    listener.wait_for_data_change_count(1);

    let tokens = listener.captured_data_change_read_tokens();
    assert_eq!(tokens.len(), 1);
    let group = load_persisted_group(store.as_ref(), tokens[0].group_id());
    assert_eq!(group.group_name.as_deref(), Some("unobserved group"));
    let groups = runtime
        .group_state()
        .expect("group state should be available");
    assert!(groups.group(&group.group_id).is_some());
}

#[test]
fn create_group_distinguishes_pre_commit_failure_from_commit_uncertainty() {
    let local_member = alice_member();
    let fixture = load_failing_runtime_fixture(
        app_alice_id(),
        local_member.clone(),
        ApplicationSchemas::EMPTY,
    );
    let request = CreateGroupRequest {
        group_name: Some("creation outcome".to_owned()),
        members: vec![local_member],
        ..Default::default()
    };
    let store_classification = STORE_UNKNOWN
        .with_scope(ErrorScope::Transaction)
        .with_class(ErrorClass::ConcurrentAccess)
        .with_resolution(ErrorResolution::Retry);
    fixture
        .store
        .fail_after_next_group_insert(store_classification);
    let failure = creation_failure(
        wait_for_test_reply(fixture.runtime.create_group(request.clone()))
            .expect_err("the insert should report an error"),
    );
    assert!(
        matches!(&failure, CreateGroupFailure::StoreAccess { source } if
            source.classification() == store_classification
        )
    );
    assert_eq!(failure.status(), GroupCreationStatus::NotCreated);
    assert_eq!(
        failure.classification(),
        store_classification.with_operation(ErrorOperation::CreateGroup)
    );
    assert_no_group_created(&fixture.runtime, fixture.store.as_ref());

    fixture
        .store
        .fail_after_next_commit_with(store_classification);
    let failure = creation_failure(
        wait_for_test_reply(fixture.runtime.create_group(request))
            .expect_err("the commit should report an error"),
    );
    let CreateGroupFailure::CommitUncertain { group_id, source } = &failure else {
        panic!("expected commit uncertainty, got {failure:?}");
    };
    let group_id = *group_id;
    assert_eq!(source.classification(), store_classification);
    assert_eq!(
        failure.status(),
        GroupCreationStatus::CreationUncertain { group_id }
    );
    assert_eq!(
        failure.classification(),
        CREATE_GROUP_CLASSIFICATION
            .with_scope(ErrorScope::Request)
            .with_class(store_classification.class)
            .with_resolution(ErrorResolution::Reconcile)
    );
    assert_eq!(fixture.listener.captured_data_changes(), []);
    let persisted = load_persisted_group(fixture.store.as_ref(), group_id);
    assert_eq!(persisted.group_name.as_deref(), Some("creation outcome"));
    let groups = fixture
        .runtime
        .group_state()
        .expect("group state should be available");
    assert!(groups.group(&group_id).is_none());

    wait_for_test_reply(fixture.runtime.shutdown()).expect("original runtime should shut down");
    let restarted = load_runtime(runtime_builder(
        app_alice_id(),
        fixture.store.clone(),
        Arc::new(ListenerStub::default()),
    ));
    let groups = restarted
        .group_state()
        .expect("reloaded group state should be available");
    assert!(groups.group(&group_id).is_some());
    wait_for_test_reply(restarted.shutdown()).expect("reloaded runtime should shut down");
}

#[test]
fn create_group_reports_live_state_preparation_failure_before_commit() {
    let local_member = alice_member();
    let fixture = load_failing_runtime_fixture(
        app_alice_id(),
        local_member.clone(),
        ApplicationSchemas::EMPTY,
    );
    let duplicate_record = inactive_group_record(
        GroupId(Uuid::from_u128(40)),
        vec![local_member.clone()],
        GroupSchema::default(),
    );
    fixture
        .store
        .override_loaded_groups(vec![duplicate_record.clone(), duplicate_record]);
    let failure = creation_failure(
        wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
            members: vec![local_member],
            ..Default::default()
        }))
        .expect_err("invalid group projection should prevent creation"),
    );
    assert!(matches!(failure, CreateGroupFailure::Installation { .. }));
    assert_eq!(failure.status(), GroupCreationStatus::NotCreated);
    assert_eq!(failure.classification(), CREATE_GROUP_CLASSIFICATION);
    assert_eq!(fixture.listener.captured_data_changes(), []);
    assert_no_group_created(&fixture.runtime, fixture.sqlite_owner.as_ref());
}

#[test]
fn create_group_stays_distributing_until_the_invitation_batch_is_published() {
    let _runtime_endpoint_lease = reserve_sockets(&[ReservedSocketKind::UdpSocket]);
    let alice = alice_member();
    let bob = bob_member();
    let carol = MemberIdentity::from_array(["test", "carol"]);
    let fixture =
        load_failing_runtime_fixture(app_alice_id(), alice.clone(), ApplicationSchemas::EMPTY);
    provision_test_security(fixture.store.as_ref(), &alice, [bob.clone(), carol.clone()]);
    let gate = fixture.store.gate_next_batch_publication();
    let group_name = Some("publication order".to_owned());
    let message = Some("original creation message".to_owned());
    let members = vec![alice.clone(), bob, carol];
    let mut created = fixture.runtime.create_group(CreateGroupRequest {
        group_name: group_name.clone(),
        message: message.clone(),
        members: members.clone(),
        ..CreateGroupRequest::default()
    });
    gate.wait_until_entered();

    let [distributing]: [ReplicationGroupRecord; 1] = load_persisted_groups(fixture.store.as_ref())
        .try_into()
        .expect("one group should be committed before publication");
    let group_id = distributing.group_id;
    assert_eq!(
        distributing.lifecycle,
        ReplicationGroupLifecycle::Distributing
    );
    let groups = fixture
        .runtime
        .group_state()
        .expect("group state should be available");
    let group = groups
        .group(&group_id)
        .expect("the distributing group should be live");
    assert_eq!(group.lifecycle(), &ReplicationGroupLifecycle::Distributing);
    assert_eq!(
        load_group_distribution(fixture.store.as_ref(), group_id),
        Some(PendingGroupDistribution::Creation(
            GroupInvitation::new_creation(
                group_id,
                members,
                GroupSchema::default(),
                InitialSnapshot::Empty,
                group_name,
                message,
            )
        ))
    );
    assert_eq!(
        wait_for_test_reply(fixture.store.load_reliable_delivery_work_metadata()).unwrap(),
        []
    );
    assert_eq!(fixture.listener.captured_data_changes(), []);
    assert_matches!((&mut created).now_or_never(), None);
    wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
        members: vec![alice],
        ..CreateGroupRequest::default()
    }))
    .expect("a local-only group should open while publication waits");

    gate.release();
    assert_eq!(wait_for_test_reply(created).unwrap(), group_id);
    let opened = load_persisted_group(fixture.store.as_ref(), group_id);
    assert_eq!(opened.lifecycle, ReplicationGroupLifecycle::Open);
    assert_eq!(
        load_group_distribution(fixture.store.as_ref(), group_id),
        None
    );
    let delivery_work = wait_for_test_reply(fixture.store.load_reliable_delivery_work_metadata())
        .expect("published delivery work should load");
    assert_eq!(delivery_work.len(), 2);
    let tokens = fixture.listener.captured_data_change_read_tokens();
    assert_eq!(tokens.len(), 2);
    assert_eq!(tokens[1].group_id(), group_id);
    assert_eq!(tokens[1].version(), &opened.version_vector);
}

/// Load the group's outstanding distribution, or return `None` if it has no work.
fn load_group_distribution(
    store: &dyn ReplicationStore,
    group_id: GroupId,
) -> Option<PendingGroupDistribution> {
    wait_for_test_reply(async {
        let mut transaction = store.begin_read_transaction().await.unwrap();
        let pending = transaction
            .load_pending_group_distribution(&group_id)
            .await
            .unwrap();
        transaction.release().await.unwrap();
        pending
    })
}

/// Load an offline recipient fixture with a short distribution retry delay.
fn distribution_retry_fixture() -> RuntimeFixture<FailingStore<SqliteReplicationStore>> {
    let alice = alice_member();
    let sqlite_owner = sqlite_store(alice.clone());
    let store = Arc::new(FailingStore::new(sqlite_owner.clone()));
    provision_test_security(store.as_ref(), &alice, [bob_member(), carol_member()]);
    let listener = Arc::new(ListenerStub::default());
    let runtime = load_runtime(
        runtime_builder(app_alice_id(), store.clone(), listener.clone()).runtime_config_toml(
            "[flotsync.replication.runtime.group-distribution]\nretry-delay = \"1ms\"",
        ),
    );
    RuntimeFixture {
        local_member: alice,
        runtime,
        listener,
        store,
        sqlite_owner,
    }
}

/// Check final group state and exactly one same-session introduction.
fn assert_recovered_creation(
    fixture: &RuntimeFixture<FailingStore<SqliteReplicationStore>>,
    group_id: GroupId,
) {
    fixture.listener.wait_for_data_change_count(1);
    let opened = load_persisted_group(fixture.store.as_ref(), group_id);
    assert_eq!(opened.lifecycle, ReplicationGroupLifecycle::Open);
    assert_eq!(
        load_group_distribution(fixture.store.as_ref(), group_id),
        None
    );
    let tokens = fixture.listener.captured_data_change_read_tokens();
    assert_eq!(tokens.len(), 1);
    assert_eq!(tokens[0].group_id(), group_id);
    assert_eq!(tokens[0].version(), &opened.version_vector);
}

#[test]
fn create_group_retries_publication_with_fresh_submissions_after_reporting_failure() {
    let _runtime_endpoint_lease = reserve_sockets(&[ReservedSocketKind::UdpSocket]);
    let fixture = distribution_retry_fixture();
    fixture
        .store
        .fail_next_batch_publication(STORE_UNKNOWN.with_resolution(ErrorResolution::WaitForResume));
    let failure = creation_failure(
        wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
            members: vec![fixture.local_member.clone(), bob_member()],
            ..Default::default()
        }))
        .unwrap_err(),
    );
    assert_matches!(failure, CreateGroupFailure::DistributionPublication { .. });
    let GroupCreationStatus::Distributing { group_id } = failure.status() else {
        panic!("failed publication should keep the creation pending");
    };
    assert_recovered_creation(&fixture, group_id);
    let [first, retry] = fixture.store.batch_stage_requests().try_into().unwrap();
    assert_ne!(first, retry);
    let metadata =
        wait_for_test_reply(fixture.store.load_reliable_delivery_work_metadata()).unwrap();
    assert_eq!(metadata.len(), 1);
    assert_eq!(metadata[0].message_id, retry);
}

#[test]
fn create_group_retries_opening_without_staging_again_after_commit_rollback() {
    let _runtime_endpoint_lease = reserve_sockets(&[ReservedSocketKind::UdpSocket]);
    let fixture = distribution_retry_fixture();
    fixture.store.fault_distribution_commit(
        DistributionWrite::Opening,
        DistributionCommitFault::Rollback,
    );
    let failure = creation_failure(
        wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
            members: vec![fixture.local_member.clone(), bob_member()],
            ..Default::default()
        }))
        .unwrap_err(),
    );
    assert_matches!(failure, CreateGroupFailure::OpeningStoreAccess { .. });
    let GroupCreationStatus::Distributing { group_id } = failure.status() else {
        panic!("the opening commit was confirmed absent");
    };
    assert_recovered_creation(&fixture, group_id);
    assert_eq!(fixture.store.batch_stage_requests().len(), 1);
}

#[test]
fn create_group_resolves_a_confirmed_commit_despite_losing_the_reply() {
    let _runtime_endpoint_lease = reserve_sockets(&[ReservedSocketKind::UdpSocket]);
    let fixture = distribution_retry_fixture();
    for (checkpoint, recipient) in [
        (DistributionWrite::Creation, bob_member()),
        (DistributionWrite::Opening, carol_member()),
    ] {
        fixture.store.fault_distribution_commit(
            checkpoint,
            DistributionCommitFault::Committed {
                readback_failure: None,
            },
        );
        let group_id = wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
            members: vec![fixture.local_member.clone(), recipient],
            ..Default::default()
        }))
        .expect("fresh read should confirm that the commit succeeded");
        let opened = load_persisted_group(fixture.store.as_ref(), group_id);
        assert_eq!(opened.lifecycle, ReplicationGroupLifecycle::Open);
    }
    assert_eq!(fixture.store.batch_stage_requests().len(), 2);
    assert_eq!(fixture.listener.captured_data_changes().len(), 2);
}

#[test]
fn create_group_reports_uncertainty_before_retrying_commit_readback() {
    let _runtime_endpoint_lease = reserve_sockets(&[ReservedSocketKind::UdpSocket]);
    for checkpoint in [DistributionWrite::Creation, DistributionWrite::Opening] {
        let fixture = distribution_retry_fixture();
        fixture.store.fault_distribution_commit(
            checkpoint,
            DistributionCommitFault::Committed {
                readback_failure: Some(STORE_UNKNOWN.with_resolution(ErrorResolution::Retry)),
            },
        );
        let failure = creation_failure(
            wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
                members: vec![fixture.local_member.clone(), bob_member()],
                ..Default::default()
            }))
            .unwrap_err(),
        );
        let ((DistributionWrite::Creation, GroupCreationStatus::CreationUncertain { group_id })
        | (DistributionWrite::Opening, GroupCreationStatus::OpeningUncertain { group_id })) =
            (checkpoint, failure.status())
        else {
            panic!("the commit could not be verified immediately: {failure:?}");
        };
        assert_recovered_creation(&fixture, group_id);
        assert_eq!(fixture.store.batch_stage_requests().len(), 1);
    }
}

#[test]
fn create_group_discards_staging_if_a_later_write_fails_or_creation_rolls_back() {
    let _runtime_endpoint_lease = reserve_sockets(&[ReservedSocketKind::UdpSocket]);
    let fixture = distribution_retry_fixture();
    let request = CreateGroupRequest {
        members: vec![fixture.local_member.clone(), bob_member(), carol_member()],
        ..Default::default()
    };
    fixture.store.fail_batch_stage(2, STORE_UNKNOWN);
    let failure = creation_failure(
        wait_for_test_reply(fixture.runtime.create_group(request.clone())).unwrap_err(),
    );
    assert_matches!(failure, CreateGroupFailure::Staging { .. });
    assert_eq!(failure.status(), GroupCreationStatus::NotCreated);
    assert_eq!(fixture.store.batch_stage_requests().len(), 2);

    fixture.store.fault_distribution_commit(
        DistributionWrite::Creation,
        DistributionCommitFault::Rollback,
    );
    let failure =
        creation_failure(wait_for_test_reply(fixture.runtime.create_group(request)).unwrap_err());
    assert_matches!(failure, CreateGroupFailure::StoreAccess { .. });
    assert_eq!(failure.status(), GroupCreationStatus::NotCreated);
    assert_no_group_created(&fixture.runtime, fixture.store.as_ref());
    let metadata =
        wait_for_test_reply(fixture.store.load_reliable_delivery_work_metadata()).unwrap();
    assert_eq!(metadata, []);
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "The test compares the same distribution on both sides of a real store reopen."
)]
fn create_group_resumes_original_distribution_after_sqlite_reopen() {
    let _runtime_endpoint_lease =
        reserve_sockets(&[ReservedSocketKind::UdpSocket, ReservedSocketKind::UdpSocket]);
    let path = std::env::temp_dir().join(format!(
        "flotsync-creation-recovery-{}.sqlite",
        Uuid::new_v4()
    ));
    let alice = alice_member();
    let bob = bob_member();
    let carol = carol_member();
    let raw_store = wait_for_test_reply(async {
        let provisioner = SqliteReplicationStoreProvisioner::create_file(&path)
            .await
            .unwrap();
        provision_shared_test_identity(
            app_probe_id(),
            &provisioner,
            &alice,
            [bob.clone(), carol.clone()],
        )
        .await
        .unwrap();
        Arc::new(provisioner.into_replication_store().await.unwrap())
    });
    let store = Arc::new(FailingStore::new(raw_store.clone()));
    let listener = Arc::new(ListenerStub::default());
    let runtime = load_runtime(runtime_builder(
        app_alice_id(),
        store.clone(),
        listener.clone(),
    ));
    let existing_group_id = wait_for_test_reply(runtime.create_group(CreateGroupRequest {
        members: vec![alice.clone(), carol.clone()],
        ..Default::default()
    }))
    .expect("the existing group should open with an offline recipient");
    let [existing_id] = store.batch_stage_requests().try_into().unwrap();
    let existing_work = wait_for_test_reply(store.load_reliable_delivery_work(existing_id))
        .unwrap()
        .expect("the existing invitation should be published");
    assert_eq!(existing_work.metadata.recipient, carol);

    store.fail_next_batch_publication(STORE_UNKNOWN.with_resolution(ErrorResolution::Repair));
    store.fail_next_batch_discard(STORE_UNKNOWN.with_resolution(ErrorResolution::Repair));
    let name = "Persistent creation".to_owned();
    let message = "Original invitation".to_owned();
    let failure = creation_failure(
        wait_for_test_reply(runtime.create_group(CreateGroupRequest {
            members: vec![alice.clone(), bob.clone()],
            group_name: Some(name.clone()),
            message: Some(message.clone()),
            ..Default::default()
        }))
        .unwrap_err(),
    );
    let GroupCreationStatus::Distributing { group_id } = failure.status() else {
        panic!("the permanent failure should leave the group distributing");
    };
    assert_ne!(existing_group_id, group_id);
    let distributing = load_persisted_group(store.as_ref(), group_id);
    let [_, failed_id] = store.batch_stage_requests().try_into().unwrap();
    let expected_work = PendingGroupDistribution::Creation(GroupInvitation::new_creation(
        group_id,
        vec![alice, bob.clone()],
        GroupSchema::default(),
        InitialSnapshot::Empty,
        Some(name),
        Some(message),
    ));
    assert_eq!(
        load_group_distribution(store.as_ref(), group_id),
        Some(expected_work.clone())
    );
    let read_tokens = listener.captured_data_change_read_tokens();
    assert_eq!(read_tokens.len(), 1);
    assert_eq!(read_tokens[0].group_id(), existing_group_id);
    assert_eq!(
        listener.captured_data_change_lineages(),
        [DataChangeLineage::GroupIntroduced]
    );
    wait_for_test_reply(runtime.shutdown()).unwrap();
    drop(runtime);
    drop(store);
    wait_for_test_reply(raw_store.close()).unwrap();
    drop(raw_store);

    let reopened = wait_for_test_reply(async {
        let provisioner = SqliteReplicationStoreProvisioner::open_file(&path)
            .await
            .unwrap();
        Arc::new(provisioner.into_replication_store().await.unwrap())
    });
    let store = Arc::new(FailingStore::new(reopened.clone()));
    let gate = store.gate_next_batch_publication();
    let listener = Arc::new(ListenerStub::default());
    let runtime = load_runtime(runtime_builder(
        app_alice_id(),
        store.clone(),
        listener.clone(),
    ));
    gate.wait_until_entered();
    assert_eq!(
        load_group_distribution(store.as_ref(), group_id),
        Some(expected_work)
    );
    gate.release();

    wait_for_test_reply(async {
        while runtime
            .group_state()
            .unwrap()
            .group(&group_id)
            .unwrap()
            .lifecycle()
            != &ReplicationGroupLifecycle::Open
        {
            smol::Timer::after(Duration::from_millis(1)).await;
        }
    });
    let opened = load_persisted_group(store.as_ref(), group_id);
    assert!(opened.matches_definition(&distributing));
    assert_eq!(opened.security_material, distributing.security_material);
    assert_eq!(opened.version_vector, distributing.version_vector);
    assert_eq!(load_group_distribution(store.as_ref(), group_id), None);
    assert_eq!(opened.lifecycle, ReplicationGroupLifecycle::Open);
    assert_live_group_lifecycle(
        &runtime,
        existing_group_id,
        &ReplicationGroupLifecycle::Open,
    );
    assert_eq!(
        load_persisted_group(store.as_ref(), existing_group_id).lifecycle,
        ReplicationGroupLifecycle::Open
    );
    assert_eq!(
        load_group_distribution(store.as_ref(), existing_group_id),
        None
    );
    let metadata = wait_for_test_reply(store.load_reliable_delivery_work_metadata()).unwrap();
    assert_eq!(metadata.len(), 2);
    let recovered_id = metadata
        .iter()
        .find(|work| work.recipient == bob)
        .expect("recovery should publish the pending invitation")
        .message_id;
    assert_ne!(recovered_id, failed_id);
    assert_eq!(
        wait_for_test_reply(store.load_reliable_delivery_work(existing_id)).unwrap(),
        Some(existing_work)
    );
    wait_for_test_reply(runtime.shutdown()).unwrap();
    assert_eq!(store.batch_stage_requests(), [recovered_id]);
    assert_eq!(listener.captured_data_change_read_tokens(), []);
    drop(runtime);
    drop(store);
    wait_for_test_reply(reopened.close()).unwrap();
    std::fs::remove_file(path).unwrap();
}

#[test]
fn create_group_invites_before_listener_reply_and_reports_created_on_rejection() {
    let (_endpoint_lease, [alice, bob]) = load_mutually_trusted_runtime_mesh(&[
        (app_alice_id(), alice_member()),
        (app_bob_id(), bob_member()),
    ]);
    alice
        .runtime
        .wait_for_direct_peer_route_for_test(&bob.local_member);
    let request = CreateGroupRequest {
        members: vec![alice.local_member.clone(), bob.local_member.clone()],
        group_schema: docs_group_schema(),
        ..Default::default()
    };
    alice.listener.reject_next_data_change();
    let release = alice.listener.pause_next_data_change();
    let mut reply = std::pin::pin!(alice.runtime.create_group(request.clone()));
    alice.listener.wait_for_data_change_count(1);
    let tokens = alice.listener.captured_data_change_read_tokens();
    assert_eq!(tokens.len(), 1);
    let initial_token = &tokens[0];
    let group_id = initial_token.group_id();
    let persisted = load_persisted_group(alice.store.as_ref(), group_id);
    assert_eq!(initial_token.version(), &persisted.version_vector);
    assert_eq!(persisted.lifecycle, ReplicationGroupLifecycle::Open);
    assert_eq!(
        load_group_distribution(alice.store.as_ref(), group_id),
        None
    );
    let groups = alice
        .runtime
        .group_state()
        .expect("group state should be available");
    assert!(groups.group(&group_id).is_some());
    assert_eq!(
        alice.listener.captured_data_change_lineages(),
        [DataChangeLineage::GroupIntroduced]
    );
    accept_one_creation_invitation(&bob.listener, group_id, &request.members);
    assert!(reply.as_mut().now_or_never().is_none());
    release
        .fulfil(())
        .expect("listener callback should be waiting");

    let failure = creation_failure(wait_for_test_reply(reply).expect_err("listener should reject"));
    assert!(matches!(
        failure,
        CreateGroupFailure::Listener {
            source: ListenerError::Rejected { .. },
            ..
        }
    ));
    assert_eq!(failure.status(), GroupCreationStatus::Created { group_id });
    assert_eq!(
        failure.classification(),
        CREATE_GROUP_CLASSIFICATION
            .with_scope(ErrorScope::ApplicationView)
            .with_resolution(ErrorResolution::Reconcile)
    );

    let second_id = wait_for_test_reply(alice.runtime.create_group(request))
        .expect("repeating the request should create a separate group");
    assert_ne!(second_id, group_id);
    let groups = alice
        .runtime
        .group_state()
        .expect("group state should be available");
    assert!(groups.group(&group_id).is_some());
    assert!(groups.group(&second_id).is_some());
    assert_eq!(load_persisted_groups(alice.store.as_ref()).len(), 2);
}

#[test]
fn create_group_persists_membership_across_runtime_restart() {
    let alice_member = alice_member();
    let dataset_id = docs_dataset_id();
    let store = sqlite_store(alice_member.clone());
    let first_listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_alice_id(), store.clone(), first_listener.clone())
        .application_schemas(&TITLE_APPLICATION_SCHEMAS);
    let runtime = load_runtime(builder);
    let group_id = wait_for_test_reply(runtime.create_group(CreateGroupRequest {
        group_name: Some("  shared docs  ".to_owned()),
        message: Some(String::new()),
        members: vec![alice_member.clone()],
        group_schema: docs_group_schema(),
    }))
    .expect("create_group should succeed");
    let creation_events = first_listener.captured_data_changes();
    assert_eq!(creation_events.len(), 1);
    assert!(creation_events[0].rows.is_empty());
    let creation_tokens = first_listener.captured_data_change_read_tokens();
    assert_eq!(creation_tokens.len(), 1);
    assert_eq!(creation_tokens[0].group_id(), group_id);
    let created = load_persisted_group(store.as_ref(), group_id);
    assert_eq!(created.group_name.as_deref(), Some("shared docs"));
    let created_state = runtime
        .group_state()
        .expect("created group state should be available");
    let created_schema = created_state
        .group(&group_id)
        .expect("created group should be published")
        .group_schema()
        .schema(&dataset_id)
        .expect("created group should retain the docs schema");
    assert!(matches!(created_schema, SchemaSource::Static(_)));
    drop(runtime);

    let restarted_listener = Arc::new(ListenerStub::default());
    let restarted_builder = runtime_builder(app_alice_id(), store.clone(), restarted_listener)
        .application_schemas(&TITLE_APPLICATION_SCHEMAS);
    let restarted_runtime = load_runtime(restarted_builder);
    let row_id = test_row_id(group_id, dataset_id, 33);

    wait_for_group_install(&restarted_runtime, group_id);
    let restarted = load_persisted_group(store.as_ref(), group_id);
    assert_eq!(restarted.group_name.as_deref(), Some("shared docs"));
    let read_token = group_read_token(restarted_runtime.as_ref(), group_id);
    publish_changes(
        restarted_runtime.as_ref(),
        read_token,
        vec![RowMutation::Upsert {
            row_id,
            row: crate::row_values! {
                "title" => "after restart",
            },
        }],
    );
}

#[test]
fn replacement_key_and_store_failures_leave_the_predecessor_writable() {
    let (test, mut request) = membership_replacement_fixture();
    let group_id = request.group_id;
    let missing_member = bob_member();
    request.add_members.insert(missing_member.clone());
    let failure = membership_operation_failure(
        wait_for_test_reply(test.runtime.change_group_membership(request.clone()))
            .expect_err("unknown member key should prevent replacement"),
    );
    assert!(matches!(
        &failure,
        ChangeGroupMembershipFailure::KeySelection {
            source: PermittedKeySelectionFailure::NoPermittedKey { member_id, .. },
        } if member_id == &missing_member
    ));
    assert_eq!(failure.status(), MembershipReplacementStatus::NotAccepted);
    assert_eq!(
        failure.classification(),
        MEMBERSHIP_CLASSIFICATION
            .with_scope(ErrorScope::Record)
            .with_class(ErrorClass::ConflictingState)
            .with_resolution(ErrorResolution::Reconcile)
    );

    let store_classification = STORE_UNKNOWN
        .with_scope(ErrorScope::Transaction)
        .with_class(ErrorClass::ConcurrentAccess)
        .with_resolution(ErrorResolution::Retry);
    test.store.fail_next_read_release(store_classification);
    let failure = membership_operation_failure(
        wait_for_test_reply(test.runtime.change_group_membership(request))
            .expect_err("snapshot transaction release should prevent acceptance"),
    );
    assert!(matches!(
        &failure,
        ChangeGroupMembershipFailure::StoreAccess { source } if
            source.classification() == store_classification
    ));
    assert_eq!(failure.status(), MembershipReplacementStatus::NotAccepted);
    assert_eq!(
        failure.classification(),
        store_classification.with_operation(ErrorOperation::ChangeGroupMembership)
    );
    let groups = load_persisted_groups(test.store.as_ref());
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].lifecycle, ReplicationGroupLifecycle::Open);
    assert_eq!(load_pending_group_activations(test.store.as_ref()), []);
    assert_live_group_lifecycle(&test.runtime, group_id, &ReplicationGroupLifecycle::Open);
    assert_eq!(
        test.listener.captured_data_change_lineages(),
        [DataChangeLineage::GroupIntroduced]
    );
}

#[test]
fn replacement_continues_when_acceptance_commit_is_confirmed() {
    let (test, request) = membership_replacement_fixture();
    test.store.fail_after_next_commit();
    let migration_id = wait_for_test_reply(test.runtime.change_group_membership(request))
        .expect("a fresh read should confirm acceptance");
    assert_committed_replacement(test.store.as_ref(), migration_id);
    assert_eq!(test.store.batch_stage_requests(), []);
}

#[test]
fn replacement_continues_when_activation_commit_is_confirmed() {
    let (test, request) = membership_replacement_fixture();
    test.store.fail_after_next_activation_commit();
    let migration_id = wait_for_test_reply(test.runtime.change_group_membership(request))
        .expect("a fresh read should confirm activation");
    assert_committed_replacement(test.store.as_ref(), migration_id);
    assert_eq!(
        test.listener.captured_data_change_lineages(),
        [
            DataChangeLineage::GroupIntroduced,
            DataChangeLineage::GroupReplacement { migration_id },
        ]
    );
    assert_eq!(test.store.batch_stage_requests(), []);
}

#[test]
fn replacement_retries_opening_without_staging_after_publication() {
    let _runtime_endpoint_lease = reserve_sockets(&[ReservedSocketKind::UdpSocket]);
    let test = distribution_retry_fixture();
    let request = remote_replacement_request(&test.runtime);
    test.store.fault_distribution_commit(
        DistributionWrite::Opening,
        DistributionCommitFault::Rollback,
    );
    let failure = membership_operation_failure(
        wait_for_test_reply(test.runtime.change_group_membership(request)).unwrap_err(),
    );
    assert_matches!(
        failure,
        ChangeGroupMembershipFailure::OpeningStoreAccess { .. }
    );
    let MembershipReplacementStatus::Distributing { migration_id } = failure.status() else {
        panic!("rolled-back opening should leave the successor distributing");
    };
    assert_recovered_replacement(&test, migration_id);
}

#[test]
fn replacement_reconciles_uncertain_checkpoints_using_the_original_batch() {
    let _runtime_endpoint_lease = reserve_sockets(&[ReservedSocketKind::UdpSocket; 3]);
    for checkpoint in [
        DistributionWrite::Acceptance,
        DistributionWrite::Activation,
        DistributionWrite::Opening,
    ] {
        let test = distribution_retry_fixture();
        let request = remote_replacement_request(&test.runtime);
        test.store.fault_distribution_commit(
            checkpoint,
            DistributionCommitFault::Committed {
                readback_failure: Some(STORE_UNKNOWN.with_resolution(ErrorResolution::Retry)),
            },
        );
        let failure = membership_operation_failure(
            wait_for_test_reply(test.runtime.change_group_membership(request)).unwrap_err(),
        );
        let ((
            DistributionWrite::Acceptance,
            MembershipReplacementStatus::AcceptanceUncertain { migration_id },
        )
        | (
            DistributionWrite::Activation,
            MembershipReplacementStatus::ActivationUncertain { migration_id },
        )
        | (
            DistributionWrite::Opening,
            MembershipReplacementStatus::OpeningUncertain { migration_id },
        )) = (checkpoint, failure.status())
        else {
            panic!("expected a distinct uncertain checkpoint, got {failure:?}");
        };
        assert_recovered_replacement(&test, migration_id);
    }
}

#[test]
fn replacement_activation_retry_keeps_the_staged_batch() {
    let _runtime_endpoint_lease = reserve_sockets(&[ReservedSocketKind::UdpSocket]);
    let test = distribution_retry_fixture();
    let request = remote_replacement_request(&test.runtime);
    test.store.fail_next_activate_replication_group();
    let failure = membership_operation_failure(
        wait_for_test_reply(test.runtime.change_group_membership(request)).unwrap_err(),
    );
    assert_matches!(
        failure,
        ChangeGroupMembershipFailure::Activation {
            commit_status: CommitStatus::NotAttempted,
            ..
        }
    );
    let MembershipReplacementStatus::ActivationPending { migration_id } = failure.status() else {
        panic!("activation must leave the accepted replacement pending");
    };
    assert_recovered_replacement(&test, migration_id);
}

#[test]
#[allow(
    clippy::too_many_lines,
    reason = "The test checks the same proposal, row and security material on either side of restart."
)]
fn restart_stages_the_original_accepted_replacement_and_notifies_after_opening() {
    let _runtime_endpoint_lease =
        reserve_sockets(&[ReservedSocketKind::UdpSocket, ReservedSocketKind::UdpSocket]);
    let test = distribution_retry_fixture();
    let mut request = remote_replacement_request(&test.runtime);
    request.group_name = GroupNameUpdate::Set("restarted replacement".to_owned());
    request.message = Some("original message".to_owned());
    let row_id = test_row_id(request.group_id, docs_dataset_id(), 44_001);
    let published = publish_changes(
        test.runtime.as_ref(),
        group_read_token(&test.runtime, request.group_id),
        vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! { "title" => "original row" },
        }],
    );
    test.store
        .fail_next_activation_with(STORE_UNKNOWN.with_resolution(ErrorResolution::Repair));
    let failure = membership_operation_failure(
        wait_for_test_reply(test.runtime.change_group_membership(request)).unwrap_err(),
    );
    let MembershipReplacementStatus::ActivationPending { migration_id } = failure.status() else {
        panic!("activation must leave the accepted replacement pending");
    };
    assert_staged_replacement(test.store.as_ref(), migration_id);
    let [PendingGroupActivationRecord::MigrationProposal(proposal)]: [PendingGroupActivationRecord;
        1] = load_pending_group_activations(test.store.as_ref())
        .try_into()
        .unwrap()
    else {
        panic!("expected the original accepted proposal");
    };
    assert_eq!(&proposal.final_versions, published.read_token.version());
    assert_eq!(
        proposal.group_name.as_deref(),
        Some("restarted replacement")
    );
    assert_eq!(proposal.message.as_deref(), Some("original message"));
    let material = load_group_material(test.store.as_ref(), migration_id.new_group_id).unwrap();
    let (restarted, listener) =
        restart_replacement_at_publication(&test, PendingGroupDistribution::Replacement(proposal));
    listener.wait_for_data_change_count(1);
    assert_eq!(
        listener.captured_data_change_lineages(),
        [DataChangeLineage::GroupReplacement { migration_id }]
    );
    let [change]: [CapturedDataChange; 1] = listener.captured_data_changes().try_into().unwrap();
    assert_eq!(
        change.rows,
        [CapturedRowChange::Upsert {
            row_id: RowId::new(migration_id.new_group_id, row_id.dataset_id, row_id.row_key),
            title: "original row".to_owned(),
        }]
    );
    assert_committed_replacement(test.store.as_ref(), migration_id);
    let opened = load_persisted_group(test.store.as_ref(), migration_id.new_group_id);
    assert_eq!(opened.member_keys, material.member_keys);
    assert_eq!(opened.security_material, material.security_material);
    wait_for_test_reply(restarted.shutdown()).unwrap();
}

#[test]
fn restart_resumes_distributing_replacement_without_another_listener_event() {
    let _runtime_endpoint_lease =
        reserve_sockets(&[ReservedSocketKind::UdpSocket, ReservedSocketKind::UdpSocket]);
    let test = distribution_retry_fixture();
    let request = remote_replacement_request(&test.runtime);
    test.store
        .fail_next_batch_publication(STORE_UNKNOWN.with_resolution(ErrorResolution::Repair));
    let failure = membership_operation_failure(
        wait_for_test_reply(test.runtime.change_group_membership(request)).unwrap_err(),
    );
    let MembershipReplacementStatus::Distributing { migration_id } = failure.status() else {
        panic!("failed publication should keep the replacement distributing");
    };
    let original = load_group_distribution(test.store.as_ref(), migration_id.new_group_id).unwrap();
    let (restarted, listener) = restart_replacement_at_publication(&test, original);
    eventually(
        TEST_WAIT_TIMEOUT,
        || {
            restarted
                .group_state()
                .unwrap()
                .group(&migration_id.new_group_id)
                .unwrap()
                .lifecycle()
                == &ReplicationGroupLifecycle::Open
        },
        "timed out waiting for the restarted runtime to open the successor",
    );
    assert_committed_replacement(test.store.as_ref(), migration_id);
    assert_eq!(
        load_group_distribution(test.store.as_ref(), migration_id.new_group_id),
        None
    );
    wait_for_test_reply(restarted.shutdown()).unwrap();
    assert_eq!(listener.captured_data_changes(), []);
}

/// Restarts with publication paused, compares the original work and then permits it to publish.
fn restart_replacement_at_publication(
    test: &RuntimeFixture<FailingStore<SqliteReplicationStore>>,
    original: PendingGroupDistribution,
) -> (Arc<ReplicationRuntime>, Arc<ListenerStub>) {
    let group_id = original.group_id();
    let [first] = test.store.batch_stage_requests().try_into().unwrap();
    wait_for_test_reply(test.runtime.shutdown()).unwrap();

    let gate = test.store.gate_next_batch_publication();
    let listener = Arc::new(ListenerStub::default());
    let restarted = load_runtime(runtime_builder(
        app_alice_id(),
        test.store.clone(),
        listener.clone(),
    ));
    gate.wait_until_entered();
    assert_eq!(
        load_group_distribution(test.store.as_ref(), group_id),
        Some(original)
    );
    assert_live_group_lifecycle(
        &restarted,
        group_id,
        &ReplicationGroupLifecycle::Distributing,
    );
    assert_eq!(listener.captured_data_changes(), []);
    let [_, second] = test.store.batch_stage_requests().try_into().unwrap();
    assert_ne!(first, second);
    gate.release();
    (restarted, listener)
}

/// Creates a local predecessor and requests a replacement that adds one offline member.
fn remote_replacement_request(runtime: &ReplicationRuntime) -> ChangeGroupMembershipRequest {
    let group_id = wait_for_test_reply(runtime.create_group(CreateGroupRequest {
        members: vec![alice_member()],
        group_schema: docs_group_schema(),
        ..Default::default()
    }))
    .unwrap();
    ChangeGroupMembershipRequest {
        group_id,
        add_members: HashSet::from([bob_member()]),
        ..Default::default()
    }
}

/// Checks that recovery opened the successor, notified the listener and reused the staging batch.
fn assert_recovered_replacement(
    test: &RuntimeFixture<FailingStore<SqliteReplicationStore>>,
    migration_id: MigrationId,
) {
    test.listener.wait_for_data_change_count(2);
    assert_committed_replacement(test.store.as_ref(), migration_id);
    assert_eq!(
        load_group_distribution(test.store.as_ref(), migration_id.new_group_id),
        None
    );
    assert_eq!(
        test.listener.captured_data_change_lineages(),
        [
            DataChangeLineage::GroupIntroduced,
            DataChangeLineage::GroupReplacement { migration_id },
        ]
    );
    assert_eq!(test.store.batch_stage_requests().len(), 1);
}

#[test]
fn replacement_listener_rejection_preserves_the_active_successor() {
    let _runtime_endpoint_lease = reserve_sockets(&[ReservedSocketKind::UdpSocket]);
    let test = distribution_retry_fixture();
    let request = remote_replacement_request(&test.runtime);
    test.listener.reject_next_data_change();
    let release = test.listener.pause_next_data_change();
    let mut reply = std::pin::pin!(test.runtime.change_group_membership(request));
    test.listener.wait_for_data_change_count(2);
    let lineages = test.listener.captured_data_change_lineages();
    let DataChangeLineage::GroupReplacement { migration_id } = lineages[1] else {
        panic!("expected the replacement event");
    };
    assert!(reply.as_mut().now_or_never().is_none());
    assert_committed_replacement(test.store.as_ref(), migration_id);
    assert_eq!(
        load_group_distribution(test.store.as_ref(), migration_id.new_group_id),
        None
    );
    let read_token = test.listener.captured_data_change_read_tokens()[1].clone();
    let row_id = test_row_id(migration_id.new_group_id, docs_dataset_id(), 44_002);
    let update = test.runtime.publish_changes(PublishChangesRequest {
        read_token: read_token.clone(),
        changes: vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! { "title" => "after replacement callback" },
        }],
    });
    let rows = load_persisted_row_slice(
        test.store.as_ref(),
        migration_id.new_group_id,
        &row_id.dataset_id,
        [row_id.row_key],
    );
    assert!(loaded_state_row(&rows, &row_id.row_key).is_none());
    release
        .fulfil(())
        .expect("listener should be awaiting release");
    let failure = membership_operation_failure(
        wait_for_test_reply(reply).expect_err("the local listener should reject replacement"),
    );
    assert!(matches!(
        &failure,
        ChangeGroupMembershipFailure::Listener {
            source: ListenerError::Rejected { .. },
            ..
        }
    ));
    assert_eq!(
        failure.status(),
        MembershipReplacementStatus::Activated { migration_id }
    );
    assert_eq!(
        failure.classification(),
        MEMBERSHIP_CLASSIFICATION
            .with_scope(ErrorScope::ApplicationView)
            .with_resolution(ErrorResolution::Reconcile)
    );
    assert_committed_replacement(test.store.as_ref(), migration_id);
    assert_live_group_lifecycle(
        &test.runtime,
        migration_id.new_group_id,
        &ReplicationGroupLifecycle::Open,
    );
    let published = wait_for_test_reply(update).unwrap();
    assert_ne!(published.read_token, read_token);
    assert_eq!(test.store.batch_stage_requests().len(), 1);
}

#[test]
fn replacement_finishes_after_the_result_observer_is_dropped() {
    let (test, request) = membership_replacement_fixture();
    drop(test.runtime.change_group_membership(request));
    test.listener.wait_for_data_change_count(2);
    let DataChangeLineage::GroupReplacement { migration_id } =
        test.listener.captured_data_change_lineages()[1]
    else {
        panic!("expected the replacement event");
    };
    assert_committed_replacement(test.store.as_ref(), migration_id);
    assert_live_group_lifecycle(
        &test.runtime,
        migration_id.new_group_id,
        &ReplicationGroupLifecycle::Open,
    );
}

/// Load a single-member predecessor group with injectable replacement faults.
fn membership_replacement_fixture() -> (
    RuntimeFixture<FailingStore<SqliteReplicationStore>>,
    ChangeGroupMembershipRequest,
) {
    let member = alice_member();
    let test =
        load_failing_runtime_fixture(app_alice_id(), member.clone(), ApplicationSchemas::EMPTY);
    let group_id = wait_for_test_reply(test.runtime.create_group(CreateGroupRequest {
        members: vec![member],
        ..Default::default()
    }))
    .expect("predecessor creation should succeed");
    (
        test,
        ChangeGroupMembershipRequest {
            group_id,
            ..Default::default()
        },
    )
}

/// Return an operation failure and reject unexpected dispatch failures.
fn membership_operation_failure(error: ChangeGroupMembershipError) -> ChangeGroupMembershipFailure {
    match error {
        ApiError::OperationFailed { source } => source,
        error => panic!("expected an operation failure, got {error:?}"),
    }
}

/// Verify that the store accepted a direction but has not activated the successor.
fn assert_staged_replacement(store: &impl ReplicationStore, migration_id: MigrationId) {
    let [old] = load_persisted_groups(store)
        .try_into()
        .expect("only the predecessor should be active");
    assert_eq!(old.group_id, migration_id.old_group_id);
    assert_eq!(
        old.lifecycle,
        ReplicationGroupLifecycle::ReadOnly {
            successor_group_id: migration_id.new_group_id,
            final_versions: old.version_vector,
        }
    );
    let [pending] = load_pending_group_activations(store)
        .try_into()
        .expect("replacement should be pending");
    assert_eq!(
        pending.key(),
        PendingGroupWorkKey::MigrationProposal { migration_id }
    );
}

/// Verify that the store closed the predecessor and activated the successor.
fn assert_committed_replacement(store: &impl ReplicationStore, migration_id: MigrationId) {
    let old = load_persisted_group(store, migration_id.old_group_id);
    assert_eq!(
        old.lifecycle,
        ReplicationGroupLifecycle::Closed {
            successor_group_id: migration_id.new_group_id,
            final_versions: old.version_vector,
        }
    );
    let new = load_persisted_group(store, migration_id.new_group_id);
    assert_eq!(new.lifecycle, ReplicationGroupLifecycle::Open);
    assert_eq!(load_pending_group_activations(store), []);
}

/// Verify the lifecycle the runtime currently exposes for the addressed group.
fn assert_live_group_lifecycle(
    runtime: &ReplicationRuntime,
    group_id: GroupId,
    expected: &ReplicationGroupLifecycle,
) {
    let groups = runtime
        .group_state()
        .expect("runtime group state should be available");
    let group = groups.group(&group_id).expect("group should be installed");
    assert_eq!(group.lifecycle(), expected);
}

#[test]
fn post_commit_activation_read_failure_faults_runtime_and_requires_restart_resync() {
    let (_endpoint_lease, [alice, bob]) = load_mutually_trusted_runtime_mesh_with_store(
        &[
            (app_alice_id(), alice_member()),
            (app_bob_id(), bob_member()),
        ],
        |store| Arc::new(FailingStore::new(store)),
    );
    alice
        .runtime
        .wait_for_direct_peer_route_for_test(&bob.local_member);
    let dataset_id = docs_dataset_id();
    let row_key = RowKey(Uuid::from_u128(33_001));
    let runtime = &alice.runtime;
    let old_group_id = wait_for_test_reply(runtime.create_group(CreateGroupRequest {
        members: vec![alice.local_member.clone()],
        group_schema: docs_group_schema(),
        ..CreateGroupRequest::default()
    }))
    .expect("initial group creation should succeed");
    let read_token = group_read_token(runtime.as_ref(), old_group_id);
    publish_changes(
        runtime.as_ref(),
        read_token,
        vec![RowMutation::Upsert {
            row_id: RowId::new(old_group_id, dataset_id.clone(), row_key),
            row: crate::row_values! {
                "title" => "survives missed activation event",
            },
        }],
    );
    alice.listener.wait_for_data_change_count(2);
    let release = alice.store.pause_opening_read_failure();
    let mut reply = std::pin::pin!(
        runtime.change_group_membership(ChangeGroupMembershipRequest {
            group_id: old_group_id,
            add_members: HashSet::from([bob.local_member.clone()]),
            ..Default::default()
        })
    );

    bob.listener.wait_for_pending_group_event_count(1);
    let mut events = bob.listener.take_pending_group_events();
    let Some(CapturedPendingGroupEvent::GroupInvitation { invitation, .. }) = events.pop() else {
        panic!("new member should receive a replacement invitation before the provider opens");
    };
    let migration_id = MigrationId {
        old_group_id,
        new_group_id: invitation.group_id,
    };
    assert_eq!(
        invitation.source,
        GroupInvitationSource::Migration { migration_id }
    );
    assert!(reply.as_mut().now_or_never().is_none());
    assert_eq!(alice.listener.captured_data_changes().len(), 2);
    assert_committed_replacement(alice.sqlite_owner.as_ref(), migration_id);
    assert_live_group_lifecycle(
        runtime,
        migration_id.new_group_id,
        &ReplicationGroupLifecycle::Open,
    );
    release.fulfil(()).expect("provider read should be waiting");

    let failure = membership_operation_failure(
        wait_for_test_reply(reply)
            .expect_err("post-commit provider failure should fault the runtime"),
    );
    assert!(matches!(
        &failure,
        ChangeGroupMembershipFailure::ListenerPreparation { source, .. }
            if source.classification() == STORE_UNKNOWN
    ));
    assert_eq!(
        failure.status(),
        MembershipReplacementStatus::Activated { migration_id }
    );
    assert_eq!(
        failure.classification(),
        MEMBERSHIP_CLASSIFICATION
            .with_scope(ErrorScope::Runtime)
            .with_resolution(ErrorResolution::Recreate)
    );

    let successor_row = load_persisted_row_slice(
        alice.sqlite_owner.as_ref(),
        migration_id.new_group_id,
        &dataset_id,
        [row_key],
    );
    assert!(loaded_state_row(&successor_row, &row_key).is_some());
    runtime.wait_for_fault_for_test();
    wait_for_test_reply(runtime.shutdown()).expect("faulted runtime host should shut down");

    let restarted_listener = Arc::new(ListenerStub::default());
    let restarted_builder = runtime_builder(
        app_alice_id(),
        alice.sqlite_owner.clone(),
        restarted_listener.clone(),
    )
    .application_schemas(&TITLE_APPLICATION_SCHEMAS);
    let restarted_runtime = load_runtime(restarted_builder);
    wait_for_group_install(&restarted_runtime, migration_id.new_group_id);
    assert_eq!(restarted_listener.captured_data_changes(), []);
    wait_for_test_reply(restarted_runtime.shutdown()).expect("restarted runtime should shut down");
}

#[test]
fn create_group_rejects_empty_name_after_trimming() {
    let alice_member = alice_member();
    let store = sqlite_store(alice_member.clone());
    let builder = runtime_builder(
        app_alice_id(),
        store.clone(),
        Arc::new(ListenerStub::default()),
    );
    let runtime = load_runtime(builder);

    let error = wait_for_test_reply(runtime.create_group(CreateGroupRequest {
        group_name: Some(" \t ".to_owned()),
        message: None,
        members: vec![alice_member],
        group_schema: GroupSchema::default(),
    }))
    .expect_err("empty-after-trim name should fail");

    let failure = creation_failure(error);
    assert!(matches!(failure, CreateGroupFailure::EmptyGroupName));
    assert_invalid_creation_request(&failure);
    assert_no_group_created(&runtime, store.as_ref());
}

#[test]
fn create_group_default_is_rejected_as_incomplete() {
    let alice_member = alice_member();
    let store = sqlite_store(alice_member.clone());
    let builder = runtime_builder(
        app_alice_id(),
        store.clone(),
        Arc::new(ListenerStub::default()),
    );
    let runtime = load_runtime(builder);

    let error = wait_for_test_reply(runtime.create_group(CreateGroupRequest::default()))
        .expect_err("default request should be incomplete");
    let failure = creation_failure(error);
    assert!(matches!(
        &failure,
        CreateGroupFailure::CreatorNotInMembers { creator } if creator == &alice_member
    ));
    assert_invalid_creation_request(&failure);
    assert_no_group_created(&runtime, store.as_ref());
}

#[test]
fn create_group_rejects_duplicate_members() {
    let fixture = load_runtime_fixture(app_alice_id(), alice_member(), ApplicationSchemas::EMPTY);
    let member = fixture.local_member.clone();
    let error = wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
        members: vec![member.clone(), member.clone()],
        ..Default::default()
    }))
    .expect_err("duplicate members should be rejected");
    let failure = creation_failure(error);
    assert!(matches!(&failure, CreateGroupFailure::InvalidMembers {
        source: GroupMembersError::DuplicateMember { member: duplicate },
    } if duplicate == &member));
    assert_invalid_creation_request(&failure);
    assert_no_group_created(&fixture.runtime, fixture.store.as_ref());
}

fn assert_invalid_creation_request(failure: &CreateGroupFailure) {
    assert_eq!(failure.status(), GroupCreationStatus::NotCreated);
    assert_eq!(
        failure.classification(),
        CREATE_GROUP_CLASSIFICATION
            .with_scope(ErrorScope::Request)
            .with_class(ErrorClass::InvalidRequest)
            .with_resolution(ErrorResolution::CorrectRequest)
    );
}

#[test]
fn pending_group_decisions_expose_the_setup_author_live_and_on_startup() {
    let author = alice_member();
    let recipient = bob_member();
    let old_members = vec![author.clone(), recipient.clone()];
    let proposed_members = vec![author.clone(), recipient.clone(), carol_member()];
    let members = GroupMembers::from_ordered_members(proposed_members.clone())
        .expect("proposed members should be valid");
    let migration_id = runtime_test_migration_id();
    let invitation_migration_id = MigrationId {
        old_group_id: migration_id.old_group_id,
        new_group_id: GroupId(Uuid::from_u128(70_003)),
    };
    let decisions = [
        PendingGroupDecisionRecord::GroupInvitation(GroupInvitation::new_creation(
            GroupId(Uuid::from_u128(70_004)),
            proposed_members.clone(),
            GroupSchema::default(),
            InitialSnapshot::Empty,
            None,
            None,
        )),
        PendingGroupDecisionRecord::GroupInvitation(GroupInvitation::new_migration(
            invitation_migration_id,
            proposed_members.clone(),
            GroupSchema::default(),
            InitialSnapshot::Empty,
            None,
            None,
        )),
        migration_proposal_decision(
            migration_id.old_group_id,
            migration_id.new_group_id,
            proposed_members,
        ),
    ];

    for decision in decisions {
        let store = sqlite_store(recipient.clone());
        provision_test_security(store.as_ref(), &recipient, [author.clone()]);
        let listener = Arc::new(ListenerStub::default());
        let runtime = load_runtime(runtime_builder(
            app_bob_id(),
            store.clone(),
            listener.clone(),
        ));
        if matches!(decision, PendingGroupDecisionRecord::MigrationProposal(_)) {
            let predecessor = GroupMembers::from_ordered_members(old_members.clone())
                .expect("predecessor members should be valid");
            runtime
                .install_group_for_test(migration_id.old_group_id, predecessor)
                .expect("predecessor should install");
        }
        let key = decision.key();
        let setup = prepare_group_setup_for_members(key.group_id(), &author, &members);
        runtime
            .apply_pending_group_for_test(author.clone(), decision, setup)
            .expect("pending decision should reach the runtime");
        assert_pending_group_event_author(&listener, key, &author);
        wait_for_test_reply(runtime.shutdown()).expect("first runtime should shut down");

        let listener = Arc::new(ListenerStub::default());
        let restarted = load_runtime(runtime_builder(
            app_bob_id(),
            store.clone(),
            listener.clone(),
        ));
        assert_pending_group_event_author(&listener, key, &author);
        wait_for_test_reply(restarted.shutdown()).expect("restarted runtime should shut down");
    }
}

/// Checks the author and decision key on the single event delivered to the listener.
fn assert_pending_group_event_author(
    listener: &ListenerStub,
    expected_key: PendingGroupWorkKey,
    expected_author: &MemberIdentity,
) {
    listener.wait_for_pending_group_event_count(1);
    let [event] = listener
        .take_pending_group_events()
        .try_into()
        .unwrap_or_else(|_| panic!("expected one pending decision event"));
    let actual_key = match event {
        CapturedPendingGroupEvent::GroupInvitation { invitation, .. } => {
            assert_eq!(invitation.author(), Some(expected_author));
            PendingGroupWorkKey::GroupInvitation {
                group_id: invitation.group_id,
                source: invitation.source,
            }
        }
        CapturedPendingGroupEvent::MigrationProposal { proposal, .. } => {
            assert_eq!(proposal.author(), Some(expected_author));
            PendingGroupWorkKey::MigrationProposal {
                migration_id: proposal.migration_id,
            }
        }
    };
    assert_eq!(actual_key, expected_key);
}

#[test]
fn runtime_replays_pending_group_decisions_and_persists_responses_on_startup() {
    let store = sqlite_store(alice_member());
    let invited_group_id = GroupId(Uuid::from_u128(60_101));
    store_pending_group_decision(
        store.as_ref(),
        runtime_test_invitation_decision(invited_group_id),
    );
    persist_group_membership_for_member(
        store.as_ref(),
        runtime_test_migration_id().old_group_id,
        vec![alice_member(), bob_member()],
        0,
    );
    store_pending_group_decision(store.as_ref(), runtime_test_migration_proposal_decision());
    let listener = Arc::new(ListenerStub::default());

    let builder = runtime_builder(app_alice_id(), store.clone(), listener.clone());
    let runtime = load_runtime(builder);

    listener.wait_for_pending_group_event_count(2);
    let events = listener.take_pending_group_events();
    assert_eq!(events.len(), 2);
    let mut accepted_invitation = false;
    let mut rejected_migration = false;
    for event in events {
        match event {
            CapturedPendingGroupEvent::GroupInvitation {
                invitation,
                respond,
            } => {
                assert_eq!(invitation.group_id, invited_group_id);
                assert_eq!(invitation.source, GroupInvitationSource::Creation);
                assert_eq!(
                    invitation.proposed_members,
                    vec![alice_member(), bob_member()]
                );
                wait_for_test_reply(respond.accept()).expect("invitation accept should persist");
                accepted_invitation = true;
            }
            CapturedPendingGroupEvent::MigrationProposal { proposal, respond } => {
                assert_eq!(proposal.migration_id, runtime_test_migration_id());
                assert_eq!(
                    proposal.proposed_members,
                    vec![alice_member(), bob_member(), carol_member()]
                );
                wait_for_test_reply(respond.reject(RejectionReason::UserDenied))
                    .expect("migration rejection should persist");
                rejected_migration = true;
            }
        }
    }
    assert!(accepted_invitation);
    assert!(rejected_migration);
    assert_eq!(
        listener.captured_data_change_lineages(),
        vec![DataChangeLineage::GroupIntroduced],
    );
    assert!(
        load_group_material(store.as_ref(), runtime_test_migration_id().new_group_id).is_none()
    );
    assert!(load_pending_group_decisions(store.as_ref()).is_empty());
    assert!(load_pending_group_activations(store.as_ref()).is_empty());
    assert_eq!(
        load_persisted_group(store.as_ref(), invited_group_id).group_id,
        invited_group_id
    );
    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");

    assert_no_group_work_after_restart(&store, ReplicationConfig::default(), invited_group_id);
}

#[test]
fn runtime_groups_competing_migration_proposals_and_activates_only_the_selected_target() {
    for member_added in [PolicyDecision::AutoAccept, PolicyDecision::AskListener] {
        assert_competitors_require_manual_selection(member_added);
    }
}

/// Check that both automatic and manual candidates wait for one explicit selection.
fn assert_competitors_require_manual_selection(member_added: PolicyDecision) {
    let store = sqlite_store(alice_member());
    let old_group_id = GroupId(Uuid::from_u128(60_120));
    let selected_group_id = GroupId(Uuid::from_u128(60_121));
    let competing_group_id = GroupId(Uuid::from_u128(60_122));
    let other_group_id = GroupId(Uuid::from_u128(60_125));
    let rejected_group_id = GroupId(Uuid::from_u128(60_126));
    persist_group_in_store(
        store.as_ref(),
        inactive_group_record(
            old_group_id,
            vec![alice_member(), bob_member()],
            GroupSchema::default(),
        ),
    );
    for (target, members) in [
        (selected_group_id, vec![alice_member(), bob_member()]),
        (
            competing_group_id,
            vec![alice_member(), bob_member(), carol_member()],
        ),
        (
            other_group_id,
            vec![alice_member(), bob_member(), carol_member()],
        ),
        (rejected_group_id, vec![alice_member()]),
    ] {
        store_pending_group_decision(
            store.as_ref(),
            migration_proposal_decision(old_group_id, target, members),
        );
    }
    let listener = Arc::new(ListenerStub::default());
    let config = ReplicationConfig {
        group_migration_policy: GroupMigrationPolicy {
            member_added,
            member_removed: PolicyDecision::AutoReject,
            ..Default::default()
        },
        ..Default::default()
    };
    let builder = runtime_builder(app_alice_id(), store.clone(), listener.clone()).config(config);
    let runtime = load_runtime(builder);

    listener.wait_for_pending_group_event_count(3);
    assert_eq!(listener.migration_proposal_event_sizes(), vec![3]);
    let mut responders: HashMap<_, _> = listener
        .take_pending_group_events()
        .into_iter()
        .map(|event| match event {
            CapturedPendingGroupEvent::MigrationProposal { proposal, respond } => {
                (proposal.migration_id.new_group_id, respond)
            }
            CapturedPendingGroupEvent::GroupInvitation { .. } => {
                panic!("expected migration proposal event")
            }
        })
        .collect();
    assert!(!responders.contains_key(&rejected_group_id));
    assert!(load_group_material(store.as_ref(), rejected_group_id).is_none());
    assert_eq!(load_pending_group_decisions(store.as_ref()).len(), 3);
    assert_eq!(load_pending_group_activations(store.as_ref()), []);
    assert_eq!(listener.captured_data_changes(), []);
    let selected = responders
        .remove(&selected_group_id)
        .expect("selected migration proposal should be exposed");
    wait_for_test_reply(selected.accept()).expect("selected migration should activate");
    for (new_group_id, respond) in responders {
        let response = if new_group_id == competing_group_id {
            respond.reject(RejectionReason::UserDenied)
        } else {
            respond.accept()
        };
        let error = wait_for_test_reply(response).expect_err("competing work is already resolved");
        let key = PendingGroupWorkKey::MigrationProposal {
            migration_id: MigrationId {
                old_group_id,
                new_group_id,
            },
        };
        assert_already_resolved(&error, key);
        assert!(load_group_material(store.as_ref(), new_group_id).is_none());
    }
    assert_eq!(listener.captured_data_changes().len(), 1);

    assert_eq!(load_pending_group_decisions(store.as_ref()), []);
    assert_eq!(load_pending_group_activations(store.as_ref()), []);
    assert_selected_migration_lifecycle(
        runtime.as_ref(),
        store.as_ref(),
        old_group_id,
        selected_group_id,
        competing_group_id,
    );
    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
}

/// Check the stored and published group lifecycle after resolving competing proposals.
fn assert_selected_migration_lifecycle(
    runtime: &ReplicationRuntime,
    store: &dyn ReplicationStore,
    old_group_id: GroupId,
    selected_group_id: GroupId,
    competing_group_id: GroupId,
) {
    let expected_predecessor = ReplicationGroupLifecycle::Closed {
        successor_group_id: selected_group_id,
        final_versions: VersionVector::initial(
            NonZeroUsize::new(2).expect("two old-group members"),
        ),
    };
    assert_eq!(
        load_persisted_group(store, old_group_id).lifecycle,
        expected_predecessor
    );
    assert_eq!(
        load_persisted_group(store, selected_group_id).lifecycle,
        ReplicationGroupLifecycle::Open
    );
    let group_state = runtime
        .group_state()
        .expect("activated group state should be available");
    assert_eq!(
        group_state
            .group(&old_group_id)
            .map(ReplicationGroupView::lifecycle),
        Some(&expected_predecessor)
    );
    assert_eq!(
        group_state
            .group(&selected_group_id)
            .expect("selected target should be visible")
            .lifecycle(),
        &ReplicationGroupLifecycle::Open
    );
    assert_eq!(
        group_state
            .readable_groups()
            .map(ReplicationGroupView::group_id)
            .collect::<HashSet<_>>(),
        HashSet::from([selected_group_id])
    );
    assert!(group_state.group(&competing_group_id).is_none());
}

#[test]
fn startup_applies_changed_invitation_policy_and_resumes_accepted_work_in_order() {
    assert_changed_invitation_policy(PolicyDecision::AutoAccept, PolicyDecision::AutoReject);
    assert_changed_invitation_policy(PolicyDecision::AutoReject, PolicyDecision::AutoAccept);
}

/// Check policy selection for both invitation sources while accepted work resumes independently.
fn assert_changed_invitation_policy(
    creation: PolicyDecision,
    migration_added_member: PolicyDecision,
) {
    let store = sqlite_store(alice_member());
    let already_accepted = GroupId(Uuid::from_u128(60_140));
    let from_creation = GroupId(Uuid::from_u128(60_141));
    let pending_migration = MigrationId {
        old_group_id: GroupId(Uuid::from_u128(60_143)),
        new_group_id: GroupId(Uuid::from_u128(60_142)),
    };
    let accepted_migration = MigrationId {
        old_group_id: GroupId(Uuid::from_u128(60_144)),
        new_group_id: already_accepted,
    };
    store_pending_group_decision(
        store.as_ref(),
        runtime_test_invitation_decision(from_creation),
    );
    store_pending_group_decision(
        store.as_ref(),
        PendingGroupDecisionRecord::GroupInvitation(startup_migration_invitation(
            pending_migration,
        )),
    );
    let migration_event_sizes = start_and_shutdown_with_pending_group_events(&store, 2);
    assert_eq!(migration_event_sizes, [0usize; 0]);

    store_pending_group_activation(
        store.as_ref(),
        PendingGroupActivationRecord::GroupInvitation(startup_migration_invitation(
            accepted_migration,
        )),
    );
    let config = ReplicationConfig {
        group_invitation_policy: GroupInvitationPolicy {
            creation,
            migration_added_member,
        },
        ..Default::default()
    };
    let listener = Arc::new(ListenerStub::default());
    let builder =
        runtime_builder(app_alice_id(), store.clone(), listener.clone()).config(config.clone());
    let (restarted, tokens) = assert_startup_activations_wait_for_each_callback(
        builder,
        listener.as_ref(),
        store.as_ref(),
    );
    let (activated_group, rejected_group, lineage) = if creation == PolicyDecision::AutoAccept {
        (
            from_creation,
            pending_migration.new_group_id,
            DataChangeLineage::GroupIntroduced,
        )
    } else {
        (
            pending_migration.new_group_id,
            from_creation,
            DataChangeLineage::GroupReplacement {
                migration_id: pending_migration,
            },
        )
    };
    let expected = HashMap::from([
        (
            already_accepted,
            (
                group_read_token(restarted.as_ref(), already_accepted),
                DataChangeLineage::GroupReplacement {
                    migration_id: accepted_migration,
                },
            ),
        ),
        (
            activated_group,
            (
                group_read_token(restarted.as_ref(), activated_group),
                lineage,
            ),
        ),
    ]);
    let lineages = listener.captured_data_change_lineages();
    assert_eq!(lineages.len(), tokens.len());
    let observed: HashMap<_, _> = tokens
        .into_iter()
        .zip(lineages)
        .map(|(token, lineage)| (token.group_id(), (token, lineage)))
        .collect();
    assert_eq!(observed, expected);
    assert!(listener.take_pending_group_events().is_empty());
    assert_eq!(load_pending_group_decisions(store.as_ref()), []);
    assert_eq!(load_pending_group_activations(store.as_ref()), []);
    assert!(load_group_material(store.as_ref(), rejected_group).is_none());
    wait_for_test_reply(restarted.shutdown()).expect("restarted runtime should shut down");

    assert_no_group_work_after_restart(&store, config, activated_group);
}

/// Check that the second activation stays pending while the first callback is paused.
fn assert_startup_activations_wait_for_each_callback(
    builder: ReplicationRuntimeBuilder,
    listener: &ListenerStub,
    store: &dyn ReplicationStore,
) -> (Arc<ReplicationRuntime>, Vec<GroupReadToken>) {
    let (runtime, first_tokens, pending_when_paused) = std::thread::scope(|scope| {
        let release = listener.pause_next_data_change();
        let start = scope.spawn(|| load_runtime(builder));
        listener.wait_for_data_change_count(1);
        let tokens = listener.captured_data_change_read_tokens();
        let pending = load_pending_group_activations(store);
        release
            .fulfil(())
            .expect("first activation callback should resume");
        (
            start.join().expect("runtime should restart"),
            tokens,
            pending,
        )
    });
    listener.wait_for_data_change_count(2);
    assert_eq!(first_tokens.len(), 1);
    assert_eq!(pending_when_paused.len(), 1);
    let tokens = listener.captured_data_change_read_tokens();
    assert_eq!(tokens.len(), 2);
    assert_eq!(tokens[0], first_tokens[0]);
    assert_eq!(
        tokens[1].group_id(),
        pending_when_paused[0].key().group_id()
    );
    (runtime, tokens)
}

/// Build an invitation for a new member who does not host the old group.
fn startup_migration_invitation(migration_id: MigrationId) -> GroupInvitation {
    GroupInvitation::new_migration(
        migration_id,
        vec![alice_member(), bob_member()],
        GroupSchema::default(),
        InitialSnapshot::Empty,
        None,
        None,
    )
}

#[test]
fn startup_accepts_the_only_migration_left_after_policy_rejection() {
    let store = sqlite_store(alice_member());
    let old_group_id = GroupId(Uuid::from_u128(60_145));
    let accepted_group_id = GroupId(Uuid::from_u128(60_146));
    let rejected_group_id = GroupId(Uuid::from_u128(60_147));
    persist_group_membership_for_member(
        store.as_ref(),
        old_group_id,
        vec![alice_member(), bob_member()],
        0,
    );
    let accepted = migration_proposal_decision(
        old_group_id,
        accepted_group_id,
        vec![bob_member(), alice_member(), carol_member()],
    );
    let rejected =
        migration_proposal_decision(old_group_id, rejected_group_id, vec![alice_member()]);
    store_pending_group_decision(store.as_ref(), accepted);
    store_pending_group_decision(store.as_ref(), rejected);
    let migration_event_sizes = start_and_shutdown_with_pending_group_events(&store, 2);
    assert_eq!(migration_event_sizes, vec![2]);

    let config = ReplicationConfig {
        group_migration_policy: GroupMigrationPolicy {
            member_added: PolicyDecision::AutoAccept,
            member_removed: PolicyDecision::AutoReject,
            ..Default::default()
        },
        ..Default::default()
    };
    let listener = Arc::new(ListenerStub::default());
    let builder =
        runtime_builder(app_alice_id(), store.clone(), listener.clone()).config(config.clone());
    let restarted = load_runtime(builder);
    listener.wait_for_data_change_count(1);
    assert_eq!(
        listener.captured_data_change_lineages(),
        vec![DataChangeLineage::GroupReplacement {
            migration_id: MigrationId {
                old_group_id,
                new_group_id: accepted_group_id,
            },
        }]
    );
    assert!(matches!(
        load_persisted_group(store.as_ref(), old_group_id).lifecycle,
        ReplicationGroupLifecycle::Closed { successor_group_id, .. }
            if successor_group_id == accepted_group_id
    ));
    assert_eq!(
        load_persisted_group(store.as_ref(), accepted_group_id).lifecycle,
        ReplicationGroupLifecycle::Open
    );
    assert!(listener.take_pending_group_events().is_empty());
    assert!(load_group_material(store.as_ref(), rejected_group_id).is_none());
    assert_eq!(load_pending_group_decisions(store.as_ref()), []);
    assert_eq!(load_pending_group_activations(store.as_ref()), []);
    wait_for_test_reply(restarted.shutdown()).expect("restarted runtime should shut down");

    assert_no_group_work_after_restart(&store, config, accepted_group_id);
}

/// Start with the default policy, check the number of pending decisions and shut down.
///
/// The returned values count the candidates in each migration proposal event.
fn start_and_shutdown_with_pending_group_events(
    store: &TestSqliteStore,
    count: usize,
) -> Vec<usize> {
    let listener = Arc::new(ListenerStub::default());
    let runtime = load_runtime(runtime_builder(
        app_alice_id(),
        Arc::clone(store),
        listener.clone(),
    ));
    listener.wait_for_pending_group_event_count(count);
    wait_for_test_reply(runtime.shutdown()).expect("first runtime should shut down");
    assert_eq!(listener.take_pending_group_events().len(), count);
    listener.migration_proposal_event_sizes()
}

/// Check that a later start neither reopens decisions nor repeats activation notifications.
fn assert_no_group_work_after_restart(
    store: &TestSqliteStore,
    config: ReplicationConfig,
    active_group_id: GroupId,
) {
    let listener = Arc::new(ListenerStub::default());
    let builder =
        runtime_builder(app_alice_id(), Arc::clone(store), listener.clone()).config(config);
    let restarted = load_runtime(builder);
    let _barrier = restarted.group_read_token_for_test(active_group_id);
    assert!(listener.take_pending_group_events().is_empty());
    assert_eq!(listener.captured_data_changes(), []);
    assert_eq!(load_pending_group_decisions(store.as_ref()), []);
    assert_eq!(load_pending_group_activations(store.as_ref()), []);
    wait_for_test_reply(restarted.shutdown()).expect("restarted runtime should shut down");
}

#[test]
fn auto_accept_commit_failure_restarts_from_activation_instead_of_listener_decision() {
    let alice_member = alice_member();
    let bob_member = bob_member();
    let alice_store = sqlite_store(alice_member.clone());
    let bob_sqlite_store = sqlite_store(bob_member.clone());
    provision_test_security(alice_store.as_ref(), &alice_member, [bob_member.clone()]);
    provision_test_security(
        bob_sqlite_store.as_ref(),
        &bob_member,
        [alice_member.clone()],
    );
    let bob_store = Arc::new(FailingStore::new(bob_sqlite_store.clone()));
    let alice_listener = Arc::new(ListenerStub::default());
    let bob_listener = Arc::new(ListenerStub::default());
    let alice_builder =
        runtime_builder(app_alice_id(), alice_store.clone(), alice_listener.clone());
    let alice_runtime = load_runtime(alice_builder);
    let auto_accept_config = ReplicationConfig {
        group_invitation_policy: GroupInvitationPolicy {
            creation: PolicyDecision::AutoAccept,
            ..GroupInvitationPolicy::default()
        },
        ..ReplicationConfig::default()
    };
    let bob_builder = runtime_builder(app_bob_id(), bob_store.clone(), bob_listener)
        .config(auto_accept_config.clone());
    let bob_runtime = load_runtime(bob_builder);
    publish_direct_peer_routes(&alice_runtime, &alice_member, &bob_runtime, &bob_member);
    bob_store.fail_after_next_pending_group_commit();

    let group_id = wait_for_test_reply(alice_runtime.create_group(CreateGroupRequest {
        members: vec![alice_member, bob_member],
        group_schema: GroupSchema::default(),
        ..Default::default()
    }))
    .expect("group creation should succeed locally");
    eventually(
        TEST_WAIT_TIMEOUT,
        || !load_pending_group_activations(bob_sqlite_store.as_ref()).is_empty(),
        "auto-accepted work should commit as activation before the injected failure",
    );
    assert!(load_pending_group_decisions(bob_sqlite_store.as_ref()).is_empty());
    assert!(
        load_persisted_groups(bob_sqlite_store.as_ref()).is_empty(),
        "the injected post-commit failure must prevent immediate activation"
    );

    wait_for_test_reply(bob_runtime.shutdown())
        .expect("runtime host should shut down after the induced component fault");
    let restarted_listener = Arc::new(ListenerStub::default());
    let restarted_builder = runtime_builder(
        app_bob_id(),
        bob_sqlite_store.clone(),
        restarted_listener.clone(),
    )
    .config(auto_accept_config);
    let restarted_runtime = load_runtime(restarted_builder);

    eventually(
        TEST_WAIT_TIMEOUT,
        || {
            restarted_runtime
                .membership_snapshot_for_test()
                .contains_group(&group_id)
        },
        "startup should resume the committed auto-accept activation",
    );
    assert!(restarted_listener.take_pending_group_events().is_empty());
    assert!(load_pending_group_activations(bob_sqlite_store.as_ref()).is_empty());
    restarted_listener.wait_for_data_change_count(1);
    assert_eq!(
        restarted_listener.captured_data_change_lineages(),
        vec![DataChangeLineage::GroupIntroduced]
    );
    assert_eq!(
        restarted_listener.captured_data_changes(),
        vec![CapturedDataChange { rows: Vec::new() }]
    );
    assert_eq!(
        restarted_listener.captured_data_change_read_tokens(),
        vec![group_read_token(restarted_runtime.as_ref(), group_id)]
    );
    wait_for_test_reply(restarted_runtime.shutdown()).expect("restarted runtime should shut down");
    wait_for_test_reply(alice_runtime.shutdown()).expect("alice runtime should shut down");
}

#[test]
fn failed_auto_accepted_migration_activation_keeps_published_source_read_only() {
    let alice_member = alice_member();
    let bob_member = bob_member();
    let old_group_id = GroupId(Uuid::from_u128(60_123));
    let new_group_id = GroupId(Uuid::from_u128(60_124));
    let members =
        GroupMembers::from_ordered_members(vec![alice_member.clone(), bob_member.clone()])
            .expect("group members should build");
    let group_setup = prepare_group_setup_for_members(new_group_id, &alice_member, &members);
    let sqlite_store = sqlite_store(bob_member.clone());
    provision_test_security(sqlite_store.as_ref(), &bob_member, [alice_member.clone()]);
    let store = Arc::new(FailingStore::new(sqlite_store.clone()));
    let builder = runtime_builder(
        app_bob_id(),
        store.clone(),
        Arc::new(ListenerStub::default()),
    );
    let runtime = load_runtime(builder);
    runtime
        .install_group_for_test(old_group_id, members.clone())
        .expect("source group should install");
    let final_versions = load_persisted_group(sqlite_store.as_ref(), old_group_id).version_vector;
    let proposal = MigrationProposal {
        migration_id: MigrationId {
            old_group_id,
            new_group_id,
        },
        final_versions: final_versions.clone(),
        proposed_members: members.ordered_members(),
        group_schema: GroupSchema::default(),
        initial_snapshot: InitialSnapshot::Empty,
        group_name: Some("replacement".to_owned()),
        message: None,
    };
    store.fail_next_activate_replication_group();

    runtime
        .apply_pending_group_for_test(
            alice_member,
            PendingGroupDecisionRecord::MigrationProposal(proposal),
            group_setup,
        )
        .expect_err("target activation should fail after acceptance commits");

    let expected_lifecycle = ReplicationGroupLifecycle::ReadOnly {
        successor_group_id: new_group_id,
        final_versions,
    };
    assert_eq!(
        load_persisted_group(sqlite_store.as_ref(), old_group_id).lifecycle,
        expected_lifecycle
    );
    let group_state = runtime
        .group_state()
        .expect("accepted source lifecycle should remain available");
    assert_eq!(
        group_state
            .group(&old_group_id)
            .expect("source group should remain published")
            .lifecycle(),
        &expected_lifecycle
    );
    assert!(group_state.group(&new_group_id).is_none());
    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
}

/// Build enough activation rows to cross one provider batch boundary.
fn batched_activation_snapshot(
    group_id: GroupId,
    dataset_id: &DatasetId,
) -> (InitialSnapshot, Vec<CapturedRowChange>, RowKey) {
    let mut initial_rows = Vec::with_capacity(129);
    let mut expected_rows = Vec::with_capacity(129);
    for offset in 0_u128..129 {
        let row_key = RowKey(Uuid::from_u128(60_106 + offset));
        let title = format!("activated row {offset}");
        initial_rows.push(InitialValueRow {
            row_key,
            row: title_row_values(&title),
        });
        expected_rows.push(CapturedRowChange::Upsert {
            row_id: RowId {
                group_id,
                dataset_id: dataset_id.clone(),
                row_key,
            },
            title,
        });
    }
    let first_row_key = initial_rows[0].row_key;
    let snapshot = InitialSnapshot::Inline(InitialGroupValueRows {
        datasets: vec![InitialDatasetValueRows {
            dataset_id: dataset_id.clone(),
            rows: initial_rows,
        }],
    });
    (snapshot, expected_rows, first_row_key)
}

#[test]
fn runtime_resumes_pending_group_activation_with_bounded_batches_and_group_read_token() {
    let alice_member = alice_member();
    let bob_member = bob_member();
    let dataset_id = docs_dataset_id();
    let group_id = GroupId(Uuid::from_u128(60_105));
    let unrelated_group_id = GroupId(Uuid::from_u128(60_104));
    let (initial_snapshot, expected_rows, first_row_key) =
        batched_activation_snapshot(group_id, &dataset_id);
    let store = sqlite_store(alice_member.clone());
    let members = vec![bob_member.clone(), alice_member.clone()];
    let member_count = NonZeroUsize::new(members.len()).expect("group should have members");
    let mut unrelated_versions = VersionVector::initial(member_count);
    unrelated_versions.increment_at(0);
    persist_group_in_store(
        store.as_ref(),
        ReplicationGroupRecord {
            group_id: unrelated_group_id,
            member_keys: test_group_member_keys([alice_member, bob_member]),
            local_member_index: MemberIndex::new(0),
            group_schema: docs_group_schema(),
            version_vector: unrelated_versions.clone(),
            lifecycle: ReplicationGroupLifecycle::Open,
            security_material: current_slice_placeholder_group_security_material(
                unrelated_group_id,
            ),
            ..Default::default()
        },
    );
    store_inactive_group_material(
        store.as_ref(),
        ReplicationGroupRecord {
            group_id,
            member_keys: test_group_member_keys(members.clone()),
            local_member_index: MemberIndex::new(1),
            group_schema: docs_group_schema(),
            version_vector: VersionVector::initial(member_count),
            lifecycle: ReplicationGroupLifecycle::Open,
            security_material: current_slice_placeholder_group_security_material(group_id),
            ..Default::default()
        },
    );
    store_pending_group_activation(
        store.as_ref(),
        PendingGroupActivationRecord::GroupInvitation(GroupInvitation::new_creation(
            group_id,
            members,
            docs_group_schema(),
            initial_snapshot,
            None,
            None,
        )),
    );
    let listener = Arc::new(ListenerStub::default());
    let observed_store = Arc::new(FailingStore::new(store.clone()));
    let builder = runtime_builder(app_alice_id(), observed_store.clone(), listener.clone());
    let runtime = load_runtime(builder);

    listener.wait_for_data_change_count(1);
    assert_eq!(
        listener.captured_data_changes(),
        vec![CapturedDataChange {
            rows: expected_rows,
        }]
    );
    assert_eq!(
        listener.captured_data_change_batch_sizes(),
        vec![vec![128, 1]]
    );
    let stored_rows =
        load_persisted_row_slice(store.as_ref(), group_id, &dataset_id, [first_row_key]);
    let stored_row =
        loaded_state_row(&stored_rows, &first_row_key).expect("activated row should persist");
    assert_eq!(
        stored_row.metadata().created_by,
        Some(UpdateId::INITIAL_STATE_ORIGIN)
    );
    assert_eq!(
        listener.captured_data_change_lineages(),
        vec![DataChangeLineage::GroupIntroduced]
    );
    let read_tokens = listener.captured_data_change_read_tokens();
    let activation_read_token = read_tokens
        .last()
        .expect("activation event should carry a read token");
    assert_eq!(activation_read_token.group_id(), group_id);
    assert_eq!(
        activation_read_token.version(),
        &VersionVector::initial(member_count)
    );
    assert!(load_pending_group_activations(store.as_ref()).is_empty());
    assert!(load_group_material(store.as_ref(), group_id).is_some());
    assert_remote_activation_open(&runtime, store.as_ref(), group_id);
    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
    assert_eq!(observed_store.batch_stage_requests(), []);
}

#[test]
fn runtime_resumes_pending_migration_proposal_activation() {
    let alice_member = alice_member();
    let bob_member = bob_member();
    let dataset_id = docs_dataset_id();
    let migration_id = MigrationId {
        old_group_id: GroupId(Uuid::from_u128(60_111)),
        new_group_id: GroupId(Uuid::from_u128(60_112)),
    };
    let row_key = RowKey(Uuid::from_u128(60_113));
    let store = sqlite_store(alice_member.clone());
    let members = vec![alice_member.clone(), bob_member.clone()];
    let final_versions = VersionVector::Full(PureVersionVector::from([4, 0]));
    persist_group_in_store(
        store.as_ref(),
        ReplicationGroupRecord {
            group_id: migration_id.old_group_id,
            member_keys: test_group_member_keys(members.clone()),
            local_member_index: MemberIndex::new(0),
            group_schema: docs_group_schema(),
            version_vector: VersionVector::initial(NonZeroUsize::new(2).unwrap()),
            lifecycle: ReplicationGroupLifecycle::ReadOnly {
                successor_group_id: migration_id.new_group_id,
                final_versions: final_versions.clone(),
            },
            security_material: current_slice_placeholder_group_security_material(
                migration_id.old_group_id,
            ),
            ..Default::default()
        },
    );
    store_pending_group_activation(
        store.as_ref(),
        PendingGroupActivationRecord::MigrationProposal(MigrationProposal {
            migration_id,
            final_versions,
            proposed_members: vec![bob_member, alice_member],
            group_schema: docs_group_schema(),
            initial_snapshot: one_title_row_snapshot(
                dataset_id.clone(),
                row_key,
                "migration resumed on startup",
            ),
            group_name: None,
            message: None,
        }),
    );
    let listener = Arc::new(ListenerStub::default());
    let observed_store = Arc::new(FailingStore::new(store.clone()));
    let builder = runtime_builder(app_alice_id(), observed_store.clone(), listener.clone());
    let runtime = load_runtime(builder);

    listener.wait_for_data_change_count(1);
    assert_eq!(
        listener.captured_data_changes(),
        vec![CapturedDataChange {
            rows: vec![CapturedRowChange::Upsert {
                row_id: RowId {
                    group_id: migration_id.new_group_id,
                    dataset_id,
                    row_key,
                },
                title: "migration resumed on startup".to_owned(),
            }],
        }]
    );
    assert_eq!(
        listener.captured_data_change_lineages(),
        vec![DataChangeLineage::GroupReplacement { migration_id }]
    );
    assert!(listener.take_pending_group_events().is_empty());
    assert!(load_pending_group_activations(store.as_ref()).is_empty());
    assert_remote_activation_open(&runtime, store.as_ref(), migration_id.new_group_id);
    assert!(matches!(
        load_persisted_group(store.as_ref(), migration_id.old_group_id).lifecycle,
        ReplicationGroupLifecycle::Closed {
            successor_group_id,
            ..
        } if successor_group_id == migration_id.new_group_id
    ));
    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
    assert_eq!(observed_store.batch_stage_requests(), []);
}

/// Check that a setup authored by another member opens without outgoing work.
fn assert_remote_activation_open(
    runtime: &ReplicationRuntime,
    store: &impl ReplicationStore,
    group_id: GroupId,
) {
    let activated = load_persisted_group(store, group_id);
    assert_eq!(activated.local_member_index, MemberIndex::new(1));
    assert_eq!(activated.lifecycle, ReplicationGroupLifecycle::Open);
    assert_eq!(load_group_distribution(store, group_id), None);
    assert_live_group_lifecycle(runtime, group_id, &ReplicationGroupLifecycle::Open);
}

#[test]
fn runtime_keeps_inactive_group_material_hidden_without_accepted_work() {
    let alice_member_id = alice_member();
    let bob_member_id = bob_member();
    let group_id = GroupId(Uuid::from_u128(60_107));
    let store = sqlite_store(alice_member_id.clone());
    store_inactive_group_material(
        store.as_ref(),
        inactive_group_record(
            group_id,
            vec![alice_member_id, bob_member_id],
            GroupSchema::default(),
        ),
    );
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_alice_id(), store.clone(), listener.clone());
    let runtime = load_runtime(builder);

    assert!(load_persisted_groups(store.as_ref()).is_empty());
    assert!(load_group_material(store.as_ref(), group_id).is_some());
    assert!(listener.captured_data_changes().is_empty());
    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
}

#[test]
fn runtime_accepts_replayed_invitation_with_stored_group_material() {
    let alice_member = alice_member();
    let bob_member = bob_member();
    let dataset_id = docs_dataset_id();
    let group_id = GroupId(Uuid::from_u128(60_108));
    let row_key = RowKey(Uuid::from_u128(60_109));
    let store = sqlite_store(alice_member.clone());
    let members = vec![alice_member.clone(), bob_member.clone()];
    let mut inactive_group = inactive_group_record(group_id, members.clone(), docs_group_schema());
    inactive_group.group_name = Some("stored name".to_owned());
    store_inactive_group_material(store.as_ref(), inactive_group);
    store_pending_group_decision(
        store.as_ref(),
        PendingGroupDecisionRecord::GroupInvitation(GroupInvitation::new_creation(
            group_id,
            members,
            docs_group_schema(),
            InitialSnapshot::Inline(InitialGroupValueRows {
                datasets: vec![InitialDatasetValueRows {
                    dataset_id: dataset_id.clone(),
                    rows: vec![InitialValueRow {
                        row_key,
                        row: title_row_values("accepted from stored material"),
                    }],
                }],
            }),
            Some(String::new()),
            Some(String::new()),
        )),
    );
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_alice_id(), store.clone(), listener.clone());
    let runtime = load_runtime(builder);

    listener.wait_for_pending_group_event_count(1);
    let mut events = listener.take_pending_group_events();
    let CapturedPendingGroupEvent::GroupInvitation {
        invitation,
        respond,
    } = events.pop().expect("invitation should be replayed")
    else {
        panic!("expected invitation event");
    };
    assert_eq!(invitation.group_name.as_deref(), Some(""));
    assert_eq!(invitation.message.as_deref(), Some(""));
    let ((), read_token) =
        introduction_before_reply(&listener, store.as_ref(), || respond.accept());
    assert_eq!(read_token.group_id(), group_id);

    listener.wait_for_data_change_count(1);
    assert_eq!(
        listener.captured_data_changes(),
        vec![CapturedDataChange {
            rows: vec![CapturedRowChange::Upsert {
                row_id: RowId {
                    group_id,
                    dataset_id,
                    row_key,
                },
                title: "accepted from stored material".to_owned(),
            }],
        }]
    );
    assert!(load_pending_group_decisions(store.as_ref()).is_empty());
    assert!(load_pending_group_activations(store.as_ref()).is_empty());
    assert!(load_group_material(store.as_ref(), group_id).is_some());
    let stored = load_persisted_group(store.as_ref(), group_id);
    assert_eq!(stored.group_id, group_id);
    assert_eq!(stored.group_name.as_deref(), Some(""));
    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
}

/// Prepare proposer-owned setup material for a test target group.
fn prepare_group_setup_for_members(
    group_id: GroupId,
    proposer: &MemberIdentity,
    members: &GroupMembers,
) -> Arc<GroupSetupMessage> {
    let proposer_store = sqlite_store(proposer.clone());
    let peers = members
        .iter()
        .filter(|member| *member != *proposer)
        .collect::<Vec<_>>();
    provision_test_security(proposer_store.as_ref(), proposer, peers);
    let proposer_security = load_test_runtime_security(proposer_store.clone(), proposer);
    let prepared = wait_for_test_reply(ReplicationRuntimeComponent::prepare_group_setup(
        &proposer_security,
        members.len(),
        group_id,
        members,
    ))
    .expect("group setup should prepare");
    Arc::new(prepared.group_setup().clone())
}

/// Build one inline title-row snapshot for activation scenarios.
fn one_title_row_snapshot(dataset_id: DatasetId, row_key: RowKey, title: &str) -> InitialSnapshot {
    InitialSnapshot::Inline(InitialGroupValueRows {
        datasets: vec![InitialDatasetValueRows {
            dataset_id,
            rows: vec![InitialValueRow {
                row_key,
                row: title_row_values(title),
            }],
        }],
    })
}

#[test]
fn active_group_invitation_replay_refreshes_metadata_without_reopening_decision() {
    let alice_member = alice_member();
    let bob_member = bob_member();
    let group_id = GroupId(Uuid::from_u128(60_116));
    let members =
        GroupMembers::from_ordered_members(vec![alice_member.clone(), bob_member.clone()])
            .expect("group members should build");
    let group_setup = prepare_group_setup_for_members(group_id, &alice_member, &members);

    let bob_store = sqlite_store(bob_member.clone());
    provision_test_security(bob_store.as_ref(), &bob_member, [alice_member.clone()]);
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_bob_id(), bob_store.clone(), listener.clone());
    let runtime = load_runtime(builder);
    let invitation = GroupInvitation::new_creation(
        group_id,
        members.ordered_members(),
        GroupSchema::default(),
        InitialSnapshot::Empty,
        Some("first name".to_owned()),
        Some("first message".to_owned()),
    );
    runtime
        .apply_pending_group_for_test(
            alice_member.clone(),
            PendingGroupDecisionRecord::GroupInvitation(invitation.clone()),
            group_setup.clone(),
        )
        .expect("initial invitation should install");
    listener.wait_for_pending_group_event_count(1);
    let mut events = listener.take_pending_group_events();
    let CapturedPendingGroupEvent::GroupInvitation { respond, .. } =
        events.pop().expect("invitation should reach the listener")
    else {
        panic!("expected invitation event");
    };
    wait_for_test_reply(respond.accept()).expect("invitation should activate");
    listener.wait_for_data_change_count(1);
    assert_eq!(
        listener.captured_data_changes(),
        vec![CapturedDataChange { rows: Vec::new() }]
    );
    let activation_tokens = listener.captured_data_change_read_tokens();
    assert_eq!(activation_tokens.len(), 1);
    assert_eq!(activation_tokens[0].group_id(), group_id);
    assert_eq!(
        listener.captured_data_change_lineages(),
        vec![DataChangeLineage::GroupIntroduced]
    );

    let mut replay = invitation;
    replay.group_name = Some(String::new());
    replay.message = None;
    runtime
        .apply_pending_group_for_test(
            alice_member,
            PendingGroupDecisionRecord::GroupInvitation(replay),
            group_setup,
        )
        .expect("active metadata replay should succeed");

    assert!(listener.take_pending_group_events().is_empty());
    assert_eq!(
        listener.captured_data_change_read_tokens(),
        activation_tokens
    );
    let stored = load_persisted_group(bob_store.as_ref(), group_id);
    assert_eq!(stored.group_name.as_deref(), Some(""));
    let group_state = runtime
        .group_state()
        .expect("active replay state should be available");
    assert_eq!(
        group_state
            .group(&group_id)
            .expect("active group should remain published")
            .group_name(),
        Some("")
    );
    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
}

#[test]
fn reliable_migration_proposal_can_retry_after_distributing_predecessor_opens() {
    let _runtime_endpoint_lease = reserve_sockets(&[ReservedSocketKind::UdpSocket]);
    let alice = alice_member();
    let bob = bob_member();
    let old_group_id = GroupId(Uuid::from_u128(60_125));
    let new_group_id = GroupId(Uuid::from_u128(60_126));
    let members = GroupMembers::from_ordered_members([alice.clone(), bob.clone()])
        .expect("members should build");
    let sqlite_store = sqlite_store(bob.clone());
    let store = Arc::new(FailingStore::new(sqlite_store.clone()));
    provision_test_security(store.as_ref(), &bob, [alice.clone()]);
    persist_group_membership_for_member(store.as_ref(), old_group_id, members.ordered_members(), 1);
    let listener = Arc::new(ListenerStub::default());
    let runtime = load_runtime(runtime_builder(
        app_bob_id(),
        store.clone(),
        listener.clone(),
    ));
    set_live_group_lifecycle(
        &runtime,
        store.as_ref(),
        old_group_id,
        &members,
        ReplicationGroupLifecycle::Distributing,
    );
    let proposal = MigrationProposal {
        migration_id: MigrationId {
            old_group_id,
            new_group_id,
        },
        final_versions: load_persisted_group(store.as_ref(), old_group_id).version_vector,
        proposed_members: members.ordered_members(),
        group_schema: GroupSchema::default(),
        initial_snapshot: InitialSnapshot::Empty,
        group_name: None,
        message: None,
    };
    let setup = prepare_group_setup_for_members(new_group_id, &alice, &members);
    let message = RuntimeMessage::MigrationProposal(
        MigrationProposalMessage::try_new(proposal, setup).expect("proposal should encode"),
    );
    let envelope = ReliableMessageEnvelope {
        header: ReliableMessageHeader {
            sender: alice,
            recipient: bob,
            message_id: MessageId(Uuid::new_v4()),
            scope: ReliableMessageScope::Group {
                group_id: old_group_id,
            },
        },
        payload: PlaintextPayload {
            bytes: message.encode_proto_to_bytes(),
        },
    };
    let component = runtime.runtime_component_for_test();
    let inbound = component.required_ref();
    let deliver = || {
        let (processed, future) = KClaimablePromise::create_pair();
        component.system().trigger_i::<ReliableDeliveryPort>(
            ReliableDeliveryPortIndication::Deliver(ReliableDeliveryDeliver {
                envelope: envelope.clone(),
                processed,
            }),
            &inbound,
        );
        future
    };
    assert!(
        wait_for_test_reply(deliver()).is_err(),
        "distributing predecessor should drop the processed handle"
    );
    assert_eq!(load_pending_group_decisions(store.as_ref()), []);
    assert_eq!(load_pending_group_activations(store.as_ref()), []);
    assert!(listener.take_pending_group_events().is_empty());
    assert_eq!(load_persisted_groups(store.as_ref()).len(), 1);

    set_live_group_lifecycle(
        &runtime,
        store.as_ref(),
        old_group_id,
        &members,
        ReplicationGroupLifecycle::Open,
    );
    wait_for_test_reply(deliver()).expect("the same proposal should be acknowledged after opening");
    assert_live_group_lifecycle(&runtime, new_group_id, &ReplicationGroupLifecycle::Open);
    assert_eq!(store.batch_stage_requests(), []);
    assert_eq!(load_group_distribution(store.as_ref(), new_group_id), None);
    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
}

#[test]
fn active_migration_replay_refreshes_metadata_and_ignores_consumed_snapshot() {
    let alice_member = alice_member();
    let bob_member = bob_member();
    let old_group_id = GroupId(Uuid::from_u128(60_117));
    let new_group_id = GroupId(Uuid::from_u128(60_118));
    let migration_id = MigrationId {
        old_group_id,
        new_group_id,
    };
    let members =
        GroupMembers::from_ordered_members(vec![alice_member.clone(), bob_member.clone()])
            .expect("group members should build");
    let group_setup = prepare_group_setup_for_members(new_group_id, &alice_member, &members);
    let bob_store = sqlite_store(bob_member.clone());
    provision_test_security(bob_store.as_ref(), &bob_member, [alice_member.clone()]);
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_bob_id(), bob_store.clone(), listener.clone());
    let runtime = load_runtime(builder);
    runtime
        .install_group_for_test(old_group_id, members.clone())
        .expect("old group should install");
    let final_versions = load_persisted_group(bob_store.as_ref(), old_group_id).version_vector;
    let proposal = MigrationProposal {
        migration_id,
        final_versions,
        proposed_members: members.ordered_members(),
        group_schema: GroupSchema::default(),
        initial_snapshot: InitialSnapshot::Empty,
        group_name: Some("first migration".to_owned()),
        message: Some("first message".to_owned()),
    };
    runtime
        .apply_pending_group_for_test(
            alice_member.clone(),
            PendingGroupDecisionRecord::MigrationProposal(proposal.clone()),
            group_setup.clone(),
        )
        .expect("initial migration proposal should install");
    // Unchanged membership is auto-accepted, so injection activates synchronously.
    assert!(listener.take_pending_group_events().is_empty());
    let old_group_after_activation = load_persisted_group(bob_store.as_ref(), old_group_id);
    let mut expected_new_group = load_persisted_group(bob_store.as_ref(), new_group_id);
    assert_eq!(
        expected_new_group.group_name.as_deref(),
        Some("first migration")
    );

    let mut replay = proposal;
    replay.initial_snapshot = InitialSnapshot::Inline(InitialGroupValueRows {
        datasets: Vec::new(),
    });
    replay.group_name = Some("replayed migration".to_owned());
    replay.message = None;
    runtime
        .apply_pending_group_for_test(
            alice_member,
            PendingGroupDecisionRecord::MigrationProposal(replay),
            group_setup,
        )
        .expect("active migration replay should ignore the consumed snapshot");

    expected_new_group.group_name = Some("replayed migration".to_owned());
    assert!(listener.take_pending_group_events().is_empty());
    assert_eq!(
        load_persisted_group(bob_store.as_ref(), old_group_id),
        old_group_after_activation
    );
    assert_eq!(
        load_persisted_group(bob_store.as_ref(), new_group_id),
        expected_new_group
    );
    let group_state = runtime
        .group_state()
        .expect("active migration replay state should be available");
    assert_eq!(
        group_state
            .group(&new_group_id)
            .expect("active target should remain published")
            .group_name(),
        Some("replayed migration")
    );
    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
}

#[test]
fn migration_proposal_with_changed_schema_is_rejected_before_pending_work_is_stored() {
    let alice_member = alice_member();
    let bob_member = bob_member();
    let old_group_id = GroupId(Uuid::from_u128(60_119));
    let new_group_id = GroupId(Uuid::from_u128(60_120));
    let members =
        GroupMembers::from_ordered_members(vec![alice_member.clone(), bob_member.clone()])
            .expect("group members should build");
    let group_setup = prepare_group_setup_for_members(new_group_id, &alice_member, &members);
    let store = sqlite_store(bob_member.clone());
    provision_test_security(store.as_ref(), &bob_member, [alice_member.clone()]);
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_bob_id(), store.clone(), listener)
        .application_schemas(&TITLE_APPLICATION_SCHEMAS);
    let runtime = load_runtime(builder);
    runtime
        .install_group_for_test(old_group_id, members.clone())
        .expect("source group should install");
    let final_versions = load_persisted_group(store.as_ref(), old_group_id).version_vector;
    let proposal = MigrationProposal {
        migration_id: MigrationId {
            old_group_id,
            new_group_id,
        },
        final_versions,
        proposed_members: members.ordered_members(),
        group_schema: docs_group_schema_from_schema(title_note_schema_shared()),
        initial_snapshot: InitialSnapshot::Empty,
        group_name: None,
        message: None,
    };

    let error = runtime
        .apply_pending_group_for_test(
            alice_member,
            PendingGroupDecisionRecord::MigrationProposal(proposal),
            group_setup,
        )
        .expect_err("schema-changing migration proposal must be rejected");

    assert!(matches!(
        error,
        InboundDeliveryError::MigrationSchemaMismatch {
            old_group_id: actual_old_group_id,
            new_group_id: actual_new_group_id,
        } if actual_old_group_id == old_group_id && actual_new_group_id == new_group_id
    ));
    assert!(load_pending_group_decisions(store.as_ref()).is_empty());
    assert!(load_pending_group_activations(store.as_ref()).is_empty());
    assert!(
        wait_for_test_future(async {
            let mut transaction = store
                .begin_read_transaction()
                .await
                .expect("read transaction should open");
            let target = transaction
                .load_replication_group_material(&new_group_id)
                .await
                .expect("target material lookup should succeed");
            transaction
                .release()
                .await
                .expect("read transaction should release");
            target
        })
        .is_none()
    );
    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
}

/// Check automatic startup rejection and the reply to a direct acceptance of metadata work.
fn assert_metadata_work_accept_rejects_without_activation(record: PendingGroupDecisionRecord) {
    let group_id = record.group_id();
    let key = record.key();
    let store = sqlite_store(alice_member());
    store_pending_group_decision(store.as_ref(), record.clone());
    let listener = Arc::new(ListenerStub::default());
    let config = ReplicationConfig {
        group_invitation_policy: GroupInvitationPolicy {
            creation: PolicyDecision::AutoAccept,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut host = start_pending_group_test_host(&store, config, listener.clone());
    assert!(listener.take_pending_group_events().is_empty());
    assert_eq!(load_pending_group_decisions(store.as_ref()), []);
    assert_eq!(load_pending_group_activations(store.as_ref()), []);
    assert!(load_group_material(store.as_ref(), group_id).is_none());

    store_pending_group_decision(store.as_ref(), record);
    let error =
        accept_stored_decision(&host, key).expect_err("metadata-only snapshot cannot activate");

    assert!(matches!(
        error,
        ApiError::OperationFailed {
            source: GroupDecisionFailure::UnsupportedInitialSnapshot { key: actual }
        } if actual == key
    ));
    assert_eq!(
        error.error_classification(),
        Some(
            GROUP_DECISION_CLASSIFICATION
                .with_scope(ErrorScope::Group)
                .with_class(ErrorClass::Unavailable)
                .with_resolution(ErrorResolution::ReviewRequest)
        )
    );
    assert_eq!(listener.captured_data_changes(), []);
    assert_eq!(load_pending_group_decisions(store.as_ref()), []);
    assert_eq!(load_pending_group_activations(store.as_ref()), []);
    assert!(load_group_material(store.as_ref(), group_id).is_none());
    wait_for_test_reply(host.shutdown()).expect("host should shut down");
}

#[test]
fn metadata_pending_group_work_accept_rejects_without_persisting_activation() {
    let alice_member_id = alice_member();
    let bob_member_id = bob_member();
    let member_count = NonZeroUsize::new(2).expect("two members");
    let invitation_group_id = GroupId(Uuid::from_u128(60_110));
    assert_metadata_work_accept_rejects_without_activation(
        PendingGroupDecisionRecord::GroupInvitation(GroupInvitation::new_creation(
            invitation_group_id,
            vec![alice_member_id.clone(), bob_member_id.clone()],
            GroupSchema::default(),
            metadata_initial_snapshot(invitation_group_id, member_count),
            None,
            None,
        )),
    );

    let migration_id = MigrationId {
        old_group_id: GroupId(Uuid::from_u128(60_114)),
        new_group_id: GroupId(Uuid::from_u128(60_115)),
    };
    assert_metadata_work_accept_rejects_without_activation(
        PendingGroupDecisionRecord::MigrationProposal(MigrationProposal {
            migration_id,
            final_versions: VersionVector::Full(PureVersionVector::from([4, 0])),
            proposed_members: vec![alice_member_id, bob_member_id],
            group_schema: GroupSchema::default(),
            initial_snapshot: metadata_initial_snapshot(migration_id.new_group_id, member_count),
            group_name: None,
            message: None,
        }),
    );
}

const GROUP_DECISION_CLASSIFICATION: ErrorClassification =
    ErrorClassification::UNKNOWN.with_operation(ErrorOperation::RespondToGroupDecision);

/// Check the error for a live responder whose exact pending key no longer exists.
fn assert_already_resolved(error: &GroupDecisionError, key: PendingGroupWorkKey) {
    assert!(matches!(
        error,
        ApiError::OperationFailed {
            source: GroupDecisionFailure::AlreadyResolved { key: actual }
        } if *actual == key
    ));
    assert_eq!(
        error.error_classification(),
        Some(
            GROUP_DECISION_CLASSIFICATION
                .with_scope(ErrorScope::Request)
                .with_class(ErrorClass::Contract)
                .with_resolution(ErrorResolution::FixBug)
        )
    );
}

/// Check that a missing reply carries reconciliation advice without inferring a decision.
fn assert_group_decision_reply_lost(error: &GroupDecisionError) {
    assert!(matches!(error, ApiError::ReplyLost { .. }));
    assert_eq!(
        error.error_classification(),
        Some(
            GROUP_DECISION_CLASSIFICATION
                .with_scope(ErrorScope::Request)
                .with_class(ErrorClass::Unavailable)
                .with_resolution(ErrorResolution::Reconcile)
        )
    );
}

#[test]
fn stale_invitation_responses_preserve_replacement_work_with_the_same_target() {
    let store = sqlite_store(alice_member());
    let group_id = GroupId(Uuid::from_u128(60_126));
    let original = runtime_test_invitation_decision(group_id);
    let original_key = original.key();
    store_pending_group_decision(store.as_ref(), original);
    let (first_runtime, accept, first_listener) =
        replay_one_pending_invitation(store.clone(), group_id);
    let (second_runtime, reject, second_listener) =
        replay_one_pending_invitation(store.clone(), group_id);
    let replacement = PendingGroupDecisionRecord::GroupInvitation(GroupInvitation::new_migration(
        MigrationId {
            old_group_id: GroupId(Uuid::from_u128(60_127)),
            new_group_id: group_id,
        },
        vec![alice_member(), bob_member()],
        GroupSchema::default(),
        InitialSnapshot::Empty,
        None,
        None,
    ));
    wait_for_test_future(async {
        let mut transaction = store
            .begin_transaction()
            .await
            .expect("replacement transaction");
        assert!(
            transaction
                .remove_pending_group_decision(original_key)
                .await
                .expect("remove original")
        );
        transaction
            .upsert_pending_group_decision(replacement.clone())
            .await
            .expect("store replacement");
        transaction.commit().await.expect("commit replacement");
    });
    let material = load_group_material(store.as_ref(), group_id).expect("replacement material");

    let error = wait_for_test_reply(accept.accept()).expect_err("stale accept must fail");
    assert_already_resolved(&error, original_key);
    let error = wait_for_test_reply(reject.reject(RejectionReason::UserDenied))
        .expect_err("stale rejection must fail");
    assert_already_resolved(&error, original_key);

    assert_eq!(
        load_pending_group_decisions(store.as_ref()),
        vec![replacement]
    );
    assert_eq!(
        load_group_material(store.as_ref(), group_id),
        Some(material)
    );
    assert_eq!(load_pending_group_activations(store.as_ref()), []);
    assert_eq!(first_listener.captured_data_changes(), []);
    assert_eq!(second_listener.captured_data_changes(), []);
    wait_for_test_reply(first_runtime.shutdown()).expect("first runtime should shut down");
    wait_for_test_reply(second_runtime.shutdown()).expect("second runtime should shut down");
}

/// Runs a listener-mediated invitation against a store with per-operation fault injection.
struct InvitationFailureTest {
    runtime: Arc<ReplicationRuntime>,
    respond: Box<dyn GroupInvitationResponder>,
    listener: Arc<ListenerStub>,
    faults: Arc<FailingStore<SqliteReplicationStore>>,
    /// Close the store after the runtime and fault injector have been dropped.
    store: TestSqliteStore,
}

impl InvitationFailureTest {
    /// Store the invitation and wait for the live runtime to expose its responder.
    fn replay(decision: PendingGroupDecisionRecord) -> Self {
        let store = sqlite_store(alice_member());
        let faults = Arc::new(FailingStore::new(store.clone()));
        let group_id = decision.group_id();
        store_pending_group_decision(store.as_ref(), decision);
        let (runtime, respond, listener) = replay_one_pending_invitation(faults.clone(), group_id);
        Self {
            runtime,
            respond,
            listener,
            faults,
            store,
        }
    }
}

#[test]
fn metadata_cleanup_failure_preserves_the_pending_decision_and_store_advice() {
    let group_id = GroupId(Uuid::from_u128(60_128));
    let decision = PendingGroupDecisionRecord::GroupInvitation(GroupInvitation::new_creation(
        group_id,
        vec![alice_member(), bob_member()],
        GroupSchema::default(),
        metadata_initial_snapshot(group_id, NonZeroUsize::new(2).expect("two members")),
        None,
        None,
    ));
    let key = decision.key();
    let store = sqlite_store(alice_member());
    let faults = Arc::new(FailingStore::new(store.clone()));
    let listener = Arc::new(ListenerStub::default());
    let mut host =
        start_pending_group_test_host(&faults, ReplicationConfig::default(), listener.clone());
    store_pending_group_decision(store.as_ref(), decision.clone());
    let store_classification = STORE_UNKNOWN
        .with_scope(ErrorScope::Transaction)
        .with_class(ErrorClass::ConcurrentAccess)
        .with_resolution(ErrorResolution::Retry);
    faults.fail_next_inactive_group_cleanup(store_classification);

    let error = accept_stored_decision(&host, key).expect_err("cleanup was interrupted");
    assert!(matches!(
        &error,
        ApiError::OperationFailed {
            source: GroupDecisionFailure::Decision {
                key: actual,
                commit_status: CommitStatus::NotAttempted,
                source,
                ..
            }
        } if *actual == key && source.downcast_ref::<StoreError>().is_some()
    ));
    assert_eq!(
        error.error_classification(),
        Some(store_classification.with_operation(ErrorOperation::RespondToGroupDecision)),
    );
    assert_eq!(load_pending_group_decisions(store.as_ref()), vec![decision]);
    assert!(load_group_material(store.as_ref(), group_id).is_some());
    assert_eq!(load_pending_group_activations(store.as_ref()), []);
    assert_eq!(listener.captured_data_changes(), []);
    wait_for_test_reply(host.shutdown()).expect("host should shut down");
}

#[test]
fn decision_commit_error_reports_uncertainty_after_rejection_commits() {
    let group_id = GroupId(Uuid::from_u128(60_129));
    let decision = runtime_test_invitation_decision(group_id);
    let key = decision.key();
    let test = InvitationFailureTest::replay(decision);
    test.faults.fail_after_next_commit();

    let error = wait_for_test_reply(test.respond.reject(RejectionReason::UserDenied))
        .expect_err("rejection commit reply failed");
    assert!(matches!(
        error,
        ApiError::OperationFailed {
            source: GroupDecisionFailure::Decision {
                key: actual,
                commit_status: CommitStatus::Uncertain,
                ..
            }
        } if actual == key
    ));
    assert_eq!(
        error.error_classification(),
        Some(
            GROUP_DECISION_CLASSIFICATION
                .with_scope(ErrorScope::Request)
                .with_resolution(ErrorResolution::Reconcile)
        ),
    );
    assert_eq!(load_pending_group_decisions(test.store.as_ref()), []);
    assert!(load_group_material(test.store.as_ref(), group_id).is_none());
    assert_eq!(load_pending_group_activations(test.store.as_ref()), []);
    assert_eq!(test.listener.captured_data_changes(), []);
    wait_for_test_reply(test.runtime.shutdown()).expect("runtime should shut down");
}

#[test]
fn accepted_invitation_activation_failure_preserves_accepted_work_for_startup() {
    let group_id = GroupId(Uuid::from_u128(60_130));
    let decision = runtime_test_invitation_decision(group_id);
    let key = decision.key();
    let test = InvitationFailureTest::replay(decision);
    test.faults.fail_next_activate_replication_group();

    let error = wait_for_test_reply(test.respond.accept()).expect_err("activation was interrupted");
    assert!(matches!(
        &error,
        ApiError::OperationFailed {
            source: GroupDecisionFailure::Activation {
                key: actual,
                commit_status: CommitStatus::NotAttempted,
                source,
                ..
            }
        } if *actual == key && source.downcast_ref::<super::super::errors::GroupActivationError>().is_some()
    ));
    assert_eq!(
        error.error_classification(),
        Some(
            GROUP_DECISION_CLASSIFICATION
                .with_scope(ErrorScope::Runtime)
                .with_class(ErrorClass::ConcurrentAccess)
                .with_resolution(ErrorResolution::Recreate)
        ),
    );
    assert_eq!(load_pending_group_decisions(test.store.as_ref()), []);
    let activations = load_pending_group_activations(test.store.as_ref());
    assert_eq!(activations.len(), 1);
    assert_eq!(activations[0].key(), key);
    assert_eq!(load_persisted_groups(test.store.as_ref()), []);
    assert_eq!(test.listener.captured_data_changes(), []);
    wait_for_test_reply(test.runtime.shutdown()).expect("runtime should shut down");

    let resumed_listener = Arc::new(ListenerStub::default());
    let restarted = load_runtime(runtime_builder(
        app_alice_id(),
        test.store.clone(),
        resumed_listener.clone(),
    ));
    resumed_listener.wait_for_data_change_count(1);
    assert_eq!(
        resumed_listener.captured_data_change_lineages(),
        vec![DataChangeLineage::GroupIntroduced]
    );
    assert_eq!(resumed_listener.take_pending_group_events().len(), 0);
    assert_eq!(load_pending_group_activations(test.store.as_ref()), []);
    assert_eq!(
        load_persisted_group(test.store.as_ref(), group_id).group_id,
        group_id
    );
    wait_for_test_reply(restarted.shutdown()).expect("restarted runtime should shut down");
}

#[test]
fn activation_commit_and_listener_failures_report_distinct_outcomes() {
    for fail_commit in [true, false] {
        let group_id = GroupId(Uuid::from_u128(60_131));
        let decision = runtime_test_invitation_decision(group_id);
        let key = decision.key();
        let test = InvitationFailureTest::replay(decision);
        if fail_commit {
            test.faults.fail_after_next_activation_commit();
        } else {
            test.listener.reject_next_data_change();
        }

        let error =
            wait_for_test_reply(test.respond.accept()).expect_err("activation or listener failed");
        let expected_scope = if fail_commit {
            assert!(matches!(
                error,
                ApiError::OperationFailed {
                    source: GroupDecisionFailure::Activation {
                        key: actual,
                        commit_status: CommitStatus::Uncertain,
                        ..
                    }
                } if actual == key
            ));
            assert_eq!(test.listener.captured_data_changes(), []);
            ErrorScope::Request
        } else {
            assert!(matches!(
                error,
                ApiError::OperationFailed {
                    source: GroupDecisionFailure::Listener { key: actual, source: ListenerError::Rejected { .. } }
                } if actual == key
            ));
            assert_eq!(
                test.listener.captured_data_change_lineages(),
                vec![DataChangeLineage::GroupIntroduced]
            );
            ErrorScope::ApplicationView
        };
        assert_eq!(
            error.error_classification(),
            Some(
                GROUP_DECISION_CLASSIFICATION
                    .with_scope(expected_scope)
                    .with_resolution(ErrorResolution::Reconcile)
            ),
        );
        assert_eq!(load_pending_group_decisions(test.store.as_ref()), []);
        assert_eq!(load_pending_group_activations(test.store.as_ref()), []);
        assert_eq!(
            load_persisted_group(test.store.as_ref(), group_id).group_id,
            group_id
        );
        wait_for_test_reply(test.runtime.shutdown()).expect("runtime should shut down");
    }
}

#[test]
fn responder_loses_reply_when_committed_activation_provider_faults_the_runtime() {
    let group_id = GroupId(Uuid::from_u128(60_132));
    let test = InvitationFailureTest::replay(runtime_test_invitation_decision(group_id));
    test.faults.fail_activation_read_after_next_commit();

    let error =
        wait_for_test_reply(test.respond.accept()).expect_err("the runtime fault prevents a reply");
    assert_group_decision_reply_lost(&error);
    assert_eq!(
        load_persisted_group(test.store.as_ref(), group_id).group_id,
        group_id
    );
    assert_eq!(load_pending_group_decisions(test.store.as_ref()), []);
    assert_eq!(load_pending_group_activations(test.store.as_ref()), []);
    assert_eq!(test.listener.captured_data_changes(), []);
    wait_for_test_reply(test.runtime.shutdown()).expect("faulted runtime host should shut down");
}

#[test]
fn dropping_invitation_accept_observer_leaves_activation_in_flight() {
    let store = sqlite_store(alice_member());
    let group_id = GroupId(Uuid::from_u128(60_133));
    store_pending_group_decision(store.as_ref(), runtime_test_invitation_decision(group_id));
    let (runtime, respond, listener) = replay_one_pending_invitation(store.clone(), group_id);

    drop(respond.accept());
    listener.wait_for_data_change_count(1);

    assert_eq!(
        load_persisted_group(store.as_ref(), group_id).group_id,
        group_id
    );
    assert_eq!(load_pending_group_decisions(store.as_ref()), []);
    assert_eq!(load_pending_group_activations(store.as_ref()), []);
    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
}

#[test]
fn stopped_runtime_stale_invitation_accept_reports_lost_reply_after_reject() {
    let store = sqlite_store(alice_member());
    let group_id = GroupId(Uuid::from_u128(60_103));
    store_pending_group_decision(store.as_ref(), runtime_test_invitation_decision(group_id));
    let (first_runtime, stale_accept, _) = replay_one_pending_invitation(store.clone(), group_id);
    wait_for_test_reply(first_runtime.shutdown()).expect("first runtime should shut down");
    let (second_runtime, reject, _) = replay_one_pending_invitation(store.clone(), group_id);

    wait_for_test_reply(reject.reject(RejectionReason::UserDenied))
        .expect("reject should resolve the decision");
    let error =
        wait_for_test_reply(stale_accept.accept()).expect_err("stopped runtime cannot reply");
    assert_group_decision_reply_lost(&error);

    assert!(load_pending_group_decisions(store.as_ref()).is_empty());
    assert!(load_pending_group_activations(store.as_ref()).is_empty());
    assert!(load_group_material(store.as_ref(), group_id).is_none());
    wait_for_test_reply(second_runtime.shutdown()).expect("second runtime should shut down");
}

#[test]
fn stopped_runtime_stale_invitation_reject_reports_lost_reply_after_accept() {
    let store = sqlite_store(alice_member());
    let group_id = GroupId(Uuid::from_u128(60_104));
    store_pending_group_decision(store.as_ref(), runtime_test_invitation_decision(group_id));
    let (first_runtime, stale_reject, _) = replay_one_pending_invitation(store.clone(), group_id);
    wait_for_test_reply(first_runtime.shutdown()).expect("first runtime should shut down");
    let (second_runtime, accept, _) = replay_one_pending_invitation(store.clone(), group_id);

    wait_for_test_reply(accept.accept()).expect("accept should resolve the decision");
    let error = wait_for_test_reply(stale_reject.reject(RejectionReason::UserDenied))
        .expect_err("stopped runtime cannot reply");
    assert_group_decision_reply_lost(&error);

    assert!(load_pending_group_decisions(store.as_ref()).is_empty());
    assert!(load_pending_group_activations(store.as_ref()).is_empty());
    assert_eq!(
        load_persisted_group(store.as_ref(), group_id).group_id,
        group_id
    );
    wait_for_test_reply(second_runtime.shutdown()).expect("second runtime should shut down");
}

#[test]
fn runtime_replay_listener_failure_keeps_pending_group_decision() {
    let store = sqlite_store(alice_member());
    let group_id = GroupId(Uuid::from_u128(60_102));
    let decision = runtime_test_invitation_decision(group_id);
    let decision_key = decision.key();
    store_pending_group_decision(store.as_ref(), decision);
    let listener = Arc::new(ListenerStub::default());
    listener.reject_pending_group_events();
    let mut host = prepare_pending_group_test_host(&store, ReplicationConfig::default());
    assert_pending_group_startup_fails(&mut host, listener.clone());

    assert_eq!(listener.rejected_pending_group_event_count(), 1);
    let decisions = load_pending_group_decisions(store.as_ref());
    assert_eq!(decisions.len(), 1);
    assert_eq!(decisions[0].key(), decision_key);
    assert_eq!(load_pending_group_activations(store.as_ref()), []);
}

#[test]
fn startup_commit_failure_resumes_accepted_work_on_the_next_load() {
    let store = sqlite_store(alice_member());
    let faults = Arc::new(FailingStore::new(store.clone()));
    let group_id = GroupId(Uuid::from_u128(60_148));
    let decision = runtime_test_invitation_decision(group_id);
    let activation = decision.clone().into_activation();
    store_pending_group_decision(store.as_ref(), decision);
    let config = ReplicationConfig {
        group_invitation_policy: GroupInvitationPolicy {
            creation: PolicyDecision::AutoAccept,
            ..Default::default()
        },
        ..Default::default()
    };
    let listener = Arc::new(ListenerStub::default());
    let mut host = prepare_pending_group_test_host(&faults, config);
    faults.fail_after_next_pending_group_commit();
    assert_pending_group_startup_fails(&mut host, listener.clone());

    assert!(listener.take_pending_group_events().is_empty());
    assert_eq!(listener.captured_data_changes(), []);
    assert_eq!(load_pending_group_decisions(store.as_ref()), []);
    assert_eq!(
        load_pending_group_activations(store.as_ref()),
        vec![activation]
    );
    assert_eq!(load_persisted_groups(store.as_ref()), []);

    let listener = Arc::new(ListenerStub::default());
    let restarted = load_runtime(runtime_builder(
        app_alice_id(),
        store.clone(),
        listener.clone(),
    ));
    listener.wait_for_data_change_count(1);
    assert!(listener.take_pending_group_events().is_empty());
    assert_eq!(
        listener.captured_data_change_read_tokens(),
        vec![group_read_token(restarted.as_ref(), group_id)]
    );
    assert_eq!(load_pending_group_activations(store.as_ref()), []);
    wait_for_test_reply(restarted.shutdown()).expect("restarted runtime should shut down");
}

/// Prepare the runtime host without starting its pending-group logic.
fn prepare_pending_group_test_host<S: ReplicationStore + 'static>(
    store: &Arc<S>,
    config: ReplicationConfig,
) -> DeliveryRuntimeHost {
    let alice_member = alice_member();
    let security = load_test_runtime_security(store.clone(), &alice_member);
    let group_state = load_group_state_for_test(&alice_member, ApplicationSchemas::EMPTY, store);
    let args = DeliveryRuntimeHostPrepareArgs {
        local_member: &alice_member,
        group_memberships: group_state,
        store: store.clone(),
        config,
        security,
        runtime_config_fragments: smallvec::SmallVec::new(),
        logging: None,
    };
    wait_for_test_reply(DeliveryRuntimeHost::prepare(args)).expect("host should prepare")
}

/// Start the test host and confirm that it can process group decisions.
fn start_pending_group_test_host<S: ReplicationStore + 'static>(
    store: &Arc<S>,
    config: ReplicationConfig,
    listener: Arc<ListenerStub>,
) -> DeliveryRuntimeHost {
    let host = prepare_pending_group_test_host(store, config);
    wait_for_test_reply(host.activate_runtime(listener)).expect("host should start");
    host.wait_for_runtime_startup();
    host
}

/// Wait for a fault during startup and shut down the test host.
fn assert_pending_group_startup_fails(host: &mut DeliveryRuntimeHost, listener: Arc<ListenerStub>) {
    let start_result = kompact::prelude::block_on(host.activate_runtime(listener));
    if let Err(error) = start_result {
        assert!(
            matches!(
                error,
                RuntimeHostError::StartComponent {
                    component: "ReplicationRuntimeComponent",
                    ..
                }
            ),
            "unexpected pending-group startup error: {error:?}"
        );
    } else {
        let component = host.runtime_component();
        eventually(
            TEST_WAIT_TIMEOUT,
            || component.is_faulty() || component.is_destroyed(),
            "runtime component should fault during startup",
        );
    }
    let _shutdown = wait_for_test_future(host.shutdown());
}

/// Deliver an acceptance directly to the running component, as a responder would.
fn accept_stored_decision(
    host: &DeliveryRuntimeHost,
    key: PendingGroupWorkKey,
) -> Result<(), GroupDecisionError> {
    let acceptance = host
        .runtime_component()
        .actor_ref()
        .ask_with(|promise| ReplicationRuntimeMessage::test_accept_pending_group(promise, key));
    wait_for_test_reply(acceptance).expect("group decision should reply")
}

//! Shared runtime-test fixtures and assertions.

use super::*;
use crate::api::{
    CommitStatus,
    CreateGroupError,
    ErrorClassificationSource,
    ErrorOperation,
    PermissionDecision,
    security::{
        KnownMemberKeysFailure,
        KnownPublicKeyBundleFailure,
        MemberKeyAuthorityReport,
        PublicKeyBundleAssessmentFailure,
        PublicKeyBundleFeedbackFailure,
        StoredPublicKeyMaterialFailure,
    },
};
use itertools::Itertools;

pub(super) type TestSqliteStore = SqliteStoreTestOwner<Arc<SqliteReplicationStore>>;
pub(super) type TestDeliveryRuntimeHost = SqliteStoreTestOwner<DeliveryRuntimeHost>;

/// Unwrap a creation failure reported by the runtime and check API classification forwarding.
pub(super) fn creation_failure(error: CreateGroupError) -> CreateGroupFailure {
    let classification = error.error_classification();
    let ApiError::OperationFailed { source } = error else {
        panic!("expected a creation operation failure, got {error:?}");
    };
    assert_eq!(classification, Some(source.classification()));
    source
}

/// Check an initially empty runtime and its store after a failed creation.
pub(super) fn assert_no_group_created(runtime: &ReplicationRuntime, store: &impl ReplicationStore) {
    let groups = runtime
        .group_state()
        .expect("group state should be available");
    assert_eq!(groups.groups().count(), 0);
    assert_eq!(load_persisted_groups(store), []);
}

pub(super) fn docs_dataset_id() -> DatasetId {
    DatasetId::try_from_static("docs").expect("dataset id should be valid")
}

pub(super) fn notes_dataset_id() -> DatasetId {
    DatasetId::try_from_static("notes").expect("dataset id should be valid")
}

pub(super) fn alice_member() -> MemberIdentity {
    MemberIdentity::from_array(ALICE_MEMBER_SEGMENTS)
}

pub(super) fn bob_member() -> MemberIdentity {
    MemberIdentity::from_array(BOB_MEMBER_SEGMENTS)
}

pub(super) fn carol_member() -> MemberIdentity {
    MemberIdentity::from_array(["app", "carol"])
}

pub(super) fn runtime_test_migration_id() -> MigrationId {
    MigrationId {
        old_group_id: GroupId(Uuid::from_u128(70_001)),
        new_group_id: GroupId(Uuid::from_u128(70_002)),
    }
}

pub(super) fn runtime_test_invitation_decision(group_id: GroupId) -> PendingGroupDecisionRecord {
    PendingGroupDecisionRecord::GroupInvitation(GroupInvitation::new_creation(
        group_id,
        vec![alice_member(), bob_member()],
        GroupSchema::default(),
        InitialSnapshot::Empty,
        Some("runtime docs".to_owned()),
        Some("runtime replay".to_owned()),
    ))
}

pub(super) fn runtime_test_migration_proposal_decision() -> PendingGroupDecisionRecord {
    let migration_id = runtime_test_migration_id();
    PendingGroupDecisionRecord::MigrationProposal(MigrationProposal {
        migration_id,
        final_versions: VersionVector::Full(PureVersionVector::from([4, 0])),
        proposed_members: vec![alice_member(), bob_member(), carol_member()],
        group_schema: GroupSchema::default(),
        initial_snapshot: InitialSnapshot::Empty,
        group_name: Some("runtime migration".to_owned()),
        message: None,
    })
}

pub(super) fn migration_proposal_decision(
    old_group_id: GroupId,
    new_group_id: GroupId,
    proposed_members: Vec<MemberIdentity>,
) -> PendingGroupDecisionRecord {
    PendingGroupDecisionRecord::MigrationProposal(MigrationProposal {
        migration_id: MigrationId {
            old_group_id,
            new_group_id,
        },
        final_versions: VersionVector::initial(
            NonZeroUsize::new(2).expect("two old-group members"),
        ),
        proposed_members,
        group_schema: GroupSchema::default(),
        initial_snapshot: InitialSnapshot::Empty,
        group_name: None,
        message: None,
    })
}

pub(super) fn test_public_keys(member: &MemberIdentity) -> PublicMemberKeys {
    test_public_member_keys(member)
}

pub(super) fn bootstrap_member_keys(
    entries: impl IntoIterator<Item = (MemberIdentity, BootstrapMemberKeyMessage)>,
) -> TrieMap<BootstrapMemberKeyMessage> {
    let mut member_keys = TrieMap::new();
    for (member_id, entry) in entries {
        member_keys.insert(member_id, entry);
    }
    member_keys
}

pub(super) fn bootstrap_member_key(
    public_keys: &PublicMemberKeys,
) -> (MemberIdentity, BootstrapMemberKeyMessage) {
    (
        public_keys.member_id().clone(),
        BootstrapMemberKeyMessage::from_public_keys(public_keys),
    )
}

pub(super) fn provision_test_security<S>(
    store: &S,
    local_member: &MemberIdentity,
    trusted_members: impl IntoIterator<Item = MemberIdentity>,
) where
    S: ReplicationStore,
{
    wait_for_test_reply(provision_shared_test_security(
        app_probe_id(),
        store,
        local_member,
        trusted_members,
    ))
    .expect("test security should provision");
}

pub(super) fn setup_api_test_security_secrets() -> ReplicationSecuritySecrets {
    ReplicationSecuritySecrets::from_unmanaged_store_secret(
        StoreSecretKeyId::from_bytes(*b"setup-api-test!!"),
        StoreSecretKey::from_bytes([91; 32]),
    )
}

pub(super) fn load_test_runtime_security(
    store: Arc<dyn ReplicationStore>,
    local_member: &MemberIdentity,
) -> DeliverySecurity {
    wait_for_test_reply(load_test_delivery_security(
        app_probe_id(),
        store,
        local_member,
    ))
    .expect("runtime security state should load")
}

pub(super) fn app_alice_id() -> ApplicationId {
    ApplicationId::from_array(APP_ALICE_SEGMENTS)
}

pub(super) fn app_bob_id() -> ApplicationId {
    ApplicationId::from_array(APP_BOB_SEGMENTS)
}

pub(super) fn app_probe_id() -> ApplicationId {
    ApplicationId::from_array(APP_PROBE_SEGMENTS)
}

pub(super) fn title_schema_shared() -> Arc<Schema> {
    Arc::new(STATIC_TITLE_SCHEMA.clone())
}

pub(super) fn docs_group_schema_from_schema<S>(schema: S) -> GroupSchema
where
    S: Into<SchemaSource>,
{
    GroupSchema::new(HashMap::from([(docs_dataset_id(), schema.into())]))
}

pub(super) fn docs_group_schema() -> GroupSchema {
    docs_group_schema_from_schema(title_schema_shared())
}

pub(super) fn two_title_group_schema() -> GroupSchema {
    GroupSchema::new(HashMap::from([
        (docs_dataset_id(), title_schema_shared().into()),
        (notes_dataset_id(), title_schema_shared().into()),
    ]))
}

/// Coerce the title-schema `LazyLock` into the process-static reference expected by APIs.
pub(super) fn title_schema_static() -> &'static Schema {
    &STATIC_TITLE_SCHEMA
}

/// Coerce the title/note-schema `LazyLock` into the process-static reference expected by APIs.
pub(super) fn title_note_schema_static() -> &'static Schema {
    &STATIC_TITLE_NOTE_SCHEMA
}

/// Coerce the title/edit-count-schema `LazyLock` into the static reference expected by APIs.
pub(super) fn title_edit_count_schema_static() -> &'static Schema {
    &STATIC_TITLE_EDIT_COUNT_SCHEMA
}

pub(super) fn title_row_values(title: &str) -> RowValues {
    RowValues::try_from_fields(
        title_schema_static(),
        HashMap::from([("title".to_owned(), title.into())]),
    )
    .expect("test title row must match the title schema")
}

pub(super) fn title_note_schema_shared() -> Arc<Schema> {
    Arc::new(Schema::from_fields([
        Field::linear_string("title"),
        Field::linear_string("note"),
    ]))
}

pub(super) fn test_row_id(group_id: GroupId, dataset_id: DatasetId, raw: u128) -> RowId {
    RowId {
        group_id,
        dataset_id,
        row_key: RowKey(Uuid::from_u128(raw)),
    }
}

#[allow(
    clippy::needless_pass_by_value,
    reason = "Runtime fixture callers consistently transfer or clone member identities into store construction."
)]
pub(super) fn sqlite_store(local_member: MemberIdentity) -> TestSqliteStore {
    let provisioner = wait_for_test_future(SqliteReplicationStoreProvisioner::in_memory())
        .expect("store provisioner should build");
    wait_for_test_reply(provision_shared_test_identity(
        app_probe_id(),
        &provisioner,
        &local_member,
        [],
    ))
    .expect("local test identity should provision");
    let store = wait_for_test_future(provisioner.into_replication_store())
        .expect("provisioned store should activate");
    SqliteStoreTestOwner::from_store(Arc::new(store))
}

pub(super) fn store_pending_group_decision(
    store: &dyn ReplicationStore,
    record: PendingGroupDecisionRecord,
) {
    let material = pending_group_material(
        store,
        record.group_id(),
        record.proposed_members().to_vec(),
        record.group_schema().clone(),
    );
    wait_for_test_future(async {
        let mut transaction = store
            .begin_transaction()
            .await
            .expect("transaction should open");
        transaction
            .ensure_replication_group_material(material)
            .await
            .expect("pending decision material should store");
        transaction
            .upsert_pending_group_decision(record)
            .await
            .expect("pending decision should store");
        transaction
            .commit()
            .await
            .expect("transaction should commit");
    });
}

pub(super) fn store_pending_group_activation(
    store: &dyn ReplicationStore,
    record: PendingGroupActivationRecord,
) {
    let activation = record.clone().into_activation_record();
    let material = pending_group_material(
        store,
        activation.group_id,
        activation.proposed_members,
        activation.group_schema,
    );
    wait_for_test_future(async {
        let mut transaction = store
            .begin_transaction()
            .await
            .expect("transaction should open");
        transaction
            .ensure_replication_group_material(material)
            .await
            .expect("pending activation material should store");
        transaction
            .upsert_pending_group_activation(record)
            .await
            .expect("pending activation should store");
        transaction
            .commit()
            .await
            .expect("transaction should commit");
    });
}

/// Builds pending material with the local index determined by the proposed member order.
fn pending_group_material(
    store: &dyn ReplicationStore,
    group_id: GroupId,
    members: Vec<MemberIdentity>,
    group_schema: GroupSchema,
) -> ReplicationGroupMaterialRecord {
    let mut group_record = inactive_group_record(group_id, members, group_schema);
    let local_member = wait_for_test_reply(store.local_member_identity()).unwrap();
    let local_index = group_record
        .member_keys
        .member_ids()
        .position(|member| member == &local_member)
        .expect("pending group should include the local member");
    group_record.local_member_index = MemberIndex::new(u32::try_from(local_index).unwrap());
    group_record.into_parts().0
}

pub(super) fn store_inactive_group_material(
    store: &dyn ReplicationStore,
    record: ReplicationGroupRecord,
) {
    let (material, _) = record.into_parts();
    wait_for_test_future(async {
        let mut transaction = store
            .begin_transaction()
            .await
            .expect("transaction should open");
        transaction
            .ensure_replication_group_material(material)
            .await
            .expect("inactive group material should store");
        transaction
            .commit()
            .await
            .expect("transaction should commit");
    });
}

pub(super) fn load_group_material(
    store: &dyn ReplicationStore,
    group_id: GroupId,
) -> Option<ReplicationGroupMaterialRecord> {
    wait_for_test_future(async {
        let mut transaction = store
            .begin_read_transaction()
            .await
            .expect("transaction should open");
        transaction
            .load_replication_group_material(&group_id)
            .await
            .expect("group material should load")
    })
}

pub(super) fn load_pending_group_decisions(
    store: &dyn ReplicationStore,
) -> Vec<PendingGroupDecisionRecord> {
    wait_for_test_future(async {
        let mut transaction = store
            .begin_read_transaction()
            .await
            .expect("read transaction should open");
        let records = transaction
            .load_pending_group_decisions()
            .await
            .expect("pending decisions should load");
        transaction
            .release()
            .await
            .expect("read transaction should release");
        records
    })
}

pub(super) fn load_pending_group_activations(
    store: &dyn ReplicationStore,
) -> Vec<PendingGroupActivationRecord> {
    wait_for_test_future(async {
        let mut transaction = store
            .begin_read_transaction()
            .await
            .expect("read transaction should open");
        let records = transaction
            .load_pending_group_activations()
            .await
            .expect("pending activations should load");
        transaction
            .release()
            .await
            .expect("read transaction should release");
        records
    })
}

pub(super) fn replay_one_pending_invitation(
    store: Arc<impl ReplicationStore + 'static>,
    group_id: GroupId,
) -> (
    Arc<ReplicationRuntime>,
    Box<dyn GroupInvitationResponder>,
    Arc<ListenerStub>,
) {
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_alice_id(), store, listener.clone());
    let runtime = load_runtime(builder);
    listener.wait_for_pending_group_event_count(1);
    let mut events = listener.take_pending_group_events();
    assert_eq!(events.len(), 1);
    match events.pop().expect("one pending event should replay") {
        CapturedPendingGroupEvent::GroupInvitation {
            invitation,
            respond,
        } => {
            assert_eq!(invitation.group_id, group_id);
            (runtime, respond, listener)
        }
        CapturedPendingGroupEvent::MigrationProposal { .. } => {
            panic!("expected replayed group invitation")
        }
    }
}

pub(super) fn accept_one_creation_invitation(
    listener: &ListenerStub,
    group_id: GroupId,
    expected_members: &[MemberIdentity],
) {
    listener.wait_for_pending_group_event_count(1);
    let mut events = listener.take_pending_group_events();
    assert_eq!(events.len(), 1);
    match events.pop().expect("one pending event should arrive") {
        CapturedPendingGroupEvent::GroupInvitation {
            invitation,
            respond,
        } => {
            assert_eq!(invitation.group_id, group_id);
            assert_eq!(invitation.source, GroupInvitationSource::Creation);
            assert_eq!(invitation.proposed_members.as_slice(), expected_members);
            wait_for_test_reply(respond.accept())
                .expect("creation invitation accept should persist");
        }
        CapturedPendingGroupEvent::MigrationProposal { .. } => {
            panic!("expected creation group invitation")
        }
    }
}

pub(super) fn load_runtime_fixture(
    application_id: ApplicationId,
    local_member: MemberIdentity,
    application_schemas: &'static ApplicationSchemas,
) -> RuntimeFixture<SqliteReplicationStore> {
    load_runtime_fixture_with_config(application_id, local_member, application_schemas, None)
}

/// Loads a runtime fixture with an optional TOML override.
fn load_runtime_fixture_with_config(
    application_id: ApplicationId,
    local_member: MemberIdentity,
    application_schemas: &'static ApplicationSchemas,
    runtime_config_toml: Option<&str>,
) -> RuntimeFixture<SqliteReplicationStore> {
    let listener = Arc::new(ListenerStub::default());
    let store = sqlite_store(local_member);
    let local_member = wait_for_test_reply(store.local_member_identity())
        .expect("local member identity should load");
    let builder = runtime_builder(application_id, store.clone(), listener.clone())
        .application_schemas(application_schemas);
    let builder = match runtime_config_toml {
        Some(config) => builder.runtime_config_toml(config),
        None => builder,
    };
    let runtime = load_runtime(builder);
    RuntimeFixture {
        local_member,
        runtime,
        listener,
        store: store.clone(),
        sqlite_owner: store,
    }
}

/// Load a runtime with injectable store failures and retain ownership for orderly cleanup.
pub(super) fn load_failing_runtime_fixture(
    application_id: ApplicationId,
    local_member: MemberIdentity,
    application_schemas: &'static ApplicationSchemas,
) -> RuntimeFixture<FailingStore<SqliteReplicationStore>> {
    let listener = Arc::new(ListenerStub::default());
    let sqlite_owner = sqlite_store(local_member.clone());
    let store = Arc::new(FailingStore::new(sqlite_owner.clone()));
    let builder = runtime_builder(application_id, store.clone(), listener.clone())
        .application_schemas(application_schemas);
    RuntimeFixture {
        local_member,
        runtime: load_runtime(builder),
        listener,
        store,
        sqlite_owner,
    }
}

#[test]
pub(super) fn runtime_api_returns_local_public_key_bundle() {
    let fixture =
        load_failing_runtime_fixture(app_alice_id(), alice_member(), ApplicationSchemas::EMPTY);
    fixture.store.fail_next_read_transaction();

    let bundle = wait_for_test_reply(fixture.runtime.local_public_key_bundle())
        .expect("local public key bundle should load");

    assert_eq!(
        bundle,
        test_public_keys(&alice_member()).public_key_bundle()
    );
    let error = wait_for_test_reply(fixture.runtime.known_member_keys())
        .expect_err("only the report should open a store transaction");
    assert!(matches!(
        error,
        ApiError::OperationFailed {
            source: KnownMemberKeysFailure::StoreRead { .. },
        }
    ));
}

#[test]
fn known_member_keys_classifies_block_lookup_and_read_release_failures() {
    let fixture =
        load_failing_runtime_fixture(app_alice_id(), alice_member(), ApplicationSchemas::EMPTY);
    let classification = retryable_key_store_failure();
    fixture
        .store
        .fail_next_fingerprint_block_lookup(classification);
    let lookup_error = wait_for_test_reply(fixture.runtime.known_member_keys())
        .expect_err("the fingerprint block lookup should fail");
    fixture.store.fail_next_read_release(classification);
    let release_error = wait_for_test_reply(fixture.runtime.known_member_keys())
        .expect_err("the read release should fail");
    for error in [lookup_error, release_error] {
        assert!(matches!(&error, ApiError::OperationFailed {
            source: KnownMemberKeysFailure::StoreRead { source },
        } if source.classification() == classification));
        assert_eq!(
            error.error_classification(),
            Some(classification.with_operation(ErrorOperation::ManagePublicKeys))
        );
    }
    wait_for_test_reply(fixture.runtime.known_member_keys()).expect("a fresh read should work");
}

#[test]
fn known_public_key_bundle_classifies_store_read_failures() {
    let fixture =
        load_failing_runtime_fixture(app_alice_id(), alice_member(), ApplicationSchemas::EMPTY);
    let missing_key = test_member_key_id(bob_member());
    let lookup =
        || wait_for_test_reply(fixture.runtime.known_public_key_bundle(missing_key.clone()));
    let classification = retryable_key_store_failure();

    fixture.store.fail_next_read_transaction();
    let open_error = lookup().expect_err("read opening failure must not look like missing keys");
    fixture
        .store
        .fault_next_exact_public_key_load(ExactPublicKeyLoadFault::StoreError(classification));
    let load_error = lookup().expect_err("binding read failure must not look like missing keys");
    fixture.store.fail_next_read_release(classification);
    let release_error = lookup().expect_err("releasing an empty lookup must still report failure");

    for (error, expected) in [
        (open_error, STORE_UNKNOWN),
        (load_error, classification),
        (release_error, classification),
    ] {
        assert!(matches!(&error, ApiError::OperationFailed {
            source: KnownPublicKeyBundleFailure::StoreRead { source, .. },
        } if source.classification() == expected));
        assert_eq!(
            error.error_classification(),
            Some(expected.with_operation(ErrorOperation::ManagePublicKeys))
        );
    }
    assert_eq!(lookup().expect("a fresh read should work"), None);
}

#[test]
fn known_public_key_bundle_rejects_an_unrelated_store_record() {
    let fixture =
        load_failing_runtime_fixture(app_alice_id(), alice_member(), ApplicationSchemas::EMPTY);
    let record = MemberPublicKeysRecord::from_public_keys(&test_public_keys(&alice_member()));
    let actual = record.key_id.clone();
    let wrong_member = MemberKeyId {
        member_id: bob_member(),
        fingerprint: actual.fingerprint,
    };
    let wrong_fingerprint = MemberKeyId {
        member_id: actual.member_id.clone(),
        fingerprint: test_member_key_id(bob_member()).fingerprint,
    };

    for requested in [wrong_member, wrong_fingerprint] {
        fixture
            .store
            .fault_next_exact_public_key_load(ExactPublicKeyLoadFault::ReplaceRecord(
                record.clone(),
            ));
        let error = wait_for_test_reply(fixture.runtime.known_public_key_bundle(requested.clone()))
            .expect_err("valid key material under a different binding must be rejected");
        assert!(matches!(&error, ApiError::OperationFailed {
            source: KnownPublicKeyBundleFailure::BindingMismatch { requested: reported, actual: returned, .. },
        } if *reported == requested && *returned == actual));
        assert_invalid_stored_key_classification(&error);
    }
}

#[test]
fn known_public_key_bundle_selects_the_exact_local_binding() {
    let bob = bob_member();
    let fixture = load_runtime_fixture(app_alice_id(), alice_member(), ApplicationSchemas::EMPTY);
    let first = test_public_keys(&bob);
    let second = test_public_keys(&carol_member());
    let mut second_record = MemberPublicKeysRecord::from_public_keys(&second);
    second_record.key_id.member_id = bob.clone();
    let mut transaction =
        wait_for_test_reply(fixture.store.begin_transaction()).expect("transaction should start");
    wait_for_test_reply(
        transaction.ensure_member_public_keys(MemberPublicKeysRecord::from_public_keys(&first)),
    )
    .expect("first binding should store");
    wait_for_test_reply(transaction.ensure_member_public_keys(second_record))
        .expect("second binding should store");
    wait_for_test_reply(transaction.commit()).expect("bindings should commit");

    let lookup = |member_id, fingerprint| {
        let key_id = MemberKeyId {
            member_id,
            fingerprint,
        };
        wait_for_test_reply(fixture.runtime.known_public_key_bundle(key_id))
            .expect("local lookup should succeed")
    };
    assert_eq!(
        lookup(bob.clone(), first.fingerprint()),
        Some(first.public_key_bundle())
    );
    assert_eq!(
        lookup(bob.clone(), second.fingerprint()),
        Some(second.public_key_bundle())
    );
    let alice_key = test_member_key_id(alice_member());
    assert_eq!(lookup(bob, alice_key.fingerprint), None);
    assert_eq!(lookup(alice_key.member_id, first.fingerprint()), None);
}

#[test]
pub(super) fn runtime_api_reports_known_member_key_trust() {
    let alice = alice_member();
    let bob = bob_member();
    let fixture =
        load_failing_runtime_fixture(app_alice_id(), alice.clone(), ApplicationSchemas::EMPTY);
    let record = MemberPublicKeysRecord::from_public_keys(&test_public_keys(&alice));
    let fingerprint = record.key_id.fingerprint;
    let mut shared_record = record.clone();
    shared_record.key_id.member_id = bob.clone();
    let mut transaction =
        wait_for_test_reply(fixture.store.begin_transaction()).expect("transaction should start");
    wait_for_test_reply(transaction.ensure_member_public_keys(record.clone()))
        .expect("local public keys should store");
    wait_for_test_reply(transaction.ensure_member_public_keys(shared_record))
        .expect("the same public keys should store under another identity");
    wait_for_test_reply(transaction.ensure_member_public_keys(
        MemberPublicKeysRecord::from_public_keys(&test_public_keys(&bob)),
    ))
    .expect("the other member's distinct public keys should store");
    wait_for_test_reply(transaction.ensure_member_key_trust_evidence(
        MemberKeyTrustEvidenceRecord {
            key_id: record.key_id,
            evidence_kind: MemberKeyTrustEvidenceKind::LocalExplicitTrust,
        },
    ))
    .expect("local trust evidence should store");
    wait_for_test_reply(transaction.commit()).expect("transaction should commit");

    let previous_lookup_count = fixture.store.fingerprint_block_lookup_count();
    let report = wait_for_test_reply(fixture.runtime.known_member_keys())
        .expect("known-member keys should load");
    assert_eq!(
        fixture.store.fingerprint_block_lookup_count() - previous_lookup_count,
        2
    );

    let local = report
        .members
        .iter()
        .find(|member| member.member_id == alice)
        .expect("local member keys should be reported");
    assert_eq!(local.keys.len(), 1);
    assert_eq!(local.keys[0].fingerprint, fingerprint);
    assert!(local.keys[0].trust.has_local_explicit_trust);
    let other = report
        .members
        .iter()
        .find(|member| member.member_id == bob)
        .expect("the other member's keys should be reported");
    assert_eq!(other.keys.len(), 2);
    let shared_key = other
        .keys
        .iter()
        .find(|key| key.fingerprint == fingerprint)
        .expect("the shared fingerprint should be reported for both members");
    assert!(!shared_key.trust.has_local_explicit_trust);
    wait_for_test_reply(fixture.runtime.shutdown()).expect("runtime should shut down");
}

#[test]
pub(super) fn runtime_api_assesses_and_records_public_key_bundle_feedback() {
    let bob = bob_member();
    let fixture = load_runtime_fixture(app_alice_id(), alice_member(), ApplicationSchemas::EMPTY);
    let bundle = test_public_keys(&bob).public_key_bundle();
    let fingerprint = bundle.fingerprint();
    let key_id = MemberKeyId {
        member_id: bob.clone(),
        fingerprint,
    };

    let initial_report = wait_for_test_reply(fixture.runtime.assess_public_key_bundle(
        AssessPublicKeyBundleRequest {
            bundle: bundle.clone(),
            candidate_member_ids: HashSet::from([bob.clone()]),
            material_storage: PublicKeyBundleAssessmentStorage::ReadOnly,
        },
    ))
    .expect("assessment should succeed");

    assert!(initial_report.known_bindings.is_empty());
    assert!(
        initial_report.candidate_members[0]
            .binding_for_bundle
            .is_none()
    );

    let stored_report = wait_for_test_reply(fixture.runtime.assess_public_key_bundle(
        AssessPublicKeyBundleRequest {
            bundle: bundle.clone(),
            candidate_member_ids: HashSet::from([bob.clone()]),
            material_storage: PublicKeyBundleAssessmentStorage::StoreCandidateBindings,
        },
    ))
    .expect("assessment should store candidate key material");

    let stored_binding = stored_report
        .known_bindings
        .iter()
        .find(|binding| binding.key_id == key_id)
        .expect("stored binding should be reported");
    assert!(!stored_binding.trust.has_local_explicit_trust);

    let known_members = wait_for_test_reply(fixture.runtime.known_member_keys())
        .expect("the new binding should be listed");
    let known_member = known_members
        .members
        .iter()
        .find(|member| member.member_id == bob)
        .expect("Bob should have a known binding");
    let [known_key] = known_member.keys.as_slice() else {
        panic!("expected one key for Bob, got {:?}", known_member.keys);
    };
    let known_key_id = MemberKeyId {
        member_id: known_member.member_id.clone(),
        fingerprint: known_key.fingerprint,
    };
    let looked_up = wait_for_test_reply(
        fixture
            .runtime
            .known_public_key_bundle(known_key_id.clone()),
    )
    .expect("the reported binding should load locally")
    .expect("the reported binding should exist");
    assert_eq!(looked_up, bundle);

    let assess = |bundle| {
        wait_for_test_reply(fixture.runtime.assess_public_key_bundle(
            AssessPublicKeyBundleRequest {
                bundle,
                candidate_member_ids: HashSet::from([bob.clone()]),
                material_storage: PublicKeyBundleAssessmentStorage::ReadOnly,
            },
        ))
        .expect("the looked-up bundle should be usable for read-only assessment")
    };
    let read_only_report = assess(looked_up.clone());
    assert_eq!(read_only_report, stored_report);
    assert!(!read_only_report.globally_blocked);

    wait_for_test_reply(fixture.runtime.record_public_key_bundle_feedback(
        RecordPublicKeyBundleFeedbackRequest {
            bundle: looked_up.clone(),
            feedback: PublicKeyBundleFeedback::TrustMember {
                member_id: bob.clone(),
            },
        },
    ))
    .expect("feedback should store");

    let updated_report = assess(looked_up.clone());
    let updated_binding = updated_report
        .known_bindings
        .iter()
        .find(|binding| binding.key_id == key_id)
        .expect("trusted binding should be reported");
    assert!(updated_binding.trust.has_local_explicit_trust);
    let trusted_bundle = wait_for_test_reply(fixture.runtime.known_public_key_bundle(known_key_id))
        .expect("trusted bindings should load")
        .expect("the trusted binding should exist");
    assert_eq!(trusted_bundle, looked_up);
    assert_eq!(assess(trusted_bundle), updated_report);
}

#[test]
fn blocked_fingerprint_is_reported_and_refuses_trust_without_creating_a_binding() {
    let fixture = load_runtime_fixture(app_alice_id(), alice_member(), ApplicationSchemas::EMPTY);
    let member_id = bob_member();
    let bundle = test_public_keys(&member_id).public_key_bundle();
    let fingerprint = bundle.fingerprint();
    let assess = |material_storage| {
        wait_for_test_reply(fixture.runtime.assess_public_key_bundle(
            AssessPublicKeyBundleRequest {
                bundle: bundle.clone(),
                candidate_member_ids: HashSet::from([member_id.clone()]),
                material_storage,
            },
        ))
        .expect("a blocked fingerprint should be reported successfully")
    };
    wait_for_test_reply(fixture.runtime.record_public_key_bundle_feedback(
        RecordPublicKeyBundleFeedbackRequest {
            bundle: bundle.clone(),
            feedback: PublicKeyBundleFeedback::BlockFingerprint,
        },
    ))
    .expect("blocking should commit even without known bindings");

    let error = wait_for_test_reply(fixture.runtime.record_public_key_bundle_feedback(
        RecordPublicKeyBundleFeedbackRequest {
            bundle: bundle.clone(),
            feedback: PublicKeyBundleFeedback::TrustMember {
                member_id: member_id.clone(),
            },
        },
    ))
    .expect_err("trust should be refused");
    assert!(matches!(&error, ApiError::OperationFailed {
        source: PublicKeyBundleFeedbackFailure::BlockedTrust { key_id },
    } if key_id.member_id == member_id && key_id.fingerprint == fingerprint));
    let classification = error
        .error_classification()
        .expect("trust refusal should be classified");
    assert_eq!(classification.scope, ErrorScope::Record);
    assert_eq!(classification.class, ErrorClass::ConflictingState);
    assert_eq!(classification.resolution, ErrorResolution::Reconcile);

    let report = assess(PublicKeyBundleAssessmentStorage::ReadOnly);
    assert!(report.globally_blocked);
    assert_eq!(report.known_bindings, []);

    assess(PublicKeyBundleAssessmentStorage::StoreCandidateBindings);
    let report = assess(PublicKeyBundleAssessmentStorage::ReadOnly);
    let [binding] = report.known_bindings.as_slice() else {
        panic!("expected one binding, got {:?}", report.known_bindings);
    };
    let blocked_bundle = wait_for_test_reply(
        fixture
            .runtime
            .known_public_key_bundle(binding.key_id.clone()),
    )
    .expect("blocked bindings should load");
    assert_eq!(blocked_bundle, Some(bundle.clone()));
    assert_eq!(assess(PublicKeyBundleAssessmentStorage::ReadOnly), report);
    assert_eq!(
        binding.key_id,
        MemberKeyId {
            member_id,
            fingerprint
        }
    );
    assert!(!binding.trust.has_local_explicit_trust);
    assert_eq!(binding.authority.len(), AuthorityScope::VALUES.len());
    for scope in AuthorityScope::VALUES {
        let expected = MemberKeyAuthorityReport {
            scope,
            decision: PermissionDecision::Deny(PermissionDenialReason::FingerprintBlocked),
        };
        assert!(
            binding.authority.contains(&expected),
            "missing blocked decision for {scope:?}: {:?}",
            binding.authority
        );
    }
}

#[test]
fn key_assessment_classifies_corrupt_exact_bindings_in_both_modes() {
    let fixture = load_runtime_fixture(app_alice_id(), alice_member(), ApplicationSchemas::EMPTY);
    let corrupt_member = bob_member();
    let other_candidate = carol_member();
    let bundle = test_public_keys(&corrupt_member).public_key_bundle();
    let mut mismatched =
        MemberPublicKeysRecord::from_public_keys(&test_public_keys(&alice_member()));
    let actual = mismatched.key_id.fingerprint;
    mismatched.key_id = MemberKeyId {
        member_id: corrupt_member.clone(),
        fingerprint: bundle.fingerprint(),
    };
    let key_id = mismatched.key_id.clone();
    let mut malformed = mismatched.clone();
    malformed.signing_public_key = Box::default();

    let assess = |material_storage| {
        wait_for_test_reply(fixture.runtime.assess_public_key_bundle(
            AssessPublicKeyBundleRequest {
                bundle: bundle.clone(),
                candidate_member_ids: HashSet::from([
                    corrupt_member.clone(),
                    other_candidate.clone(),
                ]),
                material_storage,
            },
        ))
        .expect_err("assessment should report corrupt stored key material")
    };

    for (record, invalid_encoding) in [(malformed, true), (mismatched, false)] {
        wait_for_test_future(fixture.store.write_raw_member_public_keys_for_test(&record))
            .expect("corrupt fixture bytes should be written directly");

        let lookup = wait_for_test_reply(fixture.runtime.known_public_key_bundle(key_id.clone()))
            .expect_err("lookup should report corrupt stored key material");
        assert_invalid_stored_key_classification(&lookup);
        let ApiError::OperationFailed {
            source: KnownPublicKeyBundleFailure::InvalidKeyMaterial { source },
        } = lookup
        else {
            panic!("unexpected lookup error: {lookup:?}");
        };
        match source {
            StoredPublicKeyMaterialFailure::InvalidKeyEncoding {
                key_id: reported,
                source: flotsync_security::SecurityError::InvalidKeyLength { .. },
                ..
            } if invalid_encoding => assert_eq!(reported, key_id),
            StoredPublicKeyMaterialFailure::FingerprintMismatch {
                key_id: reported,
                actual: reported_actual,
                ..
            } if !invalid_encoding => {
                assert_eq!(reported, key_id);
                assert_eq!(reported_actual, actual);
            }
            other => panic!("unexpected lookup cause: {other:?}"),
        }

        for mode in [
            PublicKeyBundleAssessmentStorage::ReadOnly,
            PublicKeyBundleAssessmentStorage::StoreCandidateBindings,
        ] {
            let error = assess(mode);
            assert_invalid_stored_key_classification(&error);
            let ApiError::OperationFailed { source } = error else {
                panic!("unexpected assessment error for {mode:?}: {error:?}");
            };
            match source {
                PublicKeyBundleAssessmentFailure::InvalidKeyEncoding {
                    key_id: reported,
                    source: flotsync_security::SecurityError::InvalidKeyLength { .. },
                } if invalid_encoding => assert_eq!(reported, key_id),
                PublicKeyBundleAssessmentFailure::FingerprintMismatch {
                    key_id: reported,
                    actual: reported_actual,
                } if !invalid_encoding => {
                    assert_eq!(reported, key_id);
                    assert_eq!(reported_actual, actual);
                }
                other => panic!("unexpected key assessment cause: {other:?}"),
            }
        }
        let mut read = wait_for_test_reply(fixture.store.begin_read_transaction())
            .expect("verification read should begin");
        let records =
            wait_for_test_reply(read.load_member_public_keys_for_fingerprint(&key_id.fingerprint))
                .expect("verification read should load records");
        assert_eq!(
            records,
            [record],
            "failed assessment must leave only the original binding"
        );
        wait_for_test_reply(read.release()).expect("verification read should release");
    }
}

/// Check the classification shared by operations that encounter inconsistent stored key data.
fn assert_invalid_stored_key_classification(error: &impl ErrorClassificationSource) {
    let classification = error
        .error_classification()
        .expect("invalid data should be classified");
    assert_eq!(classification.scope, ErrorScope::Record);
    assert_eq!(classification.class, ErrorClass::InvalidData);
    assert_eq!(classification.resolution, ErrorResolution::Repair);
    assert_eq!(classification.operation, ErrorOperation::ManagePublicKeys);
}

#[test]
fn key_assessment_reports_commit_status_for_store_failures() {
    let fixture =
        load_failing_runtime_fixture(app_alice_id(), alice_member(), ApplicationSchemas::EMPTY);
    let bundle = test_public_keys(&bob_member()).public_key_bundle();
    let assess = |material_storage| {
        wait_for_test_reply(fixture.runtime.assess_public_key_bundle(
            AssessPublicKeyBundleRequest {
                bundle: bundle.clone(),
                candidate_member_ids: HashSet::from([bob_member()]),
                material_storage,
            },
        ))
    };
    let classification = retryable_key_store_failure();
    fixture.store.fail_next_read_release(classification);
    let error = assess(PublicKeyBundleAssessmentStorage::ReadOnly)
        .expect_err("releasing the read-only assessment should fail");
    assert!(matches!(&error, ApiError::OperationFailed {
        source: PublicKeyBundleAssessmentFailure::StoreAccess {
            commit_status: CommitStatus::NotAttempted,
            source,
        },
    } if source.classification() == classification));
    assert_eq!(
        error.error_classification(),
        Some(classification.with_operation(ErrorOperation::ManagePublicKeys))
    );

    fixture
        .store
        .fail_key_write_after_binding(bundle.fingerprint(), classification);
    let error = assess(PublicKeyBundleAssessmentStorage::StoreCandidateBindings)
        .expect_err("report failure should abort the candidate write");
    assert!(matches!(&error, ApiError::OperationFailed {
        source: PublicKeyBundleAssessmentFailure::StoreAccess {
            commit_status: CommitStatus::NotAttempted,
            source,
        },
    } if source.classification() == classification));
    assert_eq!(
        error.error_classification(),
        Some(classification.with_operation(ErrorOperation::ManagePublicKeys))
    );
    assert_eq!(
        assess(PublicKeyBundleAssessmentStorage::ReadOnly)
            .expect("the read-only assessment should succeed")
            .known_bindings,
        []
    );

    fixture.store.fail_after_next_commit_with(classification);
    let error = assess(PublicKeyBundleAssessmentStorage::StoreCandidateBindings)
        .expect_err("candidate commit should report an error");
    assert!(matches!(&error, ApiError::OperationFailed {
        source: PublicKeyBundleAssessmentFailure::StoreAccess {
            commit_status: CommitStatus::Uncertain,
            source,
        },
    } if source.classification() == classification));
    assert_uncertain_key_commit(&error, classification);
    let report = assess(PublicKeyBundleAssessmentStorage::ReadOnly).unwrap();
    assert_eq!(report.known_bindings.len(), 1);
    assert!(!report.known_bindings[0].trust.has_local_explicit_trust);
}

#[test]
fn key_feedback_distinguishes_pre_commit_failure_from_commit_uncertainty() {
    let fixture =
        load_failing_runtime_fixture(app_alice_id(), alice_member(), ApplicationSchemas::EMPTY);
    let bundle = test_public_keys(&bob_member()).public_key_bundle();
    let trust = || {
        wait_for_test_reply(fixture.runtime.record_public_key_bundle_feedback(
            RecordPublicKeyBundleFeedbackRequest {
                bundle: bundle.clone(),
                feedback: PublicKeyBundleFeedback::TrustMember {
                    member_id: bob_member(),
                },
            },
        ))
    };
    let assess = || {
        wait_for_test_reply(fixture.runtime.assess_public_key_bundle(
            AssessPublicKeyBundleRequest {
                bundle: bundle.clone(),
                candidate_member_ids: HashSet::from([bob_member()]),
                material_storage: PublicKeyBundleAssessmentStorage::ReadOnly,
            },
        ))
        .expect("the read-only assessment should succeed")
    };

    let classification = retryable_key_store_failure();
    fixture
        .store
        .fail_key_write_after_binding(bundle.fingerprint(), classification);
    let error = trust().expect_err("trust failure should also roll back the binding");
    assert!(matches!(&error, ApiError::OperationFailed {
        source: PublicKeyBundleFeedbackFailure::StoreAccess {
            commit_status: CommitStatus::NotAttempted,
            source,
        },
    } if source.classification() == classification));
    assert_eq!(
        error.error_classification(),
        Some(classification.with_operation(ErrorOperation::ManagePublicKeys))
    );
    assert_eq!(assess().known_bindings, []);

    fixture.store.fail_after_next_commit_with(classification);
    let error = trust().expect_err("feedback commit should report an error");
    assert!(matches!(&error, ApiError::OperationFailed {
        source: PublicKeyBundleFeedbackFailure::StoreAccess {
            commit_status: CommitStatus::Uncertain,
            source,
        },
    } if source.classification() == classification));
    assert_uncertain_key_commit(&error, classification);
    let report = assess();
    assert_eq!(report.known_bindings.len(), 1);
    assert!(report.known_bindings[0].trust.has_local_explicit_trust);
}

/// Returns a store failure that is safe to retry before an operation attempts commit.
fn retryable_key_store_failure() -> ErrorClassification {
    STORE_UNKNOWN
        .with_scope(ErrorScope::Transaction)
        .with_class(ErrorClass::ConcurrentAccess)
        .with_resolution(ErrorResolution::Retry)
}

/// Checks that commit uncertainty overrides the backend's retry advice.
fn assert_uncertain_key_commit(error: &impl ErrorClassificationSource, store: ErrorClassification) {
    assert_eq!(
        error.error_classification(),
        Some(
            store
                .with_operation(ErrorOperation::ManagePublicKeys)
                .with_scope(ErrorScope::Request)
                .with_resolution(ErrorResolution::Reconcile)
        ),
    );
}

/// Loads a mutually trusted pair of title runtimes with an optional TOML override for Bob.
pub(super) fn load_title_runtime_pair_with_trust(
    bob_runtime_config_toml: Option<&str>,
) -> (
    RuntimeFixture<SqliteReplicationStore>,
    RuntimeFixture<SqliteReplicationStore>,
) {
    let alice_member = alice_member();
    let bob_member = bob_member();
    let alice_fixture = load_runtime_fixture(
        app_alice_id(),
        alice_member.clone(),
        &TITLE_APPLICATION_SCHEMAS,
    );
    let bob_fixture = load_runtime_fixture_with_config(
        app_bob_id(),
        bob_member.clone(),
        &TITLE_APPLICATION_SCHEMAS,
        bob_runtime_config_toml,
    );
    provision_test_security(
        alice_fixture.store.as_ref(),
        &alice_member,
        [bob_member.clone()],
    );
    provision_test_security(
        bob_fixture.store.as_ref(),
        &bob_member,
        [alice_member.clone()],
    );
    (alice_fixture, bob_fixture)
}

/// Load runtimes with mutual explicit trust and all-to-all route-establishment watches.
pub(super) fn load_mutually_trusted_runtime_mesh<const N: usize>(
    entries: &[(ApplicationId, MemberIdentity); N],
) -> (
    ReservedSocketLease,
    [RuntimeFixture<SqliteReplicationStore>; N],
) {
    load_mutually_trusted_runtime_mesh_with_store(entries, |store| store)
}

/// Load a trusted runtime mesh whose backing stores can be wrapped for test instrumentation.
pub(super) fn load_mutually_trusted_runtime_mesh_with_store<const N: usize, S>(
    entries: &[(ApplicationId, MemberIdentity); N],
    wrap_store: impl Fn(Arc<SqliteReplicationStore>) -> Arc<S>,
) -> (ReservedSocketLease, [RuntimeFixture<S>; N])
where
    S: ReplicationStore + 'static,
{
    let endpoint_lease = reserve_sockets(&[ReservedSocketKind::UdpSocket; N]);
    let stores = entries
        .each_ref()
        .map(|(_, member)| sqlite_store(member.clone()));

    for (local_index, ((_, local_member), store)) in entries.iter().zip(stores.iter()).enumerate() {
        let mut trusted_members = Vec::with_capacity(N.saturating_sub(1));
        for (peer_index, (_, peer_member)) in entries.iter().enumerate() {
            if peer_index != local_index {
                trusted_members.push(peer_member.clone());
            }
        }
        provision_test_security(store.as_ref(), local_member, trusted_members);
    }

    let fixtures = entries
        .iter()
        .zip(stores)
        .map(|((application_id, local_member), sqlite_owner)| {
            let listener = Arc::new(ListenerStub::default());
            let store = wrap_store(sqlite_owner.clone());
            let builder = runtime_builder(application_id.clone(), store.clone(), listener.clone());
            let runtime = load_runtime(builder);
            RuntimeFixture {
                local_member: local_member.clone(),
                runtime,
                listener,
                store,
                sqlite_owner,
            }
        })
        .collect_array()
        .expect("entry and store arrays should retain their shared const-generic length");
    for (local_index, fixture) in fixtures.iter().enumerate() {
        let mut watches = Vec::with_capacity(N.saturating_sub(1));
        for (peer_index, peer_fixture) in fixtures.iter().enumerate() {
            if peer_index != local_index {
                watches.push(flotsync_routes::route_establishment::WatchedRoute {
                    route: flotsync_discovery::protocol::DiscoveryRoute::Udp(
                        peer_fixture.runtime.advertised_loopback_udp_addr_for_test(),
                    ),
                    expected_member: Some(peer_fixture.local_member.clone()),
                });
            }
        }
        fixture
            .runtime
            .replace_route_establishment_watches_for_test(watches);
    }
    (endpoint_lease, fixtures)
}

pub(super) fn start_host(local_member: &MemberIdentity) -> TestDeliveryRuntimeHost {
    let store = provisioned_sqlite_store(local_member);
    provision_test_security(store.as_ref(), local_member, []);
    let security = load_test_runtime_security(store.clone(), local_member);
    let listener = Arc::new(ListenerStub::default());
    let group_state = load_group_state_for_test(local_member, ApplicationSchemas::EMPTY, &store);
    let args = DeliveryRuntimeHostPrepareArgs {
        local_member,
        group_memberships: group_state,
        store: store.clone(),
        config: ReplicationConfig::default(),
        security,
        runtime_config_fragments: smallvec::SmallVec::new(),
        logging: None,
    };
    let host = kompact::prelude::block_on(DeliveryRuntimeHost::prepare(args))
        .expect("host should prepare");
    kompact::prelude::block_on(host.activate_runtime(listener)).expect("host should start");
    host.wait_for_runtime_startup();
    SqliteStoreTestOwner::new(host, store)
}

/// Load current group metadata for immediate-start host tests without preparing application rows.
pub(super) fn load_group_state_for_test<S>(
    local_member: &MemberIdentity,
    application_schemas: &'static ApplicationSchemas,
    store: &Arc<S>,
) -> Arc<SharedGroupState>
where
    S: ReplicationStore + 'static,
{
    let mut transaction = wait_for_test_reply(store.begin_read_transaction())
        .expect("runtime test group-state transaction should open");
    let records = wait_for_test_reply(transaction.load_replication_groups())
        .expect("runtime test group records should load");
    wait_for_test_reply(transaction.release())
        .expect("runtime test group-state transaction should release");
    let snapshot =
        RuntimeGroupStateSnapshot::from_records(local_member, application_schemas, records)
            .expect("runtime test group records should form valid state");
    let group_state = Arc::new(SharedGroupState::new(application_schemas));
    group_state.replace(snapshot);
    group_state
}

/// Build the runtime configuration shared by ordinary runtime tests.
pub(super) fn runtime_builder<S>(
    application_id: ApplicationId,
    store: Arc<S>,
    listener: Arc<ListenerStub>,
) -> ReplicationRuntimeBuilder
where
    S: ReplicationStore + 'static,
{
    ReplicationRuntime::builder(application_id)
        .store(store)
        .listener(listener)
}

/// Load a runtime from a complete test builder using the store-provisioned test security.
pub(super) fn load_runtime(builder: ReplicationRuntimeBuilder) -> Arc<ReplicationRuntime> {
    let store = builder
        .store_ref()
        .expect("test runtime builder must provide a store")
        .clone();
    let local_member = wait_for_test_reply(store.local_member_identity())
        .expect("local member identity should load");
    let security = load_test_runtime_security(store.clone(), &local_member);
    let inputs = builder
        .into_validated_with_security(security)
        .expect("test runtime inputs should be complete");
    wait_for_test_reply(load_replication_runtime_typed_with_security_for_test(
        inputs,
    ))
    .expect("runtime should load")
}

pub(super) fn static_peer_route_toml(peer: &MemberIdentity, remote_addr: SocketAddr) -> String {
    format!(
        r#"
        [[flotsync.replication.runtime.static-peer-routes]]
        name = "{peer}"
        protocol = "udp"
        ip = "{ip}"
        port = {port}
        "#,
        ip = remote_addr.ip(),
        port = remote_addr.port(),
    )
}

pub(super) fn local_endpoint_toml(local_addr: SocketAddr) -> String {
    format!(
        r#"
        [flotsync.io]
        bind-reuse-address = true

        [flotsync.replication.runtime]
        local-endpoint-bind-addr = "{local_addr}"
        "#,
    )
}

pub(super) fn persist_group_in_store<S>(store: &S, group: ReplicationGroupRecord)
where
    S: ReplicationStore + ?Sized,
{
    let mut transaction =
        wait_for_test_reply(store.begin_transaction()).expect("transaction should start");
    wait_for_test_reply(transaction.insert_replication_group(group)).expect("group should persist");
    wait_for_test_reply(transaction.commit()).expect("transaction should commit");
}

pub(super) fn persist_group_lifecycle(
    store: &dyn ReplicationStore,
    group_id: &GroupId,
    lifecycle: ReplicationGroupLifecycle,
) {
    let mut transaction =
        wait_for_test_reply(store.begin_transaction()).expect("transaction should start");
    wait_for_test_reply(transaction.update_replication_group_lifecycle(group_id, lifecycle))
        .expect("group lifecycle should store");
    wait_for_test_reply(transaction.commit()).expect("transaction should commit");
}

/// Change a test group's lifecycle in storage and refresh it in the already started runtime.
pub(super) fn set_live_group_lifecycle(
    runtime: &ReplicationRuntime,
    store: &dyn ReplicationStore,
    group_id: GroupId,
    members: &GroupMembers,
    lifecycle: ReplicationGroupLifecycle,
) {
    persist_group_lifecycle(store, &group_id, lifecycle);
    runtime
        .install_group_for_test(group_id, members.clone())
        .expect("runtime should publish the updated lifecycle");
}

pub(super) fn inactive_group_record(
    group_id: GroupId,
    members: Vec<MemberIdentity>,
    group_schema: GroupSchema,
) -> ReplicationGroupRecord {
    let member_count = members.len();
    ReplicationGroupRecord {
        group_id,
        member_keys: test_group_member_keys(members),
        local_member_index: MemberIndex::new(0),
        group_schema,
        version_vector: VersionVector::initial(
            NonZeroUsize::new(member_count).expect("group should not be empty"),
        ),
        lifecycle: ReplicationGroupLifecycle::Open,
        security_material: current_slice_placeholder_group_security_material(group_id),
        ..Default::default()
    }
}

pub(super) fn metadata_initial_snapshot(
    group_id: GroupId,
    member_count: NonZeroUsize,
) -> InitialSnapshot {
    InitialSnapshot::Metadata(InitialSnapshotMetadata {
        primary_ref: SnapshotRef {
            group_id,
            versions: VersionVector::initial(member_count),
        },
        equivalent_refs: smallvec::SmallVec::default(),
        record_count: Some(1),
    })
}

pub(super) fn persist_group_membership_for_member<S>(
    store: &S,
    group_id: GroupId,
    members: Vec<MemberIdentity>,
    local_member_index: u32,
) where
    S: ReplicationStore + ?Sized,
{
    let member_count = members.len();
    persist_group_in_store(
        store,
        ReplicationGroupRecord {
            group_id,
            member_keys: test_group_member_keys(members),
            local_member_index: MemberIndex::new(local_member_index),
            group_schema: GroupSchema::default(),
            version_vector: VersionVector::initial(
                NonZeroUsize::new(member_count).expect("group should not be empty"),
            ),
            lifecycle: ReplicationGroupLifecycle::Open,
            security_material: current_slice_placeholder_group_security_material(group_id),
            ..Default::default()
        },
    );
}

pub(super) fn persist_alice_group_with_security_material(
    store: &dyn ReplicationStore,
    group_id: GroupId,
    security_material: EncryptedGroupSecurityMaterial,
) {
    persist_group_in_store(
        store,
        ReplicationGroupRecord {
            group_id,
            member_keys: test_group_member_keys(vec![alice_member()]),
            local_member_index: MemberIndex::new(0),
            group_schema: GroupSchema::default(),
            version_vector: VersionVector::initial(NonZeroUsize::new(1).unwrap()),
            lifecycle: ReplicationGroupLifecycle::Open,
            security_material,
            ..Default::default()
        },
    );
}

pub(super) fn security_load_error(
    error: LoadError,
    expected_application_id: &ApplicationId,
) -> LoadSecurityError {
    match error {
        LoadError::Security {
            application_id,
            source,
        } => {
            assert_eq!(&application_id, expected_application_id);
            *source
        }
        other => panic!("unexpected load error: {other:?}"),
    }
}

pub(super) fn load_persisted_group<S>(store: &S, group_id: GroupId) -> ReplicationGroupRecord
where
    S: ReplicationStore + ?Sized,
{
    let mut transaction =
        wait_for_test_reply(store.begin_transaction()).expect("transaction should start");
    let group = wait_for_test_reply(transaction.load_replication_group(&group_id))
        .expect("group should load")
        .expect("group should exist");
    wait_for_test_reply(transaction.commit()).expect("transaction should commit");
    group
}

pub(super) fn load_persisted_groups<S>(store: &S) -> Vec<ReplicationGroupRecord>
where
    S: ReplicationStore + ?Sized,
{
    let mut transaction =
        wait_for_test_reply(store.begin_transaction()).expect("transaction should start");
    let groups =
        wait_for_test_reply(transaction.load_replication_groups()).expect("groups should load");
    wait_for_test_reply(transaction.commit()).expect("transaction should commit");
    groups
}

pub(super) fn load_persisted_update<S>(
    store: &S,
    group_id: GroupId,
    update_id: UpdateId,
) -> Option<ReplicationUpdateRecord>
where
    S: ReplicationStore + ?Sized,
{
    let mut transaction =
        wait_for_test_reply(store.begin_transaction()).expect("transaction should start");
    let update = wait_for_test_reply(transaction.load_replication_update(&group_id, update_id))
        .expect("update should load");
    wait_for_test_reply(transaction.commit()).expect("transaction should commit");
    update
}

pub(super) fn load_persisted_row_slice<S>(
    store: &S,
    group_id: GroupId,
    dataset_id: &DatasetId,
    row_keys: impl IntoIterator<Item = RowKey>,
) -> DatasetRowStateSlice
where
    S: ReplicationStore + ?Sized,
{
    let requested_row_keys: Vec<_> = row_keys.into_iter().collect();
    let mut requested_row_keys = requested_row_keys.iter();
    let mut transaction =
        wait_for_test_reply(store.begin_transaction()).expect("transaction should start");
    let group = wait_for_test_reply(transaction.load_replication_group(&group_id))
        .expect("group should load")
        .expect("group should exist");
    let schema = group
        .group_schema
        .schema(dataset_id)
        .expect("dataset should belong to the group");
    let row_slice = wait_for_test_reply(transaction.load_dataset_rows(
        GroupDatasetSchemaRef {
            group_id: &group_id,
            dataset_id,
            schema: schema.as_schema(),
        },
        &mut requested_row_keys,
    ))
    .expect("row slice should load");
    wait_for_test_reply(transaction.commit()).expect("transaction should commit");
    row_slice
}

pub(super) fn group_read_token(runtime: &ReplicationRuntime, group_id: GroupId) -> GroupReadToken {
    runtime.group_read_token_for_test(group_id)
}

pub(super) fn publish_changes(
    runtime: &dyn ReplicationApi,
    read_token: GroupReadToken,
    changes: Vec<RowMutation>,
) -> PublishReceipt {
    wait_for_test_reply(runtime.publish_changes(PublishChangesRequest {
        read_token,
        changes,
    }))
    .expect("publish should succeed")
}

pub(super) fn publish_direct_peer_routes(
    alice_runtime: &Arc<ReplicationRuntime>,
    alice_member: &MemberIdentity,
    bob_runtime: &Arc<ReplicationRuntime>,
    bob_member: &MemberIdentity,
) {
    alice_runtime.publish_direct_peer_route_for_test(
        bob_member.clone(),
        bob_runtime.advertised_loopback_udp_addr_for_test(),
    );
    bob_runtime.publish_direct_peer_route_for_test(
        alice_member.clone(),
        alice_runtime.advertised_loopback_udp_addr_for_test(),
    );
}

pub(super) fn title_update_message(
    group_id: GroupId,
    dataset_id: DatasetId,
    row_raw: u128,
    title: &str,
    update_id: UpdateId,
    read_versions: VersionVector,
) -> (RowId, UpdateMessage) {
    let row_id = test_row_id(group_id, dataset_id, row_raw);
    let mut source_dataset = LocalDataset::new(title_schema_static());
    let message = title_update_message_for_row(
        &mut source_dataset,
        &row_id,
        title,
        update_id,
        read_versions,
    );
    (row_id, message)
}

/// Build two successive updates to one title row with matching causal frontiers.
pub(super) fn consecutive_title_update_messages(
    group_id: GroupId,
    dataset_id: DatasetId,
    row_raw: u128,
) -> (RowId, UpdateMessage, UpdateMessage) {
    let row_id = test_row_id(group_id, dataset_id, row_raw);
    let mut source_dataset = LocalDataset::new(title_schema_static());
    let member_count = NonZeroUsize::new(2).expect("group has two members");
    let first = title_update_message_for_row(
        &mut source_dataset,
        &row_id,
        "first",
        UpdateId {
            version: 1,
            node_index: 0,
        },
        VersionVector::initial(member_count),
    );
    let second = title_update_message_for_row(
        &mut source_dataset,
        &row_id,
        "second",
        UpdateId {
            version: 2,
            node_index: 0,
        },
        VersionVector::initial(member_count).with_version_at(0, 1),
    );
    (row_id, first, second)
}

pub(super) fn title_update_message_for_row(
    source_dataset: &mut LocalDataset,
    row_id: &RowId,
    title: &str,
    update_id: UpdateId,
    read_versions: VersionVector,
) -> UpdateMessage {
    let operation = apply_local_upsert(
        source_dataset,
        row_id,
        crate::row_values! { "title" => title },
        update_id,
    )
    .expect("operation should build")
    .expect("operation should apply")
    .encoded_operation;
    UpdateMessage {
        group_id: row_id.group_id,
        update_id,
        read_versions,
        dataset_updates: vec![DatasetUpdateMessage {
            dataset_id: row_id.dataset_id.clone(),
            operations: vec![operation],
        }],
    }
}

pub(super) fn snapshot_string_field(
    store: &dyn ReplicationStore,
    group_id: GroupId,
    dataset_id: &DatasetId,
    row_id: &RowId,
    field_name: &str,
) -> String {
    let slice = load_persisted_row_slice(store, group_id, dataset_id, [row_id.row_key]);
    let stored_row = loaded_state_row(&slice, &row_id.row_key).expect("stored row should exist");
    let schema = Schema::try_from_fields(slice.state_rows.schema().fields().cloned())
        .expect("stored row schema should remain valid");
    let materialised = flotsync_messages::InMemoryStateData::from_row_snapshots_with_tombstones(
        schema,
        [flotsync_data_types::schema::datamodel::RowRecord {
            row_id: row_id.row_key.0,
            snapshot: stored_row.snapshot(),
            tombstoned: stored_row.metadata().tombstoned,
        }],
    )
    .expect("stored row should materialise");
    materialised
        .get_row(&row_id.row_key.0)
        .expect("materialised row should exist")
        .get_field_value::<str>(field_name)
        .expect("stored field should decode")
        .into_owned()
}

pub(super) fn wait_for_group_install(runtime: &Arc<ReplicationRuntime>, group_id: GroupId) {
    eventually(
        TEST_WAIT_TIMEOUT,
        || {
            runtime
                .membership_snapshot_for_test()
                .contains_group(&group_id)
        },
        "timed out waiting for runtime to install group",
    );
}

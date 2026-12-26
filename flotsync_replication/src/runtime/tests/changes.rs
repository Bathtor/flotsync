//! Local change publication, snapshots, and rebase scenarios.

use super::*;
use crate::api::{
    ErrorClass,
    ErrorClassificationSource as _,
    ErrorOperation,
    ErrorResolution,
    ErrorScope,
    STORE_UNKNOWN,
    SummaryFailure,
};
use flotsync_data_types::{
    Direction,
    OperationError,
    PrimitiveType,
    schema::{BasicDataType, NullableBasicDataType, values::PrimitiveValue},
};
use kompact::prelude::Fulfillable;
use std::{assert_matches, error::Error};

/// Create a one-member group using the title schema shared by the publication tests.
fn create_title_group(runtime: &dyn ReplicationApi, member: MemberIdentity) -> GroupId {
    wait_for_test_reply(runtime.create_group(CreateGroupRequest {
        members: vec![member],
        group_schema: docs_group_schema(),
        ..Default::default()
    }))
    .expect("title group creation should succeed")
}

/// Publish an insert and an update in a fresh group and check both listener projections.
fn check_register_update(
    schemas: &'static ApplicationSchemas,
    initial: NullableBasicValue,
    target: NullableBasicValue,
) {
    let schema = schemas
        .get(&docs_dataset_id())
        .expect("docs schema should exist");
    let fixture = load_runtime_fixture(app_alice_id(), alice_member(), schemas);
    let api: &dyn ReplicationApi = fixture.runtime.as_ref();
    let group_id = wait_for_test_reply(api.create_group(CreateGroupRequest {
        members: vec![alice_member()],
        group_schema: docs_group_schema_from_schema(schema),
        ..Default::default()
    }))
    .expect("register group creation should succeed");
    let row_id = test_row_id(group_id, docs_dataset_id(), 1);
    let mut read_token = fixture
        .listener
        .captured_data_change_read_tokens()
        .pop()
        .expect("group creation should supply the initial read token");
    for (index, value) in [initial, target].into_iter().enumerate() {
        let change = RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! { "v" => value.clone() },
        };
        read_token = publish_changes(api, read_token, vec![change]).read_token;
        // The group introduction precedes the insert and update.
        let events = fixture.listener.captured_data_changes();
        assert_eq!(
            events[index + 1].rows,
            vec![CapturedRowChange::Register {
                row_id: row_id.clone(),
                value,
            }]
        );
    }
}

// Each runtime needs a process-static registry containing only its test schema.
macro_rules! register_update_test {
    ($name:ident, $ty:ident, $initial:expr, $target:expr) => {
        #[test]
        fn $name() {
            static SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
                Schema::from_fields([Field::latest_value_wins(
                    "v",
                    NullableBasicDataType::Nullable(BasicDataType::Primitive(PrimitiveType::$ty)),
                )])
            });
            static SCHEMAS: LazyLock<ApplicationSchemas> = LazyLock::new(|| {
                ApplicationSchemas::try_from_lazy_entry("docs", &SCHEMA)
                    .expect("register schema should be valid")
            });
            check_register_update(&SCHEMAS, $initial, $target);
        }
    };
}

register_update_test!(
    publish_register_null_to_timestamp,
    Timestamp,
    NullableBasicValue::Null,
    PrimitiveValue::Timestamp(1).into()
);
register_update_test!(
    publish_register_null_to_binary,
    Binary,
    NullableBasicValue::Null,
    PrimitiveValue::Binary(vec![1, 2, 3]).into()
);
register_update_test!(
    publish_register_timestamp_to_timestamp,
    Timestamp,
    PrimitiveValue::Timestamp(1).into(),
    PrimitiveValue::Timestamp(2).into()
);
register_update_test!(
    publish_register_timestamp_to_null,
    Timestamp,
    PrimitiveValue::Timestamp(1).into(),
    NullableBasicValue::Null
);
register_update_test!(
    publish_register_null_to_string,
    String,
    NullableBasicValue::Null,
    "updated".into()
);

#[test]
fn publish_changes_persists_applied_update_and_snapshot_state() {
    let alice_member = alice_member();
    let dataset_id = docs_dataset_id();
    let fixture = load_runtime_fixture(
        app_alice_id(),
        alice_member.clone(),
        &TITLE_APPLICATION_SCHEMAS,
    );
    let group_id = wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
        members: vec![alice_member],
        group_schema: docs_group_schema(),
        ..Default::default()
    }))
    .expect("create_group should succeed");
    let row_id = test_row_id(group_id, dataset_id.clone(), 34);

    let read_token = group_read_token(fixture.runtime.as_ref(), group_id);
    let receipt = publish_changes(
        fixture.runtime.as_ref(),
        read_token,
        vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! {
                "title" => "stored publish",
            },
        }],
    );

    let persisted_group = load_persisted_group(fixture.store.as_ref(), group_id);
    assert_eq!(persisted_group.version_vector.version_at(0), 1);
    let persisted_update =
        load_persisted_update(fixture.store.as_ref(), group_id, receipt.update_id)
            .expect("published update should persist");
    assert!(persisted_update.applied_locally);
    let row_slice = load_persisted_row_slice(
        fixture.store.as_ref(),
        group_id,
        &dataset_id,
        [row_id.row_key],
    );
    assert!(row_slice.dataset_exists);
    let stored_row =
        loaded_state_row(&row_slice, &row_id.row_key).expect("published row should persist");
    assert_eq!(stored_row.metadata().created_by, Some(receipt.update_id));
}

#[test]
fn publish_changes_rejects_a_read_token_for_another_group() {
    let alice_member = alice_member();
    let dataset_id = docs_dataset_id();
    let fixture = load_runtime_fixture(
        app_alice_id(),
        alice_member.clone(),
        &TITLE_APPLICATION_SCHEMAS,
    );
    let first_group = wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
        members: vec![alice_member.clone()],
        group_schema: docs_group_schema(),
        ..Default::default()
    }))
    .expect("first group creation should succeed");
    let second_group = wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
        members: vec![alice_member],
        group_schema: docs_group_schema(),
        ..Default::default()
    }))
    .expect("second group creation should succeed");
    let first_token = group_read_token(fixture.runtime.as_ref(), first_group);

    let error = wait_for_test_reply(fixture.runtime.publish_changes(PublishChangesRequest {
        read_token: first_token,
        changes: vec![RowMutation::Upsert {
            row_id: test_row_id(second_group, dataset_id, 35_001),
            row: crate::row_values! {
                "title" => "wrong token",
            },
        }],
    }))
    .expect_err("a group token must not authorise publication to another group");
    assert_eq!(
        error
            .error_classification()
            .expect("runtime should classify this outcome")
            .resolution,
        ErrorResolution::CorrectRequest
    );

    assert_matches!(
        error,
        ApiError::OperationFailed { source: PublicationFailure::Rejected {
            reason: PublishRejection::Group { group_id, reason: PublishGroupRejection::ReadTokenGroupMismatch { read_token_group_id } },
            ..
        } } if group_id == second_group && read_token_group_id == first_group
    );
}

#[test]
fn publish_changes_linear_string_update_with_two_insert_hunks_reuses_operation_id() {
    let alice_member = alice_member();
    let dataset_id = docs_dataset_id();
    let fixture = load_runtime_fixture(
        app_alice_id(),
        alice_member.clone(),
        &TITLE_APPLICATION_SCHEMAS,
    );
    let group_id = wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
        members: vec![alice_member],
        group_schema: docs_group_schema(),
        ..Default::default()
    }))
    .expect("create_group should succeed");
    let row_id = test_row_id(group_id, dataset_id.clone(), 121_000);

    let read_token = group_read_token(fixture.runtime.as_ref(), group_id);
    let insert_receipt = publish_changes(
        fixture.runtime.as_ref(),
        read_token,
        vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! {
                "title" => "a",
            },
        }],
    );

    let update_receipt = publish_changes(
        fixture.runtime.as_ref(),
        insert_receipt.read_token,
        vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! {
                "title" => "xay",
            },
        }],
    );

    assert_eq!(update_receipt.update_id.version, 2);
    assert_eq!(
        snapshot_string_field(
            fixture.store.as_ref(),
            group_id,
            &dataset_id,
            &row_id,
            "title",
        ),
        "xay"
    );
}

#[test]
fn request_summary_reports_local_versions() {
    let alice_member = alice_member();
    let dataset_id = docs_dataset_id();
    let fixture = load_runtime_fixture(
        app_alice_id(),
        alice_member.clone(),
        &TITLE_APPLICATION_SCHEMAS,
    );
    let group_id = wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
        members: vec![alice_member.clone()],
        group_schema: docs_group_schema(),
        ..Default::default()
    }))
    .expect("create_group should succeed");
    let read_token = group_read_token(fixture.runtime.as_ref(), group_id);
    let receipt = publish_changes(
        fixture.runtime.as_ref(),
        read_token,
        vec![RowMutation::Upsert {
            row_id: test_row_id(group_id, dataset_id, 120_001),
            row: crate::row_values! {
                "title" => "local summary",
            },
        }],
    );

    let summary = wait_for_test_reply(fixture.runtime.request_summary(SummaryRequest {
        group_id,
        target: alice_member.clone(),
    }))
    .expect("summary request should succeed");

    assert_eq!(summary.responder, alice_member);
    assert_eq!(
        summary.has_versions,
        VersionVector::initial(NonZeroUsize::new(1).expect("one member"))
            .with_update_applied(receipt.update_id)
    );
}

#[test]
fn request_summary_distinguishes_invalid_requests_from_local_state_failures() {
    let alice = alice_member();
    let fixture =
        load_failing_runtime_fixture(app_alice_id(), alice.clone(), ApplicationSchemas::EMPTY);
    let runtime = fixture.runtime.as_ref();
    let group_id = create_title_group(runtime, alice.clone());
    let absent_group = GroupId(Uuid::new_v4());
    let outsider = bob_member();
    let request = |group_id, target| {
        wait_for_test_reply(runtime.request_summary(SummaryRequest { group_id, target }))
            .expect_err("the summary request should fail")
    };
    let unknown = request(absent_group, alice.clone());
    assert_matches!(unknown, ApiError::OperationFailed { source: SummaryFailure::UnknownGroup { group_id } } if group_id == absent_group);
    let invalid_target = request(group_id, outsider.clone());
    assert_matches!(
        invalid_target,
        ApiError::OperationFailed { source: SummaryFailure::TargetNotInGroup { group_id: rejected, ref target } }
            if rejected == group_id && *target == outsider
    );
    assert_eq!(
        unknown
            .error_classification()
            .expect("runtime should classify this outcome")
            .resolution,
        ErrorResolution::CorrectRequest
    );
    assert_eq!(
        invalid_target
            .error_classification()
            .expect("runtime should classify this outcome")
            .resolution,
        ErrorResolution::CorrectRequest
    );

    fixture.store.hide_next_group_lookup(group_id);
    let missing = request(group_id, alice.clone());
    assert_matches!(missing, ApiError::OperationFailed { source: SummaryFailure::MissingStoredGroup { group_id: missing } } if missing == group_id);
    assert_eq!(
        missing
            .error_classification()
            .expect("runtime should classify this outcome")
            .resolution,
        ErrorResolution::Repair
    );

    persist_group_lifecycle(
        fixture.store.as_ref(),
        &group_id,
        ReplicationGroupLifecycle::Closed {
            successor_group_id: GroupId(Uuid::new_v4()),
            final_versions: VersionVector::initial(NonZeroUsize::MIN),
        },
    );
    let closed = request(group_id, alice.clone());
    assert_matches!(closed, ApiError::OperationFailed { source: SummaryFailure::GroupClosed { group_id: closed } } if closed == group_id);
    assert_eq!(
        closed
            .error_classification()
            .expect("runtime should classify this outcome")
            .resolution,
        ErrorResolution::Reconcile
    );

    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
    let unavailable = request(group_id, alice);
    assert_matches!(unavailable, ApiError::RuntimeUnavailable { .. });
    assert_eq!(
        unavailable.error_classification(),
        Some(
            ErrorClassification::UNKNOWN
                .with_scope(ErrorScope::Runtime)
                .with_class(ErrorClass::Unavailable)
                .with_resolution(ErrorResolution::Recreate)
                .with_operation(ErrorOperation::RequestSummary)
        )
    );
    assert_eq!(
        unavailable.to_string(),
        "Summary request was not submitted: Replication runtime component became unavailable."
    );
}

#[test]
fn remote_summary_requires_a_local_store_read_and_times_out_without_an_observation() {
    let alice = alice_member();
    let bob = bob_member();
    let fixture =
        load_failing_runtime_fixture(app_alice_id(), alice.clone(), ApplicationSchemas::EMPTY);
    provision_test_security(fixture.store.as_ref(), &alice, [bob.clone()]);
    let group_id = wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
        members: vec![alice, bob.clone()],
        group_schema: docs_group_schema(),
        ..Default::default()
    }))
    .expect("the remote target should be in the group");
    let request = SummaryRequest {
        group_id,
        target: bob.clone(),
    };
    let store_classification = STORE_UNKNOWN
        .with_scope(ErrorScope::Connection)
        .with_class(ErrorClass::Unavailable)
        .with_resolution(ErrorResolution::WaitForResume);
    fixture
        .store
        .fail_next_group_read_release(group_id, store_classification);
    // Background reads can finish between group creation and the summary request.
    let unrelated = wait_for_test_reply(fixture.store.begin_read_transaction())
        .expect("an unrelated read should start");
    wait_for_test_reply(unrelated.release()).expect("an unrelated release should succeed");

    let error = wait_for_test_reply(fixture.runtime.request_summary(request.clone()))
        .expect_err("the local store failure should end the request");
    assert_matches!(&error, ApiError::OperationFailed { source: SummaryFailure::StoreAccess { source } }
        if source.classification() == store_classification);
    assert_eq!(
        error.error_classification(),
        Some(store_classification.with_operation(ErrorOperation::RequestSummary))
    );

    let timeout = wait_for_test_reply(fixture.runtime.request_summary(request))
        .expect_err("a target with no running peer should produce no frontier");
    assert_matches!(timeout, ApiError::OperationFailed { source: SummaryFailure::TimedOut { group_id: timed_out, ref target } }
        if timed_out == group_id && *target == bob);
    let classification = timeout
        .error_classification()
        .expect("runtime should classify this outcome");
    assert_eq!(classification.operation, ErrorOperation::RequestSummary);
    assert_eq!(classification.resolution, ErrorResolution::Retry);
}

#[test]
fn publish_changes_emits_local_data_changed_event_before_reply() {
    let alice_member = alice_member();
    let dataset_id = docs_dataset_id();
    let fixture = load_runtime_fixture(
        app_alice_id(),
        alice_member.clone(),
        &TITLE_APPLICATION_SCHEMAS,
    );
    let group_id = create_title_group(fixture.runtime.as_ref(), alice_member);
    assert_eq!(
        fixture.listener.captured_data_changes(),
        vec![CapturedDataChange { rows: Vec::new() }]
    );
    let row_id = test_row_id(group_id, dataset_id, 39);

    let read_token = group_read_token(fixture.runtime.as_ref(), group_id);
    let release = fixture.listener.pause_next_data_change();
    let mut reply = fixture.runtime.publish_changes(PublishChangesRequest {
        read_token,
        changes: vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! {
                "title" => "local event",
            },
        }],
    });
    fixture.listener.wait_for_data_change_count(2);
    assert!((&mut reply).now_or_never().is_none());
    release
        .fulfil(())
        .expect("listener should still be waiting");
    wait_for_test_reply(reply).expect("publication should succeed after listener acceptance");

    assert_eq!(
        fixture.listener.captured_data_changes(),
        vec![
            CapturedDataChange { rows: Vec::new() },
            CapturedDataChange {
                rows: vec![CapturedRowChange::Upsert {
                    row_id,
                    title: "local event".to_owned(),
                }],
            },
        ]
    );
}

#[test]
fn publish_changes_distinguishes_write_failure_from_commit_error() {
    let member = alice_member();
    let fixture =
        load_failing_runtime_fixture(app_alice_id(), member.clone(), &TITLE_APPLICATION_SCHEMAS);
    let runtime = fixture.runtime.as_ref();
    let group_id = create_title_group(runtime, member);
    let read_token = group_read_token(runtime, group_id);
    let row_id = test_row_id(group_id, docs_dataset_id(), 39_101);
    let request = || PublishChangesRequest {
        read_token: read_token.clone(),
        changes: vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! { "title" => "maybe committed" },
        }],
    };
    let initial_events = fixture.listener.captured_data_changes();
    fixture
        .store
        .fail_next_apply_dataset_row_patch(row_id.dataset_id.clone());
    let error = wait_for_test_reply(runtime.publish_changes(request()))
        .expect_err("row patch should fail before commit");
    assert_matches!(
        &error,
        ApiError::OperationFailed { source: PublicationFailure::FailedBeforeCommit {
            reason: PublishFailure::Store { source },
            ..
        } } if source.classification() == STORE_UNKNOWN
    );
    assert_eq!(
        error
            .error_classification()
            .expect("runtime should classify this outcome"),
        STORE_UNKNOWN.with_operation(ErrorOperation::Publish)
    );
    assert_eq!(group_read_token(runtime, group_id), read_token);

    fixture.store.fail_after_next_commit();
    let error = wait_for_test_reply(runtime.publish_changes(request()))
        .expect_err("the store should report a commit error");
    assert_matches!(
        &error,
        ApiError::OperationFailed { source: PublicationFailure::OutcomeUnknown {
            source: PublishUncertainty::Commit { source }
        } } if source.classification() == STORE_UNKNOWN
    );
    let classification = error
        .error_classification()
        .expect("runtime should classify this outcome");
    assert_eq!(classification.scope, ErrorScope::Request);
    assert_eq!(classification.resolution, ErrorResolution::Reconcile);
    assert_eq!(
        snapshot_string_field(
            fixture.store.as_ref(),
            group_id,
            &row_id.dataset_id,
            &row_id,
            "title"
        ),
        "maybe committed"
    );
    assert_eq!(fixture.listener.captured_data_changes(), initial_events);
}

#[test]
fn publish_changes_reports_listener_failure_after_local_commit() {
    let member = alice_member();
    let fixture = load_runtime_fixture(app_alice_id(), member.clone(), &TITLE_APPLICATION_SCHEMAS);
    let group_id = create_title_group(fixture.runtime.as_ref(), member);
    fixture.listener.reject_next_data_change();
    let row_id = test_row_id(group_id, docs_dataset_id(), 39_102);
    let error = wait_for_test_reply(fixture.runtime.publish_changes(PublishChangesRequest {
        read_token: group_read_token(fixture.runtime.as_ref(), group_id),
        changes: vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! { "title" => "committed before listener" },
        }],
    }))
    .expect_err("listener failure should withhold the receipt");
    let classification = error
        .error_classification()
        .expect("runtime should classify this outcome");
    assert_eq!(classification.scope, ErrorScope::ApplicationView);
    assert_eq!(classification.class, ErrorClass::Unknown);
    assert_eq!(classification.resolution, ErrorResolution::Reconcile);
    let ApiError::OperationFailed {
        source:
            PublicationFailure::CommittedListenerFailed {
                update_id,
                read_token,
                source,
            },
    } = error
    else {
        panic!("expected committed publication, got {error:?}");
    };
    assert_matches!(source, ListenerError::Rejected { .. });
    assert_eq!(read_token.group_id(), group_id);
    assert!(
        load_persisted_update(fixture.store.as_ref(), group_id, update_id)
            .expect("update should persist before the listener failure")
            .applied_locally
    );
    assert_eq!(fixture.listener.captured_data_changes().len(), 2);
}

#[test]
fn publish_reports_incomplete_replay_when_the_final_update_is_missing() {
    let member = alice_member();
    let fixture = load_runtime_fixture(app_alice_id(), member.clone(), &TITLE_APPLICATION_SCHEMAS);
    let runtime = fixture.runtime.as_ref();
    let group_id = create_title_group(runtime, member);
    let row_id = test_row_id(group_id, docs_dataset_id(), 39_105);
    let change = |title: &str| RowMutation::Upsert {
        row_id: row_id.clone(),
        row: crate::row_values! { "title" => title },
    };
    let first = publish_changes(
        runtime,
        group_read_token(runtime, group_id),
        vec![change("first")],
    );

    // Simulate a store whose applied frontier includes version 2 but whose
    // retained history stops at version 1 up to that frontier.
    let missing_update = UpdateId {
        node_index: 0,
        version: 2,
    };
    let missing_frontier = first
        .read_token
        .version()
        .with_update_applied(missing_update);
    let mut transaction = wait_for_test_reply(fixture.store.begin_transaction())
        .expect("test transaction should open");
    wait_for_test_reply(
        transaction.update_replication_group_version_vector(&group_id, missing_frontier),
    )
    .expect("applied frontier should advance");
    wait_for_test_reply(transaction.commit()).expect("test transaction should commit");
    let incomplete_token = group_read_token(runtime, group_id);
    let latest = publish_changes(runtime, incomplete_token.clone(), vec![change("latest")]);
    assert_eq!(latest.update_id.version, 3);

    let error = wait_for_test_reply(runtime.publish_changes(PublishChangesRequest {
        read_token: incomplete_token,
        changes: vec![change("first")],
    }))
    .expect_err("publication should fail when replay cannot reach the read token");
    assert_matches!(
        error,
        ApiError::OperationFailed { source: PublicationFailure::FailedBeforeCommit {
            reason: PublishFailure::Group { group_id: failed_group, reason: PublishGroupFailure::Replay },
            ..
        } } if failed_group == group_id
    );
    assert_eq!(group_read_token(runtime, group_id), latest.read_token);
}

#[test]
fn publish_changes_reports_unavailable_handle_before_submission() {
    let member = alice_member();
    let fixture = load_runtime_fixture(app_alice_id(), member.clone(), &TITLE_APPLICATION_SCHEMAS);
    let group_id = create_title_group(fixture.runtime.as_ref(), member);
    let row_id = test_row_id(group_id, docs_dataset_id(), 39_103);
    let request = PublishChangesRequest {
        read_token: group_read_token(fixture.runtime.as_ref(), group_id),
        changes: vec![RowMutation::Upsert {
            row_id,
            row: crate::row_values! { "title" => "after shutdown" },
        }],
    };
    wait_for_test_reply(fixture.runtime.shutdown()).expect("runtime should shut down");
    let error = wait_for_test_reply(fixture.runtime.publish_changes(request))
        .expect_err("a shut-down runtime cannot dispatch");
    assert_matches!(error, ApiError::RuntimeUnavailable { .. });
    assert_eq!(
        error.error_classification(),
        Some(
            ErrorClassification::UNKNOWN
                .with_scope(ErrorScope::Runtime)
                .with_class(ErrorClass::Unavailable)
                .with_resolution(ErrorResolution::Recreate)
                .with_operation(ErrorOperation::Publish)
        )
    );
    assert_eq!(
        error.to_string(),
        "Publication was not submitted: Replication runtime component became unavailable."
    );
}

#[test]
fn publish_changes_distinguishes_no_operations_from_no_visible_rows() {
    let member = alice_member();
    let fixture = load_runtime_fixture(app_alice_id(), member.clone(), &TITLE_APPLICATION_SCHEMAS);
    let runtime = fixture.runtime.as_ref();
    let group_id = create_title_group(runtime, member);
    let row_id = test_row_id(group_id, docs_dataset_id(), 39_104);
    let initial_token = group_read_token(runtime, group_id);
    let error = wait_for_test_reply(runtime.publish_changes(PublishChangesRequest {
        read_token: initial_token.clone(),
        changes: Vec::new(),
    }))
    .expect_err("an empty request should be rejected before checking the write base");
    assert_matches!(
        error,
        ApiError::OperationFailed {
            source: PublicationFailure::Rejected {
                reason: PublishRejection::EmptyChanges
            }
        }
    );

    let upsert = RowMutation::Upsert {
        row_id: row_id.clone(),
        row: crate::row_values! { "title" => "unchanged" },
    };
    let inserted = publish_changes(runtime, initial_token, vec![upsert.clone()]);
    let error = wait_for_test_reply(runtime.publish_changes(PublishChangesRequest {
        read_token: inserted.read_token.clone(),
        changes: vec![upsert],
    }))
    .expect_err("an identical upsert should produce no operations");
    assert_eq!(
        error
            .error_classification()
            .expect("runtime should classify this outcome")
            .resolution,
        ErrorResolution::ReviewRequest
    );
    assert_matches!(error, ApiError::OperationFailed { source: PublicationFailure::Rejected {
        reason: PublishRejection::Group { group_id: rejected_group, reason: PublishGroupRejection::NoEffectiveChanges }, ..
    } } if rejected_group == group_id);
    assert_eq!(group_read_token(runtime, group_id), inserted.read_token);

    let delete = RowMutation::Delete { row_id };
    let deleted = publish_changes(runtime, inserted.read_token.clone(), vec![delete.clone()]);
    let previous_events = fixture.listener.captured_data_changes();
    let rebased = publish_changes(runtime, inserted.read_token, vec![delete]);
    assert!(rebased.update_id.version > deleted.update_id.version);
    assert_eq!(fixture.listener.captured_data_changes(), previous_events);
}

#[test]
#[allow(
    clippy::too_many_lines,
    reason = "The replacement and subsequent publications share one runtime and application view."
)]
fn change_group_membership_emits_inline_snapshot_upserts_for_new_group() {
    let alice_member = alice_member();
    let bob_member = bob_member();
    let dataset_id = docs_dataset_id();
    let store = sqlite_store(alice_member.clone());
    provision_test_security(store.as_ref(), &alice_member, [bob_member.clone()]);
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_alice_id(), store.clone(), listener.clone());
    let runtime = load_runtime(builder);
    let old_group_id = wait_for_test_reply(runtime.create_group(CreateGroupRequest {
        group_name: Some("old docs".to_owned()),
        message: Some("old message".to_owned()),
        members: vec![alice_member.clone()],
        group_schema: docs_group_schema(),
    }))
    .expect("create_group should succeed");
    let old_row_id = test_row_id(old_group_id, dataset_id.clone(), 40);
    let read_token = group_read_token(runtime.as_ref(), old_group_id);
    let published = publish_changes(
        runtime.as_ref(),
        read_token,
        vec![RowMutation::Upsert {
            row_id: old_row_id.clone(),
            row: crate::row_values! {
                "title" => "membership snapshot",
            },
        }],
    );
    listener.wait_for_data_change_count(1);
    let previous_event_count = listener.captured_data_changes().len();

    let request = ChangeGroupMembershipRequest {
        group_id: old_group_id,
        add_members: HashSet::from([bob_member]),
        remove_members: HashSet::new(),
        group_name: GroupNameUpdate::Set("  migrated docs  ".to_owned()),
        message: Some("migration message".to_owned()),
    };
    let migration_id = wait_for_test_reply(runtime.change_group_membership(request))
        .expect("membership change should succeed");

    listener.wait_for_data_change_count(previous_event_count + 1);
    let data_changes = listener.captured_data_changes();
    let migration_change = &data_changes[previous_event_count];
    let new_row_id = RowId {
        group_id: migration_id.new_group_id,
        dataset_id,
        row_key: old_row_id.row_key,
    };
    assert_eq!(
        migration_change,
        &CapturedDataChange {
            rows: vec![CapturedRowChange::Upsert {
                row_id: new_row_id.clone(),
                title: "membership snapshot".to_owned(),
            }],
        }
    );
    assert_eq!(
        listener.captured_data_change_lineages()[previous_event_count],
        DataChangeLineage::GroupReplacement { migration_id }
    );
    let old_group = load_persisted_group(store.as_ref(), old_group_id);
    assert_eq!(
        old_group.lifecycle,
        ReplicationGroupLifecycle::Closed {
            successor_group_id: migration_id.new_group_id,
            final_versions: old_group.version_vector.clone(),
        }
    );
    let new_group = load_persisted_group(store.as_ref(), migration_id.new_group_id);
    assert_eq!(new_group.group_name.as_deref(), Some("migrated docs"));
    let migration_read_token = listener
        .captured_data_change_read_tokens()
        .last()
        .cloned()
        .expect("migration listener event should carry a read token");
    assert_eq!(migration_read_token.group_id(), migration_id.new_group_id);
    assert_eq!(migration_read_token.version(), &new_group.version_vector);
    let error = wait_for_test_reply(runtime.publish_changes(PublishChangesRequest {
        read_token: published.read_token,
        changes: vec![RowMutation::Delete { row_id: old_row_id }],
    }))
    .expect_err("the replaced group must reject publication");
    assert_matches!(
        error,
        ApiError::OperationFailed { source: PublicationFailure::Rejected { reason: PublishRejection::Group { group_id, reason: PublishGroupRejection::GroupNotWritable }, .. } }
        if group_id == old_group_id
    );
    assert_eq!(
        load_persisted_group(store.as_ref(), old_group_id).version_vector,
        old_group.version_vector
    );
    publish_changes(
        runtime.as_ref(),
        migration_read_token,
        vec![RowMutation::Delete { row_id: new_row_id }],
    );
    assert!(
        wait_for_test_reply(runtime.request_summary(SummaryRequest {
            group_id: old_group_id,
            target: alice_member.clone(),
        }))
        .is_err()
    );
}

#[test]
fn membership_change_rejects_empty_replacement_name_and_can_clear_metadata() {
    let alice_member = alice_member();
    let store = sqlite_store(alice_member.clone());
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_alice_id(), store.clone(), listener.clone());
    let runtime = load_runtime(builder);
    let old_group_id = wait_for_test_reply(runtime.create_group(CreateGroupRequest {
        group_name: Some("old docs".to_owned()),
        message: Some("old message".to_owned()),
        members: vec![alice_member],
        group_schema: GroupSchema::default(),
    }))
    .expect("group creation should succeed");
    listener.wait_for_data_change_count(1);

    let error = wait_for_test_reply(runtime.change_group_membership(
        ChangeGroupMembershipRequest {
            group_id: old_group_id,
            add_members: HashSet::new(),
            remove_members: HashSet::new(),
            group_name: GroupNameUpdate::Set(" \t ".to_owned()),
            message: None,
        },
    ))
    .expect_err("empty-after-trim replacement name should fail");
    let failure = match error {
        ApiError::OperationFailed {
            source: ChangeGroupMembershipFailure::EmptyGroupName,
        } => ChangeGroupMembershipFailure::EmptyGroupName,
        error => panic!("unexpected API error: {error:?}"),
    };
    assert_eq!(failure.status(), MembershipReplacementStatus::NotStaged);
    assert_eq!(
        failure.classification(),
        ErrorClassification::UNKNOWN
            .with_operation(ErrorOperation::ChangeGroupMembership)
            .with_scope(ErrorScope::Request)
            .with_class(ErrorClass::InvalidRequest)
            .with_resolution(ErrorResolution::CorrectRequest)
    );
    assert_eq!(load_persisted_groups(store.as_ref()).len(), 1);
    assert_eq!(listener.captured_data_changes().len(), 1);

    let migration_id = wait_for_test_reply(runtime.change_group_membership(
        ChangeGroupMembershipRequest {
            group_id: old_group_id,
            add_members: HashSet::new(),
            remove_members: HashSet::new(),
            group_name: GroupNameUpdate::Clear,
            message: None,
        },
    ))
    .expect("clearing successor metadata should succeed");
    listener.wait_for_data_change_count(2);
    let successor = load_persisted_group(store.as_ref(), migration_id.new_group_id);
    assert_eq!(successor.group_name, None);
    assert_eq!(
        listener.captured_data_changes(),
        vec![
            CapturedDataChange { rows: Vec::new() },
            CapturedDataChange { rows: Vec::new() },
        ]
    );
    assert_eq!(
        listener.captured_data_change_lineages(),
        vec![
            DataChangeLineage::GroupIntroduced,
            DataChangeLineage::GroupReplacement { migration_id },
        ]
    );
}

#[test]
fn membership_change_default_rejects_nil_group_id() {
    let alice_member = alice_member();
    let store = sqlite_store(alice_member);
    let builder = runtime_builder(
        app_alice_id(),
        store.clone(),
        Arc::new(ListenerStub::default()),
    );
    let runtime = load_runtime(builder);

    let error = wait_for_test_reply(
        runtime.change_group_membership(ChangeGroupMembershipRequest::default()),
    )
    .expect_err("default request should be incomplete");
    assert_matches!(
        error,
        ApiError::OperationFailed {
            source: ChangeGroupMembershipFailure::NilGroupId
        }
    );
}

#[test]
fn read_only_group_allows_reads_but_rejects_application_writes() {
    assert_readable_group_rejects_writes(&ReplicationGroupLifecycle::ReadOnly {
        successor_group_id: GroupId(Uuid::from_u128(50_602)),
        final_versions: VersionVector::initial(NonZeroUsize::new(1).unwrap()),
    });
}

#[test]
fn distributing_group_allows_reads_but_rejects_application_writes() {
    assert_readable_group_rejects_writes(&ReplicationGroupLifecycle::Distributing);
}

fn assert_readable_group_rejects_writes(lifecycle: &ReplicationGroupLifecycle) {
    let _runtime_endpoint_lease = reserve_sockets(&[ReservedSocketKind::UdpSocket]);
    let alice_member = alice_member();
    let dataset_id = docs_dataset_id();
    let group_id = GroupId(Uuid::from_u128(50_601));
    let store = sqlite_store(alice_member.clone());
    let versions = VersionVector::initial(NonZeroUsize::new(1).unwrap());
    persist_group_in_store(
        store.as_ref(),
        ReplicationGroupRecord {
            group_id,
            member_keys: test_group_member_keys(vec![alice_member.clone()]),
            local_member_index: MemberIndex::new(0),
            group_schema: docs_group_schema(),
            version_vector: versions.clone(),
            lifecycle: lifecycle.clone(),
            security_material: current_slice_placeholder_group_security_material(group_id),
            ..Default::default()
        },
    );
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_alice_id(), store.clone(), listener);
    let runtime = load_runtime(builder);

    let snapshot = runtime.group_state().expect("group snapshot should load");
    let group = snapshot
        .readable_groups()
        .next()
        .expect("group should be readable");
    assert_eq!(group.group_id(), group_id);
    assert_eq!(group.lifecycle(), lifecycle);
    assert!(!group.is_writable());
    let read_token = runtime.group_read_token_for_test(group_id);
    assert_eq!(read_token.group_id(), group_id);
    assert_eq!(read_token.version(), &versions);
    wait_for_test_reply(runtime.request_summary(SummaryRequest {
        group_id,
        target: alice_member.clone(),
    }))
    .expect("readable group should permit application summaries");
    let error = wait_for_test_reply(runtime.publish_changes(PublishChangesRequest {
        read_token: read_token.clone(),
        changes: vec![RowMutation::Upsert {
            row_id: test_row_id(group_id, dataset_id, 50_603),
            row: crate::row_values! { "title" => "rejected" },
        }],
    }))
    .expect_err("group should reject publication");
    assert_eq!(
        error
            .error_classification()
            .expect("runtime should classify this outcome")
            .resolution,
        ErrorResolution::Reconcile
    );
    assert_matches!(
        error,
        ApiError::OperationFailed { source: PublicationFailure::Rejected { reason: PublishRejection::Group { group_id: rejected_group, reason: PublishGroupRejection::GroupNotWritable }, .. } }
        if rejected_group == group_id
    );
    assert_eq!(runtime.group_read_token_for_test(group_id), read_token);
    let error = wait_for_test_reply(runtime.change_group_membership(
        ChangeGroupMembershipRequest {
            group_id,
            ..Default::default()
        },
    ))
    .expect_err("group should reject replacement");
    assert_eq!(
        error.error_classification(),
        Some(
            ErrorClassification::UNKNOWN
                .with_operation(ErrorOperation::ChangeGroupMembership)
                .with_scope(ErrorScope::Group)
                .with_class(ErrorClass::ConflictingState)
                .with_resolution(ErrorResolution::Reconcile)
        )
    );
    assert_matches!(
        error,
        ApiError::OperationFailed {
            source: ChangeGroupMembershipFailure::GroupNotWritable { group_id: rejected_group },
        } if rejected_group == group_id
    );
    wait_for_test_reply(runtime.shutdown()).expect("runtime should shut down");
}

#[test]
fn rebased_local_upsert_merges_touched_fields_and_keeps_unrelated_fields() {
    let group_id = GroupId(Uuid::from_u128(710));
    let dataset_id = docs_dataset_id();
    let row_id = test_row_id(group_id, dataset_id, 42);
    let schema = Arc::new(Schema::from_fields([
        Field::linear_string("title"),
        Field::linear_string("note"),
        Field::total_order_register("priority", PrimitiveType::UInt, Direction::Ascending),
    ]));
    let mut base_dataset = LocalDataset::new(schema.clone());
    let mut current_dataset = LocalDataset::new(schema);

    let insert_update_id = UpdateId {
        version: 1,
        node_index: 0,
    };
    for dataset in [&mut base_dataset, &mut current_dataset] {
        apply_local_upsert(
            dataset,
            &row_id,
            crate::row_values! {
                "title" => "original title",
                "note" => "original note",
                "priority" => 1u64,
            },
            insert_update_id,
        )
        .expect("insert should apply")
        .expect("insert should produce an operation");
    }
    apply_local_upsert(
        &mut current_dataset,
        &row_id,
        crate::row_values! {
            "note" => "newer note",
            "priority" => 9u64,
        },
        UpdateId {
            version: 2,
            node_index: 0,
        },
    )
    .expect("current dataset update should apply")
    .expect("current dataset update should produce an operation");

    apply_rebased_local_upsert(
        &mut base_dataset,
        &mut current_dataset,
        &row_id,
        crate::row_values! {
            "title" => "original title updated",
            "priority" => 2u64,
        },
        UpdateId {
            version: 3,
            node_index: 0,
        },
    )
    .expect("rebased update should apply")
    .expect("rebased update should produce an operation");

    let row = current_dataset
        .data
        .get_row(&row_id.row_key.0)
        .expect("row should exist");
    assert_eq!(
        row.get_field_value::<str>("title")
            .expect("title should decode")
            .as_ref(),
        "original title updated"
    );
    assert_eq!(
        row.get_field_value::<str>("note")
            .expect("note should decode")
            .as_ref(),
        "newer note"
    );
    assert_eq!(
        *row.get_field_value::<u64>("priority")
            .expect("priority should decode"),
        9
    );
}

#[test]
fn publish_changes_rebases_stale_field_patch_without_overwriting_newer_fields() {
    let alice_member = alice_member();
    let dataset_id = docs_dataset_id();
    let fixture = load_runtime_fixture(
        app_alice_id(),
        alice_member.clone(),
        &TITLE_NOTE_APPLICATION_SCHEMAS,
    );
    let group_id = wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
        members: vec![alice_member],
        group_schema: docs_group_schema_from_schema(title_note_schema_static()),
        ..Default::default()
    }))
    .expect("create_group should succeed");
    let row_id = test_row_id(group_id, dataset_id.clone(), 41);

    let initial_token = group_read_token(fixture.runtime.as_ref(), group_id);
    let insert_receipt = publish_changes(
        fixture.runtime.as_ref(),
        initial_token,
        vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! {
                "title" => "original title",
                "note" => "original note",
            },
        }],
    );
    let stale_edit_token = insert_receipt.read_token.clone();

    let note_receipt = publish_changes(
        fixture.runtime.as_ref(),
        insert_receipt.read_token,
        vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! {
                "note" => "newer note",
            },
        }],
    );
    assert_eq!(note_receipt.update_id.version, 2);

    let title_receipt = publish_changes(
        fixture.runtime.as_ref(),
        stale_edit_token,
        vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! {
                "title" => "original title updated",
            },
        }],
    );
    assert_eq!(title_receipt.update_id.version, 3);

    assert_eq!(
        snapshot_string_field(
            fixture.store.as_ref(),
            group_id,
            &dataset_id,
            &row_id,
            "title",
        ),
        "original title updated"
    );
    assert_eq!(
        snapshot_string_field(
            fixture.store.as_ref(),
            group_id,
            &dataset_id,
            &row_id,
            "note"
        ),
        "newer note"
    );
}

#[test]
#[allow(
    clippy::too_many_lines,
    reason = "The stale write and whole-batch rejection assertions share the same write history."
)]
fn publish_finite_state_register_validates_against_the_read_token_base() {
    static SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
        Schema::from_fields([
            Field::linear_string("title"),
            Field::finite_state_register("status", ["open", "review", "done"])
                .expect("status should define a valid register"),
        ])
    });
    static APPLICATION_SCHEMAS: LazyLock<ApplicationSchemas> = LazyLock::new(|| {
        ApplicationSchemas::try_from_lazy_entry("docs", &SCHEMA)
            .expect("status application schema should build")
    });

    let fixture = load_runtime_fixture(app_alice_id(), alice_member(), &APPLICATION_SCHEMAS);
    let group_id = wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
        members: vec![alice_member()],
        group_schema: docs_group_schema_from_schema(&*SCHEMA),
        ..Default::default()
    }))
    .expect("create_group should succeed");
    let row_id = test_row_id(group_id, docs_dataset_id(), 1);
    let initial_token = group_read_token(fixture.runtime.as_ref(), group_id);
    let open = publish_changes(
        fixture.runtime.as_ref(),
        initial_token,
        vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! { "title" => "original", "status" => "open" },
        }],
    );
    let done = publish_changes(
        fixture.runtime.as_ref(),
        open.read_token.clone(),
        vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! { "status" => "done" },
        }],
    );

    let before_rejection = fixture.listener.captured_data_changes();
    let first_row = test_row_id(group_id, row_id.dataset_id.clone(), 40_103);
    for target_row in [&first_row, &row_id] {
        let error = wait_for_test_reply(fixture.runtime.publish_changes(PublishChangesRequest {
            read_token: done.read_token.clone(),
            changes: vec![RowMutation::Upsert {
                row_id: target_row.clone(),
                row: crate::row_values! { "title" => "invalid", "status" => "archived" },
            }],
        }))
        .expect_err("an undeclared state should be rejected on insert and update");
        assert_matches!(
            error,
            ApiError::OperationFailed { source: PublicationFailure::Rejected {
                reason: PublishRejection::Field { row_id: invalid_row, field_name, reason: PublishFieldRejection::InvalidFieldValue { .. } },
                ..
            } } if &invalid_row == target_row && field_name == "status"
        );
    }
    let error = wait_for_test_reply(fixture.runtime.publish_changes(PublishChangesRequest {
        read_token: done.read_token.clone(),
        changes: vec![
            RowMutation::Upsert {
                row_id: first_row.clone(),
                row: crate::row_values! { "title" => "first valid mutation", "status" => "open" },
            },
            RowMutation::Upsert {
                row_id: row_id.clone(),
                row: crate::row_values! { "title" => "rejected", "status" => "review" },
            },
        ],
    }))
    .expect_err("done to review should be rejected");
    assert_matches!(
        &error,
        ApiError::OperationFailed { source: PublicationFailure::Rejected {
            reason: PublishRejection::Field { row_id: failed_row, reason: PublishFieldRejection::BackwardFiniteStateTransition { .. }, .. },
            ..
        } } if failed_row == &row_id
    );
    let cause = std::iter::successors(error.source(), |&source| source.source())
        .find_map(|source| source.downcast_ref::<OperationError>());
    assert_matches!(
        cause,
        Some(OperationError::BackwardFiniteStateTransition {
            field_name,
            current_index: 2,
            target_index: 1,
            ..
        }) if field_name == "status"
    );
    let message = error.to_string();
    assert!(
        message.contains(
            "cannot transition backwards from 'done' (state index 2) to 'review' (state index 1)"
        ),
        "{message}"
    );
    assert_eq!(
        group_read_token(fixture.runtime.as_ref(), group_id),
        done.read_token
    );
    assert_eq!(fixture.listener.captured_data_changes(), before_rejection);
    let rows = load_persisted_row_slice(
        fixture.store.as_ref(),
        group_id,
        &first_row.dataset_id,
        [first_row.row_key],
    );
    assert!(loaded_state_row(&rows, &first_row.row_key).is_none());
    let stored_field = |field_name| {
        snapshot_string_field(
            fixture.store.as_ref(),
            group_id,
            &row_id.dataset_id,
            &row_id,
            field_name,
        )
    };
    assert_eq!(stored_field("status"), "done");
    assert_eq!(stored_field("title"), "original");

    let rebased = publish_changes(
        fixture.runtime.as_ref(),
        open.read_token,
        vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! { "status" => "review" },
        }],
    );
    assert_eq!(rebased.update_id.version, done.update_id.version + 1);
    assert_eq!(stored_field("status"), "done");
}

#[test]
fn publish_changes_error_display_includes_local_operation_source() {
    let alice_member = alice_member();
    let dataset_id = docs_dataset_id();
    let schema = title_edit_count_schema_static();
    let fixture = load_runtime_fixture(
        app_alice_id(),
        alice_member.clone(),
        &TITLE_EDIT_COUNT_APPLICATION_SCHEMAS,
    );
    let group_id = wait_for_test_reply(fixture.runtime.create_group(CreateGroupRequest {
        members: vec![alice_member],
        group_schema: docs_group_schema_from_schema(schema),
        ..Default::default()
    }))
    .expect("create_group should succeed");
    let row_id = test_row_id(group_id, dataset_id, 40);

    let read_token = group_read_token(fixture.runtime.as_ref(), group_id);
    let receipt = publish_changes(
        fixture.runtime.as_ref(),
        read_token,
        vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! {
                "title" => "counted row",
                "edit_count" => 5_u64,
            },
        }],
    );

    let error = wait_for_test_reply(fixture.runtime.publish_changes(PublishChangesRequest {
        read_token: receipt.read_token,
        changes: vec![RowMutation::Upsert {
            row_id,
            row: crate::row_values! {
                "edit_count" => 4_u64,
            },
        }],
    }))
    .expect_err("counter decrease should fail publish");
    assert_matches!(
        &error,
        ApiError::OperationFailed { source: PublicationFailure::Rejected {
            reason: PublishRejection::Field { field_name, reason: PublishFieldRejection::DecreasingMonotonicCounter { .. }, .. },
            ..
        } } if field_name == "edit_count"
    );
    let message = error.to_string();

    assert!(
        message.contains("monotonic and cannot decrease from 5 to 4"),
        "{message}"
    );
}

#[test]
fn publish_changes_rejects_reserved_local_update_version() {
    let alice_member = alice_member();
    let bob_member = bob_member();
    let dataset_id = docs_dataset_id();
    let group_id = GroupId(Uuid::from_u128(40_101));
    let member_count = NonZeroUsize::new(2).expect("group has two members");
    let version_vector = VersionVector::initial(member_count).with_update_applied(UpdateId {
        node_index: 0,
        version: MAX_VERSION_VALUE,
    });
    let store = sqlite_store(alice_member.clone());
    persist_group_in_store(
        store.as_ref(),
        ReplicationGroupRecord {
            group_id,
            member_keys: test_group_member_keys(vec![alice_member.clone(), bob_member]),
            local_member_index: MemberIndex::new(0),
            group_schema: docs_group_schema(),
            version_vector: version_vector.clone(),
            lifecycle: ReplicationGroupLifecycle::Open,
            security_material: current_slice_placeholder_group_security_material(group_id),
            ..Default::default()
        },
    );
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_alice_id(), store.clone(), listener.clone());
    let runtime = load_runtime(builder);
    let row_id = test_row_id(group_id, dataset_id, 40_102);
    let read_token = GroupReadToken::from_group_version(group_id, version_vector);

    let error = wait_for_test_reply(runtime.publish_changes(PublishChangesRequest {
        read_token,
        changes: vec![RowMutation::Upsert {
            row_id,
            row: crate::row_values! {
                "title" => "too late",
            },
        }],
    }))
    .expect_err("reserved local update version should fail publish");

    assert_matches!(
        error,
        ApiError::OperationFailed { source: PublicationFailure::FailedBeforeCommit { reason: PublishFailure::Group {
            group_id: exhausted_group, reason: PublishGroupFailure::ExhaustedUpdateIds
        }, .. } } if exhausted_group == group_id
    );
    assert_eq!(
        load_persisted_group(store.as_ref(), group_id).version_vector,
        VersionVector::initial(member_count).with_update_applied(UpdateId {
            node_index: 0,
            version: MAX_VERSION_VALUE,
        })
    );
    assert_eq!(
        load_persisted_update(
            store.as_ref(),
            group_id,
            UpdateId {
                node_index: 0,
                version: u64::MAX,
            },
        ),
        None
    );
    assert!(listener.captured_data_changes().is_empty());
}

//! Local change publication, snapshots, and rebase scenarios.

use super::*;
use flotsync_data_types::{Direction, OperationError, PrimitiveType};
use std::{assert_matches, error::Error};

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

    match error {
        ApiError::ApiExternal { source } => match source.downcast_ref::<PublishChangesError>() {
            Some(PublishChangesError::ReadTokenGroupMismatch {
                group_id,
                read_token_group_id,
            }) => {
                assert_eq!(*group_id, second_group);
                assert_eq!(*read_token_group_id, first_group);
            }
            other => panic!("unexpected publish error source: {other:?}"),
        },
        error => panic!("unexpected API error: {error:?}"),
    }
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
fn publish_changes_emits_local_data_changed_event_before_reply() {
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
    assert_eq!(
        fixture.listener.captured_data_changes(),
        vec![CapturedDataChange { rows: Vec::new() }]
    );
    let row_id = test_row_id(group_id, dataset_id, 39);

    let read_token = group_read_token(fixture.runtime.as_ref(), group_id);
    publish_changes(
        fixture.runtime.as_ref(),
        read_token,
        vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! {
                "title" => "local event",
            },
        }],
    );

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
    publish_changes(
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
                row_id: new_row_id,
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
    match error {
        ApiError::ApiExternal { source } => assert!(matches!(
            source.downcast_ref::<ChangeGroupMembershipError>(),
            Some(ChangeGroupMembershipError::EmptyGroupName)
        )),
        error => panic!("unexpected API error: {error:?}"),
    }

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
    match error {
        ApiError::ApiExternal { source } => assert!(matches!(
            source.downcast_ref::<ChangeGroupMembershipError>(),
            Some(ChangeGroupMembershipError::NilGroupId)
        )),
        error => panic!("unexpected API error: {error:?}"),
    }
}

#[test]
fn read_only_group_allows_reads_but_rejects_application_writes() {
    let alice_member = alice_member();
    let dataset_id = docs_dataset_id();
    let group_id = GroupId(Uuid::from_u128(50_601));
    let successor_group_id = GroupId(Uuid::from_u128(50_602));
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
            lifecycle: ReplicationGroupLifecycle::ReadOnly {
                successor_group_id,
                final_versions: versions.clone(),
            },
            security_material: current_slice_placeholder_group_security_material(group_id),
            ..Default::default()
        },
    );
    let listener = Arc::new(ListenerStub::default());
    let builder = runtime_builder(app_alice_id(), store.clone(), listener);
    let runtime = load_runtime(builder);

    let read_token = runtime.group_read_token_for_test(group_id);
    assert_eq!(read_token.group_id(), group_id);
    assert_eq!(read_token.version(), &versions);
    wait_for_test_reply(runtime.request_summary(SummaryRequest {
        group_id,
        target: alice_member.clone(),
    }))
    .expect("read-only group should permit application summaries");
    assert!(
        wait_for_test_reply(runtime.publish_changes(PublishChangesRequest {
            read_token: GroupReadToken::from_group_version(group_id, versions),
            changes: vec![RowMutation::Upsert {
                row_id: test_row_id(group_id, dataset_id, 50_603),
                row: crate::row_values! { "title" => "rejected" },
            }],
        }))
        .is_err()
    );
    assert!(
        wait_for_test_reply(
            runtime.change_group_membership(ChangeGroupMembershipRequest {
                group_id,
                add_members: HashSet::new(),
                remove_members: HashSet::new(),
                ..Default::default()
            })
        )
        .is_err()
    );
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
    let error = wait_for_test_reply(fixture.runtime.publish_changes(PublishChangesRequest {
        read_token: done.read_token.clone(),
        changes: vec![RowMutation::Upsert {
            row_id: row_id.clone(),
            row: crate::row_values! { "title" => "rejected", "status" => "review" },
        }],
    }))
    .expect_err("done to review should be rejected");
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

    match error {
        ApiError::ApiExternal { source } => match source.downcast_ref::<PublishChangesError>() {
            Some(PublishChangesError::ExhaustedUpdateIds {
                group_id: exhausted_group_id,
            }) => assert_eq!(*exhausted_group_id, group_id),
            other => panic!("unexpected publish error source: {other:?}"),
        },
        error => panic!("unexpected API error: {error:?}"),
    }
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

use flotsync_data_types::{
    DataOperation,
    NULL,
    OperationError,
    OperationOutcome,
    RowValueRead,
    RowValues,
    Schema,
    TableOperations,
    deps::jiff::civil::Date,
    initial_values,
    schema::{
        ArrayType,
        BasicDataType,
        Direction,
        Field,
        NullableBasicDataType,
        PrimitiveType,
        datamodel::{
            BasicValue,
            DataModelValueError,
            InMemoryStateData,
            NullableBasicValue,
            OperationValue,
            RowOperation,
            RowRecord,
            SchemaSource,
            SchemaValueError,
        },
        values::{NullablePrimitiveValue, PrimitiveValue, PrimitiveValueArray},
    },
    update_values,
};
use std::{
    assert_matches,
    borrow::Cow,
    collections::HashMap,
    sync::{Arc, LazyLock},
};

static TEST_SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
    Schema::from_fields([
        Field::linear_string("title"),
        Field::linear_list("numbers", PrimitiveType::Int),
        Field::monotonic_counter("counter"),
        Field::total_order_register("priority", PrimitiveType::UInt, Direction::Ascending),
    ])
});

type RowId = u64;
type OperationId = u32;

fn expect_applied<T>(outcome: OperationOutcome<T>) -> T {
    match outcome {
        OperationOutcome::Applied(operation) => operation,
        OperationOutcome::NoChanges => panic!("expected an applied operation"),
    }
}

#[test]
fn latest_value_wins_updates_preserve_payload_types() {
    let array_type = |element_type| BasicDataType::Array(Box::new(ArrayType { element_type }));
    let cases = [
        (
            BasicDataType::Primitive(PrimitiveType::Timestamp),
            PrimitiveValue::Timestamp(1).into(),
            PrimitiveValue::Timestamp(2).into(),
        ),
        (
            BasicDataType::Primitive(PrimitiveType::Binary),
            PrimitiveValue::Binary(vec![1]).into(),
            PrimitiveValue::Binary(vec![2]).into(),
        ),
        (
            array_type(PrimitiveType::Timestamp),
            NullableBasicValue::Value(BasicValue::Array(PrimitiveValueArray::Timestamp(vec![1]))),
            NullableBasicValue::Value(BasicValue::Array(PrimitiveValueArray::Timestamp(vec![2]))),
        ),
        (
            BasicDataType::Primitive(PrimitiveType::Int),
            PrimitiveValue::Int(1).into(),
            PrimitiveValue::Int(2).into(),
        ),
        (
            array_type(PrimitiveType::Byte),
            vec![1u8].into(),
            vec![2u8].into(),
        ),
        (
            array_type(PrimitiveType::Int),
            vec![1i64].into(),
            vec![2i64].into(),
        ),
    ];

    for (basic_type, initial, target) in cases {
        assert_latest_value_wins_update(
            NullableBasicDataType::NonNull(basic_type.clone()),
            &initial,
            &target,
        );
        assert_latest_value_wins_update(
            NullableBasicDataType::Nullable(basic_type),
            &NullableBasicValue::Null,
            &target,
        );
    }
}

/// Checks the generated update, both replicas' projections and a repeated target.
fn assert_latest_value_wins_update(
    data_type: NullableBasicDataType,
    initial: &NullableBasicValue,
    target: &NullableBasicValue,
) {
    let assert_projection = |data: &InMemoryStateData<RowId, OperationId>,
                             expected: &NullableBasicValue| {
        let row = data.get_row(&1).unwrap();
        assert_eq!(row.get_value("value").unwrap().as_ref(), expected.as_ref());
    };

    let schema = Arc::new(Schema::from_fields([Field::latest_value_wins(
        "value", data_type,
    )]));
    let field = &schema["value"];
    let mut local = InMemoryStateData::<RowId, OperationId>::new(schema.clone());
    let insert = local
        .insert_row(0, 1, initial_values! { field => initial.clone() })
        .unwrap()
        .into_owned();
    let replica = InMemoryStateData::<RowId, OperationId>::new(schema.clone())
        .apply_schema_operation(insert)
        .unwrap();
    for data in [&local, &replica] {
        assert_projection(data, initial);
    }

    let update = expect_applied(
        local
            .modify_row(1, 1, update_values! { field => target.clone() })
            .unwrap(),
    )
    .into_owned();
    let RowOperation::Update { row_id, fields } = &update.operation else {
        panic!("expected row update");
    };
    assert_eq!(*row_id, 1);
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].field_name, "value");
    assert_matches!(
        &fields[0].value,
        OperationValue::LatestValueWins(operation) if &operation.value == target
    );

    let mut replica = replica.apply_schema_operation(update).unwrap();
    for data in [&mut local, &mut replica] {
        assert_projection(data, target);
        let repeat = data
            .modify_row(2, 1, update_values! { field => target.clone() })
            .unwrap();
        assert_matches!(repeat, OperationOutcome::NoChanges);
    }
}

#[test]
fn in_memory_data_preserves_static_schema_reference() {
    let schema = &*TEST_SCHEMA;
    let data: InMemoryStateData<RowId, OperationId> = InMemoryStateData::with_static_schema(schema);

    assert!(std::ptr::eq(data.schema(), schema));
}

#[test]
fn in_memory_data_preserves_shared_schema_reference() {
    let schema = Arc::new(Schema::from_fields([Field::linear_string("title")]));
    let data: InMemoryStateData<RowId, OperationId> = InMemoryStateData::new(schema.clone());

    assert!(std::ptr::eq(data.schema(), schema.as_ref()));
}

#[test]
fn initial_value_rows_embed_deterministic_state() {
    let schema = &*TEST_SCHEMA;
    let fields = HashMap::from([
        ("title".to_owned(), "hello".into()),
        ("numbers".to_owned(), vec![1i64, 2, 3].into()),
        ("counter".to_owned(), 4u64.into()),
        ("priority".to_owned(), 7u64.into()),
    ]);
    let row = RowValues::try_from_fields(schema, fields)
        .expect("initial value row should match the schema");

    let left = InMemoryStateData::from_initial_value_rows(schema, [(1, row.clone())], &0u32)
        .expect("initial value rows should embed");
    let right = InMemoryStateData::from_initial_value_rows(schema, [(1, row)], &0u32)
        .expect("initial value rows should embed");

    let left_row = left.get_row(&1).expect("row should be present");
    let right_row = right.get_row(&1).expect("row should be present");
    assert_eq!(left_row.snapshot(), right_row.snapshot());

    let title: Cow<'_, str> = schema["title"].get_value(&left_row).unwrap();
    let numbers: Cow<'_, [i64]> = schema["numbers"].get_value(&left_row).unwrap();
    let counter: Cow<'_, u64> = schema["counter"].get_value(&left_row).unwrap();
    let priority: Cow<'_, u64> = schema["priority"].get_value(&left_row).unwrap();
    assert_eq!(&*title, "hello");
    assert_eq!(&*numbers, [1, 2, 3]);
    assert_eq!(*counter, 4);
    assert_eq!(*priority, 7);
}

#[test]
fn table_operations_insert_modify_and_delete_rows() {
    let schema = &*TEST_SCHEMA;

    let mut data: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::with_static_schema(schema);

    {
        let insert = data
            .insert_row(
                10,
                1,
                initial_values! {
                    schema["title"] => "hello",
                    schema["numbers"] => vec![1i64, 2, 3],
                    schema["counter"] => 4u64,
                    schema["priority"] => 7u64,
                },
            )
            .unwrap();
        assert_matches!(insert.operation, RowOperation::Insert { row_id, .. } if row_id == 1);
    }
    assert_eq!(data.len(), 1);
    assert!(!data.is_empty());
    assert_eq!(data.num_active_rows(), 1);

    {
        let row = data.get_row(&1).unwrap();

        let title_value: Cow<'_, str> = schema["title"].get_value(&row).unwrap();
        let number_values: Cow<'_, [i64]> = schema["numbers"].get_value(&row).unwrap();
        let counter_value: Cow<'_, u64> = schema["counter"].get_value(&row).unwrap();
        let priority_value: Cow<'_, u64> = schema["priority"].get_value(&row).unwrap();

        assert_eq!(title_value.as_ref(), "hello");
        assert_eq!(number_values.as_ref(), &[1, 2, 3]);
        assert_eq!(*counter_value, 4);
        assert_eq!(*priority_value, 7);
    }

    let no_changes = data
        .modify_row(
            11,
            1,
            update_values! {
                schema["title"] => "hello",
                schema["numbers"] => vec![1i64, 2, 3],
                schema["counter"] => 4u64,
                schema["priority"] => 7u64,
            },
        )
        .unwrap();
    assert_matches!(no_changes, OperationOutcome::NoChanges);

    {
        let update = data
            .modify_row(
                12,
                1,
                update_values! {
                    schema["title"] => "hello world",
                    schema["numbers"] => vec![3i64, 5],
                    schema["counter"] => 9u64,
                    schema["priority"] => 9u64,
                },
            )
            .unwrap();

        let update = match update {
            OperationOutcome::Applied(operation) => operation,
            OperationOutcome::NoChanges => panic!("expected an update operation"),
        };
        assert_matches!(
            update.operation,
            RowOperation::Update { row_id, ref fields } if row_id == 1 && fields.len() == 4
        );
    }

    {
        let row = data.get_row(&1).unwrap();

        let title_value: Cow<'_, str> = schema["title"].get_value(&row).unwrap();
        let number_values: Cow<'_, [i64]> = schema["numbers"].get_value(&row).unwrap();
        let counter_value: Cow<'_, u64> = schema["counter"].get_value(&row).unwrap();
        let priority_value: Cow<'_, u64> = schema["priority"].get_value(&row).unwrap();

        assert_eq!(title_value.as_ref(), "hello world");
        assert_eq!(number_values.as_ref(), &[3, 5]);
        assert_eq!(*counter_value, 9);
        assert_eq!(*priority_value, 9);
    }

    let delete = data.delete_row(13, 1).unwrap();
    assert_matches!(delete.operation, RowOperation::Delete { row_id } if row_id == 1);
    assert_eq!(data.len(), 1);
    assert!(!data.is_empty());
    assert_eq!(data.num_active_rows(), 0);
    assert!(data.get_row(&1).is_some());

    let deleted_update = data.modify_row(
        14,
        1,
        update_values! {
            schema["title"] => "ignored",
        },
    );
    assert_matches!(deleted_update, Err(OperationError::ModifyDeletedRow { .. }));
}

#[test]
fn date_registers_and_lists_accept_and_return_civil_dates() {
    let schema = Schema::from_fields([
        Field::total_order_register("due", PrimitiveType::Date, Direction::Ascending),
        Field::linear_list("dates", PrimitiveType::Date),
    ]);
    let due = &schema["due"];
    let dates = &schema["dates"];
    let leap_day = Date::new(2024, 2, 29).unwrap();
    let history = vec![Date::MIN, leap_day, Date::MAX];
    let mut base = InMemoryStateData::<RowId, OperationId>::new(schema.clone());
    base.insert_row(
        0,
        1,
        initial_values! { due => Date::MIN, dates => history.clone() },
    )
    .unwrap();
    let update = expect_applied(
        base.clone()
            .modify_row(1, 1, update_values! { due => leap_day })
            .unwrap(),
    )
    .into_owned();
    expect_applied(
        base.modify_row(2, 1, update_values! { due => Date::MAX })
            .unwrap(),
    );
    let latest = base.apply_schema_operation(update).unwrap();
    let row = latest.get_row(&1).unwrap();

    assert_eq!(*due.get_value::<_, Date>(&row).unwrap(), Date::MAX);
    assert_eq!(
        dates.get_value::<_, [Date]>(&row).unwrap().as_ref(),
        history
    );
    assert_eq!(
        PrimitiveValue::Date(Date::new(-1, 12, 31).unwrap()).to_string(),
        "-000001-12-31"
    );
}

#[test]
fn total_order_register_merges_competing_writes_in_either_delivery_order() {
    for (direction, initial, losing, winning) in [
        (Direction::Ascending, 1u64, 2u64, 9u64),
        (Direction::Descending, 10, 9, 2),
    ] {
        let schema = Arc::new(Schema::from_fields([
            Field::total_order_register("priority", PrimitiveType::UInt, direction.clone()),
            Field::linear_string("title"),
        ]));
        let priority = &schema["priority"];
        let title = &schema["title"];
        let mut base = InMemoryStateData::<RowId, OperationId>::new(schema.clone());
        base.insert_row(
            0,
            1,
            initial_values! { priority => initial, title => "original" },
        )
        .expect("initial row should insert");

        let mut losing_writer = base.clone();
        let losing_operation = expect_applied(
            losing_writer
                .modify_row(
                    1,
                    1,
                    update_values! { priority => losing, title => "edited" },
                )
                .expect("both field changes should apply against the base"),
        )
        .into_owned();
        let mut winning_writer = base.clone();
        let winning_operation = expect_applied(
            winning_writer
                .modify_row(2, 1, update_values! { priority => winning })
                .expect("the winning target should advance the register"),
        )
        .into_owned();

        for (first, second) in [
            (&losing_operation, &winning_operation),
            (&winning_operation, &losing_operation),
        ] {
            let replica = base
                .clone()
                .apply_schema_operation(first.clone())
                .expect("first update should apply")
                .apply_schema_operation(second.clone())
                .expect("second update should apply, including sibling changes");
            let row = replica.get_row(&1).expect("replica should have the row");
            assert_eq!(*priority.get_value::<_, u64>(&row).unwrap(), winning);
            assert_eq!(title.get_value::<_, str>(&row).unwrap().as_ref(), "edited");
        }

        let before = winning_writer.clone();
        let error = winning_writer
            .modify_row(
                3,
                1,
                update_values! { priority => losing, title => "rejected" },
            )
            .expect_err("a losing local target must reject the entire row update");
        assert_matches!(
            &error,
            OperationError::LosingTotalOrderRegisterWrite {
                field_name, direction: error_direction, current_value, target_value,
            } if field_name == "priority" && *error_direction == direction
                && **current_value == PrimitiveValue::UInt(winning)
                && **target_value == PrimitiveValue::UInt(losing)
        );
        assert_eq!(
            error.to_string(),
            format!(
                "Field 'priority' cannot change from {winning} to {losing} in {direction} order."
            )
        );
        assert_eq!(winning_writer, before);
        assert_matches!(
            winning_writer
                .modify_row(4, 1, update_values! { priority => winning })
                .expect("an equal target should succeed"),
            OperationOutcome::NoChanges
        );
    }
}

#[test]
fn finite_state_register_does_not_move_backwards_on_local_update() {
    let field = Field::finite_state_register("completed", [false, true])
        .expect("boolean states should define a valid register");
    let schema = Arc::new(Schema::from_fields([field, Field::linear_string("title")]));
    let mut data = InMemoryStateData::<RowId, OperationId>::new(schema.clone());
    let field = &schema["completed"];
    let title = &schema["title"];

    data.insert_row(
        0,
        1,
        initial_values! { field => false, title => "original" },
    )
    .expect("initial state should insert");
    let forward = data
        .modify_row(1, 1, update_values! { field => true })
        .expect("forward transition should succeed");
    assert_matches!(forward, OperationOutcome::Applied(_));

    let before = data.clone();
    let reverse = data.modify_row(2, 1, update_values! { field => false, title => "rejected" });
    assert_matches!(
        reverse,
        Err(OperationError::BackwardFiniteStateTransition {
            field_name,
            current_index: 1,
            target_index: 0,
            current_value,
            target_value,
        }) if field_name == "completed"
            && *current_value == NullablePrimitiveValue::Value(PrimitiveValue::Boolean(true))
            && *target_value == NullablePrimitiveValue::Value(PrimitiveValue::Boolean(false))
    );
    assert_eq!(
        data, before,
        "the rejected update must leave all fields unchanged"
    );

    let repeat = data
        .modify_row(3, 1, update_values! { field => true })
        .expect("writing the current state should succeed");
    assert_matches!(repeat, OperationOutcome::NoChanges);
}

#[test]
fn finite_state_register_rejects_an_undeclared_local_target() {
    let field = Field::finite_state_register("status", ["open", "closed"])
        .expect("string states should define a valid register");
    let schema = Arc::new(Schema::from_fields([field]));
    let mut data = InMemoryStateData::<RowId, OperationId>::new(schema.clone());
    let status = &schema["status"];
    data.insert_row(0, 1, initial_values! { status => "open" })
        .expect("declared initial state should insert");

    let unknown = data.modify_row(1, 1, update_values! { status => "missing" });
    assert_matches!(
        unknown,
        Err(OperationError::SchemaValue {
            source: SchemaValueError::InvalidOperationFieldValue {
                field_name,
                source: DataModelValueError::FiniteStateValueNotInSchema,
            },
        }) if field_name == "status"
    );
    let row = data.get_row(&1).expect("row should still exist");
    assert_eq!(
        status
            .get_value::<_, str>(&row)
            .expect("state should be readable")
            .as_ref(),
        "open"
    );
}

#[test]
fn finite_state_register_merges_nullable_targets_by_schema_order() {
    let status = Field::finite_state_register("status", ["zulu".into(), NULL, "alpha".into()])
        .expect("status should define unique states");
    let schema = Arc::new(Schema::from_fields([status, Field::linear_string("title")]));
    let status = &schema["status"];
    let title = &schema["title"];
    let mut base = InMemoryStateData::<RowId, OperationId>::new(schema.clone());
    base.insert_row(
        0,
        1,
        initial_values! { status => "zulu", title => "original" },
    )
    .expect("initial row should insert");

    let mut lower_writer = base.clone();
    let lower = expect_applied(
        lower_writer
            .modify_row(1, 1, update_values! { status => None::<&str> })
            .expect("NULL follows zulu in schema order"),
    )
    .into_owned();
    let mut higher_writer = base.clone();
    let higher = expect_applied(
        higher_writer
            .modify_row(2, 1, update_values! { status => "alpha" })
            .expect("alpha should follow zulu in schema order"),
    )
    .into_owned();
    let lower_replica = base
        .clone()
        .apply_schema_operation(lower.clone())
        .expect("NULL should advance the initial state");
    let lower_row = lower_replica.get_row(&1).expect("replica row should exist");
    assert_eq!(
        status
            .get_nullable_value::<_, str>(&lower_row)
            .expect("replica status should be readable"),
        None,
        "the replica should store NULL after applying the lower operation"
    );
    assert_eq!(lower_replica, lower_writer);

    for (first, second) in [(&lower, &higher), (&higher, &lower)] {
        let replica = base
            .clone()
            .apply_schema_operation(first.clone())
            .expect("first concurrent operation should apply")
            .apply_schema_operation(second.clone())
            .expect("second concurrent operation should apply");
        assert_eq!(replica, higher_writer);

        let repeated_lower = replica
            .apply_schema_operation(lower.clone())
            .expect("repeating a lower operation should succeed");
        assert_eq!(repeated_lower, higher_writer);
        let repeated_higher = repeated_lower
            .apply_schema_operation(higher.clone())
            .expect("repeating the winning operation should succeed");
        assert_eq!(repeated_higher, higher_writer);
    }

    let mixed = expect_applied(
        base.modify_row(
            3,
            1,
            update_values! { status => None::<&str>, title => "also changed" },
        )
        .expect("mixed operation should be valid against the base"),
    )
    .into_owned();
    let merged = higher_writer
        .apply_schema_operation(mixed)
        .expect("a lower target should not prevent its sibling field from applying");
    let row = merged.get_row(&1).expect("merged row should exist");
    assert_eq!(
        status
            .get_value::<_, str>(&row)
            .expect("status should be readable")
            .as_ref(),
        "alpha"
    );
    assert_eq!(
        title
            .get_value::<_, str>(&row)
            .expect("title should be readable")
            .as_ref(),
        "also changed"
    );
}

#[test]
fn modify_row_linear_list_emits_targeted_diff_operations() {
    let schema = &*TEST_SCHEMA;
    let mut data: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::with_static_schema(schema);

    data.insert_row(
        100,
        7,
        initial_values! {
            schema["title"] => "t",
            schema["numbers"] => vec![1i64, 2, 3, 4],
            schema["counter"] => 0u64,
            schema["priority"] => 0u64,
        },
    )
    .unwrap();

    let update = data
        .modify_row(
            101,
            7,
            update_values! {
                schema["numbers"] => vec![1i64, 9, 3, 4],
            },
        )
        .unwrap();
    let update = match update {
        OperationOutcome::Applied(operation) => operation,
        OperationOutcome::NoChanges => panic!("expected an update operation"),
    };

    let RowOperation::Update { fields, .. } = update.operation else {
        panic!("expected row update operation");
    };
    assert_eq!(fields.len(), 1);

    let numbers_field = fields
        .iter()
        .find(|field| field.field_name.as_ref() == "numbers")
        .expect("numbers field should be present");
    let OperationValue::LinearList(operations) = &numbers_field.value else {
        panic!("numbers field should contain a linear list operation");
    };

    assert_eq!(operations.len(), 2);
    let delete_count = operations
        .iter()
        .filter(|operation| matches!(operation, DataOperation::Delete { .. }))
        .count();
    assert_eq!(delete_count, 1);

    let inserted_chunks: Vec<Vec<i64>> = operations
        .iter()
        .filter_map(|operation| match operation {
            DataOperation::Insert { value, .. } => match value {
                PrimitiveValueArray::Int(values) => Some(values.clone()),
                _ => panic!("numbers field should encode int list insert payloads"),
            },
            DataOperation::Delete { .. } => None,
        })
        .collect();
    assert_eq!(inserted_chunks, vec![vec![9]]);
}

#[test]
fn insert_row_requires_explicit_values_for_all_fields() {
    let schema = &*TEST_SCHEMA;

    let mut data: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::with_static_schema(schema);
    let error = data
        .insert_row(
            20,
            2,
            initial_values! {
                schema["title"] => "draft",
                schema["numbers"] => vec![1i64],
                schema["counter"] => 0u64,
            },
        )
        .unwrap_err();

    assert_matches!(
        error,
        OperationError::SchemaValue {
            source: SchemaValueError::MissingField { ref field_name }
        } if field_name == "priority"
    );
}

#[test]
fn insert_row_uses_schema_defaults_for_omitted_fields() {
    let schema = SchemaSource::from(Schema::from_fields([
        Field::linear_string("title")
            .with_default("untitled")
            .unwrap(),
        Field::linear_list("numbers", PrimitiveType::Int)
            .with_default(vec![7i64, 9])
            .unwrap(),
        Field::monotonic_counter("counter")
            .with_default(5u64)
            .unwrap(),
        Field::total_order_register("priority", PrimitiveType::UInt, Direction::Ascending)
            .with_default(11u64)
            .unwrap(),
    ]));
    let mut data: InMemoryStateData<RowId, OperationId> = InMemoryStateData::new(schema.clone());

    let operation = data
        .insert_row(
            30,
            4,
            initial_values! {
                schema["title"] => "provided",
            },
        )
        .unwrap()
        .into_owned();

    let row = data.get_row(&4).expect("row should exist");
    let title: Cow<'_, str> = schema["title"].get_value(&row).unwrap();
    let numbers: Cow<'_, [i64]> = schema["numbers"].get_value(&row).unwrap();
    let counter: Cow<'_, u64> = schema["counter"].get_value(&row).unwrap();
    let priority: Cow<'_, u64> = schema["priority"].get_value(&row).unwrap();
    assert_eq!(title.as_ref(), "provided");
    assert_eq!(numbers.as_ref(), &[7, 9]);
    assert_eq!(*counter, 5);
    assert_eq!(*priority, 11);

    let RowOperation::Insert { snapshot, .. } = operation.operation else {
        panic!("insert operation must carry a row snapshot");
    };
    assert_eq!(snapshot.into_owned_fields().len(), schema.columns().len());
}

#[test]
fn apply_insert_materializes_defaults_for_missing_fields() {
    let old_schema = SchemaSource::from(Schema::from_fields([Field::linear_string("title")]));
    let new_schema = SchemaSource::from(Schema::from_fields([
        Field::linear_string("title"),
        Field::linear_string("subtitle")
            .with_default("default subtitle")
            .unwrap(),
        Field::linear_list("numbers", PrimitiveType::Int)
            .with_default(vec![3i64, 4])
            .unwrap(),
    ]));

    let mut source: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::new(old_schema.clone());
    let insert = source
        .insert_row(
            300,
            12,
            initial_values! {
                old_schema["title"] => "legacy row",
            },
        )
        .unwrap()
        .into_owned();

    let target = InMemoryStateData::new(new_schema.clone())
        .apply_schema_operation(insert)
        .unwrap();

    let row = target.get_row(&12).expect("row should exist");
    let title: Cow<'_, str> = new_schema["title"].get_value(&row).unwrap();
    let subtitle: Cow<'_, str> = new_schema["subtitle"].get_value(&row).unwrap();
    let numbers: Cow<'_, [i64]> = new_schema["numbers"].get_value(&row).unwrap();
    assert_eq!(title.as_ref(), "legacy row");
    assert_eq!(subtitle.as_ref(), "default subtitle");
    assert_eq!(numbers.as_ref(), &[3, 4]);
}

#[test]
fn apply_schema_operation_roundtrips_insert_update_delete() {
    let schema = &*TEST_SCHEMA;
    let mut source: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::with_static_schema(schema);

    let insert = source
        .insert_row(
            200,
            9,
            initial_values! {
                schema["title"] => "hello",
                schema["numbers"] => vec![1i64, 2],
                schema["counter"] => 1u64,
                schema["priority"] => 3u64,
            },
        )
        .unwrap()
        .into_owned();
    let update = expect_applied(
        source
            .modify_row(
                201,
                9,
                update_values! {
                    schema["title"] => "hello world",
                    schema["numbers"] => vec![5i64, 8],
                    schema["counter"] => 9u64,
                    schema["priority"] => 10u64,
                },
            )
            .unwrap(),
    )
    .into_owned();
    let delete = source.delete_row(202, 9).unwrap().into_owned();

    let target = InMemoryStateData::with_static_schema(schema)
        .apply_schema_operation(insert)
        .unwrap()
        .apply_schema_operation(update)
        .unwrap()
        .apply_schema_operation(delete)
        .unwrap();

    assert_eq!(target, source);
}

#[test]
fn row_snapshots_can_rebuild_a_dataset_directly() {
    let schema = &*TEST_SCHEMA;
    let mut source: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::with_static_schema(schema);

    let first_insert = source
        .insert_row(
            200,
            9,
            initial_values! {
                schema["title"] => "hello",
                schema["numbers"] => vec![1i64, 2],
                schema["counter"] => 1u64,
                schema["priority"] => 3u64,
            },
        )
        .unwrap()
        .into_owned();
    let second_insert = source
        .insert_row(
            201,
            10,
            initial_values! {
                schema["title"] => "world",
                schema["numbers"] => vec![5i64, 8],
                schema["counter"] => 9u64,
                schema["priority"] => 10u64,
            },
        )
        .unwrap()
        .into_owned();

    let rows = [first_insert, second_insert].into_iter().map(|operation| {
        let RowOperation::Insert { row_id, snapshot } = operation.operation else {
            panic!("expected insert operation");
        };
        (row_id, snapshot)
    });
    let rebuilt = InMemoryStateData::with_static_schema_and_row_snapshots(schema, rows).unwrap();

    assert_eq!(rebuilt, source);
}

#[test]
fn apply_schema_operation_rejects_duplicate_insert_and_unknown_rows() {
    let schema = &*TEST_SCHEMA;
    let mut source: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::with_static_schema(schema);
    let insert = source
        .insert_row(
            210,
            5,
            initial_values! {
                schema["title"] => "value",
                schema["numbers"] => vec![1i64],
                schema["counter"] => 0u64,
                schema["priority"] => 0u64,
            },
        )
        .unwrap()
        .into_owned();
    let update = expect_applied(
        source
            .modify_row(
                211,
                5,
                update_values! {
                    schema["priority"] => 7u64,
                },
            )
            .unwrap(),
    )
    .into_owned();
    let delete = source.delete_row(212, 5).unwrap().into_owned();

    let empty_target: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::with_static_schema(schema);
    let update_err = empty_target.clone().apply_schema_operation(update.clone());
    assert_matches!(update_err, Err(OperationError::UnknownRowId { .. }));

    let delete_err = empty_target.apply_schema_operation(delete.clone());
    assert_matches!(delete_err, Err(OperationError::UnknownRowId { .. }));

    let applied_once = InMemoryStateData::with_static_schema(schema)
        .apply_schema_operation(insert.clone())
        .unwrap();
    let duplicate_insert = applied_once.apply_schema_operation(insert);
    assert_matches!(duplicate_insert, Err(OperationError::DuplicateRowId { .. }));
}

#[test]
fn apply_schema_operation_update_on_deleted_row_applies_and_repeated_delete_is_ok() {
    let schema = &*TEST_SCHEMA;
    let mut source: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::with_static_schema(schema);
    let insert = source
        .insert_row(
            220,
            8,
            initial_values! {
                schema["title"] => "draft",
                schema["numbers"] => vec![1i64, 2],
                schema["counter"] => 0u64,
                schema["priority"] => 1u64,
            },
        )
        .unwrap()
        .into_owned();
    let update = expect_applied(
        source
            .modify_row(
                221,
                8,
                update_values! {
                    schema["priority"] => 42u64,
                },
            )
            .unwrap(),
    )
    .into_owned();
    let delete = source.delete_row(222, 8).unwrap().into_owned();

    let target = InMemoryStateData::with_static_schema(schema)
        .apply_schema_operation(insert)
        .unwrap()
        .apply_schema_operation(delete.clone())
        .unwrap()
        .apply_schema_operation(update)
        .unwrap();

    assert_eq!(target.num_active_rows(), 0);
    let row = target.get_row(&8).expect("row should still be addressable");
    let priority_value: Cow<'_, u64> = schema["priority"].get_value(&row).unwrap();
    assert_eq!(*priority_value, 42);

    let before_repeat_delete = target.clone();
    let after_repeat_delete = target.apply_schema_operation(delete).unwrap();
    assert_eq!(after_repeat_delete, before_repeat_delete);
}

#[test]
fn in_memory_data_rehydrates_tombstoned_row_snapshots() {
    let schema = &*TEST_SCHEMA;
    let mut source: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::with_static_schema(schema);
    let insert = source
        .insert_row(
            230,
            10,
            initial_values! {
                schema["title"] => "deleted",
                schema["numbers"] => vec![1i64],
                schema["counter"] => 0u64,
                schema["priority"] => 1u64,
            },
        )
        .unwrap()
        .into_owned();
    let RowOperation::Insert { snapshot, .. } = insert.operation else {
        panic!("expected insert operation");
    };
    let update_operation = expect_applied(
        source
            .modify_row(
                231,
                10,
                update_values! {
                    schema["priority"] => 2u64,
                },
            )
            .unwrap(),
    )
    .into_owned();

    let target = InMemoryStateData::from_row_snapshots_with_tombstones(
        schema,
        [RowRecord {
            row_id: 10,
            snapshot: snapshot.into_owned(),
            tombstoned: true,
        }],
    )
    .expect("tombstoned snapshot should rehydrate");

    assert_eq!(target.len(), 1);
    assert_eq!(target.num_active_rows(), 0);
    assert_eq!(target.row_is_tombstoned(&10), Some(true));
    assert!(target.get_row(&10).is_some());
    let update = target
        .clone()
        .apply_schema_operation(update_operation)
        .expect("updates against tombstoned rows should apply");
    assert_eq!(update.num_active_rows(), 0);
}

#[test]
fn apply_schema_operation_schema_validation_rejects_unknown_fields() {
    let schema = &*TEST_SCHEMA;
    let mut source: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::with_static_schema(schema);
    let insert = source
        .insert_row(
            230,
            3,
            initial_values! {
                schema["title"] => "v",
                schema["numbers"] => vec![9i64],
                schema["counter"] => 0u64,
                schema["priority"] => 1u64,
            },
        )
        .unwrap()
        .into_owned();
    let mut update = expect_applied(
        source
            .modify_row(
                231,
                3,
                update_values! {
                    schema["priority"] => 4u64,
                },
            )
            .unwrap(),
    )
    .into_owned();
    let RowOperation::Update { fields, .. } = &mut update.operation else {
        panic!("expected update operation");
    };
    fields[0].field_name = Cow::Borrowed("unknown_field");

    let target = InMemoryStateData::with_static_schema(schema)
        .apply_schema_operation(insert)
        .unwrap();
    let err = target.apply_schema_operation(update);
    assert_matches!(
        err,
        Err(OperationError::SchemaValue {
            source: SchemaValueError::UnknownField { .. }
        })
    );
}

#[test]
fn apply_schema_operation_enforces_causal_order_for_linear_string_updates() {
    let schema = &*TEST_SCHEMA;
    let mut source: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::with_static_schema(schema);
    let insert = source
        .insert_row(
            240,
            6,
            initial_values! {
                schema["title"] => "a",
                schema["numbers"] => vec![0i64],
                schema["counter"] => 0u64,
                schema["priority"] => 0u64,
            },
        )
        .unwrap()
        .into_owned();
    let update_1 = expect_applied(
        source
            .modify_row(
                241,
                6,
                update_values! {
                    schema["title"] => "ab",
                },
            )
            .unwrap(),
    )
    .into_owned();
    let update_2 = expect_applied(
        source
            .modify_row(
                242,
                6,
                update_values! {
                    schema["title"] => "abc",
                },
            )
            .unwrap(),
    )
    .into_owned();

    let target = InMemoryStateData::with_static_schema(schema)
        .apply_schema_operation(insert)
        .unwrap();

    let before_out_of_order = target.clone();
    let out_of_order = target.clone().apply_schema_operation(update_2.clone());
    assert_matches!(out_of_order, Err(OperationError::InternalOperation { .. }));
    assert_eq!(target, before_out_of_order);

    let converged = target
        .apply_schema_operation(update_1)
        .unwrap()
        .apply_schema_operation(update_2)
        .unwrap();
    let row = converged.get_row(&6).unwrap();
    let title_value: Cow<'_, str> = schema["title"].get_value(&row).unwrap();
    assert_eq!(title_value.as_ref(), "abc");
}

#[test]
fn apply_schema_operation_duplicate_updates_can_succeed_or_fail_by_field_type() {
    let schema = &*TEST_SCHEMA;

    let mut register_source: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::with_static_schema(schema);
    let register_insert = register_source
        .insert_row(
            250,
            11,
            initial_values! {
                schema["title"] => "x",
                schema["numbers"] => vec![1i64],
                schema["counter"] => 0u64,
                schema["priority"] => 1u64,
            },
        )
        .unwrap()
        .into_owned();
    let register_update = expect_applied(
        register_source
            .modify_row(
                251,
                11,
                update_values! {
                    schema["priority"] => 9u64,
                },
            )
            .unwrap(),
    )
    .into_owned();

    let register_target = InMemoryStateData::with_static_schema(schema)
        .apply_schema_operation(register_insert)
        .unwrap()
        .apply_schema_operation(register_update.clone())
        .unwrap()
        .apply_schema_operation(register_update)
        .unwrap();
    let register_row = register_target.get_row(&11).unwrap();
    let register_value: Cow<'_, u64> = schema["priority"].get_value(&register_row).unwrap();
    assert_eq!(*register_value, 9);

    let mut string_source: InMemoryStateData<RowId, OperationId> =
        InMemoryStateData::with_static_schema(schema);
    let string_insert = string_source
        .insert_row(
            260,
            12,
            initial_values! {
                schema["title"] => "a",
                schema["numbers"] => vec![1i64],
                schema["counter"] => 0u64,
                schema["priority"] => 0u64,
            },
        )
        .unwrap()
        .into_owned();
    let string_update = expect_applied(
        string_source
            .modify_row(
                261,
                12,
                update_values! {
                    schema["title"] => "ab",
                },
            )
            .unwrap(),
    )
    .into_owned();

    let string_target = InMemoryStateData::with_static_schema(schema)
        .apply_schema_operation(string_insert)
        .unwrap()
        .apply_schema_operation(string_update.clone())
        .unwrap();
    let retry = string_target.clone().apply_schema_operation(string_update);
    assert_matches!(retry, Err(OperationError::InternalOperation { .. }));
    assert_eq!(string_target.num_active_rows(), 1);
}

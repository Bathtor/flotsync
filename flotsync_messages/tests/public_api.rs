use flotsync_core::versions::UpdateId;
use flotsync_data_types::{
    IdWithIndex,
    NULL,
    OperationOutcome,
    OrderedValueError,
    TableOperations,
    any_data::{LinearLatestValueWins, list::LinearList},
    initial_values,
    schema::{
        BasicDataType,
        Direction,
        Field,
        FieldValueBuildError,
        NullableBasicDataType,
        PrimitiveType,
        Schema,
        SchemaBuildError,
        datamodel::{
            InMemoryFieldState,
            LinearLatestValueWinsState,
            LinearListState,
            SchemaSource,
        },
        values::{NullablePrimitiveValue, PrimitiveValue},
    },
    test_support::schema_operations::{
        exhaustive_schema,
        exhaustive_schema_operation,
        exhaustive_schema_operations,
    },
    text::LinearString,
    update_values,
};
use flotsync_messages::{
    InMemoryStateData,
    Uuid,
    buffa::Message,
    codecs::{
        datamodel::{decode_schema_operation, encode_schema_operation},
        schema::{SchemaCodecError, decode_schema_definition, encode_schema_definition},
    },
    datamodel as proto,
    snapshots::datamodel::{ProtoDataSnapshotDecoder, ProtoDataSnapshotEncoder},
};
use std::{borrow::Cow, sync::LazyLock};

fn update_id(version: u64, node_index: u32) -> UpdateId {
    UpdateId {
        version,
        node_index,
    }
}

fn indexed(version: u64, node_index: u32, chunk_index: u32) -> IdWithIndex<UpdateId> {
    IdWithIndex {
        id: update_id(version, node_index),
        index: chunk_index,
    }
}

fn row_id(value: u128) -> Uuid {
    Uuid::from_u128(value)
}

fn row_ids() -> impl Iterator<Item = Uuid> {
    (1u128..).map(row_id)
}

fn operation_ids() -> impl Iterator<Item = UpdateId> {
    (1u64..).map(|version| UpdateId {
        version,
        node_index: (version % 7) as u32,
    })
}

static PUBLIC_TEST_SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
    Schema::from_fields([
        Field::latest_value_wins(
            "latest",
            NullableBasicDataType::Nullable(BasicDataType::Primitive(PrimitiveType::UInt)),
        ),
        Field::linear_string("title"),
        Field::linear_list("numbers", PrimitiveType::Int),
        Field::monotonic_counter("counter"),
        Field::total_order_register("priority", PrimitiveType::UInt, Direction::Ascending),
        Field::finite_state_register("status", ["draft".into(), NULL, "published".into()]).unwrap(),
    ])
});

#[test]
fn public_snapshot_transport_roundtrips_dataset() {
    let schema = &*PUBLIC_TEST_SCHEMA;

    let mut latest = LinearLatestValueWins::new(
        Some(1u64),
        [indexed(1, 0, 0), indexed(1, 1, 0), indexed(1, 2, 0)],
    );
    latest.update(indexed(2, 0, 0), None);
    latest.update(indexed(3, 0, 0), Some(99));

    let mut title = LinearString::with_value("alpha".to_owned(), update_id(10, 0));
    title.append(indexed(11, 0, 0), " beta".to_owned());
    let title_range = title.ids_in_range(1..=2).unwrap();
    title_range.delete(&mut title).unwrap();

    let mut numbers = LinearList::with_values([10i64, 20, 30], update_id(20, 0));
    numbers.append(indexed(21, 0, 0), [40, 50]);
    let _ = numbers.delete_at(1);

    let counter = flotsync_data_types::schema::datamodel::CounterValue::UInt(12);
    let priority = PrimitiveValue::UInt(7);
    let status = NullablePrimitiveValue::Null;

    let mut data = InMemoryStateData::with_static_schema(schema);
    data.push_row_from_named_fields([
        (
            "latest",
            InMemoryFieldState::LatestValueWins(LinearLatestValueWinsState::NullableUInt(latest)),
        ),
        ("title", InMemoryFieldState::LinearString(title)),
        (
            "numbers",
            InMemoryFieldState::LinearList(LinearListState::Int(numbers)),
        ),
        ("counter", InMemoryFieldState::MonotonicCounter(counter)),
        (
            "priority",
            InMemoryFieldState::TotalOrderRegister(priority.clone()),
        ),
        (
            "status",
            InMemoryFieldState::TotalOrderFiniteStateRegister(status.clone()),
        ),
    ])
    .unwrap();

    let mut encoder = ProtoDataSnapshotEncoder::new(schema);
    data.encode_data_snapshots(&mut encoder).unwrap();
    let snapshot = encoder.into_snapshot().unwrap();
    let bytes = snapshot.encode_to_vec();
    let snapshot = proto::DataSnapshot::decode_from_slice(&bytes).unwrap();

    let mut decoder = ProtoDataSnapshotDecoder::new(snapshot);
    let roundtrip = InMemoryStateData::decode_data_snapshots(schema, &mut decoder).unwrap();

    assert_eq!(roundtrip, data);
}

#[test]
fn public_schema_transport_roundtrips_exhaustive_schema() {
    let mut schema = exhaustive_schema();
    schema
        .metadata
        .insert("schema-meta".to_owned(), "present".to_owned());
    schema
        .edit_field_metadata("linear_string", |metadata| {
            metadata.insert("field-meta".to_owned(), "present".to_owned());
        })
        .expect("exhaustive schema must contain linear_string");

    let encoded = encode_schema_definition(&schema).unwrap();
    let bytes = encoded.encode_to_vec();
    let encoded = proto::SchemaDefinition::decode_from_slice(&bytes).unwrap();
    let decoded = decode_schema_definition(encoded).unwrap();

    assert_eq!(decoded, schema);
}

#[test]
fn public_schema_transport_roundtrips_field_defaults() {
    let schema = Schema::from_fields([
        Field::linear_string("title")
            .with_default("untitled")
            .unwrap(),
        Field::linear_list("numbers", PrimitiveType::Int)
            .with_default(vec![1i64, 2, 3])
            .unwrap(),
        Field::total_order_register("priority", PrimitiveType::UInt, Direction::Ascending)
            .with_default(9u64)
            .unwrap(),
    ]);

    let encoded = encode_schema_definition(&schema).unwrap();
    let bytes = encoded.encode_to_vec();
    let encoded = proto::SchemaDefinition::decode_from_slice(&bytes).unwrap();
    let decoded = decode_schema_definition(encoded).unwrap();

    assert_eq!(decoded, schema);
}

#[test]
fn public_schema_transport_rejects_the_first_duplicate_field() {
    let schema = Schema::from_fields([Field::linear_string("title")]);
    let mut encoded = encode_schema_definition(&schema).unwrap();
    let duplicate = encoded.fields[0].clone();
    encoded.fields.push(duplicate);
    encoded.fields.push(proto::FieldDefinition::default());

    let error = decode_schema_definition(encoded)
        .expect_err("duplicate fields should be rejected before later malformed fields");

    assert!(matches!(
        error,
        SchemaCodecError::DuplicateFieldName { field_name } if field_name == "title"
    ));
}

#[test]
fn public_schema_transport_rejects_float_total_order_registers() {
    let schema = Schema::from_fields([Field::total_order_register(
        "score",
        PrimitiveType::UInt,
        Direction::Ascending,
    )]);
    let mut encoded = encode_schema_definition(&schema).expect("valid register should encode");
    let data_type = encoded.fields[0]
        .data_type
        .as_option_mut()
        .expect("encoded field should carry its type");
    data_type.detail = Some(proto::replicated_data_type::Detail::PrimitiveValueType(
        proto::PrimitiveType::PRIMITIVE_TYPE_FLOAT.into(),
    ));
    let error = decode_schema_definition(encoded).expect_err("float register must fail to decode");

    assert!(matches!(
        error,
        SchemaCodecError::InvalidFieldDataType {
            source: SchemaBuildError::FloatTotalOrderRegister { field_name },
        } if field_name == "score"
    ));
}

#[test]
fn public_schema_transport_rejects_repeated_finite_state_values() {
    let field = Field::finite_state_register("status", ["draft".into(), NULL, "review".into()])
        .expect("fixture must define unique states");
    let schema = Schema::from_fields([field]);
    let mut encoded = encode_schema_definition(&schema).expect("schema should encode");
    let data_type = encoded.fields[0]
        .data_type
        .as_option_mut()
        .expect("encoded field should carry its type");
    let Some(proto::replicated_data_type::Detail::FiniteStateStates(states)) =
        &mut data_type.detail
    else {
        panic!("encoded field should carry finite states");
    };
    let values = states
        .values
        .as_option_mut()
        .expect("encoded states should carry values");
    let Some(proto::primitive_array_value::Value::String(strings)) = &mut values.value else {
        panic!("encoded states should carry string values");
    };
    strings.values[1] = "draft".to_owned();

    let error = decode_schema_definition(encoded).expect_err("duplicate wire states must fail");
    assert!(matches!(
        error,
        SchemaCodecError::InvalidFiniteStateStates {
            source: OrderedValueError::DuplicateState {
                first_index: 0,
                duplicate_index: 2,
            },
        }
    ));
}

#[test]
fn public_schema_transport_rejects_invalid_field_defaults() {
    let schema = Schema::from_fields([Field::linear_string("title")]);
    let default_source = Schema::from_fields([Field::monotonic_counter("counter")
        .with_default(7u64)
        .unwrap()]);
    let mut encoded = encode_schema_definition(&schema).unwrap();
    let mut encoded_default_source = encode_schema_definition(&default_source).unwrap();
    encoded.fields[0].default_value = encoded_default_source.fields[0].default_value.take().into();

    let error = decode_schema_definition(encoded)
        .expect_err("defaults incompatible with their field type should be rejected");

    assert!(matches!(
        error,
        SchemaCodecError::InvalidFieldDefault {
            source: FieldValueBuildError::TypeMismatch { field_name, .. },
        } if field_name == "title"
    ));
}

#[test]
fn public_operation_transport_decodes_legacy_insert_and_applies_defaults() {
    let old_schema = SchemaSource::from(Schema::from_fields([Field::linear_string("title")]));
    let new_schema = SchemaSource::from(Schema::from_fields([
        Field::linear_string("title"),
        Field::linear_string("subtitle")
            .with_default("generated subtitle")
            .unwrap(),
        Field::linear_list("numbers", PrimitiveType::Int)
            .with_default(vec![4i64, 5])
            .unwrap(),
    ]));
    let row_id = row_id(7777);

    let mut source = InMemoryStateData::new(old_schema.clone());
    let insert = source
        .insert_row(
            update_id(700, 1),
            row_id,
            initial_values! {
                old_schema["title"] => "legacy title",
            },
        )
        .unwrap();
    let encoded = encode_schema_operation(&insert, &old_schema).unwrap();
    let bytes = encoded.encode_to_vec();
    let encoded = proto::SchemaOperation::decode_from_slice(&bytes).unwrap();
    let decoded = decode_schema_operation(encoded, &new_schema).unwrap();

    let target = InMemoryStateData::new(new_schema.clone())
        .apply_schema_operation(decoded)
        .unwrap();
    let row = target
        .get_row(&row_id)
        .expect("row should be available after insert");
    let title: Cow<'_, str> = new_schema["title"].get_value(&row).unwrap();
    let subtitle: Cow<'_, str> = new_schema["subtitle"].get_value(&row).unwrap();
    let numbers: Cow<'_, [i64]> = new_schema["numbers"].get_value(&row).unwrap();
    assert_eq!(title.as_ref(), "legacy title");
    assert_eq!(subtitle.as_ref(), "generated subtitle");
    assert_eq!(numbers.as_ref(), &[4, 5]);
}

#[test]
fn public_operation_transport_roundtrips_exhaustive_examples() {
    let schema = exhaustive_schema();
    let operations = exhaustive_schema_operations(row_ids(), operation_ids()).unwrap();

    for operation in operations {
        let encoded = encode_schema_operation(&operation, &schema).unwrap();
        let bytes = encoded.encode_to_vec();
        let encoded = proto::SchemaOperation::decode_from_slice(&bytes).unwrap();
        let decoded = decode_schema_operation(encoded, &schema).unwrap();
        assert_eq!(decoded, operation);
    }
}

#[test]
fn public_operation_transport_roundtrips_exhaustive_multi_field_example() {
    let schema = exhaustive_schema();
    let operation = exhaustive_schema_operation(row_id(999), operation_ids()).unwrap();

    let encoded = encode_schema_operation(&operation, &schema).unwrap();
    let bytes = encoded.encode_to_vec();
    let encoded = proto::SchemaOperation::decode_from_slice(&bytes).unwrap();
    let decoded = decode_schema_operation(encoded, &schema).unwrap();

    assert_eq!(decoded, operation);
}

#[test]
fn public_operation_transport_decodes_and_applies_to_in_memory_data() {
    let schema = &*PUBLIC_TEST_SCHEMA;
    let row_id = row_id(4242);

    let mut source = InMemoryStateData::with_static_schema(schema);
    let decoded_insert = {
        let insert = source
            .insert_row(
                update_id(100, 0),
                row_id,
                initial_values! {
                    schema["latest"] => 1u64,
                    schema["title"] => "draft",
                    schema["numbers"] => vec![1i64, 2, 3],
                    schema["counter"] => 0u64,
                    schema["priority"] => 1u64,
                    schema["status"] => "draft",
                },
            )
            .unwrap();
        let encoded = encode_schema_operation(&insert, schema).unwrap();
        let bytes = encoded.encode_to_vec();
        let encoded = proto::SchemaOperation::decode_from_slice(&bytes).unwrap();
        decode_schema_operation(encoded, schema).unwrap()
    };
    let decoded_update = match source
        .modify_row(
            update_id(101, 0),
            row_id,
            update_values! {
                schema["priority"] => 9u64,
            },
        )
        .unwrap()
    {
        OperationOutcome::Applied(operation) => {
            let encoded = encode_schema_operation(&operation, schema).unwrap();
            let bytes = encoded.encode_to_vec();
            let encoded = proto::SchemaOperation::decode_from_slice(&bytes).unwrap();
            decode_schema_operation(encoded, schema).unwrap()
        }
        OperationOutcome::NoChanges => panic!("expected an update operation"),
    };
    let decoded_delete = {
        let delete = source.delete_row(update_id(102, 0), row_id).unwrap();
        let encoded = encode_schema_operation(&delete, schema).unwrap();
        let bytes = encoded.encode_to_vec();
        let encoded = proto::SchemaOperation::decode_from_slice(&bytes).unwrap();
        decode_schema_operation(encoded, schema).unwrap()
    };

    let target = InMemoryStateData::with_static_schema(schema)
        .apply_schema_operation(decoded_insert)
        .unwrap()
        .apply_schema_operation(decoded_delete)
        .unwrap()
        .apply_schema_operation(decoded_update)
        .unwrap();

    assert_eq!(target.num_active_rows(), 0);
    let row = target
        .get_row(&row_id)
        .expect("row should remain addressable");
    let priority: Cow<'_, u64> = schema["priority"].get_value(&row).unwrap();
    assert_eq!(*priority, 9);
    assert_eq!(target, source);
}

//! The flotsync data model is based around strict [[Schema]]s which specify both
//! the underlying storage type and value domain as well as the resolution semantics under
//! concurrent modification.
use flotsync_utils::{KeyProjection, ProjectedHashMap};
use snafu::{ResultExt as _, Snafu};
use std::{borrow::Cow, collections::HashMap, fmt, ops::Index};

use crate::{FieldStateReadExt, FieldValueReadExt};
use comparison::{
    BinaryLexicographic,
    BooleanOrder,
    ByteNumeric,
    ComparisonSemantics,
    DateChronological,
    IntNumeric,
    PrimitiveComparator,
    StringLexicographic,
    TimestampChronological,
    UIntNumeric,
    UnsupportedComparison,
    UnsupportedComparisonSnafu,
};

mod comparison;
pub mod datamodel;
mod ordered;
mod public_api;
pub mod values;
pub use ordered::{OrderedSchema, OrderedSchemaFields};
pub use public_api::*;
pub use values::{NULL, OrderedValue, OrderedValueError};

/// Fields indexed by their names without storing names separately as map keys.
pub type SchemaFields = ProjectedHashMap<Field, FieldNameProjection>;

/// Projects [`Field::name`] for schema field lookup.
pub struct FieldNameProjection;

impl KeyProjection<Field> for FieldNameProjection {
    type Key = str;

    fn key(field: &Field) -> &Self::Key {
        &field.name
    }
}

impl<'field> KeyProjection<&'field Field> for FieldNameProjection {
    type Key = str;

    fn key<'value>(field: &'value &'field Field) -> &'value Self::Key {
        &field.name
    }
}

/// A set of fields could not be assembled into a valid schema.
#[derive(Debug, Snafu)]
pub enum SchemaBuildError {
    /// A field default does not belong to the field's value domain.
    #[snafu(display("Invalid default value: {source}"))]
    InvalidDefaultValue {
        /// Value-domain validation failure.
        source: FieldValueBuildError,
    },
    /// A total-order register uses a floating-point value type.
    ///
    /// See [`ReplicatedDataType::TotalOrderRegister`] for the reason floats are excluded.
    #[snafu(display("Total-order register field '{field_name}' cannot use FLOAT."))]
    FloatTotalOrderRegister {
        /// Name of the field with the unsupported type.
        field_name: String,
    },
    /// Two fields share a name.
    #[snafu(display("Duplicate field name: {field_name}"))]
    DuplicateFieldName {
        /// Repeated field name.
        field_name: String,
    },
}

/// A schema is a collection of named, and typed columns.
///
/// The data model is position-independent.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Schema {
    /// Validated fields indexed by name.
    columns: SchemaFields,
    /// A map containing information about this schema.
    pub metadata: HashMap<String, String>,
}
impl Schema {
    /// Initialises an empty schema (no field, no metadata).
    #[must_use]
    pub fn empty() -> Self {
        Schema {
            columns: SchemaFields::new(),
            metadata: HashMap::new(),
        }
    }

    /// Try to create a schema from `fields` without metadata.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaBuildError`] if a field has an unsupported type or
    /// invalid default value, or if a field name occurs more than once.
    pub fn try_from_fields(
        fields: impl IntoIterator<Item = Field>,
    ) -> Result<Self, SchemaBuildError> {
        let fields = fields.into_iter();
        let mut schema = Self {
            columns: SchemaFields::with_capacity(fields.size_hint().0),
            metadata: HashMap::new(),
        };
        for field in fields {
            schema.try_insert_field(field)?;
        }
        Ok(schema)
    }

    /// Creates a schema from `fields`.
    /// The created schema has no metadata.
    ///
    /// # Panics
    ///
    /// Panics if a field has an unsupported type or invalid default value, or
    /// if two fields share the same name.
    #[must_use]
    pub fn from_fields<const N: usize>(fields: [Field; N]) -> Self {
        Self::try_from_fields(fields).unwrap_or_else(|error| panic!("{error}"))
    }

    #[must_use]
    pub fn borrow(&self) -> Cow<'_, Schema> {
        Cow::Borrowed(self)
    }

    /// Return the fields indexed by name.
    #[must_use]
    pub fn columns(&self) -> &SchemaFields {
        &self.columns
    }

    #[must_use]
    pub fn field(&self, field_name: &str) -> Option<&Field> {
        self.columns.get(field_name)
    }

    /// Insert a new field after validating its definition.
    ///
    /// # Errors
    ///
    /// Returns an error if the field type or default is invalid, or if the
    /// schema already contains a field with this name.
    pub fn try_insert_field(&mut self, field: Field) -> Result<(), SchemaBuildError> {
        field.validate_definition()?;
        self.columns
            .insert_unique(field)
            .map_err(|error| SchemaBuildError::DuplicateFieldName {
                field_name: error.into_value().name,
            })
    }

    /// Insert a validated field, replacing any field with the same name.
    ///
    /// Returns `Some(previous_field)` when a field was replaced, or `None`
    /// when the name was new to the schema.
    ///
    /// # Errors
    ///
    /// Returns an error if the field type or default is invalid. Validation
    /// happens before the schema is modified.
    pub fn try_insert_or_replace_field(
        &mut self,
        field: Field,
    ) -> Result<Option<Field>, SchemaBuildError> {
        field.validate_definition()?;
        Ok(self.columns.insert_overwrite(field))
    }

    /// Edit metadata for a field identified by name.
    ///
    /// Returns `Some` containing the result of `edit` when the field exists.
    /// Returns `None` when the schema has no field by that name.
    pub fn edit_field_metadata<T>(
        &mut self,
        field_name: &str,
        edit: impl FnOnce(&mut HashMap<String, String>) -> T,
    ) -> Option<T> {
        self.columns
            .get_mut(field_name)
            .map(|mut field| edit(&mut field.metadata))
    }
}
impl Index<&str> for Schema {
    type Output = Field;

    fn index(&self, index: &str) -> &Self::Output {
        self.columns
            .get(index)
            .unwrap_or_else(|| panic!("Unknown schema field: {index}"))
    }
}

impl fmt::Display for Schema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut fields = self.columns.iter().collect::<Vec<_>>();
        fields.sort_unstable_by(|left, right| left.name.cmp(&right.name));

        if f.alternate() {
            f.write_str("SCHEMA (\n")?;
            for (index, field) in fields.iter().enumerate() {
                f.write_str("  ")?;
                write!(f, "{field}")?;
                if index + 1 < fields.len() {
                    f.write_str(",")?;
                }
                f.write_str("\n")?;
            }
            f.write_str(")")?;
            if !self.metadata.is_empty() {
                f.write_str("\n")?;
                write_tblproperties(&self.metadata, f)?;
            }
            return Ok(());
        }

        f.write_str("SCHEMA (")?;
        for (index, field) in fields.iter().enumerate() {
            if index > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{field}")?;
        }
        f.write_str(")")?;
        if !self.metadata.is_empty() {
            f.write_str(" ")?;
            write_tblproperties(&self.metadata, f)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    /// Name of this column.
    pub name: String,
    /// The data type of this field.
    pub data_type: ReplicatedDataType,
    /// Optional default value materialized on insert when no explicit value is provided.
    pub default_value: Option<datamodel::NullableBasicValue>,
    /// A map containing information about this column.
    pub metadata: HashMap<String, String>,
}
impl Field {
    pub fn latest_value_wins<S: Into<String>>(name: S, value_type: NullableBasicDataType) -> Self {
        Self {
            name: name.into(),
            data_type: ReplicatedDataType::LatestValueWins { value_type },
            default_value: None,
            metadata: HashMap::new(),
        }
    }

    pub fn linear_string<S: Into<String>>(name: S) -> Self {
        Self {
            name: name.into(),
            data_type: ReplicatedDataType::LinearString,
            default_value: None,
            metadata: HashMap::new(),
        }
    }

    pub fn linear_list<S: Into<String>>(name: S, value_type: PrimitiveType) -> Self {
        Self {
            name: name.into(),
            data_type: ReplicatedDataType::LinearList { value_type },
            default_value: None,
            metadata: HashMap::new(),
        }
    }

    pub fn monotonic_counter<S: Into<String>>(name: S) -> Self {
        Self {
            name: name.into(),
            data_type: ReplicatedDataType::MonotonicCounter { small_range: false },
            default_value: None,
            metadata: HashMap::new(),
        }
    }

    pub fn small_monotonic_counter<S: Into<String>>(name: S) -> Self {
        Self {
            name: name.into(),
            data_type: ReplicatedDataType::MonotonicCounter { small_range: true },
            default_value: None,
            metadata: HashMap::new(),
        }
    }

    /// Define a register that advances in the given direction.
    ///
    /// Schema construction rejects `value_type` of [`PrimitiveType::Float`].
    /// See [`ReplicatedDataType::TotalOrderRegister`] for the reason.
    pub fn total_order_register<S: Into<String>>(
        name: S,
        value_type: PrimitiveType,
        direction: Direction,
    ) -> Self {
        Self {
            name: name.into(),
            data_type: ReplicatedDataType::TotalOrderRegister {
                value_type,
                direction,
            },
            default_value: None,
            metadata: HashMap::new(),
        }
    }

    /// Validate the field's replicated data type.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaBuildError::FloatTotalOrderRegister`] for a total-order
    /// register with [`PrimitiveType::Float`]. See
    /// [`ReplicatedDataType::TotalOrderRegister`] for the reason.
    pub fn validate_data_type(&self) -> Result<(), SchemaBuildError> {
        if let ReplicatedDataType::TotalOrderRegister { value_type, .. } = self.data_type {
            let comparator =
                value_type.comparator(ComparisonSemantics::RepresentationPreservingTotalOrder);
            snafu::ensure!(
                comparator.is_ok(),
                FloatTotalOrderRegisterSnafu {
                    field_name: self.name.clone(),
                }
            );
        }
        Ok(())
    }

    /// Validate the replicated type and any default before adding this field to a schema.
    fn validate_definition(&self) -> Result<(), SchemaBuildError> {
        self.validate_data_type()?;
        if let Some(default_value) = &self.default_value {
            self.can_initial(default_value)
                .context(InvalidDefaultValueSnafu)?;
        }
        Ok(())
    }

    /// # Errors
    ///
    /// See `values::OrderedValueError` for failure conditions.
    pub fn finite_state_register<S, I, V>(
        name: S,
        states: I,
    ) -> Result<Self, values::OrderedValueError>
    where
        S: Into<String>,
        I: IntoIterator<Item = V>,
        V: Into<values::OrderedValue>,
    {
        let states = values::NullablePrimitiveValueArray::ordered(states)?;
        let value_type = states.value_type();
        Ok(Self {
            name: name.into(),
            data_type: ReplicatedDataType::TotalOrderFiniteStateRegister { value_type, states },
            default_value: None,
            metadata: HashMap::new(),
        })
    }

    /// Get the current value of this field in `row` converted to `T`.
    ///
    /// # Errors
    ///
    /// See `DecodeValueError` for failure conditions.
    pub fn get_value<'a, R, T>(&self, row: &'a R) -> Result<Cow<'a, T>, crate::DecodeValueError>
    where
        R: crate::RowOperations,
        T: ?Sized + crate::Decode,
    {
        <Self as FieldValueReadExt>::get_value(self, row)
    }

    /// Get the current nullable value of this field in `row` converted to `T`.
    ///
    /// Returns `Ok(None)` if the field is `NULL`.
    ///
    /// # Errors
    ///
    /// See `DecodeValueError` for failure conditions.
    pub fn get_nullable_value<'a, R, T>(
        &self,
        row: &'a R,
    ) -> Result<Option<Cow<'a, T>>, crate::DecodeValueError>
    where
        R: crate::RowOperations,
        T: ?Sized + crate::Decode,
    {
        <Self as FieldValueReadExt>::get_nullable_value(self, row)
    }
}

impl<OperationId> FieldStateReadExt<OperationId> for Field {
    fn get_from_row<'a, R>(&self, row: &'a R) -> &'a crate::InMemoryFieldState<OperationId>
    where
        R: crate::RowStateRead<OperationId>,
    {
        row.get_field(&self.name)
            .expect("The row had a different schema than expected by this field.")
    }
}

impl FieldValueReadExt for Field {
    fn get_value<'a, R, T>(
        &self,
        row: &'a R,
    ) -> Result<std::borrow::Cow<'a, T>, crate::DecodeValueError>
    where
        R: crate::RowOperations,
        T: ?Sized + crate::Decode,
    {
        row.get_field_value(&self.name)
    }

    fn get_nullable_value<'a, T, R>(
        &self,
        row: &'a R,
    ) -> Result<Option<std::borrow::Cow<'a, T>>, crate::DecodeValueError>
    where
        R: crate::RowOperations,
        T: ?Sized + crate::Decode,
    {
        row.get_nullable_field_value(&self.name)
    }
}

impl fmt::Display for Field {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_identifier(&self.name, f)?;
        write!(f, " {}", self.data_type)?;
        if !self.metadata.is_empty() {
            f.write_str(" ")?;
            write_tblproperties(&self.metadata, f)?;
        }
        Ok(())
    }
}

/// A data type with a particular set of resolution semantics under concurrent modification.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplicatedDataType {
    /// A convergent single value register.
    ///
    /// Current value is either the latest value, or under concurrent modification the latest value
    /// from the node with the highest id.
    ///
    /// Can hold any arbitrary data, but is prone to a form of lost update,
    /// in the sense that some values may never be observed by some nodes.
    /// All values are available from the type's internal history.
    LatestValueWins {
        /// Nullable value domain for the register.
        value_type: NullableBasicDataType,
    },
    /// A convergent string type.
    ///
    /// Does not suffer from lost updates, but merged values may be unintentional by any participant.
    ///
    /// Merging happens at the UTF-8 grapheme level, so not character splitting is possible.
    LinearString,
    /// A list implementation with similar semantics to [[`ReplicatedDataType::LinearString`]],
    /// but where values can be any primitive type, not just UTF-8 graphemes.
    LinearList { value_type: PrimitiveType },
    /// A unsigned integer monotonically incrementing counter.
    ///
    /// Always starts at 0, increments may be larger positive integers.
    ///
    /// Saturates at the max value of the underlying type without overflow.
    MonotonicCounter {
        /// If `true` this corresponds to a [[`PrimitiveType::Byte`]] underlying value,
        /// otherwise [[`PrimitiveType::UInt`]].
        small_range: bool,
    },
    /// A register that retains the maximum or minimum in the primitive type's built-in order.
    ///
    /// A local write may advance the value in the declared direction. An incoming
    /// value is merged by keeping the maximum for ascending order or the minimum
    /// for descending order.
    ///
    /// Schemas reject [`PrimitiveType::Float`] here because distinct float
    /// representations can compare equal, making the stored value depend on
    /// delivery order.
    TotalOrderRegister {
        value_type: PrimitiveType,
        /// Whether to use the built-in order ascending or descending for comparisons.
        ///
        /// I.e. for ascending order, highest value wins,
        /// for descending order, lowest value wins.
        direction: Direction,
    },
    /// Like [`ReplicatedDataType::TotalOrderRegister`] but with an explicitly defined linear state space.
    ///
    /// Transitions are only possible from values with lower indices to values with higher indices,
    /// and in conflicts the value with the highest index wins.
    /// Each state value is unique.
    TotalOrderFiniteStateRegister {
        /// Nullable value domain for this finite-state register.
        value_type: NullablePrimitiveType,
        /// The exhaustive list of legal states in the order they can be transitioned between.
        states: values::NullablePrimitiveValueArray,
    },
}

impl fmt::Display for ReplicatedDataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.write_value_type(f)?;
        if !self.is_nullable() {
            f.write_str(" NOT NULL")?;
        }
        f.write_str(" USING ")?;
        self.write_crdt_name(f)
    }
}

impl ReplicatedDataType {
    fn write_value_type(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LatestValueWins { value_type } => write!(f, "{}", value_type.value_type()),
            Self::LinearString => write!(f, "{}", PrimitiveType::String),
            Self::LinearList { value_type } => write!(
                f,
                "{}",
                BasicDataType::Array(Box::new(ArrayType {
                    element_type: *value_type
                }))
            ),
            Self::MonotonicCounter { small_range } => {
                if *small_range {
                    write!(f, "{}", PrimitiveType::Byte)
                } else {
                    write!(f, "{}", PrimitiveType::UInt)
                }
            }
            Self::TotalOrderRegister { value_type, .. } => write!(f, "{value_type}"),
            Self::TotalOrderFiniteStateRegister { value_type, .. } => {
                write!(f, "{}", value_type.value_type())
            }
        }
    }

    fn is_nullable(&self) -> bool {
        match self {
            Self::LatestValueWins { value_type } => value_type.is_nullable(),
            Self::TotalOrderFiniteStateRegister { value_type, .. } => value_type.is_nullable(),
            Self::LinearString
            | Self::LinearList { .. }
            | Self::MonotonicCounter { .. }
            | Self::TotalOrderRegister { .. } => false,
        }
    }

    fn write_crdt_name(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LatestValueWins { .. } => f.write_str("LATEST_VALUE_WINS"),
            Self::LinearString => f.write_str("LINEAR_STRING"),
            Self::LinearList { .. } => f.write_str("LINEAR_LIST"),
            Self::MonotonicCounter { .. } => f.write_str("MONOTONIC_COUNTER"),
            Self::TotalOrderRegister { direction, .. } => {
                write!(f, "TOTAL_ORDER_REGISTER({direction})")
            }
            Self::TotalOrderFiniteStateRegister { states, .. } => {
                write!(f, "TOTAL_ORDER_FSM({states})")
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Direction {
    /// Smaller values come first in the ordering.
    Ascending,
    /// Larger values come first in the ordering.
    Descending,
}

impl fmt::Display for Direction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ascending => f.write_str("ASC"),
            Self::Descending => f.write_str("DESC"),
        }
    }
}

/// A building-block data type without resolution method.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BasicDataType {
    /// UTF-8 encoded string of characters
    Primitive(PrimitiveType),
    /// An array stores a variable length collection of items of some type.
    Array(Box<ArrayType>),
}

impl fmt::Display for BasicDataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Primitive(value_type) => write!(f, "{value_type}"),
            Self::Array(array_type) => write!(f, "{array_type}"),
        }
    }
}

/// The type shape of one projected value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValueType {
    /// A `NULL` projected value, which carries no basic value type.
    Void,
    /// A non-null projected value with its concrete basic type.
    Basic(BasicDataType),
}

impl fmt::Display for ValueType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Void => f.write_str("VOID"),
            Self::Basic(value_type) => write!(f, "{value_type}"),
        }
    }
}

/// Nullability wrapper for [[`BasicDataType`]].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NullableBasicDataType {
    NonNull(BasicDataType),
    Nullable(BasicDataType),
}
impl NullableBasicDataType {
    #[must_use]
    pub fn value_type(&self) -> &BasicDataType {
        match self {
            Self::NonNull(value_type) | Self::Nullable(value_type) => value_type,
        }
    }

    #[must_use]
    pub fn is_nullable(&self) -> bool {
        matches!(self, Self::Nullable(_))
    }
}

impl fmt::Display for NullableBasicDataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.value_type())?;
        if !self.is_nullable() {
            f.write_str(" NOT NULL")?;
        }
        Ok(())
    }
}

/// An array over primitive types.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArrayType {
    /// The type of element stored in this array
    pub element_type: PrimitiveType,
}

impl fmt::Display for ArrayType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ARRAY<{}>", self.element_type)
    }
}

/// Primitive types and what they can represent.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PrimitiveType {
    /// UTF-8 encoded string of characters
    String,
    /// u64: 8-byte unsigned integer. Range 0 to 2^64-1
    UInt,
    /// i64: 8-byte signed integer. Range: -9223372036854775808 to 9223372036854775807
    Int,
    /// u8: 1-byte unsigned integer number. Range: 0 to 255
    Byte,
    /// f64: 8-byte double-precision floating-point numbers
    Float,
    /// bool: boolean values
    Boolean,
    /// A variable size array of bytes.
    Binary,
    /// A Gregorian calendar date with year, month and day, independent of any time zone.
    ///
    /// Construct values with [`crate::deps::jiff::civil::Date::new`], which accepts
    /// years `-9999..=9999`. The Jiff date type defaults to `0000-01-01`.
    Date,
    /// Millisecond precision UNIX timestamp. UTC relative to the UNIX epoch.
    Timestamp,
}

impl PrimitiveType {
    /// Select a comparator for this declared primitive type.
    ///
    /// # Errors
    ///
    /// Returns an error if the type cannot supply the requested semantics.
    pub(crate) fn comparator(
        self,
        semantics: ComparisonSemantics,
    ) -> Result<&'static dyn PrimitiveComparator, UnsupportedComparison> {
        // Require an explicit decision about type-specific selection whenever a mode is added.
        let ComparisonSemantics::RepresentationPreservingTotalOrder = semantics;
        match self {
            Self::String => Ok(&StringLexicographic),
            Self::UInt => Ok(&UIntNumeric),
            Self::Int => Ok(&IntNumeric),
            Self::Byte => Ok(&ByteNumeric),
            Self::Boolean => Ok(&BooleanOrder),
            Self::Binary => Ok(&BinaryLexicographic),
            Self::Date => Ok(&DateChronological),
            Self::Timestamp => Ok(&TimestampChronological),
            Self::Float => UnsupportedComparisonSnafu {
                value_type: self,
                semantics,
            }
            .fail(),
        }
    }
}

impl fmt::Display for PrimitiveType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::String => f.write_str("STRING"),
            Self::UInt => f.write_str("UINT"),
            Self::Int => f.write_str("INT"),
            Self::Byte => f.write_str("BYTE"),
            Self::Float => f.write_str("FLOAT"),
            Self::Boolean => f.write_str("BOOL"),
            Self::Binary => f.write_str("BINARY"),
            Self::Date => f.write_str("DATE"),
            Self::Timestamp => f.write_str("TIMESTAMP"),
        }
    }
}

/// Nullability wrapper for [[`PrimitiveType`]].
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum NullablePrimitiveType {
    NonNull(PrimitiveType),
    Nullable(PrimitiveType),
}
impl NullablePrimitiveType {
    #[must_use]
    pub fn value_type(self) -> PrimitiveType {
        match self {
            Self::NonNull(value_type) | Self::Nullable(value_type) => value_type,
        }
    }

    #[must_use]
    pub fn is_nullable(self) -> bool {
        matches!(self, Self::Nullable(_))
    }
}

impl fmt::Display for NullablePrimitiveType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.value_type())?;
        if !self.is_nullable() {
            f.write_str(" NOT NULL")?;
        }
        Ok(())
    }
}

fn write_tblproperties(
    metadata: &HashMap<String, String>,
    f: &mut fmt::Formatter<'_>,
) -> fmt::Result {
    f.write_str("TBLPROPERTIES (")?;
    let mut entries = metadata.iter().collect::<Vec<_>>();
    entries.sort_unstable_by(|left, right| left.0.cmp(right.0));
    for (index, (key, value)) in entries.iter().enumerate() {
        if index > 0 {
            f.write_str(", ")?;
        }
        write_identifier(key, f)?;
        f.write_str("=")?;
        write_string_literal(value, f)?;
    }
    f.write_str(")")
}

fn write_identifier(identifier: &str, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    if is_valid_identifier(identifier) {
        return f.write_str(identifier);
    }

    f.write_str("`")?;
    for ch in identifier.chars() {
        if ch == '`' {
            f.write_str("``")?;
        } else {
            write!(f, "{ch}")?;
        }
    }
    f.write_str("`")
}

fn write_string_literal(value: &str, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("'")?;
    for ch in value.chars() {
        if ch == '\'' {
            f.write_str("''")?;
        } else {
            write!(f, "{ch}")?;
        }
    }
    f.write_str("'")
}

fn is_valid_identifier(identifier: &str) -> bool {
    let mut chars = identifier.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !matches!(first, 'a'..='z' | 'A'..='Z' | '_') {
        return false;
    }
    chars.all(|ch| matches!(ch, 'a'..='z' | 'A'..='Z' | '0'..='9' | '_'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::values::{NULL, OrderedValue};

    #[test]
    fn schema_display_uses_sql_like_format() {
        let mut schema = Schema::from_fields([
            Field::linear_string("title"),
            Field::linear_list("tags", PrimitiveType::String),
            Field::monotonic_counter("counter"),
            Field::total_order_register("priority", PrimitiveType::UInt, Direction::Descending),
            Field::finite_state_register("status", ["draft".into(), NULL, "published".into()])
                .unwrap(),
            Field::latest_value_wins(
                "profile-bin",
                NullableBasicDataType::Nullable(BasicDataType::Array(Box::new(ArrayType {
                    element_type: PrimitiveType::Binary,
                }))),
            ),
        ]);
        schema
            .metadata
            .insert("owner".to_owned(), "sync".to_owned());
        schema.metadata.insert("version".to_owned(), "1".to_owned());

        assert_eq!(
            schema.to_string(),
            "SCHEMA (counter UINT NOT NULL USING MONOTONIC_COUNTER, priority UINT NOT NULL USING TOTAL_ORDER_REGISTER(DESC), `profile-bin` ARRAY<BINARY> USING LATEST_VALUE_WINS, status STRING USING TOTAL_ORDER_FSM(['draft', NULL, 'published']), tags ARRAY<STRING> NOT NULL USING LINEAR_LIST, title STRING NOT NULL USING LINEAR_STRING) TBLPROPERTIES (owner='sync', version='1')"
        );
    }

    #[test]
    fn schema_display_pretty_prints_with_alternate_flag() {
        let mut schema = Schema::from_fields([Field::latest_value_wins(
            "field-name",
            NullableBasicDataType::Nullable(BasicDataType::Primitive(PrimitiveType::String)),
        )]);
        schema
            .metadata
            .insert("owner".to_owned(), "o'hara".to_owned());

        assert_eq!(
            format!("{schema:#}"),
            "SCHEMA (\n  `field-name` STRING USING LATEST_VALUE_WINS\n)\nTBLPROPERTIES (owner='o''hara')"
        );
    }

    #[test]
    fn replicated_data_type_display_elides_nullable_marker() {
        let value_type =
            NullableBasicDataType::Nullable(BasicDataType::Primitive(PrimitiveType::String));
        assert_eq!(
            ReplicatedDataType::LatestValueWins { value_type }.to_string(),
            "STRING USING LATEST_VALUE_WINS"
        );
    }

    #[test]
    fn replicated_data_type_display_marks_non_nullable() {
        let data_type = ReplicatedDataType::TotalOrderRegister {
            value_type: PrimitiveType::UInt,
            direction: Direction::Ascending,
        };
        assert_eq!(
            data_type.to_string(),
            "UINT NOT NULL USING TOTAL_ORDER_REGISTER(ASC)"
        );
    }

    #[test]
    fn invalid_identifiers_are_backtick_quoted() {
        let mut field = Field::linear_string("with-hyphen");
        field.metadata.insert("x-y".to_owned(), "value".to_owned());
        assert_eq!(
            field.to_string(),
            "`with-hyphen` STRING NOT NULL USING LINEAR_STRING TBLPROPERTIES (`x-y`='value')"
        );
    }

    #[test]
    fn backticks_inside_identifiers_are_escaped() {
        let field = Field::linear_string("with`tick");
        assert_eq!(
            field.to_string(),
            "`with``tick` STRING NOT NULL USING LINEAR_STRING"
        );
    }

    #[test]
    fn ordered_value_strings_use_single_quotes() {
        let states =
            values::NullablePrimitiveValueArray::ordered([OrderedValue::from("in_review"), NULL])
                .unwrap();
        let data_type = ReplicatedDataType::TotalOrderFiniteStateRegister {
            value_type: states.value_type(),
            states,
        };
        assert_eq!(
            data_type.to_string(),
            "STRING USING TOTAL_ORDER_FSM(['in_review', NULL])"
        );
    }

    #[test]
    fn single_quotes_inside_states_are_escaped() {
        let states =
            values::NullablePrimitiveValueArray::ordered([OrderedValue::from("in'review"), NULL])
                .unwrap();
        let data_type = ReplicatedDataType::TotalOrderFiniteStateRegister {
            value_type: states.value_type(),
            states,
        };
        assert_eq!(
            data_type.to_string(),
            "STRING USING TOTAL_ORDER_FSM(['in''review', NULL])"
        );
    }

    #[test]
    fn schema_try_from_fields_rejects_float_total_order_registers() {
        for direction in [Direction::Ascending, Direction::Descending] {
            let field = Field::total_order_register("score", PrimitiveType::Float, direction);
            let error = Schema::try_from_fields([field])
                .expect_err("floats must be rejected during schema construction");
            assert!(matches!(
                error,
                SchemaBuildError::FloatTotalOrderRegister { field_name } if field_name == "score"
            ));
        }
    }

    #[test]
    fn schema_try_from_fields_rejects_duplicate_names() {
        let error = Schema::try_from_fields([
            Field::linear_string("duplicate"),
            Field::monotonic_counter("duplicate"),
        ])
        .expect_err("duplicate field names should be rejected");

        assert!(matches!(
            error,
            SchemaBuildError::DuplicateFieldName { field_name }
                if field_name == "duplicate"
        ));
    }

    #[test]
    fn schema_fields_support_metadata_edits() {
        let mut schema = Schema::from_fields([Field::linear_string("title")]);

        assert_eq!(
            schema.edit_field_metadata("title", |metadata| {
                metadata.insert("display".to_owned(), "Title".to_owned())
            }),
            Some(None)
        );

        assert_eq!(
            schema
                .field("title")
                .unwrap()
                .metadata
                .get("display")
                .map(String::as_str),
            Some("Title")
        );
    }

    #[test]
    fn rejected_float_register_cannot_be_inserted_or_replace_a_valid_field() {
        let mut schema = Schema::empty();
        let invalid =
            Field::total_order_register("score", PrimitiveType::Float, Direction::Ascending);
        let error = schema.try_insert_field(invalid.clone()).unwrap_err();
        assert!(matches!(
            error,
            SchemaBuildError::FloatTotalOrderRegister { field_name } if field_name == "score"
        ));
        assert!(schema.columns().is_empty());

        let original =
            Field::total_order_register("score", PrimitiveType::UInt, Direction::Ascending);
        schema.try_insert_field(original.clone()).unwrap();
        let error = schema.try_insert_or_replace_field(invalid).unwrap_err();
        assert!(matches!(
            error,
            SchemaBuildError::FloatTotalOrderRegister { field_name } if field_name == "score"
        ));
        assert_eq!(schema.field("score"), Some(&original));

        let replacement =
            Field::total_order_register("score", PrimitiveType::UInt, Direction::Descending);
        assert_eq!(
            schema
                .try_insert_or_replace_field(replacement.clone())
                .unwrap(),
            Some(original)
        );
        assert_eq!(schema.field("score"), Some(&replacement));
    }

    #[test]
    fn schema_try_from_fields_rejects_invalid_defaults() {
        let mut field =
            Field::total_order_register("priority", PrimitiveType::UInt, Direction::Ascending);
        field.default_value = Some("wrong-type".into());
        let error = Schema::try_from_fields([field])
            .expect_err("invalid field defaults should be rejected");

        assert!(matches!(
            error,
            SchemaBuildError::InvalidDefaultValue {
                source: FieldValueBuildError::TypeMismatch { field_name, .. },
            } if field_name == "priority"
        ));
    }

    #[test]
    #[should_panic(expected = "Invalid default value: Field 'priority'")]
    fn schema_from_fields_rejects_invalid_defaults() {
        let mut field =
            Field::total_order_register("priority", PrimitiveType::UInt, Direction::Ascending);
        field.default_value = Some("wrong-type".into());
        let _schema = Schema::from_fields([field]);
    }
}

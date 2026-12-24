use super::{NullablePrimitiveType, PrimitiveType};
use jiff::civil::Date;
use ordered_float::OrderedFloat;
use snafu::prelude::*;
use std::{collections::HashMap, fmt};

pub type UnixTimestamp = i64;

/// Arrays over primitive values.
///
/// Corresponds to the [[`super::PrimitiveType`]].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PrimitiveValueArray {
    String(Vec<String>),
    UInt(Vec<u64>),
    Int(Vec<i64>),
    Byte(Vec<u8>),
    Float(Vec<OrderedFloat<f64>>),
    Boolean(Vec<bool>),
    Binary(Vec<Vec<u8>>),
    /// An array of [calendar dates](PrimitiveType::Date).
    Date(Vec<Date>),
    Timestamp(Vec<UnixTimestamp>),
}
impl PrimitiveValueArray {
    #[must_use]
    #[allow(
        clippy::match_same_arms,
        reason = "Each variant wraps a different Vec element type, so the length arms cannot be combined type-safely."
    )]
    pub fn len(&self) -> usize {
        match self {
            Self::String(values) => values.len(),
            Self::UInt(values) => values.len(),
            Self::Int(values) => values.len(),
            Self::Byte(values) => values.len(),
            Self::Float(values) => values.len(),
            Self::Boolean(values) => values.len(),
            Self::Binary(values) => values.len(),
            Self::Date(values) => values.len(),
            Self::Timestamp(values) => values.len(),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Borrow the element at `index`, or return `None` if it is out of bounds.
    fn value_at(&self, index: usize) -> Option<PrimitiveValueRef<'_>> {
        match self {
            Self::String(values) => values
                .get(index)
                .map(|value| PrimitiveValueRef::String(value)),
            Self::UInt(values) => values.get(index).copied().map(PrimitiveValueRef::UInt),
            Self::Int(values) => values.get(index).copied().map(PrimitiveValueRef::Int),
            Self::Byte(values) => values.get(index).copied().map(PrimitiveValueRef::Byte),
            Self::Float(values) => values.get(index).copied().map(PrimitiveValueRef::Float),
            Self::Boolean(values) => values.get(index).copied().map(PrimitiveValueRef::Boolean),
            Self::Binary(values) => values
                .get(index)
                .map(|value| PrimitiveValueRef::Binary(value)),
            Self::Date(values) => values.get(index).copied().map(PrimitiveValueRef::Date),
            Self::Timestamp(values) => values.get(index).copied().map(PrimitiveValueRef::Timestamp),
        }
    }
}

macro_rules! impl_primitive_value_array_from_vec {
    ($ty:ty, $variant:ident, $map:expr) => {
        impl From<Vec<$ty>> for PrimitiveValueArray {
            fn from(values: Vec<$ty>) -> Self {
                Self::$variant(($map)(values))
            }
        }

        impl From<Box<[$ty]>> for PrimitiveValueArray {
            fn from(values: Box<[$ty]>) -> Self {
                Self::$variant(($map)(Vec::from(values)))
            }
        }
    };
}

impl_primitive_value_array_from_vec!(String, String, |values: Vec<String>| values);
impl_primitive_value_array_from_vec!(u64, UInt, |values: Vec<u64>| values);
impl_primitive_value_array_from_vec!(i64, Int, |values: Vec<i64>| values);
impl_primitive_value_array_from_vec!(u8, Byte, |values: Vec<u8>| values);
impl_primitive_value_array_from_vec!(OrderedFloat<f64>, Float, |values: Vec<
    OrderedFloat<f64>,
>| values);
impl_primitive_value_array_from_vec!(f64, Float, |values: Vec<f64>| values
    .into_iter()
    .map(OrderedFloat)
    .collect());
impl_primitive_value_array_from_vec!(f32, Float, |values: Vec<f32>| values
    .into_iter()
    .map(|value| OrderedFloat(f64::from(value)))
    .collect());
impl_primitive_value_array_from_vec!(bool, Boolean, |values: Vec<bool>| values);
impl_primitive_value_array_from_vec!(Vec<u8>, Binary, |values: Vec<Vec<u8>>| values);
impl_primitive_value_array_from_vec!(Date, Date, |values: Vec<Date>| values);

/// Primitive values.
///
/// Corresponds to the [[`super::PrimitiveType`]].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PrimitiveValue {
    String(String),
    UInt(u64),
    Int(i64),
    Byte(u8),
    Float(OrderedFloat<f64>),
    Boolean(bool),
    Binary(Vec<u8>),
    /// A [calendar date](PrimitiveType::Date).
    Date(Date),
    Timestamp(UnixTimestamp),
}
impl PrimitiveValue {
    #[must_use]
    pub fn as_ref(&self) -> PrimitiveValueRef<'_> {
        match self {
            Self::String(value) => PrimitiveValueRef::String(value.as_str()),
            Self::UInt(value) => PrimitiveValueRef::UInt(*value),
            Self::Int(value) => PrimitiveValueRef::Int(*value),
            Self::Byte(value) => PrimitiveValueRef::Byte(*value),
            Self::Float(value) => PrimitiveValueRef::Float(*value),
            Self::Boolean(value) => PrimitiveValueRef::Boolean(*value),
            Self::Binary(value) => PrimitiveValueRef::Binary(value.as_slice()),
            Self::Date(value) => PrimitiveValueRef::Date(*value),
            Self::Timestamp(value) => PrimitiveValueRef::Timestamp(*value),
        }
    }

    #[must_use]
    #[allow(
        clippy::match_same_arms,
        reason = "Nullable and non-null variants carry different shapes but expose the same primitive-type query."
    )]
    pub fn primitive_type(&self) -> PrimitiveType {
        self.as_ref().primitive_type()
    }

    #[must_use]
    pub fn value_type(&self) -> PrimitiveType {
        self.primitive_type()
    }
}

impl fmt::Display for PrimitiveValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt_primitive_value(&self.as_ref(), f)
    }
}

macro_rules! impl_primitive_value_from_signed {
    ($($ty:ty),* $(,)?) => {
        $(
            impl From<$ty> for PrimitiveValue {
                fn from(value: $ty) -> Self {
                    Self::Int(i64::from(value))
                }
            }
        )*
    };
}

macro_rules! impl_primitive_value_from_unsigned {
    ($($ty:ty),* $(,)?) => {
        $(
            impl From<$ty> for PrimitiveValue {
                fn from(value: $ty) -> Self {
                    Self::UInt(u64::from(value))
                }
            }
        )*
    };
}

impl From<String> for PrimitiveValue {
    fn from(value: String) -> Self {
        Self::String(value)
    }
}

impl From<&str> for PrimitiveValue {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}

impl From<char> for PrimitiveValue {
    fn from(value: char) -> Self {
        Self::String(value.to_string())
    }
}

impl From<u8> for PrimitiveValue {
    fn from(value: u8) -> Self {
        Self::Byte(value)
    }
}

impl_primitive_value_from_unsigned!(u16, u32);
impl_primitive_value_from_signed!(i8, i16, i32);

impl From<u64> for PrimitiveValue {
    fn from(value: u64) -> Self {
        Self::UInt(value)
    }
}

impl From<usize> for PrimitiveValue {
    fn from(value: usize) -> Self {
        Self::UInt(value as u64)
    }
}

impl From<i64> for PrimitiveValue {
    fn from(value: i64) -> Self {
        Self::Int(value)
    }
}

impl From<isize> for PrimitiveValue {
    fn from(value: isize) -> Self {
        Self::Int(value as i64)
    }
}

impl From<f64> for PrimitiveValue {
    fn from(value: f64) -> Self {
        Self::Float(OrderedFloat(value))
    }
}

impl From<f32> for PrimitiveValue {
    fn from(value: f32) -> Self {
        Self::Float(OrderedFloat(f64::from(value)))
    }
}

impl From<bool> for PrimitiveValue {
    fn from(value: bool) -> Self {
        Self::Boolean(value)
    }
}

impl From<Date> for PrimitiveValue {
    fn from(value: Date) -> Self {
        Self::Date(value)
    }
}

/// A borrowed primitive value.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum PrimitiveValueRef<'a> {
    String(&'a str),
    UInt(u64),
    Int(i64),
    Byte(u8),
    Float(OrderedFloat<f64>),
    Boolean(bool),
    Binary(&'a [u8]),
    /// A [calendar date](PrimitiveType::Date) carried by value.
    Date(Date),
    Timestamp(UnixTimestamp),
}
impl PrimitiveValueRef<'_> {
    #[must_use]
    #[allow(
        clippy::match_same_arms,
        reason = "Nullable and non-null variants store values in different fields but expose the same primitive-type query."
    )]
    pub fn primitive_type(&self) -> PrimitiveType {
        match self {
            Self::String(_) => PrimitiveType::String,
            Self::UInt(_) => PrimitiveType::UInt,
            Self::Int(_) => PrimitiveType::Int,
            Self::Byte(_) => PrimitiveType::Byte,
            Self::Float(_) => PrimitiveType::Float,
            Self::Boolean(_) => PrimitiveType::Boolean,
            Self::Binary(_) => PrimitiveType::Binary,
            Self::Date(_) => PrimitiveType::Date,
            Self::Timestamp(_) => PrimitiveType::Timestamp,
        }
    }

    #[must_use]
    pub fn value_type(&self) -> PrimitiveType {
        self.primitive_type()
    }

    #[must_use]
    pub fn to_owned(&self) -> PrimitiveValue {
        match self {
            Self::String(value) => PrimitiveValue::String((*value).to_owned()),
            Self::UInt(value) => PrimitiveValue::UInt(*value),
            Self::Int(value) => PrimitiveValue::Int(*value),
            Self::Byte(value) => PrimitiveValue::Byte(*value),
            Self::Float(value) => PrimitiveValue::Float(*value),
            Self::Boolean(value) => PrimitiveValue::Boolean(*value),
            Self::Binary(value) => PrimitiveValue::Binary((*value).to_vec()),
            Self::Date(value) => PrimitiveValue::Date(*value),
            Self::Timestamp(value) => PrimitiveValue::Timestamp(*value),
        }
    }
}

/// Nullable wrapper for one primitive value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NullablePrimitiveValue {
    Null,
    Value(PrimitiveValue),
}
impl NullablePrimitiveValue {
    #[must_use]
    pub fn as_ref(&self) -> NullablePrimitiveValueRef<'_> {
        match self {
            Self::Null => NullablePrimitiveValueRef::Null,
            Self::Value(value) => NullablePrimitiveValueRef::Value(value.as_ref()),
        }
    }

    #[must_use]
    pub fn value_type(&self, value_type: NullablePrimitiveType) -> NullablePrimitiveType {
        match self {
            Self::Null => value_type,
            Self::Value(value) => match value_type {
                NullablePrimitiveType::Nullable(_) => {
                    NullablePrimitiveType::Nullable(value.primitive_type())
                }
                NullablePrimitiveType::NonNull(_) => {
                    NullablePrimitiveType::NonNull(value.primitive_type())
                }
            },
        }
    }
}

impl fmt::Display for NullablePrimitiveValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("NULL"),
            Self::Value(value) => value.fmt(f),
        }
    }
}

/// Borrowed nullable primitive value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NullablePrimitiveValueRef<'a> {
    Null,
    Value(PrimitiveValueRef<'a>),
}
impl NullablePrimitiveValueRef<'_> {
    #[must_use]
    pub fn to_owned(&self) -> NullablePrimitiveValue {
        match self {
            Self::Null => NullablePrimitiveValue::Null,
            Self::Value(value) => NullablePrimitiveValue::Value(value.to_owned()),
        }
    }
}

/// One explicitly ordered finite-state register value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OrderedValue {
    Null,
    Value(PrimitiveValue),
}

/// Convenience alias for placing `NULL` explicitly in an ordered finite-state state list.
pub const NULL: OrderedValue = OrderedValue::Null;

impl From<PrimitiveValue> for OrderedValue {
    fn from(value: PrimitiveValue) -> Self {
        Self::Value(value)
    }
}

impl From<NullablePrimitiveValue> for OrderedValue {
    fn from(value: NullablePrimitiveValue) -> Self {
        match value {
            NullablePrimitiveValue::Null => Self::Null,
            NullablePrimitiveValue::Value(value) => Self::Value(value),
        }
    }
}

impl From<String> for OrderedValue {
    fn from(value: String) -> Self {
        Self::Value(PrimitiveValue::String(value))
    }
}

impl From<&str> for OrderedValue {
    fn from(value: &str) -> Self {
        Self::Value(PrimitiveValue::String(value.to_owned()))
    }
}

impl From<char> for OrderedValue {
    fn from(value: char) -> Self {
        Self::Value(PrimitiveValue::String(value.to_string()))
    }
}

impl From<u8> for OrderedValue {
    fn from(value: u8) -> Self {
        Self::Value(PrimitiveValue::Byte(value))
    }
}

macro_rules! impl_ordered_value_from_signed {
    ($($ty:ty),* $(,)?) => {
        $(
            impl From<$ty> for OrderedValue {
                fn from(value: $ty) -> Self {
                    Self::Value(PrimitiveValue::Int(i64::from(value)))
                }
            }
        )*
    };
}

macro_rules! impl_ordered_value_from_unsigned {
    ($($ty:ty),* $(,)?) => {
        $(
            impl From<$ty> for OrderedValue {
                fn from(value: $ty) -> Self {
                    Self::Value(PrimitiveValue::UInt(u64::from(value)))
                }
            }
        )*
    };
}

impl_ordered_value_from_unsigned!(u16, u32);
impl_ordered_value_from_signed!(i8, i16, i32);

impl From<u64> for OrderedValue {
    fn from(value: u64) -> Self {
        Self::Value(PrimitiveValue::UInt(value))
    }
}

impl From<usize> for OrderedValue {
    fn from(value: usize) -> Self {
        Self::Value(PrimitiveValue::UInt(value as u64))
    }
}

impl From<i64> for OrderedValue {
    fn from(value: i64) -> Self {
        Self::Value(PrimitiveValue::Int(value))
    }
}

impl From<isize> for OrderedValue {
    fn from(value: isize) -> Self {
        Self::Value(PrimitiveValue::Int(value as i64))
    }
}

impl From<f64> for OrderedValue {
    fn from(value: f64) -> Self {
        Self::Value(PrimitiveValue::Float(OrderedFloat(value)))
    }
}

impl From<f32> for OrderedValue {
    fn from(value: f32) -> Self {
        Self::Value(PrimitiveValue::Float(OrderedFloat(f64::from(value))))
    }
}

impl From<bool> for OrderedValue {
    fn from(value: bool) -> Self {
        Self::Value(PrimitiveValue::Boolean(value))
    }
}

impl From<Vec<u8>> for OrderedValue {
    fn from(value: Vec<u8>) -> Self {
        Self::Value(PrimitiveValue::Binary(value))
    }
}

impl From<Box<[u8]>> for OrderedValue {
    fn from(value: Box<[u8]>) -> Self {
        Self::Value(PrimitiveValue::Binary(Vec::from(value)))
    }
}

impl From<Date> for OrderedValue {
    fn from(value: Date) -> Self {
        Self::Value(PrimitiveValue::Date(value))
    }
}

#[derive(Debug, Snafu)]
pub enum OrderedValueError {
    #[snafu(display("Ordered finite-state registers must declare at least one state."))]
    EmptyStateList,
    #[snafu(display("Ordered finite-state registers must contain at least one non-NULL state."))]
    MissingPrimitiveType,
    #[snafu(display(
        "Ordered finite-state registers may only contain one NULL entry, but found another at position {duplicate_index} after the first at {first_index}."
    ))]
    DuplicateNull {
        first_index: usize,
        duplicate_index: usize,
    },
    /// A non-null value appears at two positions in the state list.
    #[snafu(display(
        "Finite-state register state at index {duplicate_index} repeats the state at index {first_index}."
    ))]
    DuplicateState {
        /// Schema index of the first occurrence.
        first_index: usize,
        /// Schema index of the repeated occurrence.
        duplicate_index: usize,
    },
    /// The declared NULL position falls outside the state list.
    #[snafu(display(
        "Finite-state register NULL index {null_index} exceeds the non-null state count {value_count}."
    ))]
    InvalidNullIndex {
        /// Requested schema index of NULL.
        null_index: usize,
        /// Number of non-null values in the list.
        value_count: usize,
    },
    #[snafu(display(
        "Ordered finite-state register states must all have the same primitive type; expected {expected:?}, got {actual:?} at position {index}."
    ))]
    MixedPrimitiveTypes {
        expected: PrimitiveType,
        actual: PrimitiveType,
        index: usize,
    },
}

/// A checked, ordered list of distinct primitive states.
///
/// `null_index` defines where `NULL` appears in the total order among `values`.
/// It may be `values.len()` to place `NULL` last.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NullablePrimitiveValueArray {
    /// Non-null states in schema order.
    values: PrimitiveValueArray,
    /// Declared schema index of NULL, if NULL is a state.
    null_index: Option<usize>,
}
impl NullablePrimitiveValueArray {
    /// Build a state list from its non-null values and optional NULL position.
    ///
    /// # Errors
    ///
    /// Returns an error for empty non-null values, duplicates, or an out-of-bounds NULL position.
    pub fn try_from_parts(
        values: PrimitiveValueArray,
        null_index: Option<usize>,
    ) -> Result<Self, OrderedValueError> {
        if let Some(null_index) = null_index {
            ensure!(
                null_index <= values.len(),
                InvalidNullIndexSnafu {
                    null_index,
                    value_count: values.len(),
                }
            );
        }
        ensure!(!values.is_empty(), MissingPrimitiveTypeSnafu);

        let states = Self { values, null_index };
        let mut indices = HashMap::with_capacity(states.value_count());
        let mut index = 0;
        while let Some(state) = states.values.value_at(index) {
            let schema_index = states.schema_index_of_non_null(index);
            if let Some(first_index) = indices.insert(state, schema_index) {
                return DuplicateStateSnafu {
                    first_index,
                    duplicate_index: schema_index,
                }
                .fail();
            }
            index += 1;
        }
        Ok(states)
    }

    /// # Errors
    ///
    /// See `OrderedValueError` for failure conditions.
    pub fn ordered<I, V>(states: I) -> Result<Self, OrderedValueError>
    where
        I: IntoIterator<Item = V>,
        V: Into<OrderedValue>,
    {
        let mut primitive_type = None;
        let mut null_index = None;
        let mut saw_any = false;
        let mut values = Vec::new();

        for (index, state) in states.into_iter().enumerate() {
            saw_any = true;
            match state.into() {
                OrderedValue::Null => {
                    if let Some(first_index) = null_index {
                        return DuplicateNullSnafu {
                            first_index,
                            duplicate_index: index,
                        }
                        .fail();
                    }
                    null_index = Some(index);
                }
                OrderedValue::Value(value) => {
                    let value_type = value.primitive_type();
                    if let Some(expected) = primitive_type {
                        ensure!(
                            expected == value_type,
                            MixedPrimitiveTypesSnafu {
                                expected,
                                actual: value_type,
                                index,
                            }
                        );
                    } else {
                        primitive_type = Some(value_type);
                    }
                    values.push(value);
                }
            }
        }

        ensure!(saw_any, EmptyStateListSnafu);
        let primitive_type = primitive_type.context(MissingPrimitiveTypeSnafu)?;
        let values = primitive_values_into_array(values, primitive_type);
        Self::try_from_parts(values, null_index)
    }

    /// Borrow the non-null states in schema order.
    #[must_use]
    pub fn values(&self) -> &PrimitiveValueArray {
        &self.values
    }

    #[must_use]
    pub fn value_type(&self) -> NullablePrimitiveType {
        if self.is_nullable() {
            NullablePrimitiveType::Nullable(self.primitive_type())
        } else {
            NullablePrimitiveType::NonNull(self.primitive_type())
        }
    }

    #[must_use]
    pub fn primitive_type(&self) -> PrimitiveType {
        self.values.primitive_type()
    }

    #[must_use]
    pub fn is_nullable(&self) -> bool {
        self.null_index.is_some()
    }

    #[must_use]
    pub fn value_count(&self) -> usize {
        self.values.len()
    }

    #[must_use]
    pub fn state_count(&self) -> usize {
        self.value_count() + usize::from(self.is_nullable())
    }

    /// Return the schema index of NULL, or `None` if NULL is absent.
    #[must_use]
    pub fn null_index(&self) -> Option<usize> {
        self.null_index
    }

    /// Map an index in the packed non-null values to its index in the full state list.
    pub(crate) fn schema_index_of_non_null(&self, index: usize) -> usize {
        index
            + usize::from(
                self.null_index
                    .is_some_and(|null_index| index >= null_index),
            )
    }
}

impl fmt::Display for OrderedValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("NULL"),
            Self::Value(value) => value.fmt(f),
        }
    }
}

impl fmt::Display for NullablePrimitiveValueArray {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[")?;
        let mut first = true;
        let value_count = self.value_count();
        for index in 0..=value_count {
            if self.null_index() == Some(index) {
                if !first {
                    f.write_str(", ")?;
                }
                f.write_str("NULL")?;
                first = false;
            }
            if index == value_count {
                continue;
            }
            if !first {
                f.write_str(", ")?;
            }
            let value = self
                .values
                .value_at(index)
                .expect("state index is in bounds");
            fmt_primitive_value(&value, f)?;
            first = false;
        }
        f.write_str("]")
    }
}

fn primitive_values_into_array(
    values: Vec<PrimitiveValue>,
    primitive_type: PrimitiveType,
) -> PrimitiveValueArray {
    match primitive_type {
        PrimitiveType::String => PrimitiveValueArray::String(
            values
                .into_iter()
                .map(|value| match value {
                    PrimitiveValue::String(value) => value,
                    _ => unreachable!("primitive type already validated"),
                })
                .collect(),
        ),
        PrimitiveType::UInt => PrimitiveValueArray::UInt(
            values
                .into_iter()
                .map(|value| match value {
                    PrimitiveValue::UInt(value) => value,
                    _ => unreachable!("primitive type already validated"),
                })
                .collect(),
        ),
        PrimitiveType::Int => PrimitiveValueArray::Int(
            values
                .into_iter()
                .map(|value| match value {
                    PrimitiveValue::Int(value) => value,
                    _ => unreachable!("primitive type already validated"),
                })
                .collect(),
        ),
        PrimitiveType::Byte => PrimitiveValueArray::Byte(
            values
                .into_iter()
                .map(|value| match value {
                    PrimitiveValue::Byte(value) => value,
                    _ => unreachable!("primitive type already validated"),
                })
                .collect(),
        ),
        PrimitiveType::Float => PrimitiveValueArray::Float(
            values
                .into_iter()
                .map(|value| match value {
                    PrimitiveValue::Float(value) => value,
                    _ => unreachable!("primitive type already validated"),
                })
                .collect(),
        ),
        PrimitiveType::Boolean => PrimitiveValueArray::Boolean(
            values
                .into_iter()
                .map(|value| match value {
                    PrimitiveValue::Boolean(value) => value,
                    _ => unreachable!("primitive type already validated"),
                })
                .collect(),
        ),
        PrimitiveType::Binary => PrimitiveValueArray::Binary(
            values
                .into_iter()
                .map(|value| match value {
                    PrimitiveValue::Binary(value) => value,
                    _ => unreachable!("primitive type already validated"),
                })
                .collect(),
        ),
        PrimitiveType::Date => PrimitiveValueArray::Date(
            values
                .into_iter()
                .map(|value| match value {
                    PrimitiveValue::Date(value) => value,
                    _ => unreachable!("primitive type already validated"),
                })
                .collect(),
        ),
        PrimitiveType::Timestamp => PrimitiveValueArray::Timestamp(
            values
                .into_iter()
                .map(|value| match value {
                    PrimitiveValue::Timestamp(value) => value,
                    _ => unreachable!("primitive type already validated"),
                })
                .collect(),
        ),
    }
}

#[allow(
    clippy::match_same_arms,
    reason = "Display-compatible variants have distinct payload types, so combining arms would obscure type handling."
)]
fn fmt_primitive_value(value: &PrimitiveValueRef<'_>, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match value {
        PrimitiveValueRef::String(value) => fmt_single_quoted_string(value, f),
        PrimitiveValueRef::UInt(value) => write!(f, "{value}"),
        PrimitiveValueRef::Int(value) => write!(f, "{value}"),
        PrimitiveValueRef::Byte(value) => write!(f, "{value}"),
        PrimitiveValueRef::Float(value) => write!(f, "{value}"),
        PrimitiveValueRef::Boolean(value) => write!(f, "{value}"),
        PrimitiveValueRef::Binary(value) => write!(f, "{value:?}"),
        PrimitiveValueRef::Date(value) => write!(f, "{value}"),
        PrimitiveValueRef::Timestamp(value) => write!(f, "{value}"),
    }
}

fn fmt_single_quoted_string(value: &str, f: &mut fmt::Formatter<'_>) -> fmt::Result {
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;

    #[test]
    fn ordered_states_preserve_null_position_and_display() {
        let states =
            NullablePrimitiveValueArray::ordered(["draft".into(), NULL, "published".into()])
                .unwrap();

        assert_eq!(
            states,
            NullablePrimitiveValueArray {
                values: PrimitiveValueArray::String(vec![
                    "draft".to_owned(),
                    "published".to_owned(),
                ]),
                null_index: Some(1),
            }
        );
        assert_eq!(states.to_string(), "['draft', NULL, 'published']");
    }

    #[test]
    fn ordered_states_reject_duplicate_nulls() {
        let err = NullablePrimitiveValueArray::ordered([NULL, NULL]).unwrap_err();
        assert_matches!(
            err,
            OrderedValueError::DuplicateNull {
                first_index: 0,
                duplicate_index: 1,
            }
        );
    }

    #[test]
    fn ordered_states_reject_repeated_values_at_their_schema_indices() {
        let error = NullablePrimitiveValueArray::ordered(["draft".into(), NULL, "draft".into()])
            .expect_err("each state value must have a unique index");
        assert_matches!(
            error,
            OrderedValueError::DuplicateState {
                first_index: 0,
                duplicate_index: 2,
            }
        );
    }

    #[test]
    fn ordered_states_reject_mixed_primitive_types() {
        let err = NullablePrimitiveValueArray::ordered([
            OrderedValue::from("draft"),
            OrderedValue::from(7u64),
        ])
        .unwrap_err();
        assert_matches!(
            err,
            OrderedValueError::MixedPrimitiveTypes {
                expected: PrimitiveType::String,
                actual: PrimitiveType::UInt,
                index: 1,
            }
        );
    }
}

//! Primitive comparison selected from a declared type and comparison semantics.

use super::{
    PrimitiveType,
    values::{PrimitiveValue, UnixTimestamp},
};
use chrono::NaiveDate;
use snafu::{OptionExt as _, Snafu};
use std::cmp::Ordering;

/// Compares operands of the primitive type selected by the schema.
pub(crate) trait PrimitiveComparator: Sync {
    /// Compare `left` relative to `right` in the selected order.
    ///
    /// # Errors
    ///
    /// Returns the first operand type mismatch, checking left before right.
    fn compare(
        &self,
        left: &PrimitiveValue,
        right: &PrimitiveValue,
    ) -> Result<Ordering, ComparisonTypeMismatch>;
}

/// The ordering guarantee requested by a caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ComparisonSemantics {
    /// Every pair of valid operands is comparable. Equal operands have the
    /// same observable primitive representation.
    RepresentationPreservingTotalOrder,
}

/// A declared type cannot provide the requested ordering guarantee.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(super)))]
#[snafu(display("{value_type} does not support {semantics:?} comparison."))]
pub(crate) struct UnsupportedComparison {
    value_type: PrimitiveType,
    semantics: ComparisonSemantics,
}

/// One operand disagrees with the comparator's declared type.
#[derive(Debug, Snafu)]
#[snafu(display("{operand:?} operand must be {expected}, but was {actual}."))]
pub(crate) struct ComparisonTypeMismatch {
    operand: ComparisonOperand,
    expected: PrimitiveType,
    actual: PrimitiveType,
}

/// Define a stateless comparator for a primitive whose Rust payload supplies its order.
macro_rules! native_comparator {
    ($comparator:ident, $variant:ident, $operand:ty) => {
        #[doc = concat!("Compare ", stringify!($variant), " values in their native order.")]
        pub(super) struct $comparator;

        impl NativeOrder for $comparator {
            type Operand = $operand;
            const VALUE_TYPE: PrimitiveType = PrimitiveType::$variant;

            fn extract(value: &PrimitiveValue) -> Option<&Self::Operand> {
                match value {
                    PrimitiveValue::$variant(operand) => Some(operand),
                    _ => None,
                }
            }
        }
    };
}

native_comparator!(StringLexicographic, String, String);
native_comparator!(UIntNumeric, UInt, u64);
native_comparator!(IntNumeric, Int, i64);
native_comparator!(ByteNumeric, Byte, u8);
native_comparator!(BooleanOrder, Boolean, bool);
native_comparator!(BinaryLexicographic, Binary, Vec<u8>);
native_comparator!(DateChronological, Date, NaiveDate);
native_comparator!(TimestampChronological, Timestamp, UnixTimestamp);

/// Extracts operands whose Rust type's `Ord` provides the declared primitive order.
trait NativeOrder: Sync {
    type Operand: Ord;
    const VALUE_TYPE: PrimitiveType;

    /// Borrow the value's payload when its variant matches `VALUE_TYPE`.
    ///
    /// Returns `None` for every other variant.
    fn extract(value: &PrimitiveValue) -> Option<&Self::Operand>;
}

impl<C: NativeOrder> PrimitiveComparator for C {
    fn compare(
        &self,
        left: &PrimitiveValue,
        right: &PrimitiveValue,
    ) -> Result<Ordering, ComparisonTypeMismatch> {
        let left = C::extract(left).with_context(|| ComparisonTypeMismatchSnafu {
            operand: ComparisonOperand::Left,
            expected: C::VALUE_TYPE,
            actual: left.primitive_type(),
        })?;
        let right = C::extract(right).with_context(|| ComparisonTypeMismatchSnafu {
            operand: ComparisonOperand::Right,
            expected: C::VALUE_TYPE,
            actual: right.primitive_type(),
        })?;
        Ok(left.cmp(right))
    }
}

/// The position of the first operand that disagrees with the declared type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ComparisonOperand {
    Left,
    Right,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;

    #[test]
    fn representation_preserving_order_compares_each_supported_type() {
        use PrimitiveValue as Value;

        let earlier = NaiveDate::from_ymd_opt(2024, 1, 1).unwrap();
        let later = NaiveDate::from_ymd_opt(2024, 2, 1).unwrap();
        for (value_type, lower, higher) in [
            (
                PrimitiveType::String,
                Value::String("a".to_owned()),
                Value::String("aa".to_owned()),
            ),
            (PrimitiveType::UInt, Value::UInt(2), Value::UInt(10)),
            (PrimitiveType::Int, Value::Int(-2), Value::Int(1)),
            (PrimitiveType::Byte, Value::Byte(2), Value::Byte(10)),
            (
                PrimitiveType::Boolean,
                Value::Boolean(false),
                Value::Boolean(true),
            ),
            (
                PrimitiveType::Binary,
                Value::Binary(vec![1, 255]),
                Value::Binary(vec![2]),
            ),
            (
                PrimitiveType::Date,
                Value::Date(earlier),
                Value::Date(later),
            ),
            (
                PrimitiveType::Timestamp,
                Value::Timestamp(-1),
                Value::Timestamp(1),
            ),
        ] {
            let comparator = value_type
                .comparator(ComparisonSemantics::RepresentationPreservingTotalOrder)
                .unwrap();
            assert_eq!(comparator.compare(&lower, &higher).unwrap(), Ordering::Less);
            assert_eq!(
                comparator.compare(&higher, &lower).unwrap(),
                Ordering::Greater
            );
            assert_eq!(comparator.compare(&lower, &lower).unwrap(), Ordering::Equal);
        }
    }

    #[test]
    fn representation_preserving_order_rejects_float() {
        let result = PrimitiveType::Float
            .comparator(ComparisonSemantics::RepresentationPreservingTotalOrder);
        assert_matches!(
            result.err(),
            Some(UnsupportedComparison {
                value_type: PrimitiveType::Float,
                semantics: ComparisonSemantics::RepresentationPreservingTotalOrder,
            })
        );
    }

    #[test]
    fn comparator_reports_the_operand_that_disagrees_with_the_declared_type() {
        let comparator = PrimitiveType::Timestamp
            .comparator(ComparisonSemantics::RepresentationPreservingTotalOrder)
            .unwrap();
        let timestamp = PrimitiveValue::Timestamp(1);
        let integer = PrimitiveValue::Int(1);
        for (left, right, expected_operand) in [
            (&integer, &timestamp, ComparisonOperand::Left),
            (&timestamp, &integer, ComparisonOperand::Right),
            (&integer, &integer, ComparisonOperand::Left),
        ] {
            assert_matches!(
                comparator.compare(left, right),
                Err(ComparisonTypeMismatch {
                    operand,
                    expected: PrimitiveType::Timestamp,
                    actual: PrimitiveType::Int,
                }) if operand == expected_operand
            );
        }
    }
}

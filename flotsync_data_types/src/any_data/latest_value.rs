use crate::{
    IntegrityError,
    OperationError,
    UnsupportedOperationVariantSnafu,
    linear_data::{DataOperation, LinearData, VecLinearData},
    snapshot::{SnapshotNode, SnapshotReadError, SnapshotSink},
};
use std::{borrow::Cow, fmt, hash::Hash};

/// A single-slot *latest value wins* register with Yjs `ReplaceManager` semantics.
///
/// `LinearLatestValueWins` models one logical value. Each
/// assignment publishes a new candidate value, and the register’s visible value is the
/// deterministically selected “winning” candidate after considering concurrency.
///
/// Conceptually, every write creates a new *version node* identified by `Id` and placed into
/// a single convergent linear order using the same Yjs-style insertion rules as other
/// `VecLinearData`-based types. The register’s value is then derived from that ordered set.
///
/// ## Semantics
///
/// - **Write:** publishing a new value `T` creates a new version node.
/// - **Visible value:** the register evaluates the set of version nodes and returns the
///   value of the single node that is considered *current* under the `ReplaceManager` rule.
/// - **Concurrency:** if multiple writes are concurrent, all replicas still choose the same
///   current node deterministically (no reliance on wall-clock time), if they have seen the same
///   set of published values (in any order).
///
/// ## Guarantees
///
/// - **Convergence:** given the same set of writes, all replicas compute the same visible value,
///   independent of delivery order.
/// - **Determinism under concurrency:** concurrent writes resolve to a single winner via the
///   same ordering/tie-break rules used by the underlying linear CRDT.
/// - Insertion order must satisfy causality. That is, if a client A has seen update 5 from client,
///   B before producing its own update 6, then A:5 must be applied before applying the diff for B:6
///   at any other node.
///
/// ## Identifier requirements
///
/// `Id` must uniquely identify each write and provide (directly or indirectly) a deterministic
/// ordering used to break ties between concurrent writes, so that all replicas pick the same
/// winner.
///
/// ## Notes
///
/// This type intentionally does **not** encode “real time” recency. The winning write is the
/// one that is *latest in the convergent Yjs order*, which is a deterministic function of the
/// set of operations, not of wall-clock timestamps.
#[derive(Clone, Debug, PartialEq)]
pub struct LinearLatestValueWins<Id, T> {
    data: VecLinearData<Id, T>,
}
impl<Id, T> LinearLatestValueWins<Id, T>
where
    Id: Clone + fmt::Debug + PartialEq + Eq + Hash + PartialOrd + Ord + 'static,
    T: Clone + fmt::Debug,
{
    pub fn new(initial_value: T, ids: [Id; 3]) -> Self {
        let data = VecLinearData::with_value(initial_value, ids);
        Self { data }
    }

    /// Returns the current value of this CRDT.
    ///
    /// # Panics
    ///
    /// Panics if the register has no value, which violates the construction and operation
    /// invariants for `LatestValue`.
    #[must_use]
    pub fn content(&self) -> &T {
        self.data
            .iter_values()
            .next()
            .expect("Empty states are not allowed.")
    }

    /// Update the current value of this CRDT to `new_value`.
    ///
    /// # Panics
    ///
    /// Panics if the operation generated from this register cannot be applied back to the same
    /// register. That indicates corrupted internal link state.
    pub fn update(&mut self, id: Id, new_value: T) {
        let op = self.update_operation(id, new_value);
        self.apply_operation(op)
            .expect("Direct updates must succeed.");
    }

    /// Produce an operation that can be sent to other replicas and represents an attempt to
    /// update the current value of this CRDT to `new_value.`
    /// Depending on concurrent updates, `new_value` may never be the `current` value at some
    /// replicas.
    ///
    /// # Panics
    ///
    /// Panics if the generated linear insert cannot be represented as a latest-value update.
    /// That indicates corrupted internal link state.
    pub fn update_operation(&self, id: Id, new_value: T) -> UpdateOperation<Id, T> {
        self.update_operation_with_payload(id, new_value)
    }

    /// Builds an update from the register's current links without applying it or validating its payload.
    ///
    /// The payload can represent a value of type `T` in another form, such as a schema-tagged
    /// value. The caller must guarantee that the payload corresponds to a valid value for this
    /// register.
    pub(crate) fn update_operation_with_payload<Payload>(
        &self,
        id: Id,
        payload: Payload,
    ) -> UpdateOperation<Id, Payload> {
        let ids = self.data.ids_after_head();
        ids.insert_operation(id, payload)
            .try_into()
            .expect("LinkIds::insert_operation always produces an insert")
    }

    /// Apply an update operation received from some replica (including ourselves).
    ///
    /// # Errors
    ///
    /// See `UpdateOperation<Id, T>` for failure conditions.
    ///
    /// # Panics
    ///
    /// Panics if a rejected operation from the underlying linear data cannot be converted back
    /// into a latest-value update operation. That indicates corrupted internal operation shape.
    pub fn apply_operation(
        &mut self,
        operation: UpdateOperation<Id, T>,
    ) -> Result<(), UpdateOperation<Id, T>> {
        self.data
            .apply_operation(operation.into())
            .map_err(|op| UpdateOperation::try_from(op).expect("This must succeed"))
    }

    /// Returns all values that we at some point part of this CRDT.
    ///
    /// Conceptually they are returned newest to oldest, accounting for concurrency.
    pub fn all_values(&self) -> impl Iterator<Item = &T> {
        self.data.iter_values()
    }

    /// Encode a stable, ordered snapshot stream of the current in-memory state.
    ///
    /// # Errors
    ///
    /// See `S::Error` for failure conditions.
    pub fn encode_snapshot<S>(&self, sink: &mut S) -> Result<(), S::Error>
    where
        S: SnapshotSink<Id, T>,
    {
        self.data.encode_snapshot(sink, |x| x)
    }

    /// # Errors
    ///
    /// See `SnapshotReadError<E>` for failure conditions.
    pub fn from_snapshot_nodes<E, I>(nodes: I) -> Result<Self, SnapshotReadError<E>>
    where
        E: snafu::Error + Send + Sync + 'static,
        I: IntoIterator<Item = Result<SnapshotNode<Id, T>, E>>,
    {
        let data = VecLinearData::from_snapshot_nodes(nodes)?;
        if data.is_empty() {
            return Err(SnapshotReadError::NoVisibleValues);
        }
        Ok(Self { data })
    }

    /// Validate the internal CRDT structure and cached visible-value invariants.
    ///
    /// This is primarily useful after reconstructing a value from an external snapshot or other
    /// untrusted input.
    ///
    /// # Errors
    ///
    /// See `IntegrityError` for failure conditions.
    pub fn validate_integrity(&self) -> Result<(), IntegrityError> {
        self.data.validate_integrity()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct UpdateOperation<Id, T> {
    pub id: Id,
    pub pred: Id,
    pub succ: Id,
    pub value: T,
}
impl<Id, T> TryFrom<DataOperation<Id, T>> for UpdateOperation<Id, T> {
    type Error = OperationError;

    fn try_from(value: DataOperation<Id, T>) -> Result<Self, Self::Error> {
        match value {
            DataOperation::Insert { id, pred, succ, value } => Ok(Self {
            id,
            pred,
            succ,
            value
        }),
            DataOperation::Delete { .. } => UnsupportedOperationVariantSnafu {explanation: Cow::Borrowed( "UpdateOperation can only be created from DataOperation::Insert variants, but got DataOperation::Delete")}.fail(),
        }
    }
}
impl<Id, T> From<UpdateOperation<Id, T>> for DataOperation<Id, T> {
    fn from(val: UpdateOperation<Id, T>) -> Self {
        DataOperation::Insert {
            id: val.id,
            pred: val.pred,
            succ: val.succ,
            value: val.value,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::linear_data::tests::{TestIdGenerator, interleavings_with_local_order};
    use itertools::Itertools;

    type Id = u32;

    fn new_reg(initial: u64) -> LinearLatestValueWins<Id, u64> {
        let mut id_generator = TestIdGenerator::new();
        LinearLatestValueWins::new(initial, id_generator.next_array().unwrap())
    }

    #[test]
    fn content_is_initial_value() {
        let reg = new_reg(42);
        assert_eq!(*reg.content(), 42);
    }

    #[test]
    fn local_update_changes_content_and_tracks_history() {
        let mut reg = new_reg(0);

        reg.update(3, 10);
        assert_eq!(*reg.content(), 10);

        reg.update(4, 11);
        assert_eq!(*reg.content(), 11);

        // Newest to oldest.
        let vals: Vec<u64> = reg.all_values().copied().collect();
        assert_eq!(vals, vec![11, 10, 0]);
    }

    #[test]
    fn roundtrip_operation_applies_on_other_replica() {
        let base = new_reg(0);
        let mut a = base.clone();
        let mut b = base;

        let op = a.update_operation(3, 7);
        a.apply_operation(op.clone()).unwrap();

        assert_eq!(*a.content(), 7);
        assert_eq!(*b.content(), 0);

        b.apply_operation(op).unwrap();
        assert_eq!(*b.content(), 7);

        // Histories should match once both have seen the same set of ops.
        let a_vals: Vec<u64> = a.all_values().copied().collect();
        let b_vals: Vec<u64> = b.all_values().copied().collect();
        assert_eq!(a_vals, b_vals);
    }

    #[test]
    fn concurrent_updates_converge_independent_of_delivery_order() {
        let base = new_reg(0);
        let a0 = base.clone();
        let b0 = base;

        // Two replicas create concurrent updates from the same base state.
        let op_a = a0.update_operation(3, 10);
        let op_b = b0.update_operation(4, 20);

        // Apply in opposite orders on two replicas.
        let mut r1 = new_reg(0);
        r1.apply_operation(op_a.clone()).unwrap();
        r1.apply_operation(op_b.clone()).unwrap();

        let mut r2 = new_reg(0);
        r2.apply_operation(op_b).unwrap();
        r2.apply_operation(op_a).unwrap();

        // Same final visible value and same history ordering.
        assert_eq!(r1, r2);

        // With `u32` ids, conflicting inserts are ordered by `Ord` on id.
        // 3 < 4, so the value at id=3 appears first and wins.
        assert_eq!(*r1.content(), 10);
        assert_eq!(*r2.content(), 10);

        assert_eq!(r1.all_values().copied().collect_vec(), vec![10, 20, 0]);
        assert_eq!(r2.all_values().copied().collect_vec(), vec![10, 20, 0]);
    }

    #[test]
    fn three_way_concurrent_permutations_converge() {
        let base = new_reg(0);

        // Three replicas create concurrent updates from the same base state.
        let op_a = base.update_operation(3, 10);
        let op_b = base.update_operation(4, 20);
        let op_c = base.update_operation(5, 30);
        let ops = [op_a, op_b, op_c];

        let mut previous_result: Option<LinearLatestValueWins<Id, u64>> = None;
        for perm in ops.iter().permutations(ops.len()) {
            let mut reg = new_reg(0);
            for op in perm {
                reg.apply_operation(op.clone()).unwrap();
            }

            // With conflict-set ordering by ascending id, id=3 wins.
            assert_eq!(*reg.content(), 10);
            assert_eq!(reg.all_values().copied().collect_vec(), vec![10, 20, 30, 0]);

            if let Some(ref prev) = previous_result {
                assert_eq!(prev, &reg);
            }
            previous_result = Some(reg);
        }
    }

    #[test]
    fn duplicate_rejected_even_after_other_conflicts() {
        let base = new_reg(0);
        let op_a = base.update_operation(3, 10);
        let op_b = base.update_operation(4, 20);

        let mut reg = new_reg(0);
        reg.apply_operation(op_a.clone()).unwrap();
        reg.apply_operation(op_b).unwrap();

        let before_retry = reg.clone();
        let retry_result = reg.apply_operation(op_a);
        assert!(retry_result.is_err());
        assert_eq!(reg, before_retry);
    }

    #[test]
    fn operation_with_missing_anchor_is_rejected() {
        let mut reg = new_reg(0);
        let before = reg.clone();

        let malformed = UpdateOperation {
            id: 42,
            pred: 999,
            succ: 1000,
            value: 7,
        };

        let res = reg.apply_operation(malformed.clone());
        assert_eq!(res, Err(malformed));
        assert_eq!(reg, before);
    }

    #[test]
    fn multi_writer_multi_step_convergence() {
        let shared_base = new_reg(0);

        // Three writers each produce a two-step causal chain from the same initial base.
        // Step 2 for each writer depends on step 1.
        let writer_ops: [Vec<UpdateOperation<Id, u64>>; 3] = std::array::from_fn(|writer| {
            let mut local = shared_base.clone();
            let (first_id, first_value, second_id, second_value) = match writer {
                0 => (3, 100, 4, 101),
                1 => (5, 200, 6, 201),
                2 => (7, 300, 8, 301),
                _ => unreachable!(),
            };
            let op1 = local.update_operation(first_id, first_value);
            local.apply_operation(op1.clone()).unwrap();
            let op2 = local.update_operation(second_id, second_value);
            local.apply_operation(op2.clone()).unwrap();
            vec![op1, op2]
        });

        let schedules = interleavings_with_local_order(2, 3);
        assert_eq!(schedules.len(), 90);

        let mut previous_result: Option<LinearLatestValueWins<Id, u64>> = None;
        for schedule in schedules {
            let schedule_trace = schedule.clone();
            let mut reg = shared_base.clone();
            let mut next_for_writer = [0usize; 3];
            for writer in schedule {
                let next_idx = next_for_writer[writer];
                let op = writer_ops[writer][next_idx].clone();
                reg.apply_operation(op).unwrap();
                next_for_writer[writer] += 1;
            }

            assert_eq!(next_for_writer, [2, 2, 2]);
            assert_eq!(*reg.content(), 101);

            if let Some(ref prev) = previous_result {
                assert_eq!(
                    prev, &reg,
                    "Result did not match for schedule: {schedule_trace:?}"
                );
            }
            previous_result = Some(reg);
        }
    }

    #[test]
    fn causal_dependency_violation_fails_cleanly() {
        let base = new_reg(0);

        let mut writer = base.clone();
        let op1 = writer.update_operation(3, 10);
        writer.apply_operation(op1.clone()).unwrap();
        let op2 = writer.update_operation(6, 11);

        let mut target = new_reg(0);
        let before_invalid = target.clone();
        let invalid_res = target.apply_operation(op2.clone());
        assert!(invalid_res.is_err());
        assert_eq!(target, before_invalid);

        target.apply_operation(op1).unwrap();
        target.apply_operation(op2).unwrap();
        assert_eq!(*target.content(), 11);
        assert_eq!(target.all_values().copied().collect_vec(), vec![11, 10, 0]);
    }

    #[test]
    fn applying_same_operation_twice_is_illegal() {
        let base = new_reg(0);
        let op = base.update_operation(3, 10);

        let mut reg = new_reg(0);
        reg.apply_operation(op.clone()).unwrap();

        // Re-applying the same op should be illegal.
        let res = reg.apply_operation(op);
        assert!(res.is_err());
    }
}

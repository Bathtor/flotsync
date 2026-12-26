//! Controllable replication-store wrapper shared by store consumer tests.

use crate::{
    api::{
        ErrorClassification,
        ReplicationStore,
        ReplicationStoreReadTransaction,
        ReplicationStoreTransaction,
        StoreError,
    },
    delivery::{
        contracts::{
            CommitUncertainSnafu,
            NotCommittedSnafu,
            ReliableDeliveryBatchId,
            ReliableDeliveryPublishError,
            ReliableDeliveryReadSession,
            ReliableDeliveryStore,
            StoredReliableDeliveryWork,
        },
        shared::MessageId,
    },
};
use flotsync_core::MemberIdentity;
use flotsync_utils::BoxFuture;
use futures_util::FutureExt as _;
use kompact::prelude::{KFuture, KPromise, promise};
use snafu::ResultExt as _;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard, mpsc},
};

/// Construct one store error with an explicit test classification.
pub(crate) fn classified_store_error(
    classification: ErrorClassification,
    description: &'static str,
) -> StoreError {
    StoreError::new(classification, std::io::Error::other(description))
}

/// One-shot full-load result injected before delegating later calls.
#[derive(Clone, Copy)]
pub(crate) enum ReliableDeliveryLoadFault {
    /// Report that the selected row is unexpectedly absent.
    Missing,
    /// Return a store error with the supplied classification.
    Error(ErrorClassification),
}

/// Injects one publication result with a selected store state.
#[derive(Clone, Copy)]
pub(crate) enum PublishFault {
    /// Returns a known rollback without moving rows.
    Rollback,
    /// Completes publication before returning an uncertain commit result.
    UncertainCommitted,
    /// Leaves staged rows in place and returns an uncertain commit result.
    UncertainUncommitted,
}

/// Injects one discard result before touching the store.
pub(crate) enum DiscardFault {
    /// Reports an inconsistent row count.
    Count(u64),
    /// Returns a store failure without deleting rows.
    Error,
}

/// Store wrapper providing shared observation, fault injection, and asynchronous gates for tests.
pub(crate) struct ControlledStore<S> {
    /// Store receiving every call not intercepted by a configured test behaviour.
    inner: Arc<S>,
    /// Test controls and observations accessed synchronously at the wrapper boundary.
    state: Mutex<ControlledStoreState>,
}

impl<S> ControlledStore<S> {
    /// Build an observing wrapper that delegates all operations.
    pub(crate) fn new(inner: Arc<S>) -> Self {
        Self {
            inner,
            state: Mutex::new(ControlledStoreState::default()),
        }
    }

    /// Inject an error for the first read-transaction start.
    pub(crate) fn failing_first_read_transaction(
        inner: Arc<S>,
        classification: ErrorClassification,
    ) -> Self {
        let store = Self::new(inner);
        store
            .lock_state()
            .read_transaction_failures
            .push_back(classification);
        store
    }

    /// Inject an error for the first reliable-delivery persistence call.
    pub(crate) fn failing_first_persistence(
        inner: Arc<S>,
        classification: ErrorClassification,
    ) -> Self {
        let store = Self::new(inner);
        store.lock_state().store_failures.push_back(classification);
        store
    }

    /// Inject one full-envelope load result before delegating later calls.
    pub(crate) fn with_full_load_fault(inner: Arc<S>, fault: ReliableDeliveryLoadFault) -> Self {
        let store = Self::new(inner);
        store.lock_state().full_load_faults.push_back(fault);
        store
    }

    /// Inject an error for the first reliable-delivery stored-row removal.
    pub(crate) fn failing_first_removal(
        inner: Arc<S>,
        classification: ErrorClassification,
    ) -> Self {
        let store = Self::new(inner);
        store
            .lock_state()
            .removal_failures
            .push_back(classification);
        store
    }

    /// Gate a prefix of full-envelope loads and return their controls.
    pub(crate) fn gating_full_loads(
        inner: Arc<S>,
        gate_count: usize,
    ) -> (Self, mpsc::Receiver<MessageId>, Vec<KPromise<()>>) {
        let mut full_load_releases = VecDeque::with_capacity(gate_count);
        let mut gate_promises = Vec::with_capacity(gate_count);
        for _gate_index in 0..gate_count {
            let (gate_promise, gate_future) = promise();
            gate_promises.push(gate_promise);
            full_load_releases.push_back(gate_future);
        }
        let (full_load_started, full_load_started_rx) = mpsc::channel();
        let store = Self {
            inner,
            state: Mutex::new(ControlledStoreState {
                full_load_releases,
                full_load_started: Some(full_load_started),
                ..ControlledStoreState::default()
            }),
        };
        (store, full_load_started_rx, gate_promises)
    }

    /// Return every encoded work value supplied to persistence in call order.
    pub(crate) fn store_attempts(&self) -> Vec<StoredReliableDeliveryWork> {
        self.lock_state().store_attempts.clone()
    }

    /// Return every full-envelope message id supplied in call order.
    pub(crate) fn full_loads(&self) -> Vec<MessageId> {
        self.lock_state().full_loads.clone()
    }

    /// Return how many full-envelope loads crossed the wrapper boundary.
    pub(crate) fn full_load_calls(&self) -> usize {
        self.lock_state().full_loads.len()
    }

    /// Gates the next stage after writing its row, then optionally reports failure.
    pub(crate) fn gate_stage(&self, fail: bool) -> (mpsc::Receiver<MessageId>, KPromise<()>) {
        let (release, gate) = promise();
        let (started, observed) = mpsc::channel();
        self.lock_state().stage_gates.push_back(StageGate {
            started,
            gate,
            fail,
        });
        (observed, release)
    }

    /// Injects one publication fault and, optionally, one subsequent discard fault.
    pub(crate) fn fault_batch(&self, publish: PublishFault, discard: Option<DiscardFault>) {
        let mut state = self.lock_state();
        state.publish_fault = Some(publish);
        state.discard_fault = discard;
    }

    /// Injects a fault into the next batch discard.
    pub(crate) fn fault_next_discard(&self, fault: DiscardFault) {
        self.lock_state().discard_fault = Some(fault);
    }

    /// Returns the number of per-batch discard calls.
    pub(crate) fn batch_discards(&self) -> usize {
        self.lock_state().batch_discards
    }

    /// Return how many stored-row removals crossed the wrapper boundary.
    pub(crate) fn removal_calls(&self) -> usize {
        self.lock_state().removal_calls
    }

    /// Lock the short-lived synchronous test state.
    fn lock_state(&self) -> MutexGuard<'_, ControlledStoreState> {
        self.state
            .lock()
            .expect("controlled-store state lock should not be poisoned")
    }
}

impl<S> ReliableDeliveryStore for ControlledStore<S>
where
    S: ReliableDeliveryStore + 'static,
{
    fn begin_read_session(
        &self,
    ) -> BoxFuture<'_, Result<Box<dyn ReliableDeliveryReadSession>, StoreError>> {
        self.inner.begin_read_session()
    }

    fn load_reliable_delivery_work(
        &self,
        message_id: MessageId,
    ) -> BoxFuture<'_, Result<Option<StoredReliableDeliveryWork>, StoreError>> {
        let (fault, full_load_release, full_load_started) = {
            let mut state = self.lock_state();
            state.full_loads.push(message_id);
            let fault = state.full_load_faults.pop_front();
            let (full_load_release, full_load_started) = if fault.is_none() {
                (
                    state.full_load_releases.pop_front(),
                    state.full_load_started.clone(),
                )
            } else {
                (None, None)
            };
            (fault, full_load_release, full_load_started)
        };
        match fault {
            Some(ReliableDeliveryLoadFault::Missing) => {
                return async move { Ok(None) }.boxed();
            }
            Some(ReliableDeliveryLoadFault::Error(classification)) => {
                let error = classified_store_error(classification, "injected full-load failure");
                return async move { Err(error) }.boxed();
            }
            None => {}
        }
        let inner = self.inner.clone();
        async move {
            if let Some(full_load_started) = full_load_started {
                full_load_started
                    .send(message_id)
                    .expect("full-load observer must stay live");
            }
            if let Some(full_load_release) = full_load_release {
                full_load_release
                    .await
                    .expect("full-load release promise must complete");
            }
            inner.load_reliable_delivery_work(message_id).await
        }
        .boxed()
    }

    fn store_reliable_delivery_work(
        &self,
        work: StoredReliableDeliveryWork,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        let classification = {
            let mut state = self.lock_state();
            state.store_attempts.push(work.clone());
            state.store_failures.pop_front()
        };
        if let Some(classification) = classification {
            let error = classified_store_error(classification, "injected persistence failure");
            return async move { Err(error) }.boxed();
        }
        self.inner.store_reliable_delivery_work(work)
    }

    fn remove_reliable_delivery_work(
        &self,
        message_id: MessageId,
    ) -> BoxFuture<'_, Result<bool, StoreError>> {
        let classification = {
            let mut state = self.lock_state();
            state.removal_calls += 1;
            state.removal_failures.pop_front()
        };
        if let Some(classification) = classification {
            let error =
                classified_store_error(classification, "injected stored-row removal failure");
            return async move { Err(error) }.boxed();
        }
        self.inner.remove_reliable_delivery_work(message_id)
    }

    fn stage_reliable_delivery_work(
        &self,
        batch: ReliableDeliveryBatchId,
        work: StoredReliableDeliveryWork,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        let gate = self.lock_state().stage_gates.pop_front();
        async move {
            let id = work.metadata.message_id;
            self.inner.stage_reliable_delivery_work(batch, work).await?;
            if let Some(StageGate {
                started,
                gate,
                fail,
            }) = gate
            {
                started.send(id).expect("stage observer must stay live");
                gate.await.expect("test must release the stage");
                if fail {
                    return Err(classified_store_error(
                        crate::api::STORE_UNKNOWN,
                        "injected stage failure after write",
                    ));
                }
            }
            Ok(())
        }
        .boxed()
    }

    fn publish_reliable_delivery_batch(
        &self,
        batch: ReliableDeliveryBatchId,
        expected_count: u64,
    ) -> BoxFuture<'_, Result<(), ReliableDeliveryPublishError>> {
        let fault = self.lock_state().publish_fault.take();
        async move {
            if matches!(fault, None | Some(PublishFault::UncertainCommitted)) {
                self.inner
                    .publish_reliable_delivery_batch(batch, expected_count)
                    .await?;
            }
            match fault {
                None => Ok(()),
                Some(PublishFault::Rollback) => Err(classified_store_error(
                    crate::api::STORE_UNKNOWN,
                    "injected publication rollback",
                ))
                .context(NotCommittedSnafu),
                Some(PublishFault::UncertainCommitted | PublishFault::UncertainUncommitted) => {
                    Err(classified_store_error(
                        crate::api::STORE_UNKNOWN,
                        "injected uncertain publication",
                    ))
                    .context(CommitUncertainSnafu)
                }
            }
        }
        .boxed()
    }

    fn discard_reliable_delivery_batch(
        &self,
        batch: ReliableDeliveryBatchId,
    ) -> BoxFuture<'_, Result<u64, StoreError>> {
        let fault = {
            let mut state = self.lock_state();
            state.batch_discards += 1;
            state.discard_fault.take()
        };
        async move {
            match fault {
                None => self.inner.discard_reliable_delivery_batch(batch).await,
                Some(DiscardFault::Count(count)) => Ok(count),
                Some(DiscardFault::Error) => Err(classified_store_error(
                    crate::api::STORE_UNKNOWN,
                    "injected batch discard failure",
                )),
            }
        }
        .boxed()
    }

    fn discard_all_unpublished_reliable_delivery_work(
        &self,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        self.inner.discard_all_unpublished_reliable_delivery_work()
    }
}

impl<S> ReplicationStore for ControlledStore<S>
where
    S: ReplicationStore + 'static,
{
    fn local_member_identity(&self) -> BoxFuture<'_, Result<MemberIdentity, StoreError>> {
        self.inner.local_member_identity()
    }

    fn begin_transaction(
        &self,
    ) -> BoxFuture<'_, Result<Box<dyn ReplicationStoreTransaction>, StoreError>> {
        self.inner.begin_transaction()
    }

    fn begin_read_transaction(
        &self,
    ) -> BoxFuture<'_, Result<Box<dyn ReplicationStoreReadTransaction>, StoreError>> {
        let classification = self.lock_state().read_transaction_failures.pop_front();
        if let Some(classification) = classification {
            let error = classified_store_error(classification, "injected read-transaction failure");
            return async move { Err(error) }.boxed();
        }
        self.inner.begin_read_transaction()
    }
}

/// Mutable controls and observations protected by [`ControlledStore::state`].
#[derive(Default)]
struct ControlledStoreState {
    /// Holds stage gates in submission order.
    stage_gates: VecDeque<StageGate>,
    /// Holds a fault until the next publication.
    publish_fault: Option<PublishFault>,
    /// Holds a fault until the next batch discard.
    discard_fault: Option<DiscardFault>,
    /// Counts the per-batch discards observed by this wrapper.
    batch_discards: usize,
    /// Ordered read-transaction failures injected before delegating later calls.
    read_transaction_failures: VecDeque<ErrorClassification>,
    /// Exact work values observed at the persistence boundary.
    store_attempts: Vec<StoredReliableDeliveryWork>,
    /// Ordered persistence failures injected before delegating later calls.
    store_failures: VecDeque<ErrorClassification>,
    /// Message ids supplied to every full-envelope load in call order.
    full_loads: Vec<MessageId>,
    /// Ordered full-load results injected before delegating later calls.
    full_load_faults: VecDeque<ReliableDeliveryLoadFault>,
    /// Ordered gates consumed by the first full-envelope loads.
    full_load_releases: VecDeque<KFuture<()>>,
    /// Optional observation channel notified before each full-envelope load.
    full_load_started: Option<mpsc::Sender<MessageId>>,
    /// Ordered removal failures injected before delegating later calls.
    removal_failures: VecDeque<ErrorClassification>,
    /// Number of stored-row removal calls observed by this wrapper.
    removal_calls: usize,
}

/// Pauses a stage after writing so the test can inspect concurrent admission.
struct StageGate {
    /// Reports which message was written before pausing.
    started: mpsc::Sender<MessageId>,
    /// Releases the stage so it can return to the component.
    gate: KFuture<()>,
    /// When true, the wrapper reports failure after writing the row.
    fail: bool,
}

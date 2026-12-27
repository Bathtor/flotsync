//! Stages individual recipient messages and publishes them as one outbound batch.

use super::{OutboundState, ReliableDeliverySubmit};
use crate::{
    api::{
        ErrorClass,
        ErrorClassification,
        ErrorClassificationSource,
        ErrorResolution,
        ErrorScope,
        StoreError,
    },
    delivery::{
        contracts::{
            ReliableDeliveryBatchId,
            ReliableDeliveryPublishError,
            ReliableDeliveryStore,
            StoredReliableDeliveryWorkMetadata,
        },
        security::DeliverySecurity,
        shared::MessageId,
    },
};
use flotsync_utils::FutureResult;
use kompact::prelude::*;
use snafu::{
    GenerateImplicitData as _,
    IntoError as _,
    Location,
    OptionExt as _,
    ResultExt as _,
    Snafu,
};
use std::{collections::HashMap, sync::Arc, time::SystemTime};

/// A capability to stage, publish or discard one batch of outgoing messages.
///
/// The caller may pipeline stages and must observe success for every intended
/// message before committing local changes or publishing. A failed stage
/// invalidates the batch. Abandoned work is discarded on startup. Each staged
/// submission must have a fresh message ID.
///
/// Dropping an observer does not cancel the submitted operation. A lost reply
/// leaves its outcome unknown to the caller.
#[derive(Debug)]
pub struct ReliableDeliveryBatchHandle {
    /// Sends subsequent operations to the issuing component without keeping it alive.
    pub(super) provider: ActorRef<ReliableDeliveryMessage>,
    /// Identifies the batch within the issuing component instance.
    pub(super) id: ReliableDeliveryBatchId,
}

impl ReliableDeliveryBatchHandle {
    /// Eagerly stages one additional message and returns its independent write observer.
    ///
    /// The caller must supply a fresh message ID.
    ///
    /// # Errors
    ///
    /// Returns an error if the batch is stale or staging fails. If cleanup also
    /// fails after a staging error, the result preserves both failures.
    #[track_caller]
    pub fn stage(
        &self,
        submit: ReliableDeliverySubmit,
    ) -> FutureResult<(), ReliableDeliveryBatchError> {
        self.request(Operation::Stage { submit })
    }

    /// Eagerly publishes the complete batch and transfers its work to the scheduler.
    ///
    /// Success confirms persistence and scheduler registration. It is independent of route
    /// availability, transport and recipient acknowledgement.
    #[track_caller]
    pub fn publish(self) -> FutureResult<(), ReliableDeliveryBatchError> {
        self.request(Operation::Publish)
    }

    /// Eagerly discards the batch and returns its store cleanup observer.
    ///
    /// # Errors
    ///
    /// Returns an error if the batch is stale or the store cannot delete its unpublished rows.
    #[track_caller]
    pub fn discard(self) -> FutureResult<(), ReliableDeliveryBatchError> {
        self.request(Operation::Discard)
    }

    /// Sends one operation and adapts its direct reply.
    #[track_caller]
    fn request(&self, operation: Operation) -> FutureResult<(), ReliableDeliveryBatchError> {
        let location = Location::generate();
        let observer = self.provider.ask_with(|reply| ReliableDeliveryMessage {
            batch_id: self.id,
            reply,
            operation,
        });
        FutureResult::from_completion(async move {
            observer
                .await
                .boxed()
                .context(reliable_delivery_batch_error::ReplyLostSnafu { location })?
        })
    }
}

/// An opaque local actor request for one operation on an existing delivery batch.
///
/// Callers must open a batch with
/// [`ReliableDeliveryPortRequest::SubmitStaged`](super::super::contracts::ReliableDeliveryPortRequest::SubmitStaged)
/// and use the returned [`ReliableDeliveryBatchHandle`] for subsequent operations.
#[derive(Debug)]
pub struct ReliableDeliveryMessage {
    /// Identifies the active batch.
    pub(super) batch_id: ReliableDeliveryBatchId,
    /// Returns the operation outcome to the handle's observer.
    pub(super) reply: Reply,
    /// Specifies what to do with the batch.
    pub(super) operation: Operation,
}

/// Reports an operation failure and whether publication is known.
#[derive(Debug, Snafu)]
#[snafu(module, visibility(pub(in crate::delivery::reliable_delivery)))]
#[non_exhaustive]
pub enum ReliableDeliveryBatchError {
    /// The batch is inactive after a failed stage, publication, discard or restart.
    #[snafu(display("The reliable delivery batch is no longer active ({location})"))]
    Stale {
        /// Identifies where the batch was rejected.
        #[snafu(implicit)]
        location: Location,
    },
    /// The component ran out of batch IDs and fails after replying.
    #[snafu(display("{source}"))]
    Exhausted {
        /// Preserves the allocation failure reported by the component.
        source: BatchIdExhausted,
    },
    /// An ordinary outbound message already uses this ID.
    #[snafu(display("Reliable delivery message {message_id} already exists ({location})"))]
    Duplicate {
        /// Identifies the colliding message.
        message_id: MessageId,
        /// Identifies the admission check.
        #[snafu(implicit)]
        location: Location,
    },
    /// Sealing failed. A retry requires a new batch.
    #[snafu(display("Could not seal a reliable batch message ({location}): {source}"))]
    Seal {
        /// Preserves the sealing failure and any underlying store cause.
        source: Box<dyn std::error::Error + Send + Sync>,
        /// Preserves the sealing source's classification when it supplies one.
        source_classification: Option<ErrorClassification>,
        /// Records whether the sealing failure permits a retry.
        retryable: bool,
        /// Identifies where sealing was attempted.
        #[snafu(implicit)]
        location: Location,
    },
    /// A stage or discard store operation failed.
    #[snafu(display(
        "Reliable delivery batch {batch_id:?} store operation failed ({location}): {source}"
    ))]
    Store {
        /// Identifies the batch whose storage operation failed.
        batch_id: ReliableDeliveryBatchId,
        /// Preserves the classified store failure.
        source: StoreError,
        /// Identifies the failed operation.
        #[snafu(implicit)]
        location: Location,
    },
    /// Publication failed. A retry requires staging a new batch.
    #[snafu(display("Reliable delivery batch did not publish ({location}): {source}"))]
    NotPublished {
        /// Preserves the store publication failure.
        source: ReliableDeliveryPublishError,
        /// Identifies where failed publication was established.
        #[snafu(implicit)]
        location: Location,
    },
    /// Cleanup also failed. Startup must clean up the batch.
    #[snafu(display(
        "Reliable delivery batch cleanup failed ({location}): {cleanup}; original failure: {source}"
    ))]
    Cleanup {
        /// Preserves the original operation failure.
        #[snafu(source(from(ReliableDeliveryBatchError, Box::new)))]
        source: Box<ReliableDeliveryBatchError>,
        /// Preserves the classified discard failure.
        cleanup: StoreError,
        /// Identifies the cleanup attempt.
        #[snafu(implicit)]
        location: Location,
    },
    /// Publication may have committed; the caller must treat its result as unknown.
    #[snafu(display("Reliable delivery batch publication is unresolved ({location}): {source}"))]
    Unresolved {
        /// Shares the typed cause with component failure reporting.
        source: Arc<UnresolvedPublication>,
        /// Identifies the failed reconciliation.
        #[snafu(implicit)]
        location: Location,
    },
    /// The reply channel closed. A submitted operation may have completed.
    #[snafu(display("Reliable delivery batch reply was lost ({location}): {source}"))]
    ReplyLost {
        /// Preserves the reply-channel failure.
        source: Box<dyn std::error::Error + Send + Sync>,
        /// Identifies where the request was submitted.
        location: Location,
    },
}

impl ErrorClassificationSource for ReliableDeliveryBatchError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        let operation = ErrorClassification::UNKNOWN.with_scope(ErrorScope::Operation);
        match self {
            Self::Stale { .. } => Some(
                operation
                    .with_class(ErrorClass::ConflictingState)
                    .with_resolution(ErrorResolution::Retry),
            ),
            Self::Exhausted { .. } => Some(
                operation
                    .with_scope(ErrorScope::Runtime)
                    .with_class(ErrorClass::ResourceExhaustion)
                    .with_resolution(ErrorResolution::Recreate),
            ),
            Self::Duplicate { .. } => Some(
                operation
                    .with_class(ErrorClass::Contract)
                    .with_resolution(ErrorResolution::FixBug),
            ),
            Self::Seal {
                retryable,
                source_classification,
                ..
            } => {
                let classification = source_classification.unwrap_or(operation);
                let resolution = if *retryable {
                    ErrorResolution::Retry
                } else {
                    classification.resolution
                };
                Some(classification.with_resolution(resolution))
            }
            Self::Store { source, .. } => source.error_classification(),
            Self::NotPublished { source, .. } => publish_store_error(source).error_classification(),
            Self::Cleanup {
                source, cleanup, ..
            } => {
                let original = source.error_classification();
                if original.is_some_and(super::store_failure_can_retry_later) {
                    cleanup.error_classification()
                } else {
                    original
                }
            }
            Self::Unresolved { source, .. } => Some(
                publish_store_error(&source.source)
                    .classification()
                    .with_resolution(ErrorResolution::Reconcile),
            ),
            Self::ReplyLost { .. } => Some(
                operation
                    .with_class(ErrorClass::Unavailable)
                    .with_resolution(ErrorResolution::Reconcile),
            ),
        }
    }
}

/// Return the classified store cause of a failed publication.
fn publish_store_error(error: &ReliableDeliveryPublishError) -> &StoreError {
    match error {
        ReliableDeliveryPublishError::NotCommitted { source, .. }
        | ReliableDeliveryPublishError::CommitUncertain { source, .. } => source,
    }
}

/// Preserves both the uncertain commit and the failed attempt to establish its outcome.
#[derive(Debug, Snafu)]
#[snafu(display("{source}; reconciliation: {reconciliation}"))]
pub struct UnresolvedPublication {
    /// Preserves the original uncertain commit failure.
    pub source: ReliableDeliveryPublishError,
    /// Records why reconciliation failed.
    pub reconciliation: ReliableDeliveryBatchReconciliationError,
}

/// Indicates that the issuing component can no longer allocate a fresh batch ID.
#[derive(Clone, Copy, Debug, Snafu)]
#[snafu(display("Reliable delivery batch IDs have been exhausted ({location})"))]
pub struct BatchIdExhausted {
    /// Identifies the failed allocation.
    #[snafu(implicit)]
    location: Location,
}

/// Explains why a single discard could not resolve an uncertain publication.
#[derive(Debug, Snafu)]
#[snafu(module)]
pub enum ReliableDeliveryBatchReconciliationError {
    /// Reconciliation failed with a classified store error.
    #[snafu(display("Discard failed ({location}): {source}"))]
    Discard {
        /// Preserves the discard failure.
        source: StoreError,
        /// Identifies the failed reconciliation discard.
        #[snafu(implicit)]
        location: Location,
    },
    /// The discard returned a count inconsistent with atomic publication.
    #[snafu(display("Discard returned {actual} rows, expected zero or {expected} ({location})"))]
    Count {
        /// Records the number of deleted unpublished rows.
        actual: u64,
        /// Records the confirmed number of staged messages.
        expected: u64,
        /// Identifies the inconsistent reconciliation result.
        #[snafu(implicit)]
        location: Location,
    },
}

pub(super) type Reply = KPromise<Result<(), ReliableDeliveryBatchError>>;

/// An individual operation on an active batch.
#[derive(Debug)]
pub(super) enum Operation {
    /// Stages an additional message.
    Stage {
        /// Contains the next message to stage.
        submit: ReliableDeliverySubmit,
    },
    /// Publishes an active batch.
    Publish,
    /// Deletes an active batch.
    Discard,
}

/// Stores confirmed scheduling metadata for unpublished batches.
#[derive(Default)]
pub(super) struct BatchStagingRegistry {
    /// Assigns ascending IDs that are never reused on the same component instance.
    next_id: i64,
    /// Holds confirmed metadata until invalidation, discard or publication.
    active: HashMap<ReliableDeliveryBatchId, Vec<StoredReliableDeliveryWorkMetadata>>,
}

impl BatchStagingRegistry {
    /// Invalidates all active batches before startup cleanup.
    pub(super) fn clear(&mut self) {
        self.active.clear();
    }

    /// Opens a batch for its first admitted message or reports ID exhaustion.
    pub(super) fn open(&mut self) -> Result<ReliableDeliveryBatchId, BatchIdExhausted> {
        let id = ReliableDeliveryBatchId(self.next_id);
        self.next_id = self.next_id.checked_add(1).context(BatchIdExhaustedSnafu)?;
        self.active.insert(id, Vec::new());
        Ok(id)
    }

    /// Stages an admitted message in an active batch. A failed stage invalidates the batch.
    ///
    /// The caller must first check the message ID for collisions with ordinary outbound work.
    pub(super) async fn stage(
        &mut self,
        store: &dyn ReliableDeliveryStore,
        security: &DeliverySecurity,
        id: ReliableDeliveryBatchId,
        submit: ReliableDeliverySubmit,
    ) -> Result<(), ReliableDeliveryBatchError> {
        let metadata = self
            .active
            .get_mut(&id)
            .context(reliable_delivery_batch_error::StaleSnafu)?;
        match write_stage(store, security, id, submit).await {
            Ok(item) => {
                metadata.push(item);
                Ok(())
            }
            Err(error) => self.reject_stage(store, id, error).await,
        }
    }

    /// Invalidates a batch after failed admission or staging and attempts to remove its rows.
    pub(super) async fn reject_stage(
        &mut self,
        store: &dyn ReliableDeliveryStore,
        id: ReliableDeliveryBatchId,
        failure: ReliableDeliveryBatchError,
    ) -> Result<(), ReliableDeliveryBatchError> {
        self.take(id)?;
        Err(discard_after_failure(store, id, failure).await)
    }

    /// Sets the next ID so tests can exercise exhaustion without allocating every ID.
    #[cfg(test)]
    pub(super) fn exhaust_ids(&mut self) {
        self.next_id = i64::MAX;
    }

    /// Invalidates an active batch and confirms deletion of its unpublished rows.
    pub(super) async fn discard(
        &mut self,
        store: &dyn ReliableDeliveryStore,
        id: ReliableDeliveryBatchId,
    ) -> Result<(), ReliableDeliveryBatchError> {
        self.take(id)?;
        store
            .discard_reliable_delivery_batch(id)
            .await
            .context(reliable_delivery_batch_error::StoreSnafu { batch_id: id })?;
        Ok(())
    }

    /// Consumes the batch and returns its metadata if publication is confirmed.
    pub(super) async fn publish(
        &mut self,
        store: &dyn ReliableDeliveryStore,
        id: ReliableDeliveryBatchId,
    ) -> Result<Vec<StoredReliableDeliveryWorkMetadata>, ReliableDeliveryBatchError> {
        let metadata = self.take(id)?;
        let expected = metadata.len() as u64;
        match store.publish_reliable_delivery_batch(id, expected).await {
            Ok(()) => Ok(metadata),
            Err(error @ ReliableDeliveryPublishError::NotCommitted { .. }) => {
                let failure = reliable_delivery_batch_error::NotPublishedSnafu.into_error(error);
                Err(discard_after_failure(store, id, failure).await)
            }
            Err(error @ ReliableDeliveryPublishError::CommitUncertain { .. }) => {
                reconcile_publication(store, id, expected, error).await?;
                Ok(metadata)
            }
        }
    }

    /// Asserts that a submission has not reused an ID from any active batch.
    #[cfg(test)]
    pub(super) fn assert_fresh_message_id(&self, message_id: MessageId) {
        assert!(
            !self
                .active
                .values()
                .flatten()
                .any(|item| item.message_id == message_id),
            "reused staged message ID {message_id}"
        );
    }

    /// Invalidates an active batch and returns its metadata, or reports a stale ID.
    fn take(
        &mut self,
        id: ReliableDeliveryBatchId,
    ) -> Result<Vec<StoredReliableDeliveryWorkMetadata>, ReliableDeliveryBatchError> {
        self.active
            .remove(&id)
            .context(reliable_delivery_batch_error::StaleSnafu)
    }
}

/// Seals and stores one unpublished message and returns its scheduling metadata.
async fn write_stage(
    store: &dyn ReliableDeliveryStore,
    security: &DeliverySecurity,
    id: ReliableDeliveryBatchId,
    submit: ReliableDeliverySubmit,
) -> Result<StoredReliableDeliveryWorkMetadata, ReliableDeliveryBatchError> {
    use reliable_delivery_batch_error::{SealSnafu, StoreSnafu};

    let sealed = OutboundState::seal_submission(security, submit, SystemTime::now()).await;
    let work = match sealed {
        Ok(work) => work,
        Err(error) => {
            let source_classification = error.error_classification();
            let retryable = super::sealing_can_retry(&error, source_classification);
            return Err(error).boxed().context(SealSnafu {
                source_classification,
                retryable,
            });
        }
    };
    let metadata = work.metadata.clone();
    store
        .stage_reliable_delivery_work(id, work)
        .await
        .context(StoreSnafu { batch_id: id })?;
    Ok(metadata)
}

/// Attempts to delete unpublished rows and preserves both failures if deletion fails.
async fn discard_after_failure(
    store: &dyn ReliableDeliveryStore,
    id: ReliableDeliveryBatchId,
    error: ReliableDeliveryBatchError,
) -> ReliableDeliveryBatchError {
    match store.discard_reliable_delivery_batch(id).await {
        Ok(_) => error,
        Err(cleanup) => reliable_delivery_batch_error::CleanupSnafu { cleanup }.into_error(error),
    }
}

/// Uses one discard count to resolve an uncertain publication under exclusive ownership.
///
/// Zero rows confirms publication and the expected count confirms rollback. A different
/// count or failed discard leaves the outcome unresolved and must fail the component.
async fn reconcile_publication(
    store: &dyn ReliableDeliveryStore,
    id: ReliableDeliveryBatchId,
    expected: u64,
    error: ReliableDeliveryPublishError,
) -> Result<(), ReliableDeliveryBatchError> {
    use reliable_delivery_batch_error::{NotPublishedSnafu, UnresolvedSnafu};
    use reliable_delivery_batch_reconciliation_error::{CountSnafu, DiscardSnafu};

    let reconciliation = match store.discard_reliable_delivery_batch(id).await {
        Ok(0) => return Ok(()),
        Ok(actual) if actual == expected => return Err(NotPublishedSnafu.into_error(error)),
        Ok(actual) => CountSnafu { actual, expected }.build(),
        Err(source) => DiscardSnafu.into_error(source),
    };
    let cause = Arc::new(UnresolvedPublication {
        source: error,
        reconciliation,
    });
    Err(cause).context(UnresolvedSnafu)
}

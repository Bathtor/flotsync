//! Actor-style message contracts and durable storage boundary for delivery.

use super::{
    group_broadcast::{GroupBroadcastDeliver, GroupBroadcastSubmit},
    reliable_delivery::{
        ReliableDeliveryBatchError,
        ReliableDeliveryBatchHandle,
        ReliableDeliveryDeliver,
        ReliableDeliverySubmit,
    },
    shared::MessageId,
};
use crate::api::{OwnedPageBatchInput, PageBatch, PageCursor, PageError, StoreError, VecPageBatch};
use bytes::Bytes;
use flotsync_core::MemberIdentity;
use flotsync_utils::BoxFuture;
use futures_util::FutureExt as _;
use kompact::prelude::{Port, Recipient};
use snafu::Snafu;
use std::time::{Instant, SystemTime};
use uuid::Uuid;

pub use flotsync_routes::DiscoveryRouteUpdate;

/// Group-broadcast Kompact port.
#[derive(Clone, Copy, Debug)]
pub struct GroupBroadcastPort;

impl Port for GroupBroadcastPort {
    type Request = GroupBroadcastPortRequest;
    type Indication = GroupBroadcastPortIndication;
}

/// Requests sent into the group-broadcast component.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GroupBroadcastPortRequest {
    Submit(GroupBroadcastSubmit),
}

/// Indications emitted by the group-broadcast component.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GroupBroadcastPortIndication {
    Deliver(GroupBroadcastDeliver),
}

/// Reliable-delivery Kompact port.
#[derive(Clone, Copy, Debug)]
pub struct ReliableDeliveryPort;

impl Port for ReliableDeliveryPort {
    type Request = ReliableDeliveryPortRequest;
    type Indication = ReliableDeliveryPortIndication;
}

/// Requests sent into the reliable-delivery component.
#[derive(Clone, Debug, PartialEq)]
pub enum ReliableDeliveryPortRequest {
    /// Submits a complete envelope for ordinary delivery.
    ///
    /// Duplicate checks use only the message ID. The caller must use the same ID only for the
    /// same logical message. A duplicate submission may be admitted as new work after the ID
    /// reservation expires or after a restart.
    Submit {
        /// Contains the complete envelope to deliver if admitted.
        submit: ReliableDeliverySubmit,
        /// Receives one immediate private admission result when present. The caller must connect
        /// to exactly one provider. No later delivery outcomes are sent to this recipient.
        /// When absent, the provider logs a warning on duplicate admission.
        reply_to: Option<Recipient<ReliableDeliverySubmitResult>>,
    },
    /// Stages the first message of a new batch and sends a private reply.
    ///
    /// Success confirms that the first message was sealed and stored. It is
    /// eligible for scheduling only after publication.
    /// The caller must connect the required port to exactly one provider and
    /// remain able to process the private actor reply.
    SubmitStaged {
        /// Contains the first message to stage, which must have a fresh message ID.
        submit: ReliableDeliverySubmit,
        /// Contains an opaque identifier chosen by the caller and echoed in the reply.
        correlation_id: Uuid,
        /// Receives the batch handle or the staging failure.
        reply_to: Recipient<ReliableDeliveryStageResult>,
    },
}

/// Reports an ordinary submission's immediate admission outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReliableDeliverySubmitResult {
    /// Identifies the submitted message.
    pub message_id: MessageId,
    /// Reports whether the submission was admitted or duplicates a reserved ID.
    pub outcome: ReliableDeliverySubmitOutcome,
}

/// Describes how reliable delivery handled one ordinary submission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReliableDeliverySubmitOutcome {
    /// Accepted the work for preparation and delivery.
    Admitted,
    /// Rejected a duplicate and reports the observed status of the original work.
    Duplicate(ReliableDeliveryDuplicateStatus),
}

/// Reports the original work's status when reliable delivery rejects a duplicate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReliableDeliveryDuplicateStatus {
    /// The original work is still being prepared or delivered, including retries.
    Pending,
    /// The recipient acknowledged the original message.
    Acknowledged {
        /// Reserves the ID until this deadline or later if cleanup is still pending.
        reserved_until: Instant,
    },
    /// Delivery stopped with a permanent failure. The original message must not be retried automatically.
    PermanentlyFailed {
        /// Identifies the class of permanent failure.
        reason: ReliableDeliveryPermanentFailure,
        /// Reserves the ID until this deadline or later if cleanup is still pending.
        reserved_until: Instant,
    },
}

/// Categorises a permanent failure of one outbound message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReliableDeliveryPermanentFailure {
    /// Security preparation permanently rejected the submission before persistence.
    PreparationRejected,
    /// The stored envelope was invalid or its row was missing during loading.
    InvalidStoredEnvelope,
    /// Route transport rejected the stored envelope as an invalid payload.
    InvalidTransportPayload,
}

/// Reports the outcome of staging the first message of a batch.
#[derive(Debug)]
pub struct ReliableDeliveryStageResult {
    /// Echoes the caller's correlation ID as supplied in the request.
    pub correlation_id: Uuid,
    /// Returns the batch handle on success or the cause of the staging failure.
    pub result: Result<ReliableDeliveryBatchHandle, ReliableDeliveryBatchError>,
}

/// Indications emitted by the reliable-delivery component.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReliableDeliveryPortIndication {
    /// Deliver one plaintext message reliably.
    ///
    /// In rare recovery circumstances, such as a crash before acknowledgement cleanup finishes,
    /// the same message id may be delivered again. Consumers must process duplicate message ids
    /// safely, but need not optimise that exceptional path.
    Deliver(ReliableDeliveryDeliver),
}

/// Lightweight persisted sender-work metadata used before loading an envelope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredReliableDeliveryWorkMetadata {
    /// Stable identity shared by the stored envelope, retry state, and recipient ack.
    pub message_id: MessageId,
    /// Recipient used to gate full-envelope loading on current route availability.
    pub recipient: MemberIdentity,
    /// Wall-clock time when reliable delivery first began processing the submit.
    pub first_submitted_at: SystemTime,
}

/// Complete recipient-confidential envelope retained until semantic acknowledgement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredReliableDeliveryWork {
    /// Metadata that can be loaded without reading the potentially large envelope.
    pub metadata: StoredReliableDeliveryWorkMetadata,
    /// Canonically encoded reliable-delivery endpoint envelope.
    pub encoded_envelope: Bytes,
}

/// Identifies one unpublished batch within the delivery component's ownership of the store.
///
/// The owner assigns ascending IDs from zero. It may reset the sequence only after
/// exclusive cleanup and invalidation of all previously issued batch handles.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ReliableDeliveryBatchId(
    /// Holds the sequential batch number assigned by the delivery component.
    pub i64,
);

/// Reports whether a failed batch publication may have committed.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
#[non_exhaustive]
pub enum ReliableDeliveryPublishError {
    /// The publication did not commit.
    #[snafu(display("Reliable delivery publication failed: {source}"))]
    NotCommitted {
        /// Describes the classified store failure before commit.
        source: StoreError,
        /// Identifies the store call site reporting this failure.
        #[snafu(implicit)]
        location: snafu::Location,
    },
    /// The commit result could not be established.
    #[snafu(display("Reliable delivery publication commit is uncertain: {source}"))]
    CommitUncertain {
        /// Describes the classified store failure reported by commit.
        source: StoreError,
        /// Identifies the store call site reporting this failure.
        #[snafu(implicit)]
        location: snafu::Location,
    },
}

/// Narrow persistence capability required by reliable delivery.
///
/// Implementations retain each accepted encoded envelope and expose its small
/// scheduling projection separately so startup need not read all envelope bytes.
pub trait ReliableDeliveryStore: Send + Sync {
    /// Begin one consistent read session for outstanding sender-work metadata.
    fn begin_read_session(
        &self,
    ) -> BoxFuture<'_, Result<Box<dyn ReliableDeliveryReadSession>, StoreError>>;

    /// Load metadata for every unacknowledged outbound item in one batch.
    ///
    /// This convenience uses the same session and traversal as bounded paging.
    fn load_reliable_delivery_work_metadata(
        &self,
    ) -> BoxFuture<'_, Result<Vec<StoredReliableDeliveryWorkMetadata>, StoreError>> {
        async move {
            let mut session = self.begin_read_session().await?;
            let mut cursor = PageCursor::new(());
            let mut batch = VecPageBatch::<StoredReliableDeliveryWorkMetadata, ()>::unlimited();
            session
                .load_reliable_delivery_work_metadata_into(&mut cursor, &mut batch)
                .await
                .map_err(StoreError::from)?;
            session.release().await?;
            Ok(batch.into_values())
        }
        .boxed()
    }

    /// Load the complete encoded envelope for `message_id`. Return `Ok(None)`
    /// when no such item exists.
    ///
    /// Reliable delivery calls this after the item becomes route-eligible.
    fn load_reliable_delivery_work(
        &self,
        message_id: MessageId,
    ) -> BoxFuture<'_, Result<Option<StoredReliableDeliveryWork>, StoreError>>;

    /// Idempotently store one newly sealed envelope before transport submission.
    ///
    /// Repeating the same message id replaces the row with the supplied
    /// recipient, timestamp, and encoded envelope so an ambiguous insertion
    /// result can be retried safely.
    fn store_reliable_delivery_work(
        &self,
        work: StoredReliableDeliveryWork,
    ) -> BoxFuture<'_, Result<(), StoreError>>;

    /// Remove the encoded envelope and metadata for `message_id`.
    ///
    /// Return `true` when an item was removed and `false` otherwise.
    fn remove_reliable_delivery_work(
        &self,
        message_id: MessageId,
    ) -> BoxFuture<'_, Result<bool, StoreError>>;

    /// Store one sealed envelope in a batch without exposing it as live work.
    ///
    /// An identical retry is a no-op. Changing the recipient, submission time or
    /// envelope for the same batch and message ID returns an error.
    /// The owner must serialise changes for each batch and count unique successful stages.
    fn stage_reliable_delivery_work(
        &self,
        batch: ReliableDeliveryBatchId,
        work: StoredReliableDeliveryWork,
    ) -> BoxFuture<'_, Result<(), StoreError>>;

    /// Atomically publish and remove the staged work for this batch.
    ///
    /// The expected count must be positive and match the number of staged rows.
    /// A collision with live work fails publication. The owner must prevent
    /// reuse of a batch after publication or discard until the next exclusive reset.
    fn publish_reliable_delivery_batch(
        &self,
        batch: ReliableDeliveryBatchId,
        expected_count: u64,
    ) -> BoxFuture<'_, Result<(), ReliableDeliveryPublishError>>;

    /// Delete only unpublished work from this batch and return the number of rows deleted.
    ///
    /// After an uncertain publication, the sole owner may use a single discard to
    /// resolve the outcome if it confirmed the complete nonempty batch and still
    /// excludes all competing discards and cleanup. The full count indicates failed
    /// publication, zero indicates successful publication, and a partial count
    /// indicates corruption. A failed discard must not be repeated to infer publication.
    fn discard_reliable_delivery_batch(
        &self,
        batch: ReliableDeliveryBatchId,
    ) -> BoxFuture<'_, Result<u64, StoreError>>;

    /// Delete all unpublished work.
    ///
    /// The owner must run this exclusively at startup before admitting new stages.
    fn discard_all_unpublished_reliable_delivery_work(
        &self,
    ) -> BoxFuture<'_, Result<(), StoreError>>;
}

/// Consistent read view of outstanding reliable-delivery scheduling metadata.
///
/// A cursor binds to this session on its first fill. Dropping the session ends
/// its read view; explicit release also reports cleanup failures to the caller.
/// After the first page, later pages must observe the same work and metadata
/// despite concurrent insertions or removals. A full-envelope load after the
/// session ends may still find that a listed item has since been removed.
pub trait ReliableDeliveryReadSession: Send {
    /// Fill one page of metadata without reading encoded envelope bytes.
    fn load_reliable_delivery_work_metadata_into<'a>(
        &'a mut self,
        cursor: &'a mut PageCursor<()>,
        batch: &'a mut dyn PageBatch<
            Input = OwnedPageBatchInput<StoredReliableDeliveryWorkMetadata>,
            Metadata = (),
        >,
    ) -> BoxFuture<'a, Result<(), PageError>>;

    /// End the read view and promptly release its store resources.
    fn release(self: Box<Self>) -> BoxFuture<'static, Result<(), StoreError>>;
}

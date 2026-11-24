//! Application-facing outcomes of local publication.

use super::{
    ApiError,
    BoxError,
    DatasetId,
    GroupReadToken,
    ListenerError,
    RowId,
    StoreError,
    StoreErrorClassification,
    StoreErrorClassificationSource,
};
use flotsync_core::{GroupId, versions::UpdateId};
use snafu::prelude::*;

/// Failure to obtain an ordinary publication receipt.
///
/// Each outcome applies to the whole atomic request. Row and field identifiers
/// locate the problem. For an unfamiliar outcome, retain pending edits and row
/// identities and recover runtime and application state before trying again.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)))]
pub enum PublishError {
    /// The runtime handle could not dispatch the request. This attempt applied no mutations.
    /// Restore a usable handle before trying again.
    #[snafu(display("Publication was not submitted: {source}"))]
    NotSubmitted { source: ApiError },
    /// The whole request was rejected before commit. Correct or reconcile the pending
    /// changes according to the reason, or set them aside. Other requests may proceed.
    #[snafu(display("Publication was rejected: {reason}"))]
    Rejected {
        #[snafu(source)]
        reason: PublishRejection,
    },
    /// An operational failure prevented commit. Keep pending changes and use
    /// the reason and any store classification to decide how to proceed.
    #[snafu(display("Publication failed before commit: {reason}"))]
    FailedBeforeCommit {
        #[snafu(source)]
        reason: PublishFailure,
    },
    /// The request may have committed. Retain pending changes and row identities,
    /// recover runtime and application state, and reconcile before trying to publish again.
    #[snafu(display("Publication outcome is unknown: {source}"))]
    OutcomeUnknown { source: PublishUncertainty },
    /// Local commit and broadcast submission succeeded. The failed listener
    /// handoff can leave the application's incremental view missing all or part
    /// of the committed update. Resynchronise the view before continuing ordinary
    /// work. The update identity and read position are for diagnosis and recovery only.
    #[snafu(display(
        "Publication {update_id} committed locally but its listener failed: {source}"
    ))]
    CommittedListenerFailed {
        /// The update recorded in the local store.
        update_id: UpdateId,
        /// The request's read position advanced by the committed update.
        read_token: GroupReadToken,
        /// Error returned by the listener during handoff.
        source: ListenerError,
    },
}

impl StoreErrorClassificationSource for PublishError {
    fn store_error_classification(&self) -> Option<StoreErrorClassification> {
        match self {
            Self::FailedBeforeCommit {
                reason: PublishFailure::Store { source },
            }
            | Self::OutcomeUnknown {
                source: PublishUncertainty::Commit { source },
            } => Some(source.classification()),
            _ => None,
        }
    }
}

/// Request or write-base problem that prevented publication.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum PublishRejection {
    /// The request supplied zero mutations. Construct a request with at least one mutation.
    #[snafu(display("The request contains no mutations."))]
    EmptyChanges,
    /// Mutations target different groups. Submit a separate atomic request per group.
    #[snafu(display(
        "The request targets both group {first_group_id} and group {other_group_id}."
    ))]
    MixedGroups {
        first_group_id: GroupId,
        other_group_id: GroupId,
    },
    /// The request could not be applied to the target group.
    #[snafu(display("Group {group_id}: {reason}"))]
    Group {
        group_id: GroupId,
        #[snafu(source)]
        reason: PublishGroupRejection,
    },
    /// A field was missing or could not accept the requested write.
    #[snafu(display("Row {row_id}, field '{field_name}': {reason}"))]
    Field {
        row_id: RowId,
        field_name: String,
        #[snafu(source)]
        reason: PublishFieldRejection,
    },
    /// The modified row was already deleted at the write base. Reconcile the pending edit.
    #[snafu(display("Row {row_id} was already deleted at the write base."))]
    ModifyDeletedRow { row_id: RowId },
    /// The row was absent or already deleted at the write base. Reconsider the pending deletion.
    #[snafu(display("Row {row_id} was absent or already deleted at the write base."))]
    DeleteMissingRow { row_id: RowId },
}

/// Reason why a publication request could not be applied to its target group.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum PublishGroupRejection {
    /// The runtime does not host the target group. Verify the target group.
    #[snafu(display("The runtime does not host this group."))]
    UnknownGroup,
    /// The group is read-only or closed. Reconcile pending changes against a
    /// justified successor and a valid write base when available.
    #[snafu(display("The group no longer accepts local updates."))]
    GroupNotWritable,
    /// The read token belongs to another group. Use the read position from
    /// which the changes to the target group were prepared.
    #[snafu(display("The read token belongs to group {read_token_group_id}."))]
    ReadTokenGroupMismatch { read_token_group_id: GroupId },
    /// The token member count differs from the stored group member count.
    #[snafu(display(
        "The read token has {read_token_member_count} members and the stored group has {persisted_member_count}."
    ))]
    ReadTokenMemberCountMismatch {
        read_token_member_count: usize,
        persisted_member_count: usize,
    },
    /// The token includes updates that the local store has yet to apply.
    /// Verify the token against the local history before trying again.
    #[snafu(display("The read token includes updates that have yet to be applied locally."))]
    ReadTokenIncludesUnappliedUpdates,
    /// The requested dataset is absent from the group schema.
    #[snafu(display("The group schema contains no dataset '{dataset_id}'."))]
    UnknownDataset { dataset_id: DatasetId },
    /// The request supplied mutations, but they generated no operations against
    /// the write base. Check whether the pending edits still need publishing.
    #[snafu(display("The mutations produced no operations against the write base."))]
    NoEffectiveChanges,
}

/// Reason why a field write was rejected.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum PublishFieldRejection {
    /// The supplied field is absent from the dataset schema.
    #[snafu(display("The field is absent from the dataset schema."))]
    UnknownField,
    /// The supplied value is outside the field's schema.
    #[snafu(display("The value is incompatible with the schema: {source}"))]
    InvalidFieldValue { source: BoxError },
    /// A row insert omitted a required field with no default.
    #[snafu(display("The insert omitted a required field with no default."))]
    MissingField,
    /// The requested finite-state transition goes backwards at the write base.
    #[snafu(display("The finite-state transition goes backwards: {source}"))]
    BackwardFiniteStateTransition { source: BoxError },
    /// The target loses under the register's declared order at the write base.
    #[snafu(display("The target loses under the register's declared order: {source}"))]
    LosingTotalOrderRegisterWrite { source: BoxError },
    /// The target would decrease a monotonic counter at the write base.
    #[snafu(display("The target would decrease the monotonic counter: {source}"))]
    DecreasingMonotonicCounter { source: BoxError },
}

/// Operational problem encountered before publication reached commit.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum PublishFailure {
    /// A store operation failed before commit. Use its classification to choose how to proceed.
    #[snafu(display("Store access failed: {source}"))]
    Store { source: StoreError },
    /// A problem with the target group prevented publication.
    #[snafu(display("Group {group_id}: {reason}"))]
    Group {
        group_id: GroupId,
        #[snafu(source)]
        reason: PublishGroupFailure,
    },
    /// The runtime could not prepare or apply the requested changes. Consult the runtime logs.
    #[snafu(display("An internal error prevented publication."))]
    Internal,
}

/// Operational reason why the runtime could not publish to a group.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum PublishGroupFailure {
    /// The group cannot allocate more local updates.
    #[snafu(display("The group exhausted its local update IDs."))]
    ExhaustedUpdateIds,
    /// The runtime hosts this group, but its stored metadata is absent or invalid.
    #[snafu(display("The group's stored metadata is missing or invalid."))]
    InconsistentGroupState,
    /// The group history could not reconstruct row state at the requested read position.
    #[snafu(display("The group's history could not reconstruct the requested read position."))]
    Replay,
}

/// Why the publication outcome could not be established.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum PublishUncertainty {
    /// Store commit returned an error. The store classification describes the
    /// storage problem. The request may already have committed.
    #[snafu(display("Store commit returned an error: {source}"))]
    Commit { source: StoreError },
    /// The request was dispatched, but the runtime did not return a reply.
    /// The request may already have committed.
    #[snafu(display("The dispatched request did not return a reply."))]
    ReplyLost,
}

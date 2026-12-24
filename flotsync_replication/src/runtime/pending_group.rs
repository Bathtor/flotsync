//! Pending-group snapshot projection and embedding helpers.

use super::{
    errors::{GroupActivationError, MembershipStoreContext, activation},
    in_memory::LocalDataset,
};
use crate::api::{
    ChangeGroupMembershipFailure,
    DatasetId,
    DatasetRowPageBatch,
    DatasetRowStatePatch,
    DatasetRowStateWrite,
    DatasetRowsQuery,
    GroupDatasetSchemaRef,
    GroupSchema,
    InitialDatasetValueRows,
    InitialGroupValueRows,
    InitialSnapshot,
    InitialValueRow,
    PageCursor,
    ReplicationStoreReadTransaction,
    ReplicationStoreTransaction,
    RowId,
    RowKey,
    RowValueRead,
    RowValues,
    StoreError,
    change_group_membership_failure as membership_failure,
};
use flotsync_core::{
    GroupId,
    versions::{UpdateId, VersionVector},
};
use flotsync_data_types::InMemoryValueDataError;
use snafu::prelude::*;
use std::num::NonZeroUsize;

/// Convert one visible stored row record into new-group initial value state.
fn initial_row_state_from_view(
    old_group_id: GroupId,
    dataset_id: &DatasetId,
    schema: &flotsync_data_types::schema::datamodel::SchemaSource,
    row_key: RowKey,
    row: &impl RowValueRead,
) -> Result<InitialValueRow, MembershipSnapshotError> {
    let row = RowValues::from_row(schema.as_schema(), row).with_context(|_| {
        membership_snapshot_error::SnapshotRowValueSnafu {
            row_id: RowId {
                group_id: old_group_id,
                dataset_id: dataset_id.clone(),
                row_key,
            },
        }
    })?;
    Ok(InitialValueRow { row_key, row })
}

/// Build an inline snapshot by scanning all visible rows in the old group.
pub(super) async fn build_inline_initial_snapshot(
    transaction: &mut dyn ReplicationStoreReadTransaction,
    group_id: GroupId,
    group_schema: &GroupSchema,
) -> Result<InitialSnapshot, ChangeGroupMembershipFailure> {
    let mut datasets = Vec::new();
    let mut total_rows = 0usize;
    for dataset_schema in group_schema.datasets() {
        let dataset = GroupDatasetSchemaRef {
            group_id: &group_id,
            dataset_id: &dataset_schema.dataset_id,
            schema: dataset_schema.schema.as_schema(),
        };
        let mut cursor = PageCursor::new(DatasetRowsQuery::borrowed(dataset));
        // TODO(flotsync-git-qsg): once the Metadata path is supported, use the
        // inline threshold as this batch limit so snapshot preparation still
        // needs a single storage roundtrip when it decides to embed inline state.
        let mut batch = DatasetRowPageBatch::unlimited(dataset.schema);
        transaction
            .scan_dataset_rows_into(&mut cursor, &mut batch)
            .await
            .map_err(StoreError::from)
            .with_context(|_| MembershipStoreContext::before_commit())?;
        if !cursor.is_exhausted() {
            return membership_snapshot_error::IncompleteInitialSnapshotScanSnafu {
                group_id,
                dataset_id: dataset_schema.dataset_id.clone(),
            }
            .fail()
            .boxed()
            .context(membership_failure::PreparationSnafu {
                source_classification: None,
            });
        }

        let rows = batch
            .rows()
            .rows()
            .filter(|row| !row.metadata().tombstoned)
            .map(|row| {
                initial_row_state_from_view(
                    group_id,
                    &dataset_schema.dataset_id,
                    &dataset_schema.schema,
                    row.metadata().row_key,
                    &row,
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .boxed()
            .context(membership_failure::PreparationSnafu {
                source_classification: None,
            })?;
        if !rows.is_empty() {
            total_rows += rows.len();
            datasets.push(InitialDatasetValueRows {
                dataset_id: dataset_schema.dataset_id,
                rows,
            });
        }
    }

    if total_rows == 0 {
        Ok(InitialSnapshot::Empty)
    } else {
        Ok(InitialSnapshot::Inline(InitialGroupValueRows { datasets }))
    }
}

/// Reports an invalid row projection or incomplete scan during snapshot preparation.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(super)), module)]
enum MembershipSnapshotError {
    /// A visible row could not be represented in the successor snapshot.
    #[snafu(display("Migration inline snapshot could not project row {row_id}: {source}"))]
    SnapshotRowValue {
        row_id: RowId,
        #[snafu(source(from(InMemoryValueDataError, Box::new)))]
        source: Box<InMemoryValueDataError>,
    },
    /// The unbounded snapshot scan did not return every visible row.
    #[snafu(display(
        "Migration inline snapshot scan for dataset '{dataset_id}' in group {group_id} did not exhaust in one storage call."
    ))]
    IncompleteInitialSnapshotScan {
        group_id: GroupId,
        dataset_id: DatasetId,
    },
}

/// Embed one dataset's initial value rows into a store patch.
fn embed_initial_dataset(
    group_id: GroupId,
    member_count: NonZeroUsize,
    group_schema: &GroupSchema,
    dataset_state: InitialDatasetValueRows,
) -> Result<DatasetRowStatePatch, GroupActivationError> {
    // TODO(flotsync-git-vy1): redesign snapshot activation so a dataset does
    // not simultaneously retain initial value rows, embedded CRDT state,
    // and store row snapshots. Large initial snapshots currently multiply row
    // memory until this dataset finishes embedding.
    let dataset_id = dataset_state.dataset_id;
    let schema = group_schema.schema(&dataset_id).with_context(|| {
        activation::MissingInitialDatasetSchemaSnafu {
            group_id,
            dataset_id: dataset_id.clone(),
        }
    })?;
    let row_keys = dataset_state
        .rows
        .iter()
        .map(|row_state| row_state.row_key)
        .collect::<Vec<_>>();
    let data = flotsync_messages::InMemoryStateData::from_initial_value_rows(
        schema.clone(),
        dataset_state
            .rows
            .into_iter()
            .map(|row_state| (row_state.row_key.0, row_state.row)),
        &UpdateId::INITIAL_STATE_ORIGIN,
    )
    .with_context(|_| activation::EmbedInitialRowsSnafu {
        group_id,
        dataset_id: dataset_id.clone(),
    })?;
    let dataset = LocalDataset { data };
    let mut actions = Vec::with_capacity(row_keys.len());

    for row_key in row_keys {
        let snapshot = dataset
            .snapshot_row(row_key)
            .expect("embedded activation row must be snapshotable");
        actions.push(DatasetRowStateWrite::UpsertActive { row_key, snapshot });
    }

    Ok(DatasetRowStatePatch {
        group_id,
        dataset_id,
        actions,
        change_id: UpdateId::INITIAL_STATE_ORIGIN,
        last_changed_versions: VersionVector::initial(member_count),
    })
}

/// Embed inline initial state into the active group within `transaction`.
///
/// Store patches are flushed one dataset at a time. The activation provider
/// subsequently streams listener rows from committed storage.
pub(super) async fn embed_inline_initial_snapshot(
    transaction: &mut dyn ReplicationStoreTransaction,
    group_id: GroupId,
    member_count: NonZeroUsize,
    group_schema: &GroupSchema,
    initial_state: InitialGroupValueRows,
) -> Result<(), GroupActivationError> {
    for dataset_state in initial_state.datasets {
        let row_patch = embed_initial_dataset(group_id, member_count, group_schema, dataset_state)?;
        if !row_patch.actions.is_empty() {
            let schema = group_schema
                .schema(&row_patch.dataset_id)
                .expect("embedded initial dataset must belong to the target group");
            let dataset = GroupDatasetSchemaRef {
                group_id: &row_patch.group_id,
                dataset_id: &row_patch.dataset_id,
                schema: schema.as_schema(),
            };
            transaction
                .apply_dataset_row_patch(dataset, &row_patch)
                .await
                .context(activation::StoreAccessSnafu)?;
        }
    }
    Ok(())
}

/// Embed one supported activation snapshot into the pending activation transaction.
pub(super) async fn embed_initial_snapshot(
    transaction: &mut dyn ReplicationStoreTransaction,
    group_id: GroupId,
    member_count: NonZeroUsize,
    group_schema: &GroupSchema,
    initial_snapshot: InitialSnapshot,
) -> Result<(), GroupActivationError> {
    match initial_snapshot {
        InitialSnapshot::Empty => Ok(()),
        InitialSnapshot::Inline(initial_state) => {
            embed_inline_initial_snapshot(
                transaction,
                group_id,
                member_count,
                group_schema,
                initial_state,
            )
            .await
        }
        InitialSnapshot::Metadata(_) => {
            activation::UnsupportedInitialSnapshotSnafu { group_id }.fail()
        }
    }
}

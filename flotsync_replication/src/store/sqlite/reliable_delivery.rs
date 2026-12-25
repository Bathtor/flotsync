//! SQLite persistence for one-to-one reliable-delivery sender work.

use super::*;
use bytes::Bytes;
use futures_util::TryStreamExt as _;
use jiff::Timestamp;
use sqlx::{
    query::Query,
    sqlite::{SqliteArguments, SqliteRow},
};
use std::time::SystemTime;

/// Fill one metadata page without reading any encoded envelope blobs.
pub(super) async fn load_reliable_delivery_work_metadata_into(
    connection: &mut SqliteStoreConnection,
    mut page: PageAttempt<
        '_,
        (),
        SqliteTextPageContinuation,
        OwnedNoMetadataPageBatch<'_, StoredReliableDeliveryWorkMetadata>,
    >,
) -> Result<(), PageError> {
    let mut query_builder = QueryBuilder::<Sqlite>::new(
        "SELECT message_id, recipient, first_submitted_at FROM reliable_delivery_work",
    );
    push_initial_text_page_window(&mut query_builder, &page, "message_id");
    let query = query_builder.build();
    let mut rows = query.fetch(&mut *connection);
    let mut continuation = None;
    while let Some(row) = rows.try_next().await.context(SqlxSnafu)? {
        let metadata = decode_reliable_work_metadata(&row)?;
        page.push(metadata)?;
        if page.has_filled_limit() {
            let raw_message_id = row.try_get::<String, _>("message_id").context(SqlxSnafu)?;
            continuation = Some(SqliteTextPageContinuation::new(raw_message_id));
        }
    }
    finish_page(page, continuation)
}

/// Load one complete envelope after the scheduler selected its recipient route.
pub(super) async fn load_reliable_delivery_work(
    connection: &mut SqliteStoreConnection,
    message_id: crate::delivery::shared::MessageId,
) -> Result<Option<StoredReliableDeliveryWork>, StoreError> {
    let row = sqlx::query(
        "
SELECT message_id, recipient, first_submitted_at, encoded_envelope
FROM reliable_delivery_work
WHERE message_id = ?1
",
    )
    .bind(message_id.0.to_string())
    .fetch_optional(&mut *connection)
    .await
    .context(SqlxSnafu)?;
    row.map(|row| {
        let metadata = decode_reliable_work_metadata(&row)?;
        let encoded_envelope = row
            .try_get::<Vec<u8>, _>("encoded_envelope")
            .context(SqlxSnafu)?;
        Ok(StoredReliableDeliveryWork {
            metadata,
            encoded_envelope: Bytes::from(encoded_envelope),
        })
    })
    .transpose()
}

/// Store one newly sealed envelope before it becomes transport-eligible.
pub(super) async fn store_reliable_delivery_work(
    connection: &mut SqliteStoreConnection,
    work: &StoredReliableDeliveryWork,
) -> Result<(), StoreError> {
    let query = bind_work_query_fields(
        "
INSERT INTO reliable_delivery_work (
    message_id,
    recipient,
    first_submitted_at,
    encoded_envelope
) VALUES (?1, ?2, ?3, ?4)
ON CONFLICT(message_id) DO UPDATE SET
    recipient = excluded.recipient,
    first_submitted_at = excluded.first_submitted_at,
    encoded_envelope = excluded.encoded_envelope
",
        work,
    )?;
    query.execute(&mut *connection).await.context(SqlxSnafu)?;
    Ok(())
}

/// Stage an envelope or accept an identical retry in one statement.
pub(super) async fn stage_reliable_delivery_work(
    connection: &mut SqliteStoreConnection,
    batch: ReliableDeliveryBatchId,
    work: &StoredReliableDeliveryWork,
) -> Result<(), StoreError> {
    // Omit an identical row. A changed row attempts an insert and fails its key constraint.
    let query = bind_work_query_fields(
        "
INSERT INTO staged_reliable_delivery_work (
    message_id, recipient, first_submitted_at, encoded_envelope, batch_id
)
SELECT ?1, ?2, ?3, ?4, ?5
WHERE NOT EXISTS (
    SELECT 1 FROM staged_reliable_delivery_work
    WHERE batch_id = ?5 AND message_id = ?1
      AND recipient = ?2 AND first_submitted_at = ?3 AND encoded_envelope = ?4
)
",
        work,
    )?;
    query
        .bind(batch.0)
        .execute(&mut *connection)
        .await
        .context(SqlxSnafu)?;
    Ok(())
}

/// Copy and remove a complete batch inside a write transaction.
///
/// The caller must commit only if both statements succeed and match the expected count.
pub(super) async fn promote_reliable_delivery_batch(
    transaction: &mut SqliteStoreTransaction,
    batch: ReliableDeliveryBatchId,
    expected_count: u64,
) -> Result<(), StoreError> {
    ensure!(
        expected_count > 0,
        EmptyReliableDeliveryBatchSnafu { batch }
    );
    let inserted = sqlx::query(
        "
INSERT INTO reliable_delivery_work (
    message_id, recipient, first_submitted_at, encoded_envelope
)
SELECT message_id, recipient, first_submitted_at, encoded_envelope
FROM staged_reliable_delivery_work
WHERE batch_id = ?1
",
    )
    .bind(batch.0)
    .execute(&mut **transaction)
    .await
    .context(SqlxSnafu)?;
    validate_publication_count(batch, expected_count, inserted.rows_affected())?;
    let deleted = discard_reliable_delivery_batch(transaction, batch).await?;
    validate_publication_count(batch, expected_count, deleted)
}

/// Delete one batch's unpublished rows and return the number deleted.
pub(super) async fn discard_reliable_delivery_batch(
    connection: &mut SqliteStoreConnection,
    batch: ReliableDeliveryBatchId,
) -> Result<u64, StoreError> {
    let deleted = sqlx::query("DELETE FROM staged_reliable_delivery_work WHERE batch_id = ?1")
        .bind(batch.0)
        .execute(&mut *connection)
        .await
        .context(SqlxSnafu)?;
    Ok(deleted.rows_affected())
}

/// Delete all unpublished rows.
pub(super) async fn discard_all_unpublished_reliable_delivery_work(
    connection: &mut SqliteStoreConnection,
) -> Result<(), StoreError> {
    sqlx::query("DELETE FROM staged_reliable_delivery_work")
        .execute(&mut *connection)
        .await
        .context(SqlxSnafu)?;
    Ok(())
}

/// Remove one semantically completed or permanently failed sender item.
pub(super) async fn remove_reliable_delivery_work(
    connection: &mut SqliteStoreConnection,
    message_id: crate::delivery::shared::MessageId,
) -> Result<bool, StoreError> {
    let result = sqlx::query(
        "
DELETE FROM reliable_delivery_work
WHERE message_id = ?1
",
    )
    .bind(message_id.0.to_string())
    .execute(&mut *connection)
    .await
    .context(SqlxSnafu)?;
    Ok(result.rows_affected() > 0)
}

/// Require a publication statement to affect exactly the confirmed number of rows.
#[track_caller]
fn validate_publication_count(
    batch: ReliableDeliveryBatchId,
    expected: u64,
    actual: u64,
) -> Result<(), StoreError> {
    ensure!(
        actual == expected,
        ReliableDeliveryBatchCountSnafu {
            batch,
            expected,
            actual,
        }
    );
    Ok(())
}

/// Bind the four fields shared by live and staged work queries.
fn bind_work_query_fields(
    statement: &'static str,
    work: &StoredReliableDeliveryWork,
) -> Result<Query<'static, Sqlite, SqliteArguments>, SqliteStoreError> {
    let first_submitted_at = encode_submission_timestamp(work.metadata.first_submitted_at)?;
    Ok(sqlx::query(statement)
        .bind(work.metadata.message_id.0.to_string())
        .bind(work.metadata.recipient.to_string())
        .bind(first_submitted_at)
        .bind(work.encoded_envelope.as_ref()))
}

/// Decode the small scheduling projection shared by metadata and full-row loads.
fn decode_reliable_work_metadata(
    row: &SqliteRow,
) -> Result<StoredReliableDeliveryWorkMetadata, StoreError> {
    let raw_message_id = row.try_get::<String, _>("message_id").context(SqlxSnafu)?;
    let message_id = Uuid::parse_str(&raw_message_id)
        .map(crate::delivery::shared::MessageId)
        .map_err(|source| invalid_stored_object("reliable delivery message id", source))?;
    let raw_recipient = row.try_get::<String, _>("recipient").context(SqlxSnafu)?;
    let recipient = decode_member_identity(&raw_recipient)?;
    let raw_timestamp = row
        .try_get::<String, _>("first_submitted_at")
        .context(SqlxSnafu)?;
    let first_submitted_at = raw_timestamp
        .parse::<Timestamp>()
        .and_then(SystemTime::try_from)
        .map_err(|source| {
            invalid_stored_object("reliable delivery submission timestamp", source)
        })?;
    Ok(StoredReliableDeliveryWorkMetadata {
        message_id,
        recipient,
        first_submitted_at,
    })
}

/// Encode one stable, human-readable UTC timestamp for store inspection.
///
/// Returns an error if the instant falls outside the supported timestamp range.
fn encode_submission_timestamp(timestamp: SystemTime) -> Result<String, SqliteStoreError> {
    let timestamp = Timestamp::try_from(timestamp).context(SubmissionTimestampOutOfRangeSnafu)?;
    Ok(format!("{timestamp:.9}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{assert_matches, time::Duration};

    #[test]
    fn submission_timestamps_keep_the_existing_utc_text_and_precision() {
        let epoch = SystemTime::UNIX_EPOCH;
        let fraction = Duration::from_nanos(123_456_700);
        for (instant, expected) in [
            (epoch - fraction, "1969-12-31T23:59:59.876543300Z"),
            (epoch, "1970-01-01T00:00:00.000000000Z"),
            (epoch + fraction, "1970-01-01T00:00:00.123456700Z"),
        ] {
            assert_eq!(encode_submission_timestamp(instant).unwrap(), expected);
        }
    }

    #[test]
    fn submission_timestamp_outside_jiffs_range_returns_an_error() {
        let latest = SystemTime::try_from(Timestamp::MAX).unwrap();
        let later = latest + Duration::from_secs(1);
        assert_matches!(
            encode_submission_timestamp(later),
            Err(SqliteStoreError::SubmissionTimestampOutOfRange { .. })
        );
    }
}

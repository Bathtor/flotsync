//! SQLite persistence for one-to-one reliable-delivery sender work.

use super::*;
use bytes::Bytes;
use futures_util::TryStreamExt as _;
use jiff::Timestamp;
use sqlx::sqlite::SqliteRow;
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
    let first_submitted_at = encode_submission_timestamp(work.metadata.first_submitted_at)?;
    sqlx::query(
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
    )
    .bind(work.metadata.message_id.0.to_string())
    .bind(work.metadata.recipient.to_string())
    .bind(first_submitted_at)
    .bind(work.encoded_envelope.as_ref())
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

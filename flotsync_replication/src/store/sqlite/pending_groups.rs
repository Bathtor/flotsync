//! SQLite persistence for pending group work.

use super::*;

pub(super) struct StoredPendingGroupPayload {
    state: PendingGroupWorkState,
    key: PendingGroupSqlKey,
    payload: Vec<u8>,
}

/// Identifies pending work and the group states needed to change its phase without the snapshot.
struct PendingGroupMetadata {
    /// Records the current phase of the pending work.
    state: PendingGroupWorkState,
    /// Identifies the work's payload kind and the groups it involves.
    key: PendingGroupSqlKey,
    /// Records the target's current lifecycle label, or is absent before activation.
    lifecycle: Option<String>,
    /// Indicates whether the local initiator has recipients, independently of the activation mode.
    requires_distribution: bool,
    /// Indicates whether the predecessor has closed with this target as its successor.
    predecessor_closed: bool,
}

impl PendingGroupMetadata {
    /// Return whether this work supplies the original setup inputs for distribution.
    fn protects_distribution_inputs(&self) -> bool {
        self.state == PendingGroupWorkState::Distribution
            || (self.state == PendingGroupWorkState::AcceptedActivation
                && self.key.kind == PendingGroupPayloadKind::MigrationProposal
                && self.requires_distribution)
    }

    /// Check the group phases and setup sender before promoting or completing the keyed work.
    ///
    /// A target must be distributing, and its local sender must have recipients. A migration
    /// invitation has no outgoing distribution. A replacement must have a predecessor closed
    /// with the target as its successor.
    fn validate_distributing_group(&self) -> Result<(), StoreError> {
        let valid_source = match self.key.kind {
            PendingGroupPayloadKind::GroupInvitation => self.key.old_group_id.is_none(),
            PendingGroupPayloadKind::MigrationProposal => self.predecessor_closed,
        };
        ensure!(
            self.lifecycle.as_deref() == Some(GROUP_LIFECYCLE_DISTRIBUTING_SQL)
                && self.requires_distribution
                && valid_source,
            InvalidPendingGroupDistributionSnafu {
                group_id: self.key.new_group_id
            },
        );
        Ok(())
    }
}

/// Lifecycle state stored in the single target-group keyed work table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PendingGroupWorkState {
    /// Listener-mediated work that has not yet been accepted or rejected.
    AwaitingDecision,
    /// Accepted work that must activate without consulting the listener again.
    AcceptedActivation,
    /// The active group is distributing from the original setup inputs.
    Distribution,
}

impl PendingGroupWorkState {
    /// Return the stable SQL representation for this lifecycle state.
    const fn as_sql(self) -> &'static str {
        match self {
            Self::AwaitingDecision => "decision",
            Self::AcceptedActivation => "activation",
            Self::Distribution => "distribution",
        }
    }
}

impl TryFrom<String> for PendingGroupWorkState {
    type Error = PendingGroupSqlKeyError;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        match raw.as_str() {
            "decision" => Ok(Self::AwaitingDecision),
            "activation" => Ok(Self::AcceptedActivation),
            "distribution" => Ok(Self::Distribution),
            _ => Err(PendingGroupSqlKeyError::UnknownWorkState { raw }),
        }
    }
}

pub(super) fn stored_pending_group_payload_from_row(
    row: &sqlx::sqlite::SqliteRow,
) -> Result<StoredPendingGroupPayload, StoreError> {
    let state = decode_pending_group_state(row)?;
    let key = decode_pending_group_sql_key(row)?;
    Ok(StoredPendingGroupPayload {
        state,
        key,
        payload: row.get::<Vec<u8>, _>("payload"),
    })
}

pub(super) async fn load_pending_group_payload(
    connection: &mut SqliteStoreConnection,
    group_id: &GroupId,
    state: Option<PendingGroupWorkState>,
) -> Result<Option<StoredPendingGroupPayload>, StoreError> {
    let row = if let Some(state) = state {
        let query = sqlx::query(
            "
SELECT state, work_kind, old_group_id, new_group_id, payload
FROM pending_group_work
WHERE new_group_id = ?1 AND state = ?2
",
        )
        .bind(group_id.to_string())
        .bind(state.as_sql())
        .fetch_optional(&mut *connection);
        query.await.context(SqlxSnafu)?
    } else {
        let query = sqlx::query(
            "
SELECT state, work_kind, old_group_id, new_group_id, payload
FROM pending_group_work
WHERE new_group_id = ?1
",
        )
        .bind(group_id.to_string())
        .fetch_optional(&mut *connection);
        query.await.context(SqlxSnafu)?
    };
    match row {
        Some(row) => stored_pending_group_payload_from_row(&row).map(Some),
        None => Ok(None),
    }
}

pub(super) async fn load_pending_group_decisions_into(
    connection: &mut SqliteStoreConnection,
    page: PageAttempt<
        '_,
        (),
        SqliteTextPageContinuation,
        OwnedNoMetadataPageBatch<'_, PendingGroupDecisionRecord>,
    >,
) -> Result<(), PageError> {
    load_pending_group_records_into(
        connection,
        PendingGroupWorkState::AwaitingDecision,
        page,
        |record| record,
    )
    .await
}

pub(super) async fn load_pending_group_decision(
    connection: &mut SqliteStoreConnection,
    group_id: &GroupId,
) -> Result<Option<PendingGroupDecisionRecord>, StoreError> {
    let stored = load_pending_group_payload(
        connection,
        group_id,
        Some(PendingGroupWorkState::AwaitingDecision),
    )
    .await?;
    let Some(stored) = stored else {
        return Ok(None);
    };
    decode_pending_group_record(&stored).map(Some)
}

pub(super) async fn load_pending_group_activations_into(
    connection: &mut SqliteStoreConnection,
    page: PageAttempt<
        '_,
        (),
        SqliteTextPageContinuation,
        OwnedNoMetadataPageBatch<'_, PendingGroupActivationRecord>,
    >,
) -> Result<(), PageError> {
    load_pending_group_records_into(
        connection,
        PendingGroupWorkState::AcceptedActivation,
        page,
        PendingGroupDecisionRecord::into_activation,
    )
    .await
}

pub(super) async fn load_pending_group_activation(
    connection: &mut SqliteStoreConnection,
    group_id: &GroupId,
) -> Result<Option<PendingGroupActivationRecord>, StoreError> {
    let stored = load_pending_group_payload(
        connection,
        group_id,
        Some(PendingGroupWorkState::AcceptedActivation),
    )
    .await?;
    let Some(stored) = stored else {
        return Ok(None);
    };
    let record = decode_pending_group_record(&stored)?;
    Ok(Some(record.into_activation()))
}

pub(super) async fn load_pending_group_distributions_into(
    connection: &mut SqliteStoreConnection,
    page: PageAttempt<
        '_,
        (),
        SqliteTextPageContinuation,
        OwnedNoMetadataPageBatch<'_, PendingGroupDistribution>,
    >,
) -> Result<(), PageError> {
    load_pending_group_records_into(
        connection,
        PendingGroupWorkState::Distribution,
        page,
        into_distribution,
    )
    .await
}

pub(super) async fn load_pending_group_distribution(
    connection: &mut SqliteStoreConnection,
    group_id: &GroupId,
) -> Result<Option<PendingGroupDistribution>, StoreError> {
    let stored = load_pending_group_payload(
        connection,
        group_id,
        Some(PendingGroupWorkState::Distribution),
    )
    .await?;
    if let Some(stored) = stored {
        let record = decode_pending_group_record(&stored)?;
        validate_distribution(connection, &record).await?;
        Ok(Some(into_distribution(record)))
    } else {
        validate_distributing_work_exists(connection, Some(group_id)).await?;
        Ok(None)
    }
}

async fn upsert_pending_group_payload_row(
    connection: &mut SqliteStoreConnection,
    state: PendingGroupWorkState,
    key: PendingGroupSqlKey,
    payload: Vec<u8>,
) -> Result<(), StoreError> {
    if let Some(existing) = load_pending_group_payload(connection, &key.new_group_id, None).await? {
        let existing_record = decode_pending_group_record(&existing)?;
        let requested = StoredPendingGroupPayload {
            state,
            key,
            payload,
        };
        let requested_record = decode_pending_group_record(&requested)?;
        ensure!(
            existing.key == key
                && (state != PendingGroupWorkState::Distribution || existing.state == state)
                && pending_group_records_match_definition(&existing_record, &requested_record),
            ConflictingPendingGroupWorkSnafu {
                group_id: key.new_group_id
            }
        );
        if existing.state != PendingGroupWorkState::AwaitingDecision
            && has_protected_distribution_inputs(connection, &key.new_group_id).await?
        {
            return Ok(());
        }
        let stored_state = match (existing.state, state) {
            (PendingGroupWorkState::AcceptedActivation, _)
            | (_, PendingGroupWorkState::AcceptedActivation) => {
                PendingGroupWorkState::AcceptedActivation
            }
            _ => PendingGroupWorkState::AwaitingDecision,
        };
        if existing.state != stored_state || existing.payload != requested.payload {
            sqlx::query(
                "
UPDATE pending_group_work
SET state = ?2, payload = ?3
WHERE new_group_id = ?1
",
            )
            .bind(key.new_group_id.to_string())
            .bind(stored_state.as_sql())
            .bind(requested.payload)
            .execute(&mut *connection)
            .await
            .context(SqlxSnafu)?;
        }
        return Ok(());
    }
    sqlx::query(
        "
INSERT INTO pending_group_work (new_group_id, state, work_kind, old_group_id, payload)
VALUES (?1, ?2, ?3, ?4, ?5)
",
    )
    .bind(key.new_group_id.to_string())
    .bind(state.as_sql())
    .bind(key.kind.as_sql())
    .bind(key.old_group_id.map(|group_id| group_id.to_string()))
    .bind(payload)
    .execute(&mut *connection)
    .await
    .context(SqlxSnafu)?;
    Ok(())
}

/// Return whether pending records differ only in optional metadata.
fn pending_group_records_match_definition(
    existing: &PendingGroupDecisionRecord,
    requested: &PendingGroupDecisionRecord,
) -> bool {
    match (existing, requested) {
        (
            PendingGroupDecisionRecord::GroupInvitation(existing),
            PendingGroupDecisionRecord::GroupInvitation(requested),
        ) => existing.matches_definition(requested),
        (
            PendingGroupDecisionRecord::MigrationProposal(existing),
            PendingGroupDecisionRecord::MigrationProposal(requested),
        ) => existing.matches_definition(requested),
        _ => false,
    }
}

pub(super) async fn upsert_pending_group_decision(
    connection: &mut SqliteStoreConnection,
    record: &PendingGroupDecisionRecord,
) -> Result<(), StoreError> {
    let (kind, payload) = encode_pending_group_decision_payload(record);
    let key = PendingGroupSqlKey::from_work_key(record.key(), kind)?;
    upsert_pending_group_payload_row(
        connection,
        PendingGroupWorkState::AwaitingDecision,
        key,
        payload,
    )
    .await
}

pub(super) async fn remove_pending_group_decision(
    connection: &mut SqliteStoreConnection,
    key: PendingGroupWorkKey,
) -> Result<bool, StoreError> {
    let key = PendingGroupSqlKey::from_work_key_only(key);
    remove_pending_group_payload_row(connection, PendingGroupWorkState::AwaitingDecision, &key)
        .await
}

pub(super) async fn upsert_pending_group_activation(
    connection: &mut SqliteStoreConnection,
    record: &PendingGroupActivationRecord,
) -> Result<(), StoreError> {
    let (kind, payload) = encode_pending_group_activation_payload(record);
    let key = PendingGroupSqlKey::from_work_key(record.key(), kind)?;
    upsert_pending_group_payload_row(
        connection,
        PendingGroupWorkState::AcceptedActivation,
        key,
        payload,
    )
    .await
}

pub(super) async fn remove_pending_group_activation(
    connection: &mut SqliteStoreConnection,
    key: PendingGroupWorkKey,
) -> Result<bool, StoreError> {
    let key = PendingGroupSqlKey::from_work_key_only(key);
    let state = PendingGroupWorkState::AcceptedActivation;
    let stored = load_pending_group_metadata(connection, &key.new_group_id).await?;
    if let Some(stored) = stored
        && stored.key == key
        && stored.protects_distribution_inputs()
        && stored.lifecycle.as_deref() != Some(GROUP_LIFECYCLE_OPEN_SQL)
    {
        // The current runtime completes its activation directly in Open mode.
        // Until activation, this proposal is still needed for crash recovery.
        return Ok(false);
    }
    remove_pending_group_payload_row(connection, state, &key).await
}

pub(super) async fn insert_pending_group_creation_distribution(
    connection: &mut SqliteStoreConnection,
    invitation: GroupInvitation,
) -> Result<(), StoreError> {
    let record = PendingGroupDecisionRecord::GroupInvitation(invitation);
    validate_distribution(connection, &record).await?;
    let (kind, payload) = encode_pending_group_decision_payload(&record);
    let key = PendingGroupSqlKey::from_work_key(record.key(), kind)?;
    upsert_pending_group_payload_row(
        connection,
        PendingGroupWorkState::Distribution,
        key,
        payload,
    )
    .await
}

pub(super) async fn promote_pending_group_replacement_distribution(
    connection: &mut SqliteStoreConnection,
    key: PendingGroupWorkKey,
) -> Result<(), StoreError> {
    let key = PendingGroupSqlKey::from_work_key_only(key);
    let state = PendingGroupWorkState::AcceptedActivation;
    let stored = load_matching_pending_group_work(connection, state, key).await?;
    ensure!(
        key.kind == PendingGroupPayloadKind::MigrationProposal,
        ConflictingPendingGroupWorkSnafu {
            group_id: key.new_group_id
        },
    );
    stored.validate_distributing_group()?;
    let rows = sqlx::query(
        "UPDATE pending_group_work SET state = ?2 WHERE new_group_id = ?1 AND state = ?3",
    )
    .bind(key.new_group_id.to_string())
    .bind(PendingGroupWorkState::Distribution.as_sql())
    .bind(state.as_sql())
    .execute(&mut *connection)
    .await
    .context(SqlxSnafu)?
    .rows_affected();
    ensure!(
        rows == 1,
        ConflictingPendingGroupWorkSnafu {
            group_id: key.new_group_id
        }
    );
    Ok(())
}

pub(super) async fn complete_pending_group_distribution(
    connection: &mut SqliteStoreConnection,
    key: PendingGroupWorkKey,
) -> Result<(), StoreError> {
    let key = PendingGroupSqlKey::from_work_key_only(key);
    let state = PendingGroupWorkState::Distribution;
    let stored = load_matching_pending_group_work(connection, state, key).await?;
    stored.validate_distributing_group()?;

    let rows_opened = sqlx::query(
        "UPDATE replication_groups SET lifecycle = ?2 WHERE group_id = ?1 AND lifecycle = ?3",
    )
    .bind(key.new_group_id.to_string())
    .bind(GROUP_LIFECYCLE_OPEN_SQL)
    .bind(GROUP_LIFECYCLE_DISTRIBUTING_SQL)
    .execute(&mut *connection)
    .await
    .context(SqlxSnafu)?
    .rows_affected();
    ensure!(
        rows_opened == 1,
        InvalidPendingGroupDistributionSnafu {
            group_id: key.new_group_id
        }
    );
    let removed = remove_pending_group_payload_row(connection, state, &key).await?;
    ensure!(
        removed,
        ConflictingPendingGroupWorkSnafu {
            group_id: key.new_group_id
        }
    );
    Ok(())
}

/// Return whether the target has pending work whose inputs must be kept for distribution.
pub(super) async fn has_protected_distribution_inputs(
    connection: &mut SqliteStoreConnection,
    group_id: &GroupId,
) -> Result<bool, StoreError> {
    let stored = load_pending_group_metadata(connection, group_id).await?;
    Ok(stored.is_some_and(|stored| stored.protects_distribution_inputs()))
}

async fn remove_pending_group_payload_row(
    connection: &mut SqliteStoreConnection,
    state: PendingGroupWorkState,
    key: &PendingGroupSqlKey,
) -> Result<bool, StoreError> {
    let rows_affected = sqlx::query(
        "
DELETE FROM pending_group_work
WHERE new_group_id = ?1
  AND state = ?2
  AND work_kind = ?3
  AND old_group_id IS ?4
",
    )
    .bind(key.new_group_id.to_string())
    .bind(state.as_sql())
    .bind(key.kind.as_sql())
    .bind(key.old_group_id.map(|group_id| group_id.to_string()))
    .execute(&mut *connection)
    .await
    .context(SqlxSnafu)?
    .rows_affected();
    Ok(rows_affected > 0)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct PendingGroupSqlKey {
    /// Stored payload discriminator matching the concrete encoded payload type.
    kind: PendingGroupPayloadKind,
    /// Existing group that authorises migration work, absent for ordinary invitations.
    old_group_id: Option<GroupId>,
    /// Target group for invitations and proposals.
    new_group_id: GroupId,
}

impl PendingGroupSqlKey {
    /// Convert a runtime work key into the SQL key after checking its target and payload kind.
    fn from_work_key(
        key: PendingGroupWorkKey,
        kind: PendingGroupPayloadKind,
    ) -> Result<Self, StoreError> {
        let sql_key = Self::from_work_key_only(key);
        ensure!(
            sql_key.new_group_id == key.group_id() && sql_key.kind == kind,
            ConflictingPendingGroupWorkSnafu {
                group_id: key.group_id()
            }
        );
        Ok(sql_key)
    }

    /// Convert a runtime work key into the multi-column SQL key shape.
    fn from_work_key_only(key: PendingGroupWorkKey) -> Self {
        match key {
            PendingGroupWorkKey::GroupInvitation { group_id, source } => match source {
                crate::api::GroupInvitationSource::Creation => Self {
                    kind: PendingGroupPayloadKind::GroupInvitation,
                    old_group_id: None,
                    new_group_id: group_id,
                },
                crate::api::GroupInvitationSource::Migration { migration_id } => Self {
                    kind: PendingGroupPayloadKind::GroupInvitation,
                    old_group_id: Some(migration_id.old_group_id),
                    new_group_id: migration_id.new_group_id,
                },
            },
            PendingGroupWorkKey::MigrationProposal { migration_id } => Self {
                kind: PendingGroupPayloadKind::MigrationProposal,
                old_group_id: Some(migration_id.old_group_id),
                new_group_id: migration_id.new_group_id,
            },
        }
    }
}

impl PendingGroupPayloadKind {
    /// Return the stable SQL discriminator stored beside pending group payloads.
    fn as_sql(self) -> &'static str {
        match self {
            Self::GroupInvitation => "group_invitation",
            Self::MigrationProposal => "migration_proposal",
        }
    }
}

#[derive(Debug, Snafu)]
pub(super) enum PendingGroupSqlKeyError {
    /// Stored `work_kind` did not name any supported pending group payload.
    #[snafu(display("Unknown pending group work kind '{raw}'."))]
    UnknownWorkKind { raw: String },
    /// Stored lifecycle state did not name a supported pending-work state.
    #[snafu(display("Unknown pending group work state '{raw}'."))]
    UnknownWorkState { raw: String },
    /// Migration proposals must reference the existing group that authorised them.
    #[snafu(display("Pending migration proposal key did not contain old_group_id."))]
    MissingMigrationProposalOldGroupId,
    /// The decoded payload described different pending work from the SQL key.
    #[snafu(display("Pending payload key {payload_key:?} did not match SQL key {sql_key:?}."))]
    PayloadKeyMismatch {
        payload_key: PendingGroupSqlKey,
        sql_key: PendingGroupSqlKey,
    },
}

/// Decode one pending group SQL row key from its discriminator and group columns.
pub(super) fn decode_pending_group_sql_key(
    row: &sqlx::sqlite::SqliteRow,
) -> Result<PendingGroupSqlKey, StoreError> {
    let raw_work_kind = row.get::<String, _>("work_kind");
    let kind = match raw_work_kind.as_str() {
        "group_invitation" => PendingGroupPayloadKind::GroupInvitation,
        "migration_proposal" => PendingGroupPayloadKind::MigrationProposal,
        _ => {
            return Err(invalid_stored_object(
                "pending group sql key",
                PendingGroupSqlKeyError::UnknownWorkKind { raw: raw_work_kind },
            ));
        }
    };
    let raw_old_group_id = row.get::<Option<String>, _>("old_group_id");
    let old_group_id = raw_old_group_id
        .as_deref()
        .map(decode_group_id)
        .transpose()?;
    let new_group_id = decode_group_id(&row.get::<String, _>("new_group_id"))?;
    if kind == PendingGroupPayloadKind::MigrationProposal && old_group_id.is_none() {
        return Err(invalid_stored_object(
            "pending group sql key",
            PendingGroupSqlKeyError::MissingMigrationProposalOldGroupId,
        ));
    }
    Ok(PendingGroupSqlKey {
        kind,
        old_group_id,
        new_group_id,
    })
}

/// Validate that decoded pending work still matches the row key it was stored under.
pub(super) fn validate_pending_group_payload_key(
    payload_key: PendingGroupWorkKey,
    sql_key: PendingGroupSqlKey,
) -> Result<(), StoreError> {
    let payload_key = PendingGroupSqlKey::from_work_key_only(payload_key);
    if payload_key == sql_key {
        return Ok(());
    }
    Err(invalid_stored_object(
        "pending group sql key",
        PendingGroupSqlKeyError::PayloadKeyMismatch {
            payload_key,
            sql_key,
        },
    ))
}

/// Verify that the target has matching work in the specified state.
async fn load_matching_pending_group_work(
    connection: &mut SqliteStoreConnection,
    state: PendingGroupWorkState,
    key: PendingGroupSqlKey,
) -> Result<PendingGroupMetadata, StoreError> {
    let stored = load_pending_group_metadata(connection, &key.new_group_id).await?;
    let stored = stored.filter(|stored| stored.state == state && stored.key == key);
    let stored = stored.context(ConflictingPendingGroupWorkSnafu {
        group_id: key.new_group_id,
    })?;
    Ok(stored)
}

/// Load the stored work identity and relevant group phases without its snapshot.
async fn load_pending_group_metadata(
    connection: &mut SqliteStoreConnection,
    group_id: &GroupId,
) -> Result<Option<PendingGroupMetadata>, StoreError> {
    let row = sqlx::query(
        "
SELECT work.state, work.work_kind, work.old_group_id, work.new_group_id,
       material.member_count, material.local_member_index, active.lifecycle,
       EXISTS (
           SELECT 1 FROM replication_groups AS old
           WHERE old.group_id = work.old_group_id AND old.lifecycle = ?2
             AND old.successor_group_id = work.new_group_id
       ) AS predecessor_closed
FROM pending_group_work AS work
JOIN replication_group_material AS material ON material.group_id = work.new_group_id
LEFT JOIN replication_groups AS active ON active.group_id = work.new_group_id
WHERE work.new_group_id = ?1
",
    )
    .bind(group_id.to_string())
    .bind(GROUP_LIFECYCLE_CLOSED_SQL)
    .fetch_optional(&mut *connection)
    .await
    .context(SqlxSnafu)?;
    if let Some(row) = row {
        Ok(Some(PendingGroupMetadata {
            state: decode_pending_group_state(&row)?,
            key: decode_pending_group_sql_key(&row)?,
            lifecycle: row.get("lifecycle"),
            requires_distribution: requires_setup_distribution_from_row(&row)?,
            predecessor_closed: row.get("predecessor_closed"),
        }))
    } else {
        Ok(None)
    }
}

/// Decode the work state stored alongside either a key or a payload.
fn decode_pending_group_state(
    row: &sqlx::sqlite::SqliteRow,
) -> Result<PendingGroupWorkState, StoreError> {
    PendingGroupWorkState::try_from(row.get::<String, _>("state"))
        .map_err(|source| invalid_stored_object("pending group work state", source))
}

/// Decode the shared invitation or proposal payload and check it against the SQL key.
fn decode_pending_group_record(
    stored: &StoredPendingGroupPayload,
) -> Result<PendingGroupDecisionRecord, StoreError> {
    let record = decode_stored_proto(
        "pending group work",
        decode_pending_group_decision_payload(stored.key.kind, &stored.payload),
    )?;
    validate_pending_group_payload_key(record.key(), stored.key)?;
    Ok(record)
}

/// Convert validated outgoing setup work into the typed distribution record.
fn into_distribution(record: PendingGroupDecisionRecord) -> PendingGroupDistribution {
    match record {
        PendingGroupDecisionRecord::GroupInvitation(invitation) => {
            PendingGroupDistribution::Creation(invitation)
        }
        PendingGroupDecisionRecord::MigrationProposal(proposal) => {
            PendingGroupDistribution::Replacement(proposal)
        }
    }
}

/// Verify that the payload belongs to a locally initiated distributing group and its cut, if any.
async fn validate_distribution(
    connection: &mut SqliteStoreConnection,
    record: &PendingGroupDecisionRecord,
) -> Result<(), StoreError> {
    let group_id = record.group_id();
    let group = load_replication_group(connection, &group_id).await?;
    let group = group.context(InvalidPendingGroupDistributionSnafu { group_id })?;
    ensure!(
        group.lifecycle == ReplicationGroupLifecycle::Distributing
            && requires_setup_distribution(group.local_member_index, group.member_count().get())
            && group.member_ids().eq(record.proposed_members())
            && group
                .group_schema
                .has_same_schema_definitions(record.group_schema()),
        InvalidPendingGroupDistributionSnafu { group_id },
    );
    match record {
        PendingGroupDecisionRecord::GroupInvitation(invitation) => ensure!(
            invitation.source == GroupInvitationSource::Creation,
            InvalidPendingGroupDistributionSnafu { group_id },
        ),
        PendingGroupDecisionRecord::MigrationProposal(proposal) => {
            let predecessor = sqlx::query(
                "SELECT lifecycle, successor_group_id, final_versions, member_count
                 FROM replication_groups JOIN replication_group_material USING (group_id)
                 WHERE group_id = ?1",
            )
            .bind(proposal.migration_id.old_group_id.to_string())
            .fetch_optional(&mut *connection)
            .await
            .context(SqlxSnafu)?;
            let predecessor =
                predecessor.context(InvalidPendingGroupDistributionSnafu { group_id })?;
            let member_count = decode_non_zero_member_count(predecessor.get("member_count"))?;
            let lifecycle = decode_replication_group_lifecycle(&predecessor, member_count)?;
            ensure!(
                matches!(lifecycle, ReplicationGroupLifecycle::Closed {
                    successor_group_id,
                    final_versions,
                } if successor_group_id == group_id && final_versions == proposal.final_versions),
                InvalidPendingGroupDistributionSnafu { group_id },
            );
        }
    }
    Ok(())
}

/// Fail if a distributing group has no distribution row within the requested scope.
async fn validate_distributing_work_exists(
    connection: &mut SqliteStoreConnection,
    group_id: Option<&GroupId>,
) -> Result<(), StoreError> {
    let mut query = QueryBuilder::<Sqlite>::new(
        "
SELECT active.group_id FROM replication_groups AS active
WHERE active.lifecycle =
",
    );
    query.push_bind(GROUP_LIFECYCLE_DISTRIBUTING_SQL);
    if let Some(group_id) = group_id {
        query
            .push(" AND active.group_id = ")
            .push_bind(group_id.to_string());
    }
    query.push(" AND NOT EXISTS (SELECT 1 FROM pending_group_work WHERE new_group_id = active.group_id AND state = ")
        .push_bind(PendingGroupWorkState::Distribution.as_sql())
        .push(") LIMIT 1");
    let missing: Option<String> = query
        .build_query_scalar()
        .fetch_optional(&mut *connection)
        .await
        .context(SqlxSnafu)?;
    if let Some(missing) = missing {
        let group_id = decode_group_id(&missing)?;
        return InvalidPendingGroupDistributionSnafu { group_id }
            .fail()
            .map_err(StoreError::from);
    }
    Ok(())
}

/// Fill one page from the indicated state and convert the shared payloads to its record type.
async fn load_pending_group_records_into<Record>(
    connection: &mut SqliteStoreConnection,
    state: PendingGroupWorkState,
    mut page: PageAttempt<'_, (), SqliteTextPageContinuation, OwnedNoMetadataPageBatch<'_, Record>>,
    convert: fn(PendingGroupDecisionRecord) -> Record,
) -> Result<(), PageError> {
    if state == PendingGroupWorkState::Distribution && page.after().is_none() {
        validate_distributing_work_exists(connection, None).await?;
    }
    let after = page.after().map(SqliteTextPageContinuation::as_str);
    let payloads = load_pending_group_payloads(connection, state, after, page.limit()).await?;
    let continuation_index = continuation_record_index(page.limit(), payloads.len());
    let mut continuation = None;
    for (index, stored) in payloads.into_iter().enumerate() {
        let record = decode_pending_group_record(&stored)?;
        if state == PendingGroupWorkState::Distribution {
            validate_distribution(connection, &record).await?;
        }
        page.push(convert(record))?;
        if continuation_index == Some(index) {
            continuation = Some(SqliteTextPageContinuation::new(
                stored.key.new_group_id.to_string(),
            ));
        }
    }
    finish_page(page, continuation)
}

/// Load one storage page for a single pending-work lifecycle state.
async fn load_pending_group_payloads(
    connection: &mut SqliteStoreConnection,
    state: PendingGroupWorkState,
    after: Option<&str>,
    limit: PageLimit,
) -> Result<Vec<StoredPendingGroupPayload>, StoreError> {
    let mut query_builder = QueryBuilder::<Sqlite>::new(
        "SELECT state, work_kind, old_group_id, new_group_id, payload \
         FROM pending_group_work WHERE state = ",
    );
    query_builder.push_bind(state.as_sql());
    push_text_window(&mut query_builder, after, limit, "new_group_id");

    let rows = query_builder
        .build()
        .fetch_all(&mut *connection)
        .await
        .context(SqlxSnafu)?;
    let mut payloads = Vec::with_capacity(rows.len());
    for row in rows {
        let payload = stored_pending_group_payload_from_row(&row)?;
        payloads.push(payload);
    }
    Ok(payloads)
}

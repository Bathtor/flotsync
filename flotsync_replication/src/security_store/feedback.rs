//! Public-key bundle storage and feedback handling for the security store.

use super::*;
use crate::api::ErrorClass;

/// Store one observed public-key binding for each candidate member identity.
pub(super) async fn ensure_candidate_public_key_bindings(
    transaction: &mut dyn ReplicationStoreTransaction,
    bundle: &PublicKeyBundle,
    candidate_member_ids: &HashSet<MemberIdentity>,
) -> Result<(), PublicKeyBundleAssessmentFailure> {
    for member_id in candidate_member_ids {
        ensure_candidate_public_key_binding(transaction, bundle, member_id.clone()).await?;
    }
    Ok(())
}

/// Store a candidate binding and check the existing key material if the store reports a conflict.
async fn ensure_candidate_public_key_binding(
    transaction: &mut dyn ReplicationStoreTransaction,
    bundle: &PublicKeyBundle,
    member_id: MemberIdentity,
) -> Result<(), PublicKeyBundleAssessmentFailure> {
    use public_key_bundle_assessment_failure::StoreAccessSnafu;

    let record = member_public_keys_record_from_bundle(bundle, member_id);
    let key_id = record.key_id.clone();
    let write = transaction.ensure_member_public_keys(record).await;
    if let Err(source) = log_store_failure(write) {
        if source.classification().class == ErrorClass::ConflictingState {
            let existing = transaction.load_member_public_keys(&key_id).await;
            // Keep the write error if the lookup cannot show that stored material is corrupt.
            if let Ok(Some(existing)) = log_store_failure(existing) {
                public_keys_from_record(&existing)?;
            }
        }
        return Err(source).context(StoreAccessSnafu {
            commit_status: CommitStatus::NotAttempted,
        });
    }
    Ok(())
}

/// Ensure one directly discovered public-key binding when exact material is still missing.
pub(super) async fn ensure_discovery_public_key_binding(
    transaction: &mut dyn ReplicationStoreTransaction,
    bundle: &PublicKeyBundle,
    member_id: MemberIdentity,
) -> Result<(), SecurityStoreError> {
    let fingerprint = bundle.fingerprint();
    let key_id = MemberKeyId {
        member_id: member_id.clone(),
        fingerprint,
    };
    let existing = transaction
        .load_member_public_keys(&key_id)
        .await
        .context(StoreAccessSnafu)?;
    if existing.is_some() {
        return Ok(());
    }
    let fingerprint_blocked = transaction
        .is_key_fingerprint_blocked(&fingerprint)
        .await
        .context(StoreAccessSnafu)?;
    if fingerprint_blocked {
        return Err(SecurityStoreError::ExactMemberKeyPublicKeysUnavailable {
            key_id,
            denial_reasons: vec![PermissionDenialReason::FingerprintBlocked],
        });
    }
    let record = member_public_keys_record_from_bundle(bundle, member_id);
    transaction
        .ensure_member_public_keys(record)
        .await
        .context(StoreAccessSnafu)
}

/// Persist one feedback action in an already-open write transaction.
pub(super) async fn record_public_key_bundle_feedback_in_transaction(
    transaction: &mut dyn ReplicationStoreTransaction,
    bundle: &PublicKeyBundle,
    feedback: PublicKeyBundleFeedback,
    fingerprint: KeyFingerprint,
) -> Result<(), PublicKeyBundleFeedbackFailure> {
    use public_key_bundle_feedback_failure::{BlockedTrustSnafu, StoreAccessSnafu};

    let store_access = StoreAccessSnafu {
        commit_status: CommitStatus::NotAttempted,
    };
    match feedback {
        PublicKeyBundleFeedback::TrustMember { member_id } => {
            let block = transaction.is_key_fingerprint_blocked(&fingerprint).await;
            let fingerprint_blocked = log_store_failure(block).context(store_access)?;
            ensure!(
                !fingerprint_blocked,
                BlockedTrustSnafu {
                    key_id: MemberKeyId {
                        member_id: member_id.clone(),
                        fingerprint,
                    },
                }
            );
            let record = member_public_keys_record_from_bundle(bundle, member_id);
            let key_id = record.key_id.clone();
            let write = transaction.ensure_member_public_keys(record).await;
            log_store_failure(write).context(store_access)?;
            let write = transaction
                .ensure_member_key_trust_evidence(MemberKeyTrustEvidenceRecord {
                    key_id,
                    evidence_kind: MemberKeyTrustEvidenceKind::LocalExplicitTrust,
                })
                .await;
            log_store_failure(write).context(store_access)
        }
        PublicKeyBundleFeedback::BlockFingerprint => {
            let write = transaction
                .ensure_blocked_key_fingerprint(fingerprint)
                .await;
            log_store_failure(write).context(store_access)
        }
    }
}

/// Build a member-public-keys store record by binding one public bundle to a member.
fn member_public_keys_record_from_bundle(
    bundle: &PublicKeyBundle,
    member_id: MemberIdentity,
) -> MemberPublicKeysRecord {
    let public_keys = bundle.clone().bind_member(member_id);
    MemberPublicKeysRecord::from_public_keys(&public_keys)
}

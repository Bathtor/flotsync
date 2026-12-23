//! Public security-state facade for member-key permission checks.

use crate::api::{
    AuthorityScope,
    CommitStatus,
    ErrorClassification,
    ErrorClassificationSource,
    MemberKeyId,
    MemberKeyTrustEvidenceKind,
    MemberKeyTrustEvidenceRecord,
    MemberKeyTrustEvidenceSet,
    MemberKeyTrustRequirement,
    MemberPublicKeysRecord,
    PermissionDecision,
    PermissionDenialReason,
    ReplicationStore,
    ReplicationStoreReadTransaction,
    ReplicationStoreTransaction,
    StoreError,
    TrustPolicy,
    security::{
        AssessPublicKeyBundleRequest,
        CandidateMemberKeyReport,
        KnownMemberKeyReport,
        KnownMemberKeysFailure,
        KnownMemberKeysReport,
        KnownMemberReport,
        KnownPublicKeyBundleFailure,
        MemberKeyAuthorityReport,
        MemberKeyBindingReport,
        MemberKeyTrustReport,
        PermittedKeySelectionFailure,
        PublicKeyBundleAssessmentFailure,
        PublicKeyBundleAssessmentStorage,
        PublicKeyBundleFeedback,
        PublicKeyBundleFeedbackFailure,
        PublicKeyBundleReport,
        PublicKeyBundleSchemeReport,
        RecordPublicKeyBundleFeedbackRequest,
        StoredPublicKeyMaterialFailure,
        known_member_keys_failure,
        known_public_key_bundle_failure,
        permitted_key_selection_failure,
        public_key_bundle_assessment_failure,
        public_key_bundle_feedback_failure,
        stored_public_key_material_failure,
    },
};
use flotsync_core::MemberIdentity;
use flotsync_security::{KeyFingerprint, PublicKeyBundle, PublicMemberKeys};
use flotsync_utils::BoxFuture;
use futures_util::FutureExt as _;
use snafu::{Location, prelude::*};
use std::{collections::HashSet, sync::Arc};

mod feedback;
mod permissions;
mod reports;

use feedback::{
    ensure_candidate_public_key_bindings,
    ensure_discovery_public_key_binding,
    record_public_key_bundle_feedback_in_transaction,
};
use permissions::{
    request_member_key_permission,
    request_member_key_permission_from_transaction,
    request_stored_member_key_permission_from_transaction,
};
use reports::{
    known_member_keys_report_from_transaction,
    public_key_bundle_report_from_transaction,
};

/// Policy for loading exact member-key public material before a separate authority decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MemberPublicKeyLoadPolicy {
    /// Return stored key material even if the fingerprint is blocked.
    #[allow(
        dead_code,
        reason = "Production signature verification currently rejects blocked keys; tests exercise this policy and future exact-key inspection paths may need it."
    )]
    AllowBlocked,
    /// Reject stored key material when the fingerprint is globally blocked.
    RejectBlocked,
}

impl MemberPublicKeyLoadPolicy {
    /// Return whether this policy rejects globally blocked fingerprints.
    const fn rejects_blocked(self) -> bool {
        matches!(self, Self::RejectBlocked)
    }
}

/// Public security-state facade used by runtime security code.
#[derive(Clone)]
pub(crate) struct SecurityStore {
    store: Arc<dyn ReplicationStore>,
    trust_policy: TrustPolicy,
}

impl SecurityStore {
    /// Build a security facade over one replication store and trust policy.
    #[must_use]
    pub(crate) fn new(store: Arc<dyn ReplicationStore>, trust_policy: TrustPolicy) -> Self {
        Self {
            store,
            trust_policy,
        }
    }

    /// Return the underlying replication store.
    #[must_use]
    pub(crate) fn replication_store(&self) -> &Arc<dyn ReplicationStore> {
        &self.store
    }

    /// Request permission for one exact member-key binding.
    pub(crate) fn request_member_key_permission<'a>(
        &'a self,
        key_id: &'a MemberKeyId,
        authority_scope: AuthorityScope,
    ) -> BoxFuture<'a, Result<PermissionDecision, SecurityStoreError>> {
        async move {
            let mut transaction = self
                .store
                .begin_read_transaction()
                .await
                .context(StoreAccessSnafu)?;
            let decision = request_member_key_permission_from_transaction(
                transaction.as_mut(),
                &self.trust_policy,
                authority_scope,
                key_id,
            )
            .await?;
            transaction.release().await.context(StoreAccessSnafu)?;
            Ok(decision)
        }
        .boxed()
    }

    /// Request permission for one exact member/fingerprint binding.
    pub(crate) fn request_member_key_permission_for<'a>(
        &'a self,
        member_id: &'a MemberIdentity,
        fingerprint: KeyFingerprint,
        authority_scope: AuthorityScope,
    ) -> BoxFuture<'a, Result<PermissionDecision, SecurityStoreError>> {
        async move {
            let key_id = MemberKeyId {
                member_id: member_id.clone(),
                fingerprint,
            };
            self.request_member_key_permission(&key_id, authority_scope)
                .await
        }
        .boxed()
    }

    /// Load this exact member key's public material if it exists and is permitted.
    pub(crate) fn load_member_key_public_keys_if_permitted<'a>(
        &'a self,
        key_id: &'a MemberKeyId,
        authority_scope: AuthorityScope,
    ) -> BoxFuture<'a, Result<PublicMemberKeys, SecurityStoreError>> {
        async move {
            let mut transaction = self
                .store
                .begin_read_transaction()
                .await
                .context(StoreAccessSnafu)?;
            let record = transaction
                .load_member_public_keys(key_id)
                .await
                .context(StoreAccessSnafu)?;
            let Some(record) = record else {
                transaction.release().await.context(StoreAccessSnafu)?;
                return Err(SecurityStoreError::MemberKeyPublicKeysUnavailable {
                    key_id: key_id.clone(),
                    authority_scope,
                    denial_reasons: vec![PermissionDenialReason::MissingKeyMaterial],
                });
            };
            let decision = request_stored_member_key_permission_from_transaction(
                transaction.as_mut(),
                &self.trust_policy,
                authority_scope,
                key_id,
            )
            .await?;
            transaction.release().await.context(StoreAccessSnafu)?;
            decision.ok().map_err(
                |reason| SecurityStoreError::MemberKeyPublicKeysUnavailable {
                    key_id: key_id.clone(),
                    authority_scope,
                    denial_reasons: vec![reason],
                },
            )?;
            Ok(public_keys_from_record(&record)?)
        }
        .boxed()
    }

    /// Load this exact member key's public material.
    pub(crate) fn load_member_key_public_keys<'a>(
        &'a self,
        key_id: &'a MemberKeyId,
        load_policy: MemberPublicKeyLoadPolicy,
    ) -> BoxFuture<'a, Result<PublicMemberKeys, SecurityStoreError>> {
        async move {
            let mut transaction = self
                .store
                .begin_read_transaction()
                .await
                .context(StoreAccessSnafu)?;
            let record = transaction
                .load_member_public_keys(key_id)
                .await
                .context(StoreAccessSnafu)?;
            let Some(record) = record else {
                transaction.release().await.context(StoreAccessSnafu)?;
                return Err(SecurityStoreError::ExactMemberKeyPublicKeysUnavailable {
                    key_id: key_id.clone(),
                    denial_reasons: vec![PermissionDenialReason::MissingKeyMaterial],
                });
            };
            let reject_blocked_fingerprint = if load_policy.rejects_blocked() {
                transaction
                    .is_key_fingerprint_blocked(&key_id.fingerprint)
                    .await
                    .context(StoreAccessSnafu)?
            } else {
                false
            };
            transaction.release().await.context(StoreAccessSnafu)?;
            if reject_blocked_fingerprint {
                return Err(SecurityStoreError::ExactMemberKeyPublicKeysUnavailable {
                    key_id: key_id.clone(),
                    denial_reasons: vec![PermissionDenialReason::FingerprintBlocked],
                });
            }
            Ok(public_keys_from_record(&record)?)
        }
        .boxed()
    }

    /// Load the single permitted public key bundle for one member and authority scope.
    pub(crate) fn load_permitted_member_public_keys<'a>(
        &'a self,
        member_id: &'a MemberIdentity,
        authority_scope: AuthorityScope,
    ) -> BoxFuture<'a, Result<PublicMemberKeys, SecurityStoreError>> {
        async move {
            let mut transaction = self
                .store
                .begin_read_transaction()
                .await
                .context(StoreAccessSnafu)?;
            let records = transaction
                .load_member_public_keys_for_member(member_id)
                .await
                .context(StoreAccessSnafu)?;
            let mut permitted = Vec::new();
            let mut denial_reasons = Vec::new();
            for record in records {
                let decision = request_member_key_permission_from_transaction(
                    transaction.as_mut(),
                    &self.trust_policy,
                    authority_scope,
                    &record.key_id,
                )
                .await?;
                match decision {
                    PermissionDecision::Permit => permitted.push(record),
                    PermissionDecision::Deny(reason) => denial_reasons.push(reason),
                }
            }
            transaction.release().await.context(StoreAccessSnafu)?;
            if permitted.is_empty() {
                if denial_reasons.is_empty() {
                    denial_reasons.push(PermissionDenialReason::MissingKeyMaterial);
                }
                return Err(PermittedKeySelectionFailure::NoPermittedKey {
                    member_id: member_id.clone(),
                    authority_scope,
                    denial_reasons,
                }
                .into());
            }
            if permitted.len() > 1 {
                return Err(
                    permitted_key_selection_failure::AmbiguousPermittedKeysSnafu {
                        member_id: member_id.clone(),
                        authority_scope,
                        permitted_count: permitted.len(),
                    }
                    .build()
                    .into(),
                );
            }
            let record = permitted
                .pop()
                .expect("permitted length is checked to contain exactly one key");
            Ok(public_keys_from_record(&record)?)
        }
        .boxed()
    }

    /// Assess one decoded public key bundle against local trust and block state.
    pub(crate) fn assess_public_key_bundle(
        &self,
        request: AssessPublicKeyBundleRequest,
    ) -> BoxFuture<'_, Result<PublicKeyBundleReport, PublicKeyBundleAssessmentFailure>> {
        use public_key_bundle_assessment_failure::StoreAccessSnafu;

        async move {
            let fingerprint = request.bundle.fingerprint();
            match request.material_storage {
                PublicKeyBundleAssessmentStorage::ReadOnly => {
                    let access = self.store.begin_read_transaction().await;
                    let mut transaction = assessment_store_access(access)?;
                    let report = public_key_bundle_report_from_transaction(
                        transaction.as_mut(),
                        &self.trust_policy,
                        fingerprint,
                        request.candidate_member_ids,
                    )
                    .await?;
                    let release = transaction.release().await;
                    assessment_store_access(release)?;
                    Ok(report)
                }
                PublicKeyBundleAssessmentStorage::StoreCandidateBindings => {
                    let access = self.store.begin_transaction().await;
                    let mut transaction = assessment_store_access(access)?;
                    ensure_candidate_public_key_bindings(
                        transaction.as_mut(),
                        &request.bundle,
                        &request.candidate_member_ids,
                    )
                    .await?;
                    let report = public_key_bundle_report_from_transaction(
                        transaction.as_mut(),
                        &self.trust_policy,
                        fingerprint,
                        request.candidate_member_ids,
                    )
                    .await?;
                    let commit = transaction.commit().await;
                    log_store_failure(commit).context(StoreAccessSnafu {
                        commit_status: CommitStatus::Uncertain,
                    })?;
                    Ok(report)
                }
            }
        }
        .boxed()
    }

    /// Report stored member-key bindings with explicit local trust and fingerprint block status.
    pub(crate) fn known_member_keys_report(
        &self,
    ) -> BoxFuture<'_, Result<KnownMemberKeysReport, KnownMemberKeysFailure>> {
        use known_member_keys_failure::StoreReadSnafu;

        async move {
            let access = self.store.begin_read_transaction().await;
            let mut transaction = log_store_failure(access).context(StoreReadSnafu)?;
            let report = known_member_keys_report_from_transaction(transaction.as_mut())
                .await
                .context(StoreReadSnafu)?;
            let release = transaction.release().await;
            log_store_failure(release).context(StoreReadSnafu)?;
            Ok(report)
        }
        .boxed()
    }

    /// Return the validated bundle for a stored binding, or `None` if the exact binding is absent.
    pub(crate) fn known_public_key_bundle(
        &self,
        key_id: MemberKeyId,
    ) -> BoxFuture<'_, Result<Option<PublicKeyBundle>, KnownPublicKeyBundleFailure>> {
        use known_public_key_bundle_failure::{
            BindingMismatchSnafu,
            InvalidKeyMaterialSnafu,
            StoreReadSnafu,
        };

        async move {
            let access = self.store.begin_read_transaction().await;
            let mut transaction = log_store_failure(access).context(StoreReadSnafu)?;
            let load = transaction.load_member_public_keys(&key_id).await;
            let record = log_store_failure(load).context(StoreReadSnafu)?;
            let release = transaction.release().await;
            log_store_failure(release).context(StoreReadSnafu)?;

            if let Some(record) = record {
                ensure!(
                    record.key_id == key_id,
                    BindingMismatchSnafu {
                        requested: key_id,
                        actual: record.key_id,
                    }
                );
                let keys = decode_stored_public_keys(&record).context(InvalidKeyMaterialSnafu)?;
                Ok(Some(keys.public_key_bundle()))
            } else {
                Ok(None)
            }
        }
        .boxed()
    }

    /// Ensure one directly discovered public-key bundle binding if it is still useful.
    ///
    /// This operation is intentionally transactional: if the exact member/fingerprint binding is
    /// already present, the method leaves the store unchanged and returns success. Otherwise it
    /// records the candidate binding without adding trust evidence. Blocked fingerprints are
    /// rejected.
    pub(crate) fn ensure_discovery_public_key_bundle<'a>(
        &'a self,
        member_id: &'a MemberIdentity,
        bundle: PublicKeyBundle,
    ) -> BoxFuture<'a, Result<(), SecurityStoreError>> {
        async move {
            let mut transaction = self
                .store
                .begin_transaction()
                .await
                .context(StoreAccessSnafu)?;
            ensure_discovery_public_key_binding(transaction.as_mut(), &bundle, member_id.clone())
                .await?;
            transaction.commit().await.context(StoreAccessSnafu)?;
            Ok(())
        }
        .boxed()
    }

    /// Record user/application feedback for one public key bundle.
    pub(crate) fn record_public_key_bundle_feedback(
        &self,
        request: RecordPublicKeyBundleFeedbackRequest,
    ) -> BoxFuture<'_, Result<(), PublicKeyBundleFeedbackFailure>> {
        use public_key_bundle_feedback_failure::StoreAccessSnafu;

        async move {
            let fingerprint = request.bundle.fingerprint();
            let access = self.store.begin_transaction().await;
            let mut transaction = log_store_failure(access).context(StoreAccessSnafu {
                commit_status: CommitStatus::NotAttempted,
            })?;
            record_public_key_bundle_feedback_in_transaction(
                transaction.as_mut(),
                &request.bundle,
                request.feedback,
                fingerprint,
            )
            .await?;
            let commit = transaction.commit().await;
            log_store_failure(commit).context(StoreAccessSnafu {
                commit_status: CommitStatus::Uncertain,
            })
        }
        .boxed()
    }
}

/// Security-store failures raised while loading or authorising public key material.
#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
pub(crate) enum SecurityStoreError {
    /// Replication-store access failed.
    #[snafu(display("Replication-store access failed at {location}: {source}"))]
    StoreAccess {
        source: StoreError,
        #[snafu(implicit)]
        location: Location,
    },
    /// The policy could not select exactly one permitted public key.
    #[snafu(context(false), display("{source}"))]
    PermittedKeySelection {
        source: PermittedKeySelectionFailure,
    },
    /// One exact member key cannot be used for the requested authority.
    #[snafu(display(
        "Member key {key_id:?} cannot be used for {authority_scope:?}: {denial_reasons:?}."
    ))]
    MemberKeyPublicKeysUnavailable {
        key_id: MemberKeyId,
        authority_scope: AuthorityScope,
        denial_reasons: Vec<PermissionDenialReason>,
    },
    /// One exact member key's public material is unavailable.
    #[snafu(display("Member key {key_id:?} public material is unavailable: {denial_reasons:?}."))]
    ExactMemberKeyPublicKeysUnavailable {
        key_id: MemberKeyId,
        denial_reasons: Vec<PermissionDenialReason>,
    },
    /// Stored public key material could not be decoded or verified.
    #[snafu(context(false), display("{source}"))]
    InvalidKeyMaterial {
        source: PublicKeyBundleAssessmentFailure,
    },
}

impl ErrorClassificationSource for SecurityStoreError {
    fn error_classification(&self) -> Option<ErrorClassification> {
        match self {
            Self::StoreAccess { source, .. } => source.error_classification(),
            Self::PermittedKeySelection { .. }
            | Self::MemberKeyPublicKeysUnavailable { .. }
            | Self::ExactMemberKeyPublicKeysUnavailable { .. }
            | Self::InvalidKeyMaterial { .. } => None,
        }
    }
}

/// Decode and validate the stored key material using the assessment failure type.
fn public_keys_from_record(
    record: &MemberPublicKeysRecord,
) -> Result<PublicMemberKeys, PublicKeyBundleAssessmentFailure> {
    decode_stored_public_keys(record).map_err(PublicKeyBundleAssessmentFailure::from)
}

/// Decode one public key record and confirm it derives the fingerprint in its binding.
fn decode_stored_public_keys(
    record: &MemberPublicKeysRecord,
) -> Result<PublicMemberKeys, StoredPublicKeyMaterialFailure> {
    use stored_public_key_material_failure::{FingerprintMismatchSnafu, InvalidKeyEncodingSnafu};

    let public_keys = PublicMemberKeys::from_key_bytes(
        record.key_id.member_id.clone(),
        record.signing_public_key.as_ref(),
        record.encryption_public_key.as_ref(),
    )
    .with_context(|_| InvalidKeyEncodingSnafu {
        key_id: record.key_id.clone(),
    })?;
    let actual = public_keys.fingerprint();
    ensure!(
        actual == record.key_id.fingerprint,
        FingerprintMismatchSnafu {
            key_id: record.key_id.clone(),
            actual,
        }
    );
    Ok(public_keys)
}

/// Log a key-management store failure at its call site before exposing its source.
#[track_caller]
fn log_store_failure<T>(result: Result<T, StoreError>) -> Result<T, StoreError> {
    let location = snafu::location!();
    result.inspect_err(|source| log::warn!("Key store access failed at {location}: {source}"))
}

/// Convert a store failure in either assessment mode before any commit attempt.
#[track_caller]
fn assessment_store_access<T>(
    result: Result<T, StoreError>,
) -> Result<T, PublicKeyBundleAssessmentFailure> {
    use public_key_bundle_assessment_failure::StoreAccessSnafu;

    log_store_failure(result).context(StoreAccessSnafu {
        commit_status: CommitStatus::NotAttempted,
    })
}

#[cfg(test)]
mod tests;

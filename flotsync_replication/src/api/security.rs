//! Application-facing security assessment and feedback API types.

use crate::api::{
    ApiError,
    AuthorityScope,
    CommitStatus,
    ErrorClass,
    ErrorClassification,
    ErrorClassificationSource,
    ErrorOperation,
    ErrorResolution,
    ErrorScope,
    MemberKeyId,
    MemberKeyTrustEvidenceKind,
    MemberKeyTrustEvidenceSet,
    PermissionDecision,
    PermissionDenialReason,
    StoreError,
};
use flotsync_core::MemberIdentity;
use flotsync_security::{KeyFingerprint, PublicKeyBundle, SecurityError};
use snafu::{Location, Snafu};
use std::{collections::HashSet, fmt};

/// Reports a failure to read known member keys.
pub type KnownMemberKeysError = ApiError<KnownMemberKeysFailure>;
/// Reports a failure to read a public key bundle for an exact member-key binding.
pub type KnownPublicKeyBundleError = ApiError<KnownPublicKeyBundleFailure>;
/// Reports a failure to assess a public key bundle.
pub type PublicKeyBundleAssessmentError = ApiError<PublicKeyBundleAssessmentFailure>;
/// Reports a failure to record public key bundle feedback.
pub type PublicKeyBundleFeedbackError = ApiError<PublicKeyBundleFeedbackFailure>;

/// Describes why the known member keys report could not be read.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum KnownMemberKeysFailure {
    /// Opening, reading or releasing the read transaction failed.
    #[snafu(display("Could not read known member keys: {source}"))]
    StoreRead { source: StoreError },
}

impl ErrorClassificationSource for KnownMemberKeysFailure {
    fn error_classification(&self) -> Option<ErrorClassification> {
        let Self::StoreRead { source } = self;
        Some(key_store_classification(source, CommitStatus::NotAttempted))
    }
}

/// Describes why the public key bundle for an exact member-key binding could not be read.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum KnownPublicKeyBundleFailure {
    /// Opening, reading or releasing the read transaction failed.
    #[snafu(display("Could not read the known public key bundle at {location}: {source}"))]
    StoreRead {
        /// Describes the store failure and its recovery advice.
        source: StoreError,
        /// Identifies the transaction call that reported the failure.
        #[snafu(implicit)]
        location: Location,
    },
    /// The store returned a different binding from the one requested.
    #[snafu(display(
        "Requested public keys for {requested:?}, but the store returned {actual:?} at {location}."
    ))]
    BindingMismatch {
        /// Identifies the member and fingerprint supplied by the caller.
        requested: MemberKeyId,
        /// Identifies the binding returned by the store.
        actual: MemberKeyId,
        /// Identifies where the returned binding was checked.
        #[snafu(implicit)]
        location: Location,
    },
    /// The returned binding's key material failed decoding or fingerprint validation.
    #[snafu(display("{source}"))]
    InvalidKeyMaterial {
        /// Describes how the stored key material failed validation.
        source: StoredPublicKeyMaterialFailure,
    },
}

impl ErrorClassificationSource for KnownPublicKeyBundleFailure {
    fn error_classification(&self) -> Option<ErrorClassification> {
        let classification = match self {
            Self::StoreRead { source, .. } => {
                key_store_classification(source, CommitStatus::NotAttempted)
            }
            Self::BindingMismatch { .. } | Self::InvalidKeyMaterial { .. } => INVALID_KEY_DATA,
        };
        Some(classification)
    }
}

/// Describes the store or stored material problem that prevented public key bundle assessment.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum PublicKeyBundleAssessmentFailure {
    /// A store operation failed.
    #[snafu(display("Key assessment store access failed ({commit_status}): {source}"))]
    StoreAccess {
        /// Records whether the candidate bindings may have been committed.
        commit_status: CommitStatus,
        source: StoreError,
    },
    /// The stored public key bytes could not be decoded.
    #[snafu(display("Stored public keys for {key_id:?} could not be decoded: {source}"))]
    InvalidKeyEncoding {
        key_id: MemberKeyId,
        source: SecurityError,
    },
    /// The stored public keys derive a different fingerprint from the stored binding.
    #[snafu(display("Stored public keys for {key_id:?} derived fingerprint {actual}."))]
    FingerprintMismatch {
        key_id: MemberKeyId,
        actual: KeyFingerprint,
    },
}

impl ErrorClassificationSource for PublicKeyBundleAssessmentFailure {
    fn error_classification(&self) -> Option<ErrorClassification> {
        let classification = match self {
            Self::StoreAccess {
                commit_status,
                source,
            } => key_store_classification(source, *commit_status),
            Self::InvalidKeyEncoding { .. } | Self::FingerprintMismatch { .. } => INVALID_KEY_DATA,
        };
        Some(classification)
    }
}

/// Identifies a policy refusal or transaction failure while recording key feedback.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum PublicKeyBundleFeedbackFailure {
    /// The bundle's fingerprint is globally blocked and cannot be trusted for this member.
    #[snafu(display("Cannot trust {key_id:?} because its fingerprint is globally blocked."))]
    BlockedTrust { key_id: MemberKeyId },
    /// A store operation failed.
    #[snafu(display("Key feedback store access failed ({commit_status}): {source}"))]
    StoreAccess {
        /// Records whether the feedback may have been committed.
        commit_status: CommitStatus,
        source: StoreError,
    },
}

impl ErrorClassificationSource for PublicKeyBundleFeedbackFailure {
    fn error_classification(&self) -> Option<ErrorClassification> {
        let classification = match self {
            Self::BlockedTrust { .. } => KEY_MANAGEMENT
                .with_scope(ErrorScope::Record)
                .with_class(ErrorClass::ConflictingState)
                .with_resolution(ErrorResolution::Reconcile),
            Self::StoreAccess {
                commit_status,
                source,
            } => key_store_classification(source, *commit_status),
        };
        Some(classification)
    }
}

/// Describes why the security policy could not select exactly one key for a member.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum PermittedKeySelectionFailure {
    /// No observed key had permission for the requested authority.
    #[snafu(display(
        "No public keys for member {member_id} have {authority_scope:?} permission: {denial_reasons:?}."
    ))]
    NoPermittedKey {
        /// The member whose keys were evaluated.
        member_id: MemberIdentity,
        /// The authority the selected key would have been used for.
        authority_scope: AuthorityScope,
        /// The policy refusals, or missing material if there were no stored keys.
        denial_reasons: Vec<PermissionDenialReason>,
    },
    /// Multiple observed keys had permission where exactly one was required.
    #[snafu(display(
        "{permitted_count} public keys for member {member_id} have {authority_scope:?} permission."
    ))]
    AmbiguousPermittedKeys {
        /// The member whose keys were evaluated.
        member_id: MemberIdentity,
        /// The authority for which multiple keys are permitted.
        authority_scope: AuthorityScope,
        /// The number of keys the policy permitted for this authority.
        permitted_count: usize,
    },
}

/// Reports stored member-key bindings with explicit local trust and fingerprint block status.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KnownMemberKeysReport {
    /// Members with stored public key bindings.
    pub members: Vec<KnownMemberReport>,
}

impl fmt::Display for KnownMemberKeysReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "Known member keys")?;
        if self.members.is_empty() {
            return write!(f, "known members: none");
        }
        for member in &self.members {
            writeln!(f, "member: {}", member.member_id)?;
            for binding in &member.keys {
                writeln!(
                    f,
                    "  - fingerprint: {}; {}; globally blocked: {}",
                    binding.fingerprint,
                    binding.trust,
                    yes_no(binding.globally_blocked)
                )?;
            }
        }
        Ok(())
    }
}

/// Stored key bindings known for one member identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KnownMemberReport {
    /// Member identity attached to all reported key bindings.
    pub member_id: MemberIdentity,
    /// Stored key bindings for this member.
    pub keys: Vec<KnownMemberKeyReport>,
}

/// Reports one stored key fingerprint and the local state of its binding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KnownMemberKeyReport {
    /// Identifies the public key material for this binding.
    pub fingerprint: KeyFingerprint,
    /// Indicates whether the local fingerprint block list includes this fingerprint.
    ///
    /// The block applies to every binding with this fingerprint.
    pub globally_blocked: bool,
    /// Summarises explicit local trust for this exact binding independently of the block status.
    pub trust: MemberKeyTrustReport,
}

/// Request to assess one decoded public key bundle against local security state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AssessPublicKeyBundleRequest {
    /// Identity-free public key material to assess.
    pub bundle: PublicKeyBundle,
    /// Unique candidate identities the application is considering for this bundle.
    pub candidate_member_ids: HashSet<MemberIdentity>,
    /// Whether assessment may store observed key material before reporting.
    pub material_storage: PublicKeyBundleAssessmentStorage,
}

/// Storage side-effect allowed while assessing a public key bundle.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PublicKeyBundleAssessmentStorage {
    /// Assess against current state without writing key material, trust, or blocks.
    ReadOnly,
    /// Store the bundle as observed public key material for every candidate member.
    ///
    /// This does not record trust evidence. It only makes the exact candidate
    /// bindings available to authority scopes whose policy permits stored public
    /// key material without explicit local trust.
    StoreCandidateBindings,
}

/// Security report for one identity-free public key bundle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicKeyBundleReport {
    /// Fingerprint derived from the bundle's semantic key material.
    pub fingerprint: KeyFingerprint,
    /// Cryptographic schemes validated while decoding the bundle.
    pub schemes: PublicKeyBundleSchemeReport,
    /// Whether this fingerprint is globally blocked in the local store.
    pub globally_blocked: bool,
    /// Stored member-key bindings that already use this fingerprint.
    pub known_bindings: Vec<MemberKeyBindingReport>,
    /// Reports for identities supplied by the application as possible owners.
    pub candidate_members: Vec<CandidateMemberKeyReport>,
}

impl fmt::Display for PublicKeyBundleReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "Public key bundle report")?;
        writeln!(f, "fingerprint: {}", self.fingerprint)?;
        writeln!(f, "schemes: {}", self.schemes)?;
        writeln!(f, "globally blocked: {}", yes_no(self.globally_blocked))?;
        if self.known_bindings.is_empty() {
            writeln!(f, "known bindings: none")?;
        } else {
            writeln!(f, "known bindings:")?;
            for binding in &self.known_bindings {
                writeln!(f, "  - {binding}")?;
            }
        }
        if self.candidate_members.is_empty() {
            write!(f, "candidate members: none")?;
        } else {
            writeln!(f, "candidate members:")?;
            for (index, candidate) in self.candidate_members.iter().enumerate() {
                if index + 1 == self.candidate_members.len() {
                    write!(f, "  - {candidate}")?;
                } else {
                    writeln!(f, "  - {candidate}")?;
                }
            }
        }
        Ok(())
    }
}

/// Cryptographic scheme summary for a decoded public key bundle.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PublicKeyBundleSchemeReport {
    /// Signing key scheme carried by the bundle's `signing_key` field.
    pub signing: PublicKeyBundleSigningScheme,
    /// Encryption key scheme carried by the bundle's `encryption_key` field.
    pub encryption: PublicKeyBundleEncryptionScheme,
}

impl PublicKeyBundleSchemeReport {
    /// Scheme report for the currently supported public key bundle cryptography.
    pub const SUPPORTED: Self = Self {
        signing: PublicKeyBundleSigningScheme::Ed25519,
        encryption: PublicKeyBundleEncryptionScheme::X25519Hpke,
    };
}

impl fmt::Display for PublicKeyBundleSchemeReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "signing: {}, encryption: {}",
            self.signing, self.encryption
        )
    }
}

/// Supported public signing key schemes for bundle reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PublicKeyBundleSigningScheme {
    /// Ed25519 signing key used for Ed25519ph signatures.
    Ed25519,
}

impl fmt::Display for PublicKeyBundleSigningScheme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Ed25519 => f.write_str("Ed25519"),
        }
    }
}

/// Supported public encryption key schemes for bundle reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PublicKeyBundleEncryptionScheme {
    /// X25519 HPKE KEM public key.
    X25519Hpke,
}

impl fmt::Display for PublicKeyBundleEncryptionScheme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::X25519Hpke => f.write_str("X25519 HPKE"),
        }
    }
}

/// Local report for one exact stored member-key binding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemberKeyBindingReport {
    /// Exact member identity plus public-key fingerprint.
    pub key_id: MemberKeyId,
    /// Trust evidence summary for this exact binding.
    pub trust: MemberKeyTrustReport,
    /// Authority decisions derived from current local policy and block state.
    pub authority: Vec<MemberKeyAuthorityReport>,
}

impl fmt::Display for MemberKeyBindingReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "member: {}, fingerprint: {}, trust: {}, authority: ",
            self.key_id.member_id, self.key_id.fingerprint, self.trust
        )?;
        if self.authority.is_empty() {
            f.write_str("none")
        } else {
            for (index, authority) in self.authority.iter().enumerate() {
                if index > 0 {
                    f.write_str(", ")?;
                }
                write!(f, "{authority}")?;
            }
            Ok(())
        }
    }
}

/// Assessment report for one candidate identity supplied by an application.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CandidateMemberKeyReport {
    /// Candidate identity being assessed.
    pub member_id: MemberIdentity,
    /// Existing exact binding report for this bundle, if already known.
    pub binding_for_bundle: Option<MemberKeyBindingReport>,
    /// Other fingerprints already known locally for this candidate identity.
    pub other_known_fingerprints: Vec<KeyFingerprint>,
}

impl fmt::Display for CandidateMemberKeyReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "member: {}", self.member_id)?;
        match &self.binding_for_bundle {
            Some(binding) => write!(f, "; binding for bundle: {binding}")?,
            None => f.write_str("; binding for bundle: none")?,
        }
        f.write_str("; other known fingerprints: ")?;
        if self.other_known_fingerprints.is_empty() {
            f.write_str("none")
        } else {
            for (index, fingerprint) in self.other_known_fingerprints.iter().enumerate() {
                if index > 0 {
                    f.write_str(", ")?;
                }
                write!(f, "{fingerprint}")?;
            }
            Ok(())
        }
    }
}

/// Local trust evidence summary for one exact member-key binding.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct MemberKeyTrustReport {
    /// Whether local trust has been explicitly recorded for this exact binding.
    pub has_local_explicit_trust: bool,
}

impl From<MemberKeyTrustEvidenceSet> for MemberKeyTrustReport {
    fn from(evidence: MemberKeyTrustEvidenceSet) -> Self {
        Self {
            has_local_explicit_trust: evidence
                .contains(MemberKeyTrustEvidenceKind::LocalExplicitTrust),
        }
    }
}

impl fmt::Display for MemberKeyTrustReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "local explicit trust: {}",
            yes_no(self.has_local_explicit_trust)
        )
    }
}

/// Authority decision for one exact member-key binding and scope.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct MemberKeyAuthorityReport {
    /// Authority scope that was evaluated.
    pub scope: AuthorityScope,
    /// Permission decision derived from local policy, trust evidence, and block state.
    pub decision: PermissionDecision,
}

impl fmt::Display for MemberKeyAuthorityReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}={}", self.scope, self.decision)
    }
}

/// Request to record user/application feedback for one public key bundle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordPublicKeyBundleFeedbackRequest {
    /// Identity-free public key material the feedback applies to.
    pub bundle: PublicKeyBundle,
    /// Feedback to persist.
    pub feedback: PublicKeyBundleFeedback,
}

/// Persistable feedback for one public key bundle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PublicKeyBundleFeedback {
    /// Trust this bundle for the supplied explicit member identity.
    TrustMember { member_id: MemberIdentity },
    /// Block this key material globally by fingerprint so it is never trusted.
    BlockFingerprint,
}

/// Describes invalid public key material in a stored member-key binding.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum StoredPublicKeyMaterialFailure {
    /// The store's public key bytes could not be decoded.
    #[snafu(display(
        "Stored public keys for {key_id:?} could not be decoded at {location}: {source}"
    ))]
    InvalidKeyEncoding {
        /// Identifies the binding with invalid key bytes.
        key_id: MemberKeyId,
        /// Explains why the public key bytes could not be decoded.
        source: SecurityError,
        /// Identifies where decoding the stored material failed.
        #[snafu(implicit)]
        location: Location,
    },
    /// The decoded public keys derived a fingerprint different from the one in their binding.
    #[snafu(display(
        "Stored public keys for {key_id:?} derived fingerprint {actual} at {location}."
    ))]
    FingerprintMismatch {
        /// Identifies the stored binding, including its recorded fingerprint.
        key_id: MemberKeyId,
        /// Records the fingerprint derived from the stored keys.
        actual: KeyFingerprint,
        /// Identifies where the derived fingerprint was checked.
        #[snafu(implicit)]
        location: Location,
    },
}

impl From<StoredPublicKeyMaterialFailure> for PublicKeyBundleAssessmentFailure {
    fn from(error: StoredPublicKeyMaterialFailure) -> Self {
        match error {
            StoredPublicKeyMaterialFailure::InvalidKeyEncoding { key_id, source, .. } => {
                Self::InvalidKeyEncoding { key_id, source }
            }
            StoredPublicKeyMaterialFailure::FingerprintMismatch { key_id, actual, .. } => {
                Self::FingerprintMismatch { key_id, actual }
            }
        }
    }
}

fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

/// Classifies a key-management failure whose request may have taken effect.
pub(crate) const RECONCILE_KEY_REQUEST: ErrorClassification = KEY_MANAGEMENT
    .with_scope(ErrorScope::Request)
    .with_resolution(ErrorResolution::Reconcile);

const KEY_MANAGEMENT: ErrorClassification =
    ErrorClassification::UNKNOWN.with_operation(ErrorOperation::ManagePublicKeys);

const INVALID_KEY_DATA: ErrorClassification = KEY_MANAGEMENT
    .with_scope(ErrorScope::Record)
    .with_class(ErrorClass::InvalidData)
    .with_resolution(ErrorResolution::Repair);

/// Preserves store recovery advice until commit is attempted, then requires reconciliation.
const fn key_store_classification(
    source: &StoreError,
    commit_status: CommitStatus,
) -> ErrorClassification {
    let classification = source.classification();
    match commit_status {
        CommitStatus::NotAttempted => {
            classification.with_operation(ErrorOperation::ManagePublicKeys)
        }
        CommitStatus::Uncertain => RECONCILE_KEY_REQUEST.with_class(classification.class),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::{PermissionDecision, PermissionDenialReason};

    #[test]
    fn known_member_keys_report_display_groups_bindings_by_member() {
        let member_id = MemberIdentity::from_array(["display", "alice"]);
        let other_member_id = MemberIdentity::from_array(["display", "bob"]);
        let trusted_fingerprint = KeyFingerprint::from_bytes([3; 32]);
        let observed_fingerprint = KeyFingerprint::from_bytes([4; 32]);
        let report = KnownMemberKeysReport {
            members: vec![
                KnownMemberReport {
                    member_id: member_id.clone(),
                    keys: vec![
                        KnownMemberKeyReport {
                            fingerprint: trusted_fingerprint,
                            globally_blocked: true,
                            trust: MemberKeyTrustReport {
                                has_local_explicit_trust: true,
                            },
                        },
                        KnownMemberKeyReport {
                            fingerprint: observed_fingerprint,
                            globally_blocked: false,
                            trust: MemberKeyTrustReport {
                                has_local_explicit_trust: false,
                            },
                        },
                    ],
                },
                KnownMemberReport {
                    member_id: other_member_id.clone(),
                    keys: vec![KnownMemberKeyReport {
                        fingerprint: trusted_fingerprint,
                        globally_blocked: true,
                        trust: MemberKeyTrustReport {
                            has_local_explicit_trust: false,
                        },
                    }],
                },
            ],
        };

        let output = report.to_string();
        let expected = indoc::formatdoc! {
            "Known member keys
            member: {member_id}
              - fingerprint: {trusted_fingerprint}; local explicit trust: yes; globally blocked: yes
              - fingerprint: {observed_fingerprint}; local explicit trust: no; globally blocked: no
            member: {other_member_id}
              - fingerprint: {trusted_fingerprint}; local explicit trust: no; globally blocked: yes
            "
        };

        assert_eq!(output, expected);
    }

    #[test]
    fn empty_known_member_keys_report_names_empty_state() {
        assert_eq!(
            KnownMemberKeysReport::default().to_string(),
            "Known member keys\nknown members: none"
        );
    }

    #[test]
    fn member_key_trust_report_converts_stored_evidence() {
        let absent = MemberKeyTrustReport::from(MemberKeyTrustEvidenceSet::empty());
        let mut evidence = MemberKeyTrustEvidenceSet::empty();
        evidence.insert(MemberKeyTrustEvidenceKind::LocalExplicitTrust);
        let present = MemberKeyTrustReport::from(evidence);

        assert!(!absent.has_local_explicit_trust);
        assert!(present.has_local_explicit_trust);
    }

    #[test]
    fn public_key_bundle_report_display_includes_cli_summary() {
        let fingerprint = KeyFingerprint::from_bytes([7; 32]);
        let other_fingerprint = KeyFingerprint::from_bytes([9; 32]);
        let key_id = MemberKeyId {
            member_id: MemberIdentity::from_array(["display", "alice"]),
            fingerprint,
        };
        let binding = MemberKeyBindingReport {
            key_id,
            trust: MemberKeyTrustReport {
                has_local_explicit_trust: true,
            },
            authority: vec![
                MemberKeyAuthorityReport {
                    scope: AuthorityScope::ReplicationRuntime,
                    decision: PermissionDecision::Permit,
                },
                MemberKeyAuthorityReport {
                    scope: AuthorityScope::BootstrapActivation,
                    decision: PermissionDecision::Deny(
                        PermissionDenialReason::MissingTrustEvidence,
                    ),
                },
                MemberKeyAuthorityReport {
                    scope: AuthorityScope::MemberRoutePublication,
                    decision: PermissionDecision::Permit,
                },
            ],
        };
        let report = PublicKeyBundleReport {
            fingerprint,
            schemes: PublicKeyBundleSchemeReport::SUPPORTED,
            globally_blocked: false,
            known_bindings: vec![binding.clone()],
            candidate_members: vec![CandidateMemberKeyReport {
                member_id: MemberIdentity::from_array(["display", "alice"]),
                binding_for_bundle: Some(binding),
                other_known_fingerprints: vec![other_fingerprint],
            }],
        };

        let display = report.to_string();

        assert!(display.contains("Public key bundle report"));
        assert!(display.contains("schemes: signing: Ed25519, encryption: X25519 HPKE"));
        assert!(display.contains("globally blocked: no"));
        assert!(display.contains("replication runtime=permit"));
        assert!(display.contains("bootstrap activation=deny (missing trust evidence)"));
        assert!(display.contains("member route publication=permit"));
        assert!(display.contains("other known fingerprints:"));
    }

    #[test]
    fn empty_public_key_bundle_report_display_names_empty_sections() {
        let report = PublicKeyBundleReport {
            fingerprint: KeyFingerprint::from_bytes([11; 32]),
            schemes: PublicKeyBundleSchemeReport::SUPPORTED,
            globally_blocked: true,
            known_bindings: Vec::new(),
            candidate_members: Vec::new(),
        };

        let display = report.to_string();

        assert!(display.contains("globally blocked: yes"));
        assert!(display.contains("known bindings: none"));
        assert!(display.contains("candidate members: none"));
    }
}

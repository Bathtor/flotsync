//! Group, pending-group, invitation, and lifecycle API types.

use super::{load_security_error::LocalStoreSecretSnafu, *};
use crate::delivery::reliable_delivery::ReliableDeliveryBatchError;
use flotsync_utils::FutureResult;
use std::convert::Infallible;

/// Default maximum number of rows emitted in one startup synchronisation batch.
pub const DEFAULT_APPLICATION_SYNCHRONISATION_BATCH_SIZE: NonZeroUsize =
    NonZeroUsize::new(128).expect("the default synchronisation batch size is non-zero");

/// Policy decision for one invitation or migration classification.
///
/// The enum order is the restrictiveness order: automatic acceptance is the
/// least restrictive outcome, and automatic rejection is the most restrictive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PolicyDecision {
    /// Accept automatically after validation succeeds.
    AutoAccept,
    /// Forward to the application listener for an explicit decision.
    AskListener,
    /// Reject automatically after validation succeeds.
    AutoReject,
}

impl PolicyDecision {
    /// Return the more restrictive of two policy decisions.
    #[must_use]
    pub fn most_restrictive(self, other: Self) -> Self {
        self.max(other)
    }
}

/// Policy for handling group invitations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupInvitationPolicy {
    /// Applied to ordinary group invitations.
    pub creation: PolicyDecision,
    /// Applied when this member is added through a migration and receives the
    /// new group as an invitation rather than as an old-group proposal.
    pub migration_added_member: PolicyDecision,
}

impl Default for GroupInvitationPolicy {
    fn default() -> Self {
        Self {
            creation: PolicyDecision::AskListener,
            migration_added_member: PolicyDecision::AskListener,
        }
    }
}

/// This policy determines how the runtime handles group migration proposals.
///
/// Every migration creates a new group key epoch. When evaluating a proposal,
/// the runtime takes the most restrictive decision among `epoch_change` and
/// the policies for any top-level member additions and removals.
///
/// For example, if `epoch_change` is [`PolicyDecision::AskListener`] and
/// `member_added` is [`PolicyDecision::AutoAccept`], the policy still yields
/// `AskListener` for a proposal that adds members without removing any.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GroupMigrationPolicy {
    /// This decision applies to every proposal, including when membership is unchanged.
    pub epoch_change: PolicyDecision,
    /// This decision also applies when the proposal adds at least one top-level member.
    pub member_added: PolicyDecision,
    /// Reserved for classifying a new device under an existing top-level member.
    pub member_device_added: PolicyDecision,
    /// This decision also applies when the proposal removes at least one top-level member.
    pub member_removed: PolicyDecision,
    /// Reserved for classifying removal of a device under an existing member.
    pub member_device_removed: PolicyDecision,
    /// Reserved for a future flow that informs a removed local member.
    ///
    /// A migration proposal delivered to this runtime must include its local
    /// member in the proposed group.
    pub local_member_removed: PolicyDecision,
}

impl Default for GroupMigrationPolicy {
    fn default() -> Self {
        Self {
            epoch_change: PolicyDecision::AutoAccept,
            member_added: PolicyDecision::AskListener,
            member_device_added: PolicyDecision::AutoAccept,
            member_removed: PolicyDecision::AskListener,
            member_device_removed: PolicyDecision::AutoAccept,
            local_member_removed: PolicyDecision::AskListener,
        }
    }
}

/// Local access policy after a future standalone group-close signal.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum GroupClosePolicy {
    /// Keep local external access unchanged and only record/observe the signal.
    ObserveOnly,
    /// Reject new external writes while keeping external reads available.
    #[default]
    CloseLocalWrites,
    /// Reject external reads and writes.
    ///
    /// Runtime internals may still read stored updates or snapshots for
    /// activation, catch-up, or diagnostics.
    CloseReadsAndWrites,
}

/// Runtime configuration passed during `load`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicationConfig {
    /// Policy used to derive runtime permissions from stored trust evidence.
    pub trust_policy: TrustPolicy,
    /// Policy for handling group invitations.
    pub group_invitation_policy: GroupInvitationPolicy,
    /// Policy for handling group membership migration proposals.
    pub group_migration_policy: GroupMigrationPolicy,
    /// Local access policy reserved for the future standalone group-close flow.
    pub group_close_policy: GroupClosePolicy,
    /// Maximum number of rows emitted in one application startup synchronisation batch.
    pub application_synchronisation_batch_size: NonZeroUsize,
}

impl Default for ReplicationConfig {
    fn default() -> Self {
        Self {
            trust_policy: TrustPolicy::default(),
            group_invitation_policy: GroupInvitationPolicy::default(),
            group_migration_policy: GroupMigrationPolicy::default(),
            group_close_policy: GroupClosePolicy::default(),
            application_synchronisation_batch_size: DEFAULT_APPLICATION_SYNCHRONISATION_BATCH_SIZE,
        }
    }
}

/// Device-local security input required while loading one replication runtime.
///
/// This value is intentionally separate from [`ReplicationConfig`]: it carries
/// secret-bearing key material for the current process/device, while
/// `ReplicationConfig` contains cloneable policy knobs that are safe to compare
/// and log normally.
#[derive(Clone, Debug)]
pub struct ReplicationSecuritySecrets {
    store_secret_key_id: StoreSecretKeyId,
    store_secret_key: Arc<StoreSecretKey>,
}

impl ReplicationSecuritySecrets {
    /// Load the existing device-local store secret for an application/profile.
    ///
    /// The profile is scoped by application id, not by member identity. This
    /// keeps the API ready for stores that host multiple local identities under
    /// the same encrypted-store secret.
    ///
    /// # Errors
    ///
    /// Returns [`LoadSecurityError::LocalStoreSecret`] if the local secret slot
    /// is missing, inaccessible, or malformed.
    pub fn load_local(
        application_id: &ApplicationId,
        profile: &LocalStoreSecretProfile,
    ) -> Result<Self, LoadSecurityError> {
        let secret =
            load_local_store_secret(application_id, profile).context(LocalStoreSecretSnafu)?;
        Ok(Self::from_loaded_local_store_secret(secret))
    }

    /// Load or first-run initialise the device-local store secret.
    ///
    /// # Errors
    ///
    /// Returns [`LoadSecurityError::LocalStoreSecret`] if the local secret slot
    /// cannot be loaded or created.
    pub fn load_or_create_local(
        application_id: &ApplicationId,
        profile: &LocalStoreSecretProfile,
    ) -> Result<Self, LoadSecurityError> {
        let secret = load_or_create_local_store_secret(application_id, profile)
            .context(LocalStoreSecretSnafu)?;
        Ok(Self::from_loaded_local_store_secret(secret))
    }

    /// Build runtime security input from caller-managed store-secret material.
    ///
    /// This bypasses the platform local-secret store. Prefer
    /// [`Self::load_or_create_local`] unless the caller intentionally manages
    /// the local store secret through another mechanism.
    ///
    /// TODO(flotsync-lsi8): Re-evaluate or remove this escape hatch once
    /// headless local store-secret backends can provide managed secrets.
    #[doc(hidden)]
    #[must_use]
    pub fn from_unmanaged_store_secret(
        store_secret_key_id: StoreSecretKeyId,
        store_secret_key: StoreSecretKey,
    ) -> Self {
        Self {
            store_secret_key_id,
            store_secret_key: Arc::new(store_secret_key),
        }
    }

    /// Build runtime security input from a shared store-secret key handle.
    ///
    /// This is intentionally test-support only: some security validation tests
    /// need to construct deliberately mismatched or malformed key inputs.
    #[must_use]
    #[cfg(any(test, feature = "test-support"))]
    pub fn new(
        store_secret_key_id: StoreSecretKeyId,
        store_secret_key: Arc<StoreSecretKey>,
    ) -> Self {
        Self {
            store_secret_key_id,
            store_secret_key,
        }
    }

    fn from_loaded_local_store_secret(secret: flotsync_security::LoadedLocalStoreSecret) -> Self {
        let (key_id, store_secret_key) = secret.into_parts();
        Self {
            store_secret_key_id: key_id,
            store_secret_key: Arc::new(store_secret_key),
        }
    }

    /// Return the generated store-secret key id expected by encrypted cells.
    #[must_use]
    pub fn store_secret_key_id(&self) -> &StoreSecretKeyId {
        &self.store_secret_key_id
    }

    /// Return the shared store-secret key handle for internal runtime security loading.
    pub(crate) fn store_secret_key(&self) -> &Arc<StoreSecretKey> {
        &self.store_secret_key
    }
}

/// Requested name handling for a membership-change successor group.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum GroupNameUpdate {
    /// Create the successor without a name.
    Clear,
    /// Reuse the current group's name.
    #[default]
    Inherit,
    /// Replace the current name with a value the local API will trim and validate.
    Set(String),
}

/// Request to create a new replication group.
///
/// The default request has no members and must be completed before submission.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct CreateGroupRequest {
    /// Optional display name supplied by the caller.
    ///
    /// The local API trims a present value and rejects it if the result is
    /// empty. Absence creates an unnamed group.
    pub group_name: Option<String>,
    /// Optional user-facing invitation message carried verbatim, including an empty value.
    ///
    /// There is no message when the field is absent. The runtime discards the message after activation.
    pub message: Option<String>,
    /// This lists the requested members and must include the local creator.
    pub members: Vec<MemberIdentity>,
    /// Dataset schemas fixed for the lifetime of the new group.
    pub group_schema: GroupSchema,
}

impl fmt::Debug for CreateGroupRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreateGroupRequest")
            .field("group_name", &self.group_name)
            .field("message", &self.message)
            .field("members", &self.members)
            .field("group_schema", &self.group_schema)
            .finish()
    }
}

/// Request to change membership of an existing group.
///
/// The default request targets [`GroupId::NIL`] and must be completed before
/// submission. Its successor-name behaviour defaults to inheritance.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChangeGroupMembershipRequest {
    pub group_id: GroupId,
    pub add_members: HashSet<MemberIdentity>,
    pub remove_members: HashSet<MemberIdentity>,
    /// Name handling for the successor group.
    pub group_name: GroupNameUpdate,
    /// Optional successor invitation/proposal message carried verbatim, including an empty value.
    ///
    /// Messages are not inherited and are discarded after activation.
    pub message: Option<String>,
}

impl Default for ChangeGroupMembershipRequest {
    fn default() -> Self {
        Self {
            group_id: GroupId::NIL,
            add_members: HashSet::new(),
            remove_members: HashSet::new(),
            group_name: GroupNameUpdate::default(),
            message: None,
        }
    }
}

/// Successful local publication, including acceptance of any required listener handoff.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublishReceipt {
    /// Identity of the replication update committed to the local store.
    pub update_id: UpdateId,
    /// The request's read position advanced by the committed update.
    pub read_token: GroupReadToken,
}

/// Source that explains why a group invitation was received.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum GroupInvitationSource {
    /// Ordinary group creation or invitation into an existing group.
    Creation,
    /// The local member is joining the new group as part of a migration.
    Migration { migration_id: MigrationId },
}

/// Invitation details surfaced when group-invitation policy requires listener mediation.
#[derive(Clone, PartialEq, Eq)]
pub struct GroupInvitation {
    /// Group the recipient is being invited to activate.
    pub group_id: GroupId,
    /// Local perspective for this invitation.
    pub source: GroupInvitationSource,
    /// Proposed canonical member order for the invited group.
    pub proposed_members: Vec<MemberIdentity>,
    /// Dataset schemas fixed for the lifetime of the invited group.
    pub group_schema: GroupSchema,
    /// Initial dataset state required before the invited group becomes active.
    pub initial_snapshot: InitialSnapshot,
    /// Optional display name supplied by the proposer.
    pub group_name: Option<String>,
    /// Optional user-facing message supplied by the proposer.
    pub message: Option<String>,
}

impl fmt::Debug for GroupInvitation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GroupInvitation")
            .field("group_id", &self.group_id)
            .field("source", &self.source)
            .field("proposed_member_count", &self.proposed_members.len())
            .field("group_schema", &self.group_schema)
            .field("initial_snapshot", &self.initial_snapshot)
            .field("group_name", &self.group_name)
            .field("message", &self.message)
            .finish()
    }
}

/// Failed construction of a group invitation.
#[derive(Debug, Snafu)]
#[snafu(module(group_invitation))]
pub enum GroupInvitationError {
    /// A migration invitation named a target group different from its migration id.
    #[snafu(display(
        "Migration invitation group id {group_id} did not match migration target group {new_group_id}."
    ))]
    GroupMismatch {
        group_id: GroupId,
        new_group_id: GroupId,
    },
}

impl GroupInvitation {
    /// Return the store key for work represented by this invitation.
    pub(crate) const fn work_key(&self) -> PendingGroupWorkKey {
        PendingGroupWorkKey::GroupInvitation {
            group_id: self.group_id,
            source: self.source,
        }
    }

    /// Returns the author of this invitation.
    ///
    /// For invitations delivered by the runtime, including invitations replayed
    /// at startup, the author is the authenticated group setup sender.
    /// Returns `Some` with the first proposed member or `None` if the list is
    /// empty. This accessor does not authenticate caller-supplied membership.
    #[must_use]
    pub fn author(&self) -> Option<&MemberIdentity> {
        self.proposed_members.first()
    }

    /// Return whether another invitation carries the same pending work.
    ///
    /// Name and message metadata are excluded; pending source and snapshot
    /// values remain part of this implementation's comparison.
    #[must_use]
    pub(crate) fn matches_definition(&self, other: &Self) -> bool {
        self.group_id == other.group_id
            && self.source == other.source
            && self.proposed_members == other.proposed_members
            && self
                .group_schema
                .has_same_schema_definitions(&other.group_schema)
            && self.initial_snapshot == other.initial_snapshot
    }

    /// Build an ordinary group invitation.
    #[must_use]
    pub fn new_creation(
        group_id: GroupId,
        proposed_members: Vec<MemberIdentity>,
        group_schema: GroupSchema,
        initial_snapshot: InitialSnapshot,
        group_name: Option<String>,
        message: Option<String>,
    ) -> Self {
        Self {
            group_id,
            source: GroupInvitationSource::Creation,
            proposed_members,
            group_schema,
            initial_snapshot,
            group_name,
            message,
        }
    }

    /// Build a migration-sourced group invitation.
    ///
    /// The invitation's `group_id` is derived from `migration_id.new_group_id` so
    /// the duplicated target-group identity cannot diverge.
    #[must_use]
    pub fn new_migration(
        migration_id: MigrationId,
        proposed_members: Vec<MemberIdentity>,
        group_schema: GroupSchema,
        initial_snapshot: InitialSnapshot,
        group_name: Option<String>,
        message: Option<String>,
    ) -> Self {
        Self {
            group_id: migration_id.new_group_id,
            source: GroupInvitationSource::Migration { migration_id },
            proposed_members,
            group_schema,
            initial_snapshot,
            group_name,
            message,
        }
    }

    /// Build a group invitation from explicit API parts.
    ///
    /// This validates that migration-sourced invitations name the migration's
    /// target group as `group_id`.
    ///
    /// # Errors
    ///
    /// Returns [`GroupInvitationError::GroupMismatch`] when `source` is
    /// migration-sourced and `group_id` differs from `source.migration_id.new_group_id`.
    pub fn try_new(
        group_id: GroupId,
        source: GroupInvitationSource,
        proposed_members: Vec<MemberIdentity>,
        group_schema: GroupSchema,
        initial_snapshot: InitialSnapshot,
        group_name: Option<String>,
        message: Option<String>,
    ) -> Result<Self, GroupInvitationError> {
        match source {
            GroupInvitationSource::Creation => Ok(Self::new_creation(
                group_id,
                proposed_members,
                group_schema,
                initial_snapshot,
                group_name,
                message,
            )),
            GroupInvitationSource::Migration { migration_id } => {
                ensure!(
                    group_id == migration_id.new_group_id,
                    group_invitation::GroupMismatchSnafu {
                        group_id,
                        new_group_id: migration_id.new_group_id,
                    }
                );
                Ok(Self::new_migration(
                    migration_id,
                    proposed_members,
                    group_schema,
                    initial_snapshot,
                    group_name,
                    message,
                ))
            }
        }
    }
}

/// Old-group member proposal surfaced when migration policy requires listener mediation.
#[derive(Clone, PartialEq, Eq)]
pub struct MigrationProposal {
    /// Old-to-new group migration being proposed.
    pub migration_id: MigrationId,
    /// Old-group final externally writable version vector for this proposal.
    pub final_versions: VersionVector,
    /// Proposed canonical member order for the new group.
    pub proposed_members: Vec<MemberIdentity>,
    /// Dataset schemas fixed for the lifetime of the new group.
    pub group_schema: GroupSchema,
    /// Initial dataset state required before the new group becomes active.
    pub initial_snapshot: InitialSnapshot,
    /// Optional display name supplied by the proposer.
    pub group_name: Option<String>,
    /// Optional user-facing message supplied by the proposer.
    pub message: Option<String>,
}

impl fmt::Debug for MigrationProposal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MigrationProposal")
            .field("migration_id", &self.migration_id)
            .field("final_versions", &self.final_versions)
            .field("proposed_member_count", &self.proposed_members.len())
            .field("group_schema", &self.group_schema)
            .field("initial_snapshot", &self.initial_snapshot)
            .field("group_name", &self.group_name)
            .field("message", &self.message)
            .finish()
    }
}

impl MigrationProposal {
    /// Return the store key for work represented by this proposal.
    pub(crate) const fn work_key(&self) -> PendingGroupWorkKey {
        PendingGroupWorkKey::MigrationProposal {
            migration_id: self.migration_id,
        }
    }

    /// Returns the author of this proposal.
    ///
    /// For proposals delivered by the runtime, including proposals replayed
    /// at startup, the author is the authenticated group setup sender.
    /// Returns `Some` with the first proposed member or `None` if the list is
    /// empty. This accessor does not authenticate caller-supplied membership.
    #[must_use]
    pub fn author(&self) -> Option<&MemberIdentity> {
        self.proposed_members.first()
    }

    /// Return whether another proposal carries the same pending work.
    ///
    /// Name and message metadata are excluded; the pending initial snapshot
    /// remains part of this implementation's comparison.
    #[must_use]
    pub(crate) fn matches_definition(&self, other: &Self) -> bool {
        self.migration_id == other.migration_id
            && self.final_versions == other.final_versions
            && self.proposed_members == other.proposed_members
            && self
                .group_schema
                .has_same_schema_definitions(&other.group_schema)
            && self.initial_snapshot == other.initial_snapshot
    }
}

/// Stable identity for pending group decisions, activations and distributions.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PendingGroupWorkKey {
    /// Identifies work represented by a group invitation.
    GroupInvitation {
        /// Identifies the target group for the invitation.
        group_id: GroupId,
        /// Distinguishes an ordinary group invitation from a migration invitation.
        source: GroupInvitationSource,
    },
    /// Identifies work represented by a proposal to replace an existing group.
    MigrationProposal {
        /// Identifies the predecessor and successor in the proposal.
        migration_id: MigrationId,
    },
}

impl PendingGroupWorkKey {
    /// Return the target group for the pending work.
    #[must_use]
    pub const fn group_id(self) -> GroupId {
        match self {
            Self::GroupInvitation { group_id, .. } => group_id,
            Self::MigrationProposal { migration_id } => migration_id.new_group_id,
        }
    }
}

/// Store-owned unresolved listener-mediated group decision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PendingGroupDecisionRecord {
    /// Pending group invitation decision.
    GroupInvitation(GroupInvitation),
    /// Pending migration proposal decision.
    MigrationProposal(MigrationProposal),
}

impl PendingGroupDecisionRecord {
    /// Return the stable idempotence key for this pending decision.
    #[must_use]
    pub const fn key(&self) -> PendingGroupWorkKey {
        match self {
            Self::GroupInvitation(invitation) => invitation.work_key(),
            Self::MigrationProposal(proposal) => proposal.work_key(),
        }
    }

    /// Return the target group for this pending decision.
    #[must_use]
    pub const fn group_id(&self) -> GroupId {
        self.key().group_id()
    }

    /// Return whether accepting this decision requires fetching snapshot data first.
    #[must_use]
    pub fn requires_snapshot_fetch(&self) -> bool {
        match self {
            Self::GroupInvitation(invitation) => {
                invitation.initial_snapshot.requires_snapshot_fetch()
            }
            Self::MigrationProposal(proposal) => {
                proposal.initial_snapshot.requires_snapshot_fetch()
            }
        }
    }

    /// Return proposed target-group members in canonical order.
    #[must_use]
    pub fn proposed_members(&self) -> &[MemberIdentity] {
        match self {
            Self::GroupInvitation(invitation) => &invitation.proposed_members,
            Self::MigrationProposal(proposal) => &proposal.proposed_members,
        }
    }

    /// Return the target-group schema carried by this work.
    #[must_use]
    pub const fn group_schema(&self) -> &GroupSchema {
        match self {
            Self::GroupInvitation(invitation) => &invitation.group_schema,
            Self::MigrationProposal(proposal) => &proposal.group_schema,
        }
    }

    /// Return the optional target-group display name carried by this work.
    #[must_use]
    pub fn group_name(&self) -> Option<&str> {
        match self {
            Self::GroupInvitation(invitation) => invitation.group_name.as_deref(),
            Self::MigrationProposal(proposal) => proposal.group_name.as_deref(),
        }
    }

    /// Return the optional target-group message carried by this work.
    #[must_use]
    pub fn message(&self) -> Option<&str> {
        match self {
            Self::GroupInvitation(invitation) => invitation.message.as_deref(),
            Self::MigrationProposal(proposal) => proposal.message.as_deref(),
        }
    }

    /// Convert this pending decision into the listener event that asks for the decision.
    #[must_use]
    pub fn to_event<R>(self, responder: R) -> ReplicationEvent
    where
        R: GroupInvitationResponder + MigrationProposalResponder + 'static,
    {
        match self {
            Self::GroupInvitation(invitation) => ReplicationEvent::GroupInvitation {
                invitation,
                respond: Box::new(responder),
            },
            Self::MigrationProposal(proposal) => ReplicationEvent::MigrationProposals {
                proposals: smallvec![MigrationCandidateProposal {
                    proposal,
                    respond: Box::new(responder),
                }],
            },
        }
    }

    /// Convert an accepted pending decision into accepted activation work.
    #[must_use]
    pub fn into_activation(self) -> PendingGroupActivationRecord {
        match self {
            Self::GroupInvitation(invitation) => {
                PendingGroupActivationRecord::GroupInvitation(invitation)
            }
            Self::MigrationProposal(proposal) => {
                PendingGroupActivationRecord::MigrationProposal(proposal)
            }
        }
    }
}

/// Store-owned accepted group work that is not externally active yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PendingGroupActivationRecord {
    /// Accepted group invitation activation work.
    GroupInvitation(GroupInvitation),
    /// Accepted migration proposal activation work.
    MigrationProposal(MigrationProposal),
}

impl PendingGroupActivationRecord {
    /// Return the stable idempotence key for this pending activation.
    #[must_use]
    pub const fn key(&self) -> PendingGroupWorkKey {
        match self {
            Self::GroupInvitation(invitation) => invitation.work_key(),
            Self::MigrationProposal(proposal) => proposal.work_key(),
        }
    }

    /// Return the new group activated by this record.
    #[must_use]
    pub const fn group_id(&self) -> GroupId {
        self.key().group_id()
    }

    /// Return whether activation requires fetching snapshot data first.
    #[must_use]
    pub fn requires_snapshot_fetch(&self) -> bool {
        match self {
            Self::GroupInvitation(invitation) => {
                invitation.initial_snapshot.requires_snapshot_fetch()
            }
            Self::MigrationProposal(proposal) => {
                proposal.initial_snapshot.requires_snapshot_fetch()
            }
        }
    }

    /// Split this record into the fields required by the activation pipeline.
    #[must_use]
    pub fn into_activation_record(self) -> AcceptedGroupActivationRecord {
        let key = self.key();
        match self {
            Self::GroupInvitation(invitation) => AcceptedGroupActivationRecord {
                key,
                group_id: invitation.group_id,
                migration_cutover: None,
                proposed_members: invitation.proposed_members,
                group_schema: invitation.group_schema,
                group_name: invitation.group_name,
                message: invitation.message,
                initial_snapshot: invitation.initial_snapshot,
            },
            Self::MigrationProposal(proposal) => AcceptedGroupActivationRecord {
                key,
                group_id: proposal.migration_id.new_group_id,
                migration_cutover: Some(AcceptedMigrationCutover {
                    old_group_id: proposal.migration_id.old_group_id,
                    final_versions: proposal.final_versions,
                }),
                proposed_members: proposal.proposed_members,
                group_schema: proposal.group_schema,
                group_name: proposal.group_name,
                message: proposal.message,
                initial_snapshot: proposal.initial_snapshot,
            },
        }
    }
}

/// Identifies a locally initiated group and holds its original setup inputs for distribution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PendingGroupDistribution {
    /// Holds the original creation invitation to distribute to the new group's other members.
    Creation(GroupInvitation),
    /// Holds the original proposal to distribute for a locally initiated membership replacement.
    Replacement(MigrationProposal),
}

impl PendingGroupDistribution {
    /// Return the stable key identifying the setup work.
    #[must_use]
    pub const fn key(&self) -> PendingGroupWorkKey {
        match self {
            Self::Creation(invitation) => invitation.work_key(),
            Self::Replacement(proposal) => proposal.work_key(),
        }
    }

    /// Return the group whose setup is awaiting distribution.
    #[must_use]
    pub const fn group_id(&self) -> GroupId {
        self.key().group_id()
    }
}

/// Decomposed accepted group work ready for activation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedGroupActivationRecord {
    /// Stable store key for this accepted activation.
    pub key: PendingGroupWorkKey,
    /// New group that becomes externally active after activation succeeds.
    pub group_id: GroupId,
    /// Old-group cutover performed after target activation, when applicable.
    pub migration_cutover: Option<AcceptedMigrationCutover>,
    /// Proposed canonical member order for the activated group.
    pub proposed_members: Vec<MemberIdentity>,
    /// Dataset schemas fixed for the activated group.
    pub group_schema: GroupSchema,
    /// Optional display name stored with the activated group; `None` means unnamed.
    pub group_name: Option<String>,
    /// Optional user-facing message; `None` means no message was supplied.
    pub message: Option<String>,
    /// Initial dataset state required before the group becomes active.
    pub initial_snapshot: InitialSnapshot,
}

/// Immutable old-group closure context retained by accepted migration work.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AcceptedMigrationCutover {
    /// Existing group that becomes closed after target activation.
    pub old_group_id: GroupId,
    /// Replay cut fixed by the accepted migration proposal.
    pub final_versions: VersionVector,
}

/// Listener-visible replication events.
#[allow(
    clippy::large_enum_variant,
    reason = "Listener events are infrequent, and keeping invitation values direct avoids public API indirection."
)]
pub enum ReplicationEvent {
    /// One streamed application-view transition.
    ///
    /// [`DataChangeLineage::GroupIntroduced`] introduces a group with its
    /// complete initial row stream, which can be empty. An application can
    /// commit its new local group record, initial rows and bound read token in
    /// one transaction after consuming the provider.
    ///
    /// [`DataChangeLineage::GroupReplacement`] represents one atomic old-to-new
    /// application-view transition across the complete row provider. Applications
    /// must apply complete `DataChanged` transitions in listener delivery order:
    /// consume the stream through natural exhaustion and apply every row, then pass `position` to
    /// [`ApplicationReadToken::apply_data_change`]. The runtime awaits each
    /// listener callback and does not emit the next transition until the current
    /// callback completes. If the stream fails or is abandoned, return a
    /// listener error, retain the last fully applied position and reconcile
    /// any partial application before processing later transitions.
    ///
    /// Only independent group positions obtained from startup synchronisation, publish
    /// receipts, or other compatible group-local progress may be merged out of
    /// listener order with [`ApplicationReadToken::merge_applied`].
    DataChanged {
        /// Lineage-bound read position reached by this complete transition.
        position: DataChangeReadPosition,
        /// Batched row operations which comprise this event.
        rows: Box<RowProvider>,
    },
    GroupInvitation {
        invitation: GroupInvitation,
        respond: Box<dyn GroupInvitationResponder>,
    },
    /// Current undecided migration candidates for one old group.
    MigrationProposals {
        /// Complete candidate set known when this event was emitted.
        proposals: SmallVec<[MigrationCandidateProposal; 1]>,
    },
}

impl fmt::Debug for ReplicationEvent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DataChanged { position, .. } => formatter
                .debug_struct("DataChanged")
                .field("position", position)
                .field("rows", &"<row provider>")
                .finish(),
            Self::GroupInvitation { invitation, .. } => formatter
                .debug_struct("GroupInvitation")
                .field("invitation", invitation)
                .field("respond", &"<invitation responder>")
                .finish(),
            Self::MigrationProposals { proposals } => formatter
                .debug_struct("MigrationProposals")
                .field("proposals", proposals)
                .finish(),
        }
    }
}

/// Batch-level relationship between emitted data changes and a preceding group view.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DataChangeLineage {
    /// A new group view with its initial rows and read position.
    GroupIntroduced,
    /// An update to data within an existing group occurrence.
    Update,
    /// One atomic replacement of an old group view by its migration successor.
    GroupReplacement {
        /// Explicit old-to-new group transition represented by this event.
        migration_id: MigrationId,
    },
}

/// One listener-mediated candidate within a grouped migration proposal event.
pub struct MigrationCandidateProposal {
    /// Proposed target group and immutable old-group replay cut.
    pub proposal: MigrationProposal,
    /// One-shot response for this specific candidate.
    pub respond: Box<dyn MigrationProposalResponder>,
}

impl fmt::Debug for MigrationCandidateProposal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MigrationCandidateProposal")
            .field("proposal", &self.proposal)
            .field("respond", &"<migration proposal responder>")
            .finish()
    }
}

/// Reports an unsuccessful group creation request.
pub type CreateGroupError = ApiError<CreateGroupFailure>;

/// Describes what is known about local creation after an operation failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum GroupCreationStatus {
    /// This request did not create a group.
    NotCreated,
    /// The commit returned an error, and the live group view may omit a committed group.
    /// Reload and reconcile from the store before deciding whether to create again.
    CreationUncertain {
        /// This identifies the group whose commit outcome must be reconciled.
        group_id: GroupId,
    },
    /// The group committed locally and still needs to finish opening for writes.
    /// Use the group ID to check its lifecycle while the runtime manages recovery.
    Distributing {
        /// This identifies the committed group.
        group_id: GroupId,
    },
    /// The group committed locally and the result of opening it for writes is uncertain.
    /// Use the group ID to check its lifecycle and reconcile it from the store if necessary.
    OpeningUncertain {
        /// This identifies the committed group whose opening must be reconciled.
        group_id: GroupId,
    },
    /// The group committed and is accessible locally. Recover the application view.
    Created {
        /// This identifies the created group.
        group_id: GroupId,
    },
}

/// Describes why group creation failed and what was created locally.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum CreateGroupFailure {
    /// The supplied name is empty after trimming.
    #[snafu(display("Group name must not be empty after trimming."))]
    EmptyGroupName,
    /// The requested members omit the local creator.
    #[snafu(display("Group creator {creator} must be included in the requested member list."))]
    CreatorNotInMembers {
        /// This identifies the local member who requested creation.
        creator: MemberIdentity,
    },
    /// The requested members do not form a valid group.
    #[snafu(display("Group member list is invalid: {source}"))]
    InvalidMembers {
        /// This reports the membership constraint that failed.
        source: GroupMembersError,
    },
    /// Key policy could not select exactly one permitted key for a member.
    #[snafu(display("Group creation requires a permitted member key: {source}"))]
    KeySelection {
        /// This describes the member, authority scope and selection failure.
        source: security::PermittedKeySelectionFailure,
    },
    /// The runtime could not prepare the new group's setup.
    #[snafu(display("Failed to prepare group creation: {source}"))]
    Preparation {
        /// This is the source's recovery advice, or `None` if it supplies no classification.
        source_classification: Option<ErrorClassification>,
        /// This is the diagnostic source of the preparation failure.
        source: BoxError,
    },
    /// The runtime could not stage all outgoing invitations before creating the group.
    #[snafu(display("Failed to stage group creation invitations: {source}"))]
    Staging {
        /// This reports the delivery batch failure.
        #[snafu(source(from(ReliableDeliveryBatchError, Box::new)))]
        source: Box<ReliableDeliveryBatchError>,
    },
    /// The store failed and the new group was confirmed absent or its commit was never attempted.
    #[snafu(display("Replication-store access failed during group creation: {source}"))]
    StoreAccess {
        /// This reports the store failure and its classification.
        source: StoreError,
    },
    /// The runtime could not construct the live group state before commit.
    #[snafu(display("Failed to prepare live group state: {source}"))]
    Installation {
        /// This is the diagnostic source of the installation failure.
        source: BoxError,
    },
    /// The store returned a commit error and may already contain the new group.
    #[snafu(display(
        "The commit outcome for group {group_id} is uncertain. Reload and reconcile from the store before creating again: {source}"
    ))]
    CommitUncertain {
        /// This identifies the group whose commit outcome must be reconciled.
        group_id: GroupId,
        /// This reports the commit failure and its classification.
        source: StoreError,
    },
    /// The group committed locally and publication of its invitation batch failed or was uncertain.
    #[snafu(display(
        "Group {group_id} was created and still needs to finish distributing: {source}"
    ))]
    DistributionPublication {
        /// This identifies the committed group.
        group_id: GroupId,
        /// This reports whether publication failed or its result was uncertain.
        #[snafu(source(from(ReliableDeliveryBatchError, Box::new)))]
        source: Box<ReliableDeliveryBatchError>,
    },
    /// The invitation batch was published but the store failed before opening committed.
    #[snafu(display("Failed to open distributing group {group_id}: {source}"))]
    OpeningStoreAccess {
        /// This identifies the committed group.
        group_id: GroupId,
        /// This reports the classified store failure.
        source: StoreError,
    },
    /// The invitation batch was published and preparing the open live state failed.
    #[snafu(display("Failed to prepare open live state for group {group_id}: {source}"))]
    OpeningInstallation {
        /// This identifies the committed group.
        group_id: GroupId,
        /// This reports why preparing the open live state failed.
        source: BoxError,
    },
    /// The group committed locally and a failed opening commit could not be reconciled.
    #[snafu(display(
        "The opening commit for group {group_id} is uncertain. Reload and reconcile this group from the store: {source}"
    ))]
    OpeningCommitUncertain {
        /// This identifies the committed group.
        group_id: GroupId,
        /// This reports the classified opening commit failure.
        source: StoreError,
    },
    /// The group opened locally and the listener failed to process its introduction.
    #[snafu(display(
        "Group {group_id} was created. Recover its application view after the listener failure: {source}"
    ))]
    Listener {
        /// This identifies the group that is accessible locally.
        group_id: GroupId,
        /// This reports why the application view could not accept the introduction.
        source: ListenerError,
    },
}

impl CreateGroupFailure {
    /// Return the known local creation outcome.
    #[must_use]
    pub fn status(&self) -> GroupCreationStatus {
        match self {
            Self::EmptyGroupName
            | Self::CreatorNotInMembers { .. }
            | Self::InvalidMembers { .. }
            | Self::KeySelection { .. }
            | Self::Preparation { .. }
            | Self::Staging { .. }
            | Self::StoreAccess { .. }
            | Self::Installation { .. } => GroupCreationStatus::NotCreated,
            Self::CommitUncertain { group_id, .. } => GroupCreationStatus::CreationUncertain {
                group_id: *group_id,
            },
            Self::DistributionPublication { group_id, .. }
            | Self::OpeningStoreAccess { group_id, .. }
            | Self::OpeningInstallation { group_id, .. } => GroupCreationStatus::Distributing {
                group_id: *group_id,
            },
            Self::OpeningCommitUncertain { group_id, .. } => {
                GroupCreationStatus::OpeningUncertain {
                    group_id: *group_id,
                }
            }
            Self::Listener { group_id, .. } => GroupCreationStatus::Created {
                group_id: *group_id,
            },
        }
    }

    /// Return recovery advice for the creation failure.
    #[must_use]
    pub fn classification(&self) -> ErrorClassification {
        const BASE: ErrorClassification =
            ErrorClassification::UNKNOWN.with_operation(ErrorOperation::CreateGroup);
        match self {
            Self::EmptyGroupName
            | Self::CreatorNotInMembers { .. }
            | Self::InvalidMembers { .. } => BASE
                .with_scope(ErrorScope::Request)
                .with_class(ErrorClass::InvalidRequest)
                .with_resolution(ErrorResolution::CorrectRequest),
            Self::KeySelection { .. } => BASE
                .with_scope(ErrorScope::Record)
                .with_class(ErrorClass::ConflictingState)
                .with_resolution(ErrorResolution::Reconcile),
            Self::Preparation {
                source_classification,
                ..
            } => source_classification
                .unwrap_or(BASE)
                .with_operation(BASE.operation),
            Self::Staging { source } => source
                .error_classification()
                .unwrap_or(BASE)
                .with_operation(BASE.operation),
            Self::Installation { .. } => BASE,
            Self::StoreAccess { source } => source.classification().with_operation(BASE.operation),
            Self::CommitUncertain { source, .. } => BASE
                .with_scope(ErrorScope::Request)
                .with_class(source.classification().class)
                .with_resolution(ErrorResolution::Reconcile),
            Self::DistributionPublication { source, .. } => distribution_recovery_advice(
                source.error_classification().unwrap_or(BASE),
                BASE.operation,
            ),
            Self::OpeningStoreAccess { source, .. } => {
                distribution_recovery_advice(source.classification(), BASE.operation)
            }
            Self::OpeningInstallation { .. } => distribution_recovery_advice(BASE, BASE.operation),
            Self::OpeningCommitUncertain { source, .. } => BASE
                .with_scope(ErrorScope::Group)
                .with_class(source.classification().class)
                .with_resolution(ErrorResolution::Reconcile),
            Self::Listener { .. } => BASE
                .with_scope(ErrorScope::ApplicationView)
                .with_resolution(ErrorResolution::Reconcile),
        }
    }
}

impl ErrorClassificationSource for CreateGroupFailure {
    fn error_classification(&self) -> Option<ErrorClassification> {
        Some(self.classification())
    }
}

/// Give advice for a group whose setup distribution is being managed by the runtime.
fn distribution_recovery_advice(
    classification: ErrorClassification,
    operation: ErrorOperation,
) -> ErrorClassification {
    let resolution = match classification.resolution {
        ErrorResolution::Repair | ErrorResolution::Reconfigure | ErrorResolution::FixBug => {
            classification.resolution
        }
        _ => ErrorResolution::Reconcile,
    };
    classification
        .with_scope(ErrorScope::Group)
        .with_operation(operation)
        .with_resolution(resolution)
}

/// Reports an unsuccessful group membership replacement request.
pub type ChangeGroupMembershipError = ApiError<ChangeGroupMembershipFailure>;

/// Describes what is known about local membership replacement after an operation failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MembershipReplacementStatus {
    /// This attempt did not accept a replacement direction.
    NotAccepted,
    /// The acceptance commit returned an error and its outcome could not be confirmed. Reload and
    /// check the store for the accepted direction before deciding whether to submit another request.
    AcceptanceUncertain {
        /// This identifies the proposed replacement whose acceptance must be checked.
        migration_id: MigrationId,
    },
    /// Acceptance committed and the predecessor became read-only. The runtime can resume
    /// activation of the existing replacement.
    ActivationPending {
        /// This identifies the accepted replacement.
        migration_id: MigrationId,
    },
    /// Acceptance committed and the outcome of activation could not be confirmed. Reload to
    /// reconcile group state and recover the application view.
    ActivationUncertain {
        /// This identifies the replacement whose activation must be checked.
        migration_id: MigrationId,
    },
    /// The predecessor closed and the successor still needs to finish opening for writes.
    /// Use the successor's ID to check its lifecycle while the runtime manages recovery.
    Distributing {
        /// This identifies the locally active replacement.
        migration_id: MigrationId,
    },
    /// The predecessor closed and the result of opening the successor for writes is uncertain.
    /// Use the successor's ID to check its lifecycle and reconcile it from the store if necessary.
    OpeningUncertain {
        /// This identifies the replacement whose opening must be reconciled.
        migration_id: MigrationId,
    },
    /// The predecessor closed and the successor opened locally. Recover the application view
    /// for the existing successor.
    Activated {
        /// This identifies the completed local replacement.
        migration_id: MigrationId,
    },
}

/// Describes why group membership replacement failed and how far the operation progressed.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum ChangeGroupMembershipFailure {
    /// The replacement name is empty after trimming.
    #[snafu(display("Successor group name must not be empty after trimming."))]
    EmptyGroupName,
    /// The request uses the nil group ID.
    #[snafu(display("A membership change requires a non-nil group ID."))]
    NilGroupId,
    /// The requested predecessor is unknown to the runtime.
    #[snafu(display("Group {group_id} is not hosted by this runtime."))]
    UnknownGroup {
        /// This identifies the requested predecessor.
        group_id: GroupId,
    },
    /// The predecessor is distributing its setup, read-only, or closed.
    #[snafu(display("Group {group_id} does not currently accept membership changes."))]
    GroupNotWritable {
        /// This identifies the predecessor requested for replacement.
        group_id: GroupId,
    },
    /// The requested change would remove the local member.
    #[snafu(display("The successor group must include the local member {local_member}."))]
    LocalMemberMissing {
        /// This identifies the local member requesting the replacement.
        local_member: MemberIdentity,
    },
    /// The proposed membership does not form a valid group.
    #[snafu(display("Successor group members are invalid: {source}"))]
    InvalidMembers {
        /// This reports the membership constraint that failed.
        source: GroupMembersError,
    },
    /// Key policy could not select exactly one permitted key for a member.
    #[snafu(display("Membership replacement requires a permitted member key: {source}"))]
    KeySelection {
        /// This describes the member, authority scope and selection failure.
        source: security::PermittedKeySelectionFailure,
    },
    /// The runtime could not prepare the replacement.
    #[snafu(display("Failed to prepare membership replacement: {source}"))]
    Preparation {
        /// This is the source's recovery advice, or `None` if it supplies no classification.
        source_classification: Option<ErrorClassification>,
        /// This is the diagnostic source of the preparation failure.
        source: BoxError,
    },
    /// The runtime could not stage all outgoing setup messages before accepting the replacement.
    #[snafu(display("Failed to stage membership replacement setup: {source}"))]
    Staging {
        /// This reports the delivery batch failure.
        #[snafu(source(from(ReliableDeliveryBatchError, Box::new)))]
        source: Box<ReliableDeliveryBatchError>,
    },
    /// The predecessor changed or another replacement was accepted while setup was staged.
    /// Recheck the predecessor before retrying.
    #[snafu(display(
        "The predecessor changed before replacement {migration_id} could be accepted."
    ))]
    AcceptanceConflict {
        /// This identifies the replacement that could not be accepted.
        migration_id: MigrationId,
    },
    /// The store failed before acceptance or the replacement was confirmed to be uncommitted.
    #[snafu(display(
        "Replication-store access failed before accepting membership replacement: {source}"
    ))]
    StoreAccess {
        /// This reports the store failure and its classification.
        source: StoreError,
    },
    /// The acceptance commit returned an error and its outcome could not be confirmed.
    #[snafu(display(
        "Acceptance of membership replacement {migration_id} has an uncertain commit outcome: {source}"
    ))]
    AcceptanceUncertain {
        /// This identifies the replacement whose acceptance must be checked.
        migration_id: MigrationId,
        /// This reports the acceptance commit failure and its classification.
        source: StoreError,
    },
    /// Acceptance committed, and activation failed or its commit outcome could not be confirmed.
    #[snafu(display(
        "Activation of accepted membership replacement {migration_id} returned an error ({commit_status}): {source}"
    ))]
    Activation {
        /// This identifies the accepted replacement.
        migration_id: MigrationId,
        /// This records whether activation may have committed.
        commit_status: CommitStatus,
        /// This is the source's classification, or `None` if it supplies no classification.
        source_classification: Option<ErrorClassification>,
        /// This is the diagnostic source of the activation failure.
        source: BoxError,
    },
    /// Acceptance committed, and the store confirmed that activation did not commit.
    #[snafu(display(
        "Activation of accepted membership replacement {migration_id} rolled back: {source}"
    ))]
    ActivationRolledBack {
        /// This identifies the accepted replacement.
        migration_id: MigrationId,
        /// This reports the activation commit error.
        source: StoreError,
    },
    /// The successor became active and publication of its setup batch failed or was uncertain.
    #[snafu(display(
        "Membership replacement {migration_id} still needs to finish distributing: {source}"
    ))]
    DistributionPublication {
        /// This identifies the locally active replacement.
        migration_id: MigrationId,
        /// This reports whether publication failed or its result was uncertain.
        #[snafu(source(from(ReliableDeliveryBatchError, Box::new)))]
        source: Box<ReliableDeliveryBatchError>,
    },
    /// The setup batch was published and a store failure prevented the successor from opening.
    #[snafu(display("Failed to open the successor of replacement {migration_id}: {source}"))]
    OpeningStoreAccess {
        /// This identifies the locally active replacement.
        migration_id: MigrationId,
        /// This reports the classified store failure.
        source: StoreError,
    },
    /// The setup batch was published and the runtime could not prepare the open live state.
    #[snafu(display("Failed to prepare open live state for replacement {migration_id}: {source}"))]
    OpeningInstallation {
        /// This identifies the locally active replacement.
        migration_id: MigrationId,
        /// This reports why preparing the open live state failed.
        source: BoxError,
    },
    /// The successor became active and a failed opening commit could not be reconciled.
    #[snafu(display(
        "The opening commit for replacement {migration_id} is uncertain. Reload and reconcile it from the store: {source}"
    ))]
    OpeningUncertain {
        /// This identifies the replacement whose opening must be reconciled.
        migration_id: MigrationId,
        /// This reports the classified opening commit failure.
        source: StoreError,
    },
    /// The successor opened locally, but opening the listener's row
    /// transaction failed. Recreate the runtime and resynchronise the application rows.
    #[snafu(display(
        "Membership replacement {migration_id} activated, but listener preparation failed: {source}"
    ))]
    ListenerPreparation {
        /// This identifies the locally active replacement.
        migration_id: MigrationId,
        /// This reports why the listener row transaction could not be opened.
        #[snafu(source(from(StoreError, Arc::new)))]
        source: Arc<StoreError>,
    },
    /// The successor opened locally, but the listener failed. Recover the
    /// application view for the successor.
    #[snafu(display(
        "Membership replacement {migration_id} activated, but the listener failed: {source}"
    ))]
    Listener {
        /// This identifies the locally active replacement.
        migration_id: MigrationId,
        /// This reports why the application view could not accept the replacement.
        source: ListenerError,
    },
}

impl ChangeGroupMembershipFailure {
    /// Return the known local checkpoint. The application must recover any accepted replacement
    /// using the existing direction.
    #[must_use]
    pub fn status(&self) -> MembershipReplacementStatus {
        match self {
            Self::EmptyGroupName
            | Self::NilGroupId
            | Self::UnknownGroup { .. }
            | Self::GroupNotWritable { .. }
            | Self::LocalMemberMissing { .. }
            | Self::InvalidMembers { .. }
            | Self::KeySelection { .. }
            | Self::Preparation { .. }
            | Self::Staging { .. }
            | Self::AcceptanceConflict { .. }
            | Self::StoreAccess { .. } => MembershipReplacementStatus::NotAccepted,
            Self::AcceptanceUncertain { migration_id, .. } => {
                MembershipReplacementStatus::AcceptanceUncertain {
                    migration_id: *migration_id,
                }
            }
            Self::Activation {
                migration_id,
                commit_status: CommitStatus::NotAttempted,
                ..
            }
            | Self::ActivationRolledBack { migration_id, .. } => {
                MembershipReplacementStatus::ActivationPending {
                    migration_id: *migration_id,
                }
            }
            Self::Activation {
                migration_id,
                commit_status: CommitStatus::Uncertain,
                ..
            } => MembershipReplacementStatus::ActivationUncertain {
                migration_id: *migration_id,
            },
            Self::DistributionPublication { migration_id, .. }
            | Self::OpeningStoreAccess { migration_id, .. }
            | Self::OpeningInstallation { migration_id, .. } => {
                MembershipReplacementStatus::Distributing {
                    migration_id: *migration_id,
                }
            }
            Self::OpeningUncertain { migration_id, .. } => {
                MembershipReplacementStatus::OpeningUncertain {
                    migration_id: *migration_id,
                }
            }
            Self::ListenerPreparation { migration_id, .. }
            | Self::Listener { migration_id, .. } => MembershipReplacementStatus::Activated {
                migration_id: *migration_id,
            },
        }
    }

    /// Return recovery advice for the membership replacement failure.
    #[must_use]
    pub fn classification(&self) -> ErrorClassification {
        const BASE: ErrorClassification =
            ErrorClassification::UNKNOWN.with_operation(ErrorOperation::ChangeGroupMembership);
        const INVALID_REQUEST: ErrorClassification = BASE
            .with_class(ErrorClass::InvalidRequest)
            .with_resolution(ErrorResolution::CorrectRequest);
        const GROUP_CONFLICT: ErrorClassification = BASE
            .with_class(ErrorClass::ConflictingState)
            .with_resolution(ErrorResolution::Reconcile);
        match self {
            Self::EmptyGroupName
            | Self::NilGroupId
            | Self::InvalidMembers { .. }
            | Self::LocalMemberMissing { .. } => INVALID_REQUEST.with_scope(ErrorScope::Request),
            Self::UnknownGroup { .. } => INVALID_REQUEST.with_scope(ErrorScope::Group),
            Self::GroupNotWritable { .. } => GROUP_CONFLICT.with_scope(ErrorScope::Group),
            Self::AcceptanceConflict { .. } => GROUP_CONFLICT
                .with_scope(ErrorScope::Group)
                .with_resolution(ErrorResolution::Retry),
            Self::KeySelection { .. } => GROUP_CONFLICT.with_scope(ErrorScope::Record),
            Self::Preparation {
                source_classification,
                ..
            } => source_classification
                .unwrap_or(BASE)
                .with_operation(BASE.operation),
            Self::Staging { source } => source
                .error_classification()
                .unwrap_or(BASE)
                .with_operation(BASE.operation),
            Self::StoreAccess { source } => source.classification().with_operation(BASE.operation),
            Self::AcceptanceUncertain { source, .. } => BASE
                .with_scope(ErrorScope::Request)
                .with_class(source.classification().class)
                .with_resolution(ErrorResolution::Reconcile),
            Self::Activation {
                source_classification,
                ..
            } => BASE
                .with_scope(ErrorScope::Group)
                .with_class(source_classification.unwrap_or(BASE).class)
                .with_resolution(ErrorResolution::Reconcile),
            Self::ActivationRolledBack { source, .. } | Self::OpeningUncertain { source, .. } => {
                BASE.with_scope(ErrorScope::Group)
                    .with_class(source.classification().class)
                    .with_resolution(ErrorResolution::Reconcile)
            }
            Self::DistributionPublication { source, .. } => distribution_recovery_advice(
                source.error_classification().unwrap_or(BASE),
                BASE.operation,
            ),
            Self::OpeningStoreAccess { source, .. } => {
                distribution_recovery_advice(source.classification(), BASE.operation)
            }
            Self::OpeningInstallation { .. } => distribution_recovery_advice(BASE, BASE.operation),
            Self::ListenerPreparation { source, .. } => BASE
                .with_scope(ErrorScope::Runtime)
                .with_class(source.classification().class)
                .with_resolution(ErrorResolution::Recreate),
            Self::Listener { .. } => BASE
                .with_scope(ErrorScope::ApplicationView)
                .with_resolution(ErrorResolution::Reconcile),
        }
    }
}

impl ErrorClassificationSource for ChangeGroupMembershipFailure {
    fn error_classification(&self) -> Option<ErrorClassification> {
        Some(self.classification())
    }
}

/// Reports the outcome of an unsuccessful group invitation or migration proposal response.
pub type GroupDecisionError = ApiError<GroupDecisionFailure>;

/// Describes where a response to pending group work failed and which changes may have committed.
#[derive(Debug, Snafu)]
#[non_exhaustive]
#[snafu(visibility(pub(crate)), module)]
pub enum GroupDecisionFailure {
    /// The matching decision is no longer pending. Fix the caller so it responds only to pending work.
    #[snafu(display("Group decision {key:?} is no longer pending."))]
    AlreadyResolved {
        /// This identifies the work addressed by the responder.
        key: PendingGroupWorkKey,
    },
    /// The metadata-only snapshot cannot be fetched. Removal of the pending work and its inactive material committed.
    /// Review the result and consider whether to ask for a new invitation or proposal.
    #[snafu(display(
        "Group decision {key:?} was removed because its initial snapshot cannot be fetched."
    ))]
    UnsupportedInitialSnapshot {
        /// This identifies the work removed by the response.
        key: PendingGroupWorkKey,
    },
    /// The decision transaction failed before commit or returned a commit error.
    #[snafu(display("Group decision {key:?} failed ({commit_status}): {source}"))]
    Decision {
        /// This identifies the work addressed by the responder.
        key: PendingGroupWorkKey,
        /// Before commit, this attempt made no persistent change. Reconcile if commit is uncertain.
        commit_status: CommitStatus,
        /// This is the source's classification, when available.
        source_classification: Option<ErrorClassification>,
        /// This is the original error.
        source: BoxError,
    },
    /// Acceptance committed, but activation failed before commit or returned a commit error.
    #[snafu(display(
        "Group decision {key:?} was accepted, but activation failed ({commit_status}): {source}"
    ))]
    Activation {
        /// This identifies the accepted work.
        key: PendingGroupWorkKey,
        /// The runtime resumes accepted work during startup if activation did not commit.
        /// If activation commit is uncertain, reconcile group and application state.
        commit_status: CommitStatus,
        /// This is the source's classification, when available.
        source_classification: Option<ErrorClassification>,
        /// This is the original error.
        source: BoxError,
    },
    /// Activation committed, but the application listener failed. Reconcile the application view.
    #[snafu(display("Group decision {key:?} activated, but the listener failed: {source}"))]
    Listener {
        /// This identifies the activated work.
        key: PendingGroupWorkKey,
        /// This is the original listener error.
        source: ListenerError,
    },
}

impl GroupDecisionFailure {
    /// Return recovery advice for the decision, activation or listener outcome.
    #[must_use]
    pub fn classification(&self) -> ErrorClassification {
        const BASE: ErrorClassification =
            ErrorClassification::UNKNOWN.with_operation(ErrorOperation::RespondToGroupDecision);
        match self {
            Self::AlreadyResolved { .. } => BASE
                .with_scope(ErrorScope::Request)
                .with_class(ErrorClass::Contract)
                .with_resolution(ErrorResolution::FixBug),
            Self::UnsupportedInitialSnapshot { .. } => BASE
                .with_scope(ErrorScope::Group)
                .with_class(ErrorClass::Unavailable)
                .with_resolution(ErrorResolution::ReviewRequest),
            Self::Decision {
                commit_status,
                source_classification,
                ..
            } => classify_group_decision_transaction(BASE, *commit_status, *source_classification),
            Self::Activation {
                commit_status,
                source_classification,
                ..
            } => {
                let classification = classify_group_decision_transaction(
                    BASE,
                    *commit_status,
                    *source_classification,
                );
                match commit_status {
                    CommitStatus::NotAttempted
                        if matches!(
                            classification.resolution,
                            ErrorResolution::Retry | ErrorResolution::WaitForResume
                        ) =>
                    {
                        classification
                            .with_scope(ErrorScope::Runtime)
                            .with_resolution(ErrorResolution::Recreate)
                    }
                    CommitStatus::NotAttempted | CommitStatus::Uncertain => classification,
                }
            }
            Self::Listener { .. } => BASE
                .with_scope(ErrorScope::ApplicationView)
                .with_resolution(ErrorResolution::Reconcile),
        }
    }
}

impl ErrorClassificationSource for GroupDecisionFailure {
    fn error_classification(&self) -> Option<ErrorClassification> {
        Some(self.classification())
    }
}

/// Apply the response operation and reconciliation advice to a transaction failure.
fn classify_group_decision_transaction(
    base: ErrorClassification,
    commit_status: CommitStatus,
    source_classification: Option<ErrorClassification>,
) -> ErrorClassification {
    let source = source_classification.unwrap_or(base);
    match commit_status {
        CommitStatus::NotAttempted => source.with_operation(base.operation),
        CommitStatus::Uncertain => base
            .with_scope(ErrorScope::Request)
            .with_class(source.class)
            .with_resolution(ErrorResolution::Reconcile),
    }
}

/// Callback for applications to accept or reject one group invitation.
///
/// Calling either method consumes the responder and submits the decision immediately.
/// Await the returned observer to learn the outcome. Dropping it leaves the decision in flight.
/// The application must only respond to pending work. If recovery calls for retrying a
/// decision that failed before commit, obtain a fresh responder for that work.
pub trait GroupInvitationResponder: Send {
    /// Accept the invitation into local activation state.
    ///
    /// Empty and inline initial snapshots activate before this call succeeds.
    /// On success, [`ReplicationEventListener`] has accepted the activated
    /// snapshot's rows and read position in a [`ReplicationEvent::DataChanged`] event.
    /// Applications should ingest the activation from that event. A creation-sourced invitation
    /// emits [`DataChangeLineage::GroupIntroduced`], even without initial rows.
    /// A migration-sourced invitation emits
    /// [`DataChangeLineage::GroupReplacement`] with unavailable predecessor
    /// metadata because a newly added member does not host the old group.
    /// A metadata-only snapshot causes terminal removal of the pending work and
    /// inactive group material, reported as [`GroupDecisionFailure::UnsupportedInitialSnapshot`].
    fn accept(self: Box<Self>) -> FutureResult<(), GroupDecisionError>;

    /// Refuse to join the invited group with the supplied reason and remove the
    /// pending invitation and any inactive group material. Success confirms the removals committed.
    fn reject(self: Box<Self>, reason: RejectionReason) -> FutureResult<(), GroupDecisionError>;
}

/// Callback for applications to accept or reject one migration proposal.
///
/// Calling either method consumes the responder and submits the decision immediately.
/// Await the returned observer to learn the outcome. Dropping it leaves the decision in flight.
/// The application must only respond to pending work. If recovery calls for retrying a
/// decision that failed before commit, obtain a fresh responder for that work.
pub trait MigrationProposalResponder: Send {
    /// Accept the proposal into local migration activation state.
    ///
    /// Empty and inline initial snapshots activate the new group before this
    /// call succeeds. On success, [`ReplicationEventListener`] has accepted the
    /// [`ReplicationEvent::DataChanged`] event with [`DataChangeLineage::GroupReplacement`].
    /// Applications should ingest the complete replacement from that event.
    /// A metadata-only snapshot causes terminal removal of the pending work and
    /// inactive group material, reported as [`GroupDecisionFailure::UnsupportedInitialSnapshot`].
    fn accept(self: Box<Self>) -> FutureResult<(), GroupDecisionError>;

    /// Refuse the proposed migration with the supplied reason and remove the
    /// pending proposal and any inactive group material. Success confirms the removals committed.
    fn reject(self: Box<Self>, reason: RejectionReason) -> FutureResult<(), GroupDecisionError>;
}

/// Optional rejection reasons reported back to the framework.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum RejectionReason {
    PolicyDenied,
    UserDenied,
    UnsupportedInitialSnapshot,
    UnsupportedSchemaEpoch,
    IncompatibleMembership,
    Other(String),
}

/// Application listener callback interface.
///
/// Callbacks originate from the internally owned replication runtime, not
/// necessarily from the executor which loaded it. Implementations must not
/// assume a particular invocation thread or executor. They can bridge events
/// to an application task, channel, or event bus through the returned
/// [`BoxFuture`].
///
/// The producing runtime component awaits the returned future, so listener
/// implementations should keep the hand-off bounded and avoid blocking work.
/// Returning an error reports that the application did not accept the event.
/// A return value of `Ok(())` confirms acceptance at the application boundary.
/// If the listener queues work for later processing, the application must
/// detect a subsequent failure and recover its materialised view before
/// continuing ordinary work. A separate API request's rejection does not resolve a
/// listener failure or remove the need to resynchronise the application view.
pub trait ReplicationEventListener: Send + Sync {
    fn on_event(&self, event: ReplicationEvent) -> BoxFuture<'_, Result<(), ListenerError>>;
}

/// Application-facing replication control surface.
///
/// This executor-independent trait may be retained as an
/// `Arc<dyn ReplicationApi>` in application state. All clones share one
/// internal runtime and lifecycle. A graceful application exit must await
/// [`Self::shutdown`] before closing the caller-owned replication store.
/// Methods returning a [`FutureResult`] initiate their requests at call time.
pub trait ReplicationApi: Send + Sync {
    /// Return a separate read-only diagnostics API for this runtime.
    ///
    /// Queries through the returned API report [`ApiError::RuntimeUnavailable`] after shutdown.
    fn diagnostics(&self) -> Arc<dyn FlotsyncDiagnostics>;

    /// Return the immutable local group-state snapshot current at this instant.
    ///
    /// The returned snapshot remains readable and internally consistent while its [`Arc`] is
    /// held, including after shutdown. Acquire a fresh snapshot when current membership or
    /// lifecycle matters. This is a local metadata view. A peer frontier, a particular request's
    /// progress, and application listener health cannot be inferred from it.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::RuntimeUnavailable`] after shutdown and
    /// [`ApiError::RuntimeLifecyclePoisoned`] if runtime lifecycle access fails.
    fn group_state(&self) -> ApiResult<Arc<dyn ReplicationGroupSnapshot>, Infallible>;

    /// Shut this runtime down gracefully.
    ///
    /// Calling this method immediately closes admission to new work on all clones of
    /// this handle and starts cleanup. Calls that require the live runtime report
    /// [`ApiError::RuntimeUnavailable`].
    /// Cleanup stops the live replication components in dependency order and then
    /// shuts down the underlying runtime system.
    ///
    /// The returned future observes the shared result. Cleanup runs even if
    /// callers never poll their futures or drop them before completion.
    ///
    /// The application may close its replication store after either result, once it has
    /// finished with or dropped any application-held providers that retain store reads.
    /// `Ok(())` confirms that the runtime has finished using the store. If shutdown returns an
    /// error, operations still unwinding in the runtime may fail when accessing the closed store.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::OperationFailed`] if graceful shutdown fails.
    fn shutdown(&self) -> FutureResult<(), ApiError>;

    /// Return the local member's shareable identity-free public key bundle.
    ///
    /// Applications can encode this bundle for transfer to another user or
    /// device. The returned key material is public; it does not include member
    /// identity, local trust evidence, private keys, or policy state.
    ///
    /// # Errors
    ///
    /// Restore access to the runtime if dispatch fails or the reply is lost.
    fn local_public_key_bundle(&self) -> FutureResult<PublicKeyBundle, ApiError<Infallible>>;

    /// Return stored member-key identities with explicit local trust and fingerprint block status.
    ///
    /// This report does not evaluate authority permissions
    /// or whether a later group-creation request will be accepted.
    ///
    /// # Errors
    ///
    /// Returns a store read failure if the report cannot be obtained. Restore access to the
    /// runtime if dispatch fails or the reply is lost.
    fn known_member_keys(
        &self,
    ) -> FutureResult<security::KnownMemberKeysReport, security::KnownMemberKeysError>;

    /// Return the locally stored public key bundle for an exact member and fingerprint.
    ///
    /// A binding from [`Self::known_member_keys`] can supply the member and fingerprint.
    /// `Some` contains that binding's identity-free bundle, regardless of trust or block state.
    /// `None` means the exact binding is absent. This lookup uses only the local store and
    /// leaves trust and block state unchanged.
    ///
    /// # Errors
    ///
    /// Returns a store read failure or invalid-data failure if the binding cannot be read or its
    /// stored keys are inconsistent. Restore access to the runtime if dispatch fails or the reply
    /// is lost.
    fn known_public_key_bundle(
        &self,
        key_id: MemberKeyId,
    ) -> FutureResult<Option<PublicKeyBundle>, security::KnownPublicKeyBundleError>;

    /// Assess one decoded public key bundle against the running system's local security state.
    ///
    /// Read-only assessment does not store observed key material, record trust
    /// evidence, or change blocked-key state. Requests may instead ask the
    /// running system to store candidate member bindings before reporting, still
    /// without adding trust evidence. Applications use the returned report to
    /// present fingerprint, known identity bindings, local trust, blocked status,
    /// and authority decisions before recording user feedback.
    ///
    /// Read-only assessment can successfully report a blocked fingerprint or denied authority.
    /// Successful candidate assessment confirms that the requested bindings were committed.
    ///
    /// # Errors
    ///
    /// A store access error carries its [commit status](super::CommitStatus). If a candidate
    /// write's commit returns an error, consult the nested
    /// [store classification](super::StoreError::classification) for any recovery needed before
    /// reading. After a commit error or a lost reply, assess the same bundle and candidates in
    /// read-only mode. Check which bindings are present before deciding whether to repeat the write.
    fn assess_public_key_bundle(
        &self,
        request: security::AssessPublicKeyBundleRequest,
    ) -> FutureResult<security::PublicKeyBundleReport, security::PublicKeyBundleAssessmentError>;

    /// Record user/application feedback for one decoded public key bundle.
    ///
    /// Trust feedback records local trust for an explicit member identity plus
    /// the bundle fingerprint. Block feedback records the fingerprint as
    /// globally blocked. Success confirms the requested feedback was committed.
    ///
    /// # Errors
    ///
    /// Trust of a globally blocked fingerprint is refused before commit. If commit returns an
    /// error, consult the nested [store classification](super::StoreError::classification)
    /// for any recovery needed before reading. After a commit error or a lost reply, assess the
    /// same bundle in read-only mode before repeating the write. Check explicit local trust for the
    /// exact member and fingerprint, or check the global block flag for block feedback.
    fn record_public_key_bundle_feedback(
        &self,
        request: security::RecordPublicKeyBundleFeedbackRequest,
    ) -> FutureResult<(), security::PublicKeyBundleFeedbackError>;

    /// Publish one local set of row mutations from a known group read token.
    ///
    /// The request token is the read position of the application state used to
    /// decide the mutation list. Mutations are interpreted as sparse field
    /// patches for each [`RowMutation::Upsert`]:
    /// fields omitted from the submitted [`RowValuesPatch`] are intentionally left
    /// unchanged in the current local state. [`RowMutation::Delete`] records a
    /// replicated row tombstone rather than physically removing the row from the
    /// store.
    ///
    /// Finite-state register transitions are checked against the write base
    /// established by the request token. A backwards transition produces
    /// [`PublishFieldRejection::BackwardFiniteStateTransition`]. A forward
    /// transition can merge into a newer local state that already has a higher
    /// index. A total-order target that loses in the write base's declared
    /// direction produces [`PublishFieldRejection::LosingTotalOrderRegisterWrite`].
    /// A target that advances the write base can lose when merged into newer
    /// local state.
    ///
    /// On success, the runtime has committed the update and row state in one
    /// local transaction, submitted best-effort live broadcast, and obtained
    /// listener acceptance for any visible row changes. A committed update
    /// with no visible row changes can return a receipt without a callback.
    /// Applications may record receipt cleanup immediately. The receipt
    /// establishes only local completion. Peer acknowledgement and exactly-once
    /// replay are outside this guarantee.
    ///
    /// The built-in runtime dispatches before returning the future. Dropping
    /// it or ceasing to wait for it can abandon the reply while publication
    /// continues. Recover coherent runtime and application state before replay
    /// if the reply is unavailable.
    ///
    /// # Errors
    ///
    /// [`PublishError`] reports the state of the whole atomic request and how
    /// the caller can respond. Row and field details identify where an error
    /// arose. [`ApiError::RuntimeUnavailable`] and [`ApiError::RuntimeLifecyclePoisoned`]
    /// occur before dispatch, so the attempt applied no mutations. Rejection leaves all
    /// mutations uncommitted, including when the batch produced no effective operations.
    /// A commit error or lost reply can follow successful persistence. A failed listener
    /// handoff after commit requires recovery before further ordinary work.
    fn publish_changes(
        &self,
        request: PublishChangesRequest,
    ) -> FutureResult<PublishReceipt, PublishError>;

    /// Ask one group member to report its replication progress for a group.
    ///
    /// Both local and remote requests check local membership and stored group readability.
    /// A local request returns the version vector from that store read. A remote request
    /// returns the target member's vector from a matching reply. If the target has recorded
    /// final versions for a group migration, it caps each entry at the corresponding final
    /// version. Either observation can already be stale when the caller receives it.
    ///
    /// # Errors
    ///
    /// Returns [`SummaryError`] for request validation, store or runtime failures, and remote
    /// response timeout. A timeout establishes no peer frontier or evidence of delivery or
    /// reachability. Keep any previous observation at its original freshness. The query can
    /// be retried.
    fn request_summary(&self, request: SummaryRequest) -> FutureResult<Summary, SummaryError>;

    /// Create one new fixed-membership replication group rooted at this member.
    ///
    /// The request must include the local member. The runtime normalises the member order
    /// to place the creator first. It trims names and rejects an empty result.
    /// Invitation messages are carried verbatim and may be empty. New groups start empty.
    ///
    /// Calling this method submits creation. Await the optional observer to learn the outcome.
    /// Dropping the observer leaves the submitted work in flight.
    ///
    /// For groups with remote members, the runtime stores the group as
    /// [`ReplicationGroupLifecycle::Distributing`], publishes the invitation batch to the
    /// reliable delivery scheduler and then opens the group for writes. Invitation transport
    /// and recipient acceptance may still be pending. A group with only the local member opens
    /// directly in its creation transaction.
    /// Success also confirms that [`ReplicationEventListener`] accepted the empty
    /// [`ReplicationEvent::DataChanged`] with [`DataChangeLineage::GroupIntroduced`]
    /// and the group's initial read position.
    /// The listener must process the introduction as specified by
    /// [`ReplicationEvent::DataChanged`], including applying its position to the application's
    /// stored [`ApplicationReadToken`] before publishing the first changes.
    ///
    /// # Errors
    ///
    /// [`CreateGroupError`] describes the creation outcome and recovery advice.
    /// [`ApiError::RuntimeUnavailable`] and [`ApiError::RuntimeLifecyclePoisoned`] occur before
    /// dispatch. [`ApiError::ReplyLost`] leaves the outcome unknown without a group ID.
    /// [`CreateGroupFailure::status`] reports what is known when creation returns an operation
    /// failure. The application must reload and reconcile from the store after a lost reply or
    /// uncertain creation commit before deciding whether to create again. If the group has
    /// committed, use its ID to inspect the existing group or recover its application view.
    /// A new creation request allocates a different group.
    ///
    /// The observer receives the first postcommit failure. Only the runtime can resume
    /// distribution. It retries transient failures at a fixed delay controlled by
    /// `flotsync.replication.runtime.group-distribution.retry-delay` (60 seconds by default).
    /// After a permanent failure, correct the reported cause and restart the runtime to resume
    /// the stored work. If the group opens after a retry in the same session, the runtime still
    /// sends the listener its introduction. For groups recovered after restart, application
    /// reconciliation supplies the application view at startup and subsequent opening updates
    /// the runtime lifecycle.
    fn create_group(&self, req: CreateGroupRequest) -> FutureResult<GroupId, CreateGroupError>;

    /// Submit a membership replacement for an existing replication group.
    ///
    /// Calling this method submits the replacement. The runtime prepares the initial snapshot
    /// from `req.group_id` and creates a successor for the requested member set.
    /// Dropping the optional result observer leaves the submitted work running.
    ///
    /// Continuing remote members receive old-group-scoped migration proposals;
    /// newly added members receive new-group-scoped invitations with migration
    /// source context. The activation listener event reports
    /// [`DataChangeLineage::GroupReplacement`], including when both group views are empty.
    /// Row providers for continuing members include row correspondence and the predecessor's final
    /// versions. Row providers for newly added members indicate that the predecessor is unavailable.
    /// [`GroupNameUpdate`] is resolved locally before those messages are built;
    /// replacement names are trimmed and rejected if empty. Setup carries the supplied optional
    /// message verbatim.
    ///
    /// Receiver-side mediation is governed by [`GroupInvitationPolicy`] and
    /// [`GroupMigrationPolicy`].
    ///
    /// The old group becomes read-only when the migration is accepted and
    /// becomes closed when local target-group activation commits. Closed groups
    /// remain available to the replication protocol for bounded catch-up, but
    /// no longer interact with the application.
    ///
    /// The runtime stages all remote setup messages before accepting the replacement. The
    /// predecessor can still receive writes while staging is in progress. Acceptance requires
    /// the predecessor to remain open at the same final versions used to prepare the replacement
    /// and to have no competing accepted direction. On
    /// [`ChangeGroupMembershipFailure::AcceptanceConflict`], check whether the predecessor
    /// still accepts membership changes before retrying.
    ///
    /// The runtime publishes
    /// the batch after local activation commits with the successor in
    /// [`ReplicationGroupLifecycle::Distributing`]. The successor opens for writes after
    /// publication. A successor with only the local member opens in the activation transaction.
    /// Success returns the replacement ID after the successor opens and the listener accepts the
    /// local replacement event. Delivery and recipient acceptance may still be pending.
    ///
    /// # Errors
    ///
    /// [`ChangeGroupMembershipFailure::status`] reports what is known about local progress after
    /// an operation failure. The application must use the existing direction to recover any
    /// accepted replacement. After an uncertain acceptance outcome or [`ApiError::ReplyLost`],
    /// the application must reload and reconcile group and row state before deciding whether another
    /// request is appropriate. A lost reply leaves the successor ID unknown.
    /// [`ApiError::RuntimeUnavailable`] and [`ApiError::RuntimeLifecyclePoisoned`] occur before
    /// dispatch.
    ///
    /// The observer receives the first failure after acceptance. The runtime retries transient
    /// activation and distribution failures using the same fixed delay as
    /// [`Self::create_group`]. After a permanent failure, correct the reported cause and restart
    /// the runtime to resume the stored work. Startup resumes accepted replacements and pending
    /// distribution. If startup finds the successor already distributing, the application
    /// reconciles the replacement during startup and subsequent opening updates its lifecycle.
    fn change_group_membership(
        &self,
        req: ChangeGroupMembershipRequest,
    ) -> FutureResult<MigrationId, ChangeGroupMembershipError>;
}

/// Current encrypted-store-secret setup for the active security-storage slice.
///
/// Version `1` denotes XChaCha20-Poly1305 with random nonces and authenticated
/// data chosen by the encryption boundary. Store implementations persist the
/// numeric value opaquely and must not derive cipher behaviour from it.
pub(crate) const STORE_SECRET_CRYPTO_V1: StoreSecretCryptoVersion =
    StoreSecretCryptoVersion::new(1);

/// Canonical ordered member-key set for one persisted replication group.
#[derive(Clone)]
pub struct GroupMemberKeys {
    /// Exact member-key bindings in canonical group order.
    ordered_member_keys: Vec<MemberKeyId>,
    /// Member identity to canonical index lookup derived from `ordered_member_keys`.
    member_indices: TrieMap<MemberIndex>,
}

impl GroupMemberKeys {
    /// Build one indexed member-key set from canonical group member-key order.
    ///
    /// # Errors
    ///
    /// Returns [`GroupMembersError`] when the member-key list is empty, contains
    /// duplicate member identities, or exceeds the supported member count.
    ///
    /// # Panics
    ///
    /// Panics only if a member index cannot be found after the same member keys
    /// were already accepted by [`GroupMembers`].
    pub fn from_ordered_member_keys(
        ordered_member_keys: impl IntoIterator<Item = MemberKeyId>,
    ) -> Result<Self, GroupMembersError> {
        let ordered_member_keys: Vec<_> = ordered_member_keys.into_iter().collect();
        let members = GroupMembers::from_ordered_members(
            ordered_member_keys
                .iter()
                .map(|member_key| member_key.member_id.clone()),
        )?;
        let mut member_indices = TrieMap::new();
        for member_key in &ordered_member_keys {
            let member_index = members
                .member_index(&member_key.member_id)
                .expect("member index exists after building members from the same keys");
            member_indices.insert(member_key.member_id.clone(), member_index);
        }
        Ok(Self {
            ordered_member_keys,
            member_indices,
        })
    }

    /// Return the exact member-key bindings in canonical group order.
    #[must_use]
    pub fn ordered_member_keys(&self) -> &[MemberKeyId] {
        &self.ordered_member_keys
    }

    /// Return the member identities in canonical group order.
    #[must_use]
    pub fn member_ids(&self) -> impl ExactSizeIterator<Item = &MemberIdentity> + '_ {
        self.ordered_member_keys
            .iter()
            .map(|member_key| &member_key.member_id)
    }

    /// Convert this exact key set into an identity-only indexed group view.
    ///
    /// # Errors
    ///
    /// See [`GroupMembersError`] for failure conditions. Construction should
    /// only fail if this value was built from inconsistent internal state.
    pub fn to_group_members(&self) -> Result<GroupMembers, GroupMembersError> {
        GroupMembers::from_ordered_members(self.member_ids().cloned())
    }

    /// Return whether this group contains `member_id`.
    #[must_use]
    pub fn contains_member(&self, member_id: &MemberIdentity) -> bool {
        self.member_indices.get(member_id).is_some()
    }

    /// Return the canonical member index assigned to `member_id`, if present.
    #[must_use]
    pub fn member_index(&self, member_id: &MemberIdentity) -> Option<MemberIndex> {
        self.member_indices.get(member_id).copied()
    }

    /// Return the exact key binding for `member_id`, if present.
    #[must_use]
    pub fn member_key(&self, member_id: &MemberIdentity) -> Option<&MemberKeyId> {
        let member_index = self.member_index(member_id)?;
        self.member_key_at_index(member_index)
    }

    /// Return the exact key binding assigned to one canonical group index.
    #[must_use]
    pub fn member_key_at_index(&self, index: MemberIndex) -> Option<&MemberKeyId> {
        self.ordered_member_keys.get(index.as_u32() as usize)
    }

    /// Return whether this member-key set is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ordered_member_keys.is_empty()
    }

    /// Return the number of exact member-key bindings in this group.
    #[must_use]
    pub fn len(&self) -> usize {
        self.ordered_member_keys.len()
    }
}

impl fmt::Debug for GroupMemberKeys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GroupMemberKeys")
            .field("ordered_member_keys", &self.ordered_member_keys)
            .finish_non_exhaustive()
    }
}

impl PartialEq for GroupMemberKeys {
    fn eq(&self, other: &Self) -> bool {
        self.ordered_member_keys == other.ordered_member_keys
    }
}

impl Eq for GroupMemberKeys {}

/// Selects the application-access lifecycle to install when a group activates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupActivationMode {
    /// The group opens immediately for local writes and replication.
    Open,
    /// The group remains readable while its setup is distributed.
    Distributing,
}

/// Application-access lifecycle for one hosted replication group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplicationGroupLifecycle {
    /// The group can be read while the runtime distributes its setup to other members.
    /// Local publication and membership replacement are disabled. The runtime ignores inbound
    /// updates during distribution and starts catch-up for missed updates when the group opens.
    Distributing,
    /// The group accepts application reads, writes, and membership changes.
    Open,
    /// Local writes are disabled while accepted migration activation completes.
    ReadOnly {
        /// Accepted target group used to identify exact proposal replays.
        successor_group_id: GroupId,
        /// Immutable old-group replay cut carried by the accepted proposal.
        final_versions: VersionVector,
    },
    /// The group remains available only for bounded replication and catch-up.
    Closed {
        /// Accepted target group used to identify exact proposal replays.
        successor_group_id: GroupId,
        /// Immutable old-group replay cut carried by the accepted proposal.
        final_versions: VersionVector,
    },
}

impl ReplicationGroupLifecycle {
    /// Return whether application code may publish or change membership.
    #[must_use]
    pub const fn is_writable(&self) -> bool {
        matches!(self, Self::Open)
    }

    /// Return whether application code may read rows or request summaries.
    #[must_use]
    pub const fn is_readable(&self) -> bool {
        !matches!(self, Self::Closed { .. })
    }

    /// Return whether newly applied remote rows should reach the listener.
    #[must_use]
    pub const fn emits_data_changes(&self) -> bool {
        matches!(self, Self::Open | Self::ReadOnly { .. })
    }

    /// Return the immutable migration cut if the group has accepted a successor.
    #[must_use]
    pub const fn final_versions(&self) -> Option<&VersionVector> {
        match self {
            Self::Distributing | Self::Open => None,
            Self::ReadOnly { final_versions, .. } | Self::Closed { final_versions, .. } => {
                Some(final_versions)
            }
        }
    }

    /// Return the successor if the group has accepted one.
    #[must_use]
    pub const fn successor_group_id(&self) -> Option<GroupId> {
        match self {
            Self::Distributing | Self::Open => None,
            Self::ReadOnly {
                successor_group_id, ..
            }
            | Self::Closed {
                successor_group_id, ..
            } => Some(*successor_group_id),
        }
    }

    /// Bound one replication frontier by this lifecycle's migration cut.
    #[must_use]
    pub fn bound_versions(&self, versions: &VersionVector) -> VersionVector {
        match self.final_versions() {
            Some(final_versions) => versions.greatest_lower_bound(final_versions),
            None => versions.clone(),
        }
    }

    /// Return whether the group can process inbound updates and use peer summaries for catch-up.
    pub(crate) const fn accepts_inbound_replication(&self) -> bool {
        !matches!(self, Self::Distributing)
    }
}

/// One persisted replication group together with its local progress.
///
/// This is the group-level record that anchors dataset snapshots and persisted
/// replication updates in the store. The canonical member order is significant
/// because it defines the stable `MemberIndex` values used in version vectors
/// and `UpdateId.node_index`. Sensitive group-security material is already
/// encrypted by the setup/runtime boundary before it enters the store.
///
/// [`Default`] provides an incomplete base for named struct-update syntax.
/// Store/runtime boundaries reject it until all required fields are supplied.
#[derive(Clone, PartialEq, Eq)]
pub struct ReplicationGroupRecord {
    /// Stable replication-group identifier.
    pub group_id: GroupId,
    /// Optional application-facing display name; `None` means unnamed.
    pub group_name: Option<String>,
    /// Canonical exact member-key order for the group.
    pub member_keys: GroupMemberKeys,
    /// Position of the local member within `member_keys`.
    pub local_member_index: MemberIndex,
    /// Dataset schemas fixed for the lifetime of this group.
    pub group_schema: GroupSchema,
    /// Last applied version vector stored for this group.
    pub version_vector: VersionVector,
    /// Current application-access and replication lifecycle.
    pub lifecycle: ReplicationGroupLifecycle,
    /// Already-encrypted group-security material needed by runtime operation.
    pub security_material: EncryptedGroupSecurityMaterial,
}

impl Default for ReplicationGroupRecord {
    fn default() -> Self {
        Self {
            group_id: GroupId::NIL,
            group_name: None,
            member_keys: invalid_default_group_member_keys(),
            local_member_index: MemberIndex::new(u32::MAX),
            group_schema: GroupSchema::default(),
            version_vector: VersionVector::initial(NonZeroUsize::MIN),
            lifecycle: ReplicationGroupLifecycle::Open,
            security_material: invalid_default_group_security_material(),
        }
    }
}

impl ReplicationGroupRecord {
    /// Split active progress from group material shared with pending setup.
    #[must_use]
    pub fn into_parts(self) -> (ReplicationGroupMaterialRecord, ReplicationGroupActiveState) {
        let material = ReplicationGroupMaterialRecord {
            group_id: self.group_id,
            group_name: self.group_name,
            member_keys: self.member_keys,
            local_member_index: self.local_member_index,
            group_schema: self.group_schema,
            security_material: self.security_material,
        };
        let active_state = ReplicationGroupActiveState {
            version_vector: self.version_vector,
            lifecycle: self.lifecycle,
        };
        (material, active_state)
    }

    /// Return the number of members encoded in this record.
    ///
    /// # Panics
    ///
    /// Panics if the record contains an empty member set.
    #[must_use]
    pub fn member_count(&self) -> NonZeroUsize {
        NonZeroUsize::new(self.member_keys.len())
            .expect("replication group records must not contain an empty member set")
    }

    /// Return member identities in canonical group order.
    #[must_use]
    pub fn member_ids(&self) -> impl ExactSizeIterator<Item = &MemberIdentity> + '_ {
        self.member_keys.member_ids()
    }

    /// Return the local member identity referenced by `local_member_index`.
    ///
    /// Store implementations must preserve the invariant that `local_member_index
    /// < member_keys.len()`.
    ///
    /// # Panics
    ///
    /// Panics if the stored local member index is outside the stored member-key
    /// order.
    #[must_use]
    pub fn local_member(&self) -> &MemberIdentity {
        &self
            .member_keys
            .member_key_at_index(self.local_member_index)
            .expect("replication group local member index must be in bounds")
            .member_id
    }

    /// Return whether another active record has the same group definition.
    ///
    /// Name metadata, active progress, and encrypted security material
    /// are intentionally not part of the definition comparison.
    #[must_use]
    pub fn matches_definition(&self, other: &Self) -> bool {
        self.group_id == other.group_id
            && self.member_keys == other.member_keys
            && self.local_member_index == other.local_member_index
            && self
                .group_schema
                .has_same_schema_definitions(&other.group_schema)
    }

    /// Return whether this active group is compatible with stored material
    /// for the same group id.
    ///
    /// This intentionally ignores name metadata and `version_vector`:
    /// active groups may refresh metadata and may already have applied local
    /// progress beyond the initial bootstrap state. All identity, schema, and
    /// security material must still match exactly.
    #[must_use]
    pub fn matches_group_material(&self, material: &ReplicationGroupMaterialRecord) -> bool {
        material.matches_definition(
            self.group_id,
            &self.member_keys,
            self.local_member_index,
            &self.group_schema,
        ) && self.security_material == material.security_material
    }
}

/// Persisted state that distinguishes active group material from inactive setup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicationGroupActiveState {
    /// Last applied version vector stored for the active group.
    pub version_vector: VersionVector,
    /// Current application-access and replication lifecycle.
    pub lifecycle: ReplicationGroupLifecycle,
}

/// Stored group definition and local security material, independent of activation.
///
/// Material may exist before the group becomes externally active. Dataset rows,
/// update logs, and active progress remain anchored to [`ReplicationGroupRecord`]
/// through the store's separate active-group marker.
///
/// [`Default`] provides an incomplete base for named struct-update syntax.
/// Store/runtime boundaries reject it until all required fields are supplied.
#[derive(Clone, PartialEq, Eq)]
pub struct ReplicationGroupMaterialRecord {
    /// Stable replication-group identifier.
    pub group_id: GroupId,
    /// Optional application-facing display name; `None` means unnamed.
    pub group_name: Option<String>,
    /// Canonical exact member-key order for the group.
    pub member_keys: GroupMemberKeys,
    /// Position of the local member within `member_keys`.
    pub local_member_index: MemberIndex,
    /// Dataset schemas fixed for the lifetime of this group.
    pub group_schema: GroupSchema,
    /// Already-encrypted group-security material needed by runtime operation.
    pub security_material: EncryptedGroupSecurityMaterial,
}

impl Default for ReplicationGroupMaterialRecord {
    fn default() -> Self {
        Self {
            group_id: GroupId::NIL,
            group_name: None,
            member_keys: invalid_default_group_member_keys(),
            local_member_index: MemberIndex::new(u32::MAX),
            group_schema: GroupSchema::default(),
            security_material: invalid_default_group_security_material(),
        }
    }
}

impl ReplicationGroupMaterialRecord {
    /// Return whether this material has the supplied group definition.
    ///
    /// Name metadata and encrypted security material are intentionally
    /// excluded so callers can reject structural conflicts before performing
    /// metadata refreshes or cryptographic checks.
    #[must_use]
    pub fn matches_definition(
        &self,
        group_id: GroupId,
        member_keys: &GroupMemberKeys,
        local_member_index: MemberIndex,
        group_schema: &GroupSchema,
    ) -> bool {
        self.group_id == group_id
            && self.member_keys == *member_keys
            && self.local_member_index == local_member_index
            && self.group_schema.has_same_schema_definitions(group_schema)
    }

    /// Return the number of members encoded in this material.
    ///
    /// # Panics
    ///
    /// Panics if an invalid material record was constructed with no member keys.
    #[must_use]
    pub fn member_count(&self) -> NonZeroUsize {
        NonZeroUsize::new(self.member_keys.len())
            .expect("replication group material must not contain an empty member set")
    }

    /// Combine this material with active progress.
    #[must_use]
    pub fn activate(self, version_vector: VersionVector) -> ReplicationGroupRecord {
        ReplicationGroupRecord {
            group_id: self.group_id,
            group_name: self.group_name,
            member_keys: self.member_keys,
            local_member_index: self.local_member_index,
            group_schema: self.group_schema,
            version_vector,
            lifecycle: ReplicationGroupLifecycle::Open,
            security_material: self.security_material,
        }
    }
}

/// Return whether this group makes the local member responsible for setup distribution.
///
/// The setup sender is always member zero in the new group. A setup needs
/// outgoing distribution exactly when that sender is local and there is at
/// least one other member.
pub(crate) fn requires_setup_distribution(local_index: MemberIndex, member_count: usize) -> bool {
    local_index == MemberIndex::new(0) && member_count > 1
}

impl fmt::Debug for ReplicationGroupMaterialRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplicationGroupMaterialRecord")
            .field("group_id", &self.group_id)
            .field("group_name", &self.group_name)
            .field("member_keys", &self.member_keys)
            .field("local_member_index", &self.local_member_index)
            .field("group_schema", &self.group_schema)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for ReplicationGroupRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicationGroupRecord")
            .field("group_id", &self.group_id)
            .field("group_name", &self.group_name)
            .field("member_keys", &self.member_keys)
            .field("local_member_index", &self.local_member_index)
            .field("group_schema", &self.group_schema)
            .field("version_vector", &self.version_vector)
            .field("lifecycle", &self.lifecycle)
            .field("security_material", &self.security_material)
            .finish()
    }
}

/// Build the empty member-key sentinel used only by aggregate defaults.
fn invalid_default_group_member_keys() -> GroupMemberKeys {
    GroupMemberKeys {
        ordered_member_keys: Vec::new(),
        member_indices: TrieMap::new(),
    }
}

//! Mutable route-establishment state and manual watch reconciliation.

use flotsync_core::{MemberIdentity, member::TrieSet};
use flotsync_discovery::protocol::DiscoveryRoute;
use flotsync_messages::discovery as discovery_proto;
use flotsync_security::{FrameSignature, KeyFingerprint};
use kompact::prelude::ScheduledTimer;
use snafu::Snafu;
use std::{borrow::Cow, time::Instant};
use uuid::Uuid;

/// Manual route-establishment watch supplied by a local caller.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchedRoute {
    /// Route endpoint that should be probed through the route-establishment protocol.
    pub route: DiscoveryRoute,
    /// Optional member that must prove ownership of this route before publication.
    pub expected_member: Option<MemberIdentity>,
}

/// Mutable state for one watched route.
pub struct WatchedRouteState {
    /// Current reasons to keep probing or publishing this route.
    pub interest: RouteInterest,
    /// Current verification lifecycle for this route.
    pub verification: RouteVerificationState,
    /// Members authenticated by the latest response containing a valid signed claim.
    pub identified_members: TrieSet,
    /// Records that an announcement-based probe should start on the next local endpoint binding.
    ///
    /// An announcement received while unbound or the loss of an endpoint with current
    /// verification sets this flag. Starting a probe clears it.
    pub probe_on_binding: bool,
    /// Owns the next scheduled manual probe, or is absent when no manual probe is scheduled.
    pub manual_probe_timer: Option<ScheduledTimer>,
    /// Counts attempts shared with the manual watch for the current lease.
    pub manual_renewal_attempts: ManualRenewalAttempts,
}

impl WatchedRouteState {
    /// Initial route state for a route with newly observed interest.
    pub fn new() -> Self {
        Self {
            interest: RouteInterest::NONE,
            verification: RouteVerificationState::Known,
            identified_members: TrieSet::new(),
            probe_on_binding: false,
            manual_probe_timer: None,
            manual_renewal_attempts: ManualRenewalAttempts::Unstarted,
        }
    }

    /// Return whether any source currently wants this route watched.
    pub fn should_watch(&self) -> bool {
        self.interest.should_watch()
    }

    /// Return the active probe state, if this route is being probed.
    pub fn pending_probe(&self) -> Option<&PendingProbe> {
        self.verification.pending_probe()
    }

    /// Return the published member set, or `None` if this route has no verified lease.
    pub fn reachable_members(&self) -> Option<&TrieSet> {
        self.verification
            .verified_route()
            .map(|verified| &verified.published_members)
    }

    /// Replace identities with those authenticated by the latest qualifying response.
    pub fn replace_identified_members(&mut self, members: TrieSet) {
        self.identified_members = members;
    }

    /// Replace the verification state and return the superseded timers for cancellation.
    ///
    /// A new lease or invalidation also resets the manual attempt count and the manual timer.
    pub fn replace_verification(&mut self, verification: RouteVerificationState) -> RouteTimers {
        let previous = std::mem::replace(&mut self.verification, verification);
        let mut timers = previous.into_timers();
        self.manual_renewal_attempts = ManualRenewalAttempts::Unstarted;
        timers.manual_probe = self.manual_probe_timer.take();
        timers
    }

    /// Restrict published members after route interest changes.
    ///
    /// The caller must invalidate verification if the new interest permits no members.
    pub fn reconcile_reachable_members_with_interest(&mut self) -> RouteInterestReconciliation {
        let (RouteVerificationState::Reachable(verified)
        | RouteVerificationState::Renewing { verified, .. }) = &mut self.verification
        else {
            return RouteInterestReconciliation::Unchanged;
        };
        match permitted_reachable_members(&self.interest, &verified.published_members) {
            Cow::Borrowed(_) => RouteInterestReconciliation::Unchanged,
            Cow::Owned(permitted_members) if permitted_members.is_empty() => {
                RouteInterestReconciliation::Withdraw
            }
            Cow::Owned(permitted_members) => {
                verified.published_members = permitted_members;
                RouteInterestReconciliation::Narrowed
            }
        }
    }
}

impl Default for WatchedRouteState {
    fn default() -> Self {
        Self::new()
    }
}

/// Interest sources for one watched route.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteInterest {
    /// Whether at least one plaintext `Peer` announcement named this route.
    pub peer_announced: bool,
    /// Manual member filter supplied through local route watch messages.
    pub manual: ManualMemberFilter,
}

impl RouteInterest {
    /// Empty route interest.
    pub const NONE: Self = Self {
        peer_announced: false,
        manual: ManualMemberFilter::None,
    };

    /// Return whether this route has any active interest source.
    pub fn should_watch(&self) -> bool {
        self.peer_announced || self.manual.should_watch()
    }

    /// Return whether this interest allows publishing a verified route for `member`.
    pub fn permits_member(&self, member: &MemberIdentity) -> bool {
        if self.manual.should_watch() {
            self.manual.permits_member(member)
        } else {
            self.peer_announced
        }
    }
}

/// Invalid manual route watch configuration.
#[derive(Clone, Debug, PartialEq, Eq, Snafu)]
pub enum ManualRouteWatchError {
    /// One route mixed constrained expected-member watches with an unconstrained watch.
    #[snafu(display(
        "manual route watches for {route:?} mix constrained and unconstrained member filters"
    ))]
    ConflictingMemberFilters {
        /// Route with conflicting manual watch filters.
        route: DiscoveryRoute,
    },
}

/// Manual member filter for a watched route.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ManualMemberFilter {
    /// No manual route watch names this route.
    #[default]
    None,
    /// Manual watches accept any verified local-group member.
    Any,
    /// Manual watches accept exactly this one member.
    /// (This is a memory optimisation of [[`Self::Members`]],
    /// to avoid the large Trie allocation for the common case where only a single member is
    /// expected.)
    Member(MemberIdentity),
    /// Manual watches accept only this set of expected members.
    Members(TrieSet),
}

impl ManualMemberFilter {
    /// Return whether this filter represents at least one manual watch.
    pub fn should_watch(&self) -> bool {
        !matches!(self, Self::None)
    }

    /// Add one expected member constraint, rejecting constrained/unconstrained conflicts.
    ///
    /// Multiple constrained watches union their expected members. Multiple unconstrained watches
    /// are idempotent. Mixing both forms is rejected so one caller cannot silently widen another
    /// caller's member constraint for the same route.
    pub fn try_add_expected_member(
        &mut self,
        route: DiscoveryRoute,
        expected_member: Option<MemberIdentity>,
    ) -> Result<(), ManualRouteWatchError> {
        if let Some(member) = expected_member {
            match self {
                Self::None => {
                    *self = Self::Member(member);
                    Ok(())
                }
                Self::Any => Err(ManualRouteWatchError::ConflictingMemberFilters { route }),
                Self::Member(existing_member) => {
                    if existing_member != &member {
                        let mut members = TrieSet::new();
                        members.insert(existing_member.clone());
                        members.insert(member);
                        *self = Self::Members(members);
                    }
                    Ok(())
                }
                Self::Members(members) => {
                    members.insert(member);
                    Ok(())
                }
            }
        } else {
            match self {
                Self::Members(_) | Self::Member(_) => {
                    Err(ManualRouteWatchError::ConflictingMemberFilters { route })
                }
                Self::Any => Ok(()),
                Self::None => {
                    *self = Self::Any;
                    Ok(())
                }
            }
        }
    }

    /// Return whether this filter allows publishing a verified route for `member`.
    pub fn permits_member(&self, member: &MemberIdentity) -> bool {
        match self {
            Self::None => false,
            Self::Any => true,
            Self::Member(permitted_member) => permitted_member == member,
            Self::Members(members) => members.contains(member),
        }
    }
}

/// Result of applying current route interest to published members.
pub enum RouteInterestReconciliation {
    /// No members were removed from the verified route.
    Unchanged,
    /// Some members were removed and the remaining verified members may stay published.
    Narrowed,
    /// All members must be removed and the existing lease and probe must be discarded.
    Withdraw,
}

/// Tracks how many renewal attempts the manual watch has used for the current lease.
pub enum ManualRenewalAttempts {
    /// No renewal attempt has started since this lease or manual watch began.
    Unstarted,
    /// The first attempt has started, allowing one scheduled retry if it fails.
    One,
    /// At least two attempts have started, so the watch must wait for expiry.
    TwoOrMore,
}

impl ManualRenewalAttempts {
    /// Count a renewal attempt initiated while the route is manually watched.
    pub fn count_attempt(&mut self) {
        *self = match self {
            Self::Unstarted => Self::One,
            Self::One | Self::TwoOrMore => Self::TwoOrMore,
        };
    }
}

/// Return current members when all are permitted, otherwise allocate only the permitted subset.
fn permitted_reachable_members<'a>(
    interest: &RouteInterest,
    members: &'a TrieSet,
) -> Cow<'a, TrieSet> {
    let all_members_permitted = members
        .owned_keys()
        .all(|member| interest.permits_member(&MemberIdentity::from(member)));
    if all_members_permitted {
        return Cow::Borrowed(members);
    }

    // `owned_keys` yields owned identifiers. Moving each key into `MemberIdentity` and back
    // lets the typed predicate inspect it and reuse accepted keys without cloning them.
    let permitted = members
        .owned_keys()
        .filter_map(|member| {
            let member = MemberIdentity::from(member);
            if interest.permits_member(&member) {
                Some(member.into_identifier())
            } else {
                None
            }
        })
        .collect();
    Cow::Owned(permitted)
}

/// Mutable verification state for one route.
pub enum RouteVerificationState {
    /// The route is watched and has not been probed.
    Known,
    /// An initial introduction probe is active and the route has no verified lease.
    Probing(PendingProbe),
    /// The route is published and has no active introduction probe.
    Reachable(VerifiedRoute),
    /// The route remains published under its existing lease while a renewal probe is active.
    Renewing {
        /// Owns the verified lease independently of the probe result.
        verified: VerifiedRoute,
        /// Owns the only active introduction probe for this route.
        pending_probe: PendingProbe,
    },
    /// A probe failed or verification ended, and the route is no longer published.
    Stale,
}

impl RouteVerificationState {
    /// Return whether there is no verified lease or active probe.
    pub fn is_inactive(&self) -> bool {
        matches!(self, Self::Known | Self::Stale)
    }

    /// Return the active probe, or `None` if no probe is being submitted or awaiting a response.
    pub fn pending_probe(&self) -> Option<&PendingProbe> {
        match self {
            Self::Probing(pending_probe) | Self::Renewing { pending_probe, .. } => {
                Some(pending_probe)
            }
            Self::Known | Self::Reachable(_) | Self::Stale => None,
        }
    }

    /// Return the verified lease in either published phase, or `None` if unpublished.
    pub fn verified_route(&self) -> Option<&VerifiedRoute> {
        match self {
            Self::Reachable(verified) | Self::Renewing { verified, .. } => Some(verified),
            Self::Known | Self::Probing(_) | Self::Stale => None,
        }
    }

    /// Return whether a new discovery or renewal probe can start at this time.
    pub fn can_start_probe(&self, now: Instant) -> bool {
        match self {
            Self::Known | Self::Stale => true,
            Self::Reachable(verified) => now >= verified.renewal_at && now < verified.expiry.at,
            Self::Probing(_) | Self::Renewing { .. } => false,
        }
    }

    /// Record a probe before submitting its transport request, preserving any verified lease.
    ///
    /// The caller must check that the route can start a probe before recording it.
    pub fn start_probe(&mut self, nonce: Uuid) {
        let pending_probe = PendingProbe {
            nonce,
            state: ProbeState::Submitting,
        };
        *self = match std::mem::replace(self, Self::Stale) {
            Self::Known | Self::Stale => Self::Probing(pending_probe),
            Self::Reachable(verified) => Self::Renewing {
                verified,
                pending_probe,
            },
            Self::Probing(_) | Self::Renewing { .. } => {
                unreachable!("cannot start a second probe for the same route")
            }
        };
    }

    /// Record the response timeout for the current probe after its transport submit succeeds.
    ///
    /// The caller must confirm that the matching probe is still being submitted.
    pub fn record_probe_sent(&mut self, timeout: RouteTimer) {
        match self {
            Self::Probing(pending_probe) | Self::Renewing { pending_probe, .. } => {
                pending_probe.state = ProbeState::AwaitingResponse { timeout };
            }
            Self::Known | Self::Reachable(_) | Self::Stale => {
                unreachable!("cannot record a successful submit without an active probe");
            }
        }
    }

    /// Record a failed send or unsuccessful probe, preserving any verified lease.
    ///
    /// Returns the former response timer for cancellation, or `None` if no timer was scheduled.
    pub fn fail_probe(&mut self) -> Option<ScheduledTimer> {
        match std::mem::replace(self, Self::Stale) {
            Self::Known | Self::Stale => None,
            Self::Probing(pending_probe) => pending_probe.into_timeout_handle(),
            Self::Reachable(verified) => {
                *self = Self::Reachable(verified);
                None
            }
            Self::Renewing {
                verified,
                pending_probe,
            } => {
                *self = Self::Reachable(verified);
                pending_probe.into_timeout_handle()
            }
        }
    }

    /// Take the timers owned by this verification state for cancellation.
    fn into_timers(self) -> RouteTimers {
        match self {
            Self::Known | Self::Stale => RouteTimers::default(),
            Self::Probing(pending_probe) => RouteTimers {
                probe_timeout: pending_probe.into_timeout_handle(),
                ..RouteTimers::default()
            },
            Self::Reachable(verified) => RouteTimers {
                lease_expiry: Some(verified.expiry.handle),
                ..RouteTimers::default()
            },
            Self::Renewing {
                verified,
                pending_probe,
            } => RouteTimers {
                probe_timeout: pending_probe.into_timeout_handle(),
                lease_expiry: Some(verified.expiry.handle),
                ..RouteTimers::default()
            },
        }
    }
}

/// Tracks the members published under one verified lease.
pub struct VerifiedRoute {
    /// Owns the hard lease expiry callback in both published phases.
    pub expiry: RouteTimer,
    /// Records the earliest time a renewal probe can start.
    pub renewal_at: Instant,
    /// Records the members for whom this route is published under the lease.
    pub published_members: TrieSet,
}

/// Tracks an active introduction probe from dispatch until response, failure or invalidation.
pub struct PendingProbe {
    /// Identifies the challenge the introduction response must answer.
    pub nonce: Uuid,
    /// Records whether transport has confirmed the send and a response timer has been scheduled.
    pub state: ProbeState,
}

impl PendingProbe {
    /// Return the response timer, or `None` while transport submit is in progress.
    pub fn timeout(&self) -> Option<&RouteTimer> {
        match &self.state {
            ProbeState::Submitting => None,
            ProbeState::AwaitingResponse { timeout } => Some(timeout),
        }
    }

    /// Return the timer handle for cancellation, or `None` if no response timer was scheduled.
    fn into_timeout_handle(self) -> Option<ScheduledTimer> {
        match self.state {
            ProbeState::Submitting => None,
            ProbeState::AwaitingResponse { timeout } => Some(timeout.handle),
        }
    }
}

/// Records whether an active probe has a response deadline.
pub enum ProbeState {
    /// The request is awaiting a transport result and already accepts matching responses.
    ///
    /// The response timeout starts only after transport confirms the send for an active probe.
    Submitting,
    /// Transport confirmed the send, and the probe is still waiting for a response.
    AwaitingResponse {
        /// Owns the callback and deadline for accepting a response.
        timeout: RouteTimer,
    },
}

/// Pairs a timer with its deadline so late replies can be rejected before the callback runs.
pub struct RouteTimer {
    /// Identifies the scheduled callback.
    pub handle: ScheduledTimer,
    /// Records the intended firing time according to the Kompact clock.
    pub at: Instant,
}

/// Holds the callbacks detached from a route so the component can cancel them.
#[derive(Default)]
pub struct RouteTimers {
    /// Holds the response timeout callback if one had been scheduled for the probe.
    pub probe_timeout: Option<ScheduledTimer>,
    /// Holds the expiry callback if the route had a verified lease.
    pub lease_expiry: Option<ScheduledTimer>,
    /// Holds the manual probe callback if a manual attempt had been scheduled.
    pub manual_probe: Option<ScheduledTimer>,
}

/// Introduction response after local probe matching but before trusted-key verification.
pub struct PartiallyVerifiedIntroduction {
    /// Identifies the watched route matched by the introduction and each prepared claim.
    pub route: DiscoveryRoute,
    /// Identifies the probe that must still be active when signature verification completes.
    pub nonce: Uuid,
    /// Claims whose structure and probe fields matched, but whose signatures are not yet trusted.
    pub claims: Vec<PendingClaimVerification>,
}

/// Signed claim material awaiting trusted-key verification.
pub struct PendingClaimVerification {
    /// Claimed member whose exact stored key material should verify this payload.
    pub member: MemberIdentity,
    /// Fingerprint of the exact public key bundle that should verify this payload.
    pub key_fingerprint: KeyFingerprint,
    /// Original signed claim, including the exact encoded payload covered by `signature`.
    pub claim: discovery_proto::SignedIntroductionClaim,
    /// Detached signature over `claim.claim_payload`.
    pub signature: FrameSignature,
}

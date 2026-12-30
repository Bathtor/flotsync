//! Application and automatic summary request protocol management.

use super::{
    errors::{InboundDeliveryError, InboundFailureAction, inbound},
    group_state::SharedGroupState,
    reply_api,
};
use crate::{
    api::{
        ReplicationGroupSnapshot,
        Summary,
        SummaryError,
        SummaryFailure,
        SummaryRequest,
        summary_failure,
    },
    codecs::messages::{
        RuntimeMessage,
        RuntimeMessageDecodeContext,
        SummaryMessage,
        SummaryRequestMessage,
    },
    delivery::{
        contracts::{
            ReliableDeliveryDuplicateStatus,
            ReliableDeliveryPort,
            ReliableDeliveryPortIndication,
            ReliableDeliveryPortRequest,
            ReliableDeliverySubmitOutcome,
            ReliableDeliverySubmitResult,
        },
        reliable_delivery::{
            ReliableDeliveryDeliver,
            ReliableDeliverySubmit,
            ReliableMessageEnvelope,
            ReliableMessageHeader,
        },
        shared::{MessageId, PlaintextPayload, ReliableMessageScope},
    },
};
use flotsync_core::{
    GroupId,
    MemberIdentity,
    member::TrieSet,
    membership::{GroupMemberships, SharedGroupMemberships},
};
use flotsync_messages::proto::{DecodeProtoViewWith, EncodeProto};
use flotsync_routes::{DiscoveryRouteUpdate, RouteDiscoveryPort, TransportRouteKey};
use flotsync_utils::{KClaimablePromise, OptionExt as _};
use iddqd::{BiHashItem, BiHashMap, bi_upcast};
use kompact::prelude::*;
use snafu::prelude::*;
use std::{
    collections::{HashMap, hash_map::RandomState},
    sync::Arc,
    time::{Duration, Instant},
};
use uuid::Uuid;

/// Local-actor messages understood by [`SummaryRequestManagerComponent`].
#[derive(Debug)]
pub(super) enum SummaryRequestManagerMessage {
    /// Ask one group member for its current group version vector.
    RequestSummary(Ask<SummaryRequest, Result<Summary, SummaryError>>),
    /// Requests peer summaries after a group opens on installation or after distribution.
    GroupOpened {
        /// Identifies the group whose new lifecycle has been published.
        group_id: GroupId,
    },
    /// Reports admission of one internal summary request.
    SummarySubmission(ReliableDeliverySubmitResult),
}

/// Validate the requested group and target against current local membership.
pub(super) fn validate_summary_membership(
    group_memberships: &dyn SharedGroupMemberships,
    request: &SummaryRequest,
) -> Result<(), SummaryFailure> {
    let memberships = group_memberships.snapshot();
    let members =
        memberships
            .members(&request.group_id)
            .context(summary_failure::UnknownGroupSnafu {
                group_id: request.group_id,
            })?;
    ensure!(
        members.contains(&request.target),
        summary_failure::TargetNotInGroupSnafu {
            group_id: request.group_id,
            target: request.target.clone(),
        }
    );
    Ok(())
}

/// Outstanding application summary request waiting for a matching runtime reply.
struct PendingSummaryRequest {
    group_id: GroupId,
    target: MemberIdentity,
    promise: KPromise<Result<Summary, SummaryError>>,
    timeout_timer: ScheduledTimer,
}

/// One group and peer whose internal summary operation is tracked.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct InternalSummaryTarget {
    group_id: GroupId,
    peer: MemberIdentity,
}

/// Identity and progress of one internal summary operation.
struct InternalSummaryRequest {
    /// Semantic group and peer key used to suppress duplicate operations.
    target: InternalSummaryTarget,
    /// Wire correlation and reliable-delivery message identity for this operation.
    operation_id: Uuid,
    /// Records delivery admission and the wait for a matching response.
    state: InternalSummaryState,
    /// Records that a direct reconnect requires a fresh observation once this operation ends.
    /// Reconnects coalesce while the original request is being delivered or awaiting a response.
    refresh_requested: bool,
}

/// Controls when an existing internal summary operation may submit again.
enum InternalSummaryState {
    /// Reliable delivery owes one admission reply for the current submission.
    Submitting,
    /// A matching peer summary is expected before the scheduled response timeout.
    AwaitingResponse(ScheduledTimer),
    /// The response timed out or delivery reported a pending duplicate. A group opening, direct
    /// reconnect or lease renewal can enquire using the existing message ID.
    Retryable,
    /// Delivery reported a pending duplicate and a deferred refresh requires another enquiry.
    /// The timer paces enquiries even if direct routes flap before it fires.
    EnquiryScheduled(ScheduledTimer),
    /// Delivery reported a verified acknowledgement. Group opening and lease renewal may start
    /// a fresh operation once the reservation deadline passes. A reconnect may start one immediately.
    Acknowledged { reserved_until: Instant },
}

impl InternalSummaryState {
    /// Returns `Some` for an active response or enquiry timer and `None` for other states.
    fn timer(&self) -> Option<&ScheduledTimer> {
        match self {
            Self::AwaitingResponse(timer) | Self::EnquiryScheduled(timer) => Some(timer),
            Self::Submitting | Self::Retryable | Self::Acknowledged { .. } => None,
        }
    }
}

impl BiHashItem for InternalSummaryRequest {
    type K1<'a> = &'a InternalSummaryTarget;
    type K2<'a> = Uuid;

    fn key1(&self) -> Self::K1<'_> {
        &self.target
    }

    fn key2(&self) -> Self::K2<'_> {
        self.operation_id
    }

    bi_upcast!();
}

/// Envelope metadata included in inbound summary fault logs.
#[derive(Clone, Debug)]
enum SummaryInboundContext {
    /// Recipient-addressed envelope handed over by reliable delivery.
    Reliable {
        sender: MemberIdentity,
        recipient: MemberIdentity,
        message_id: MessageId,
    },
}

impl SummaryInboundContext {
    fn reliable(header: &ReliableMessageHeader) -> Self {
        Self::Reliable {
            sender: header.sender.clone(),
            recipient: header.recipient.clone(),
            message_id: header.message_id,
        }
    }
}

impl std::fmt::Display for SummaryInboundContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reliable {
                sender,
                recipient,
                message_id,
            } => write!(
                f,
                "reliable delivery summary message {message_id} from {sender} to {recipient}"
            ),
        }
    }
}

/// Inbound summary failure paired with the envelope that caused it.
struct SummaryInboundFailure {
    context: SummaryInboundContext,
    error: Box<InboundDeliveryError>,
}

impl SummaryInboundFailure {
    fn new(context: SummaryInboundContext, error: InboundDeliveryError) -> Self {
        Self {
            context,
            error: Box::new(error),
        }
    }
}

/// Kompact component that owns summary request/response protocol state.
///
/// Direct-route availability, lease renewals and group openings trigger summary-based
/// synchronisation. The component tracks one current internal operation per group and peer.
/// Reconnects coalesce into one subsequent refresh. A response timeout leaves the existing ID
/// indexed so later triggers can enquire about delivery. A matching response or a delivery
/// acknowledgement permits a fresh operation.
#[derive(ComponentDefinition)]
pub(super) struct SummaryRequestManagerComponent {
    ctx: ComponentContext<Self>,
    reliable_delivery_port: RequiredPort<ReliableDeliveryPort>,
    route_discovery_port: RequiredPort<RouteDiscoveryPort<TransportRouteKey>>,
    local_member: MemberIdentity,
    group_state: Arc<SharedGroupState>,
    request_timeout: Duration,
    pending_summaries: HashMap<Uuid, PendingSummaryRequest>,
    /// Internal operations with atomic semantic-target and correlation indexes.
    // TODO(flotsync-vtw): Reliable delivery restores queued requests after a restart. A new
    // summary manager starts with an empty index and can queue another request for the same pair.
    internal_summaries: InternalSummaryRequests,
    /// Peers whose latest complete direct-route snapshot was non-empty.
    available_direct_peers: TrieSet,
}

impl SummaryRequestManagerComponent {
    pub(super) fn new(
        local_member: MemberIdentity,
        group_state: Arc<SharedGroupState>,
        request_timeout: Duration,
    ) -> Self {
        Self {
            ctx: ComponentContext::uninitialised(),
            reliable_delivery_port: RequiredPort::uninitialised(),
            route_discovery_port: RequiredPort::uninitialised(),
            local_member,
            group_state,
            request_timeout,
            pending_summaries: HashMap::new(),
            internal_summaries: BiHashMap::with_hasher(RandomState::new()),
            available_direct_peers: TrieSet::new(),
        }
    }

    /// Return whether the latest complete direct-route snapshot for `peer` was non-empty.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn knows_direct_route(&self, peer: &MemberIdentity) -> bool {
        self.available_direct_peers.contains(peer)
    }

    fn submit_reliable_runtime_message(
        &mut self,
        recipient: MemberIdentity,
        message_id: MessageId,
        message: &RuntimeMessage,
        reply_to: Option<Recipient<ReliableDeliverySubmitResult>>,
    ) {
        let payload = message.encode_proto_to_bytes();
        self.reliable_delivery_port
            .trigger(ReliableDeliveryPortRequest::Submit {
                submit: ReliableDeliverySubmit {
                    envelope: ReliableMessageEnvelope::<PlaintextPayload> {
                        header: ReliableMessageHeader {
                            sender: self.local_member.clone(),
                            recipient,
                            message_id,
                            scope: ReliableMessageScope::Group {
                                group_id: message.group_id(),
                            },
                        },
                        payload: PlaintextPayload { bytes: payload },
                    },
                },
                reply_to,
            });
    }

    /// Submit or retry an internal summary upon group opening or lease renewal.
    ///
    /// Enquires using the existing ID if the operation is retryable. If delivery was acknowledged,
    /// replaces the operation only after its ID reservation expires.
    fn submit_internal_summary_request(
        &mut self,
        target: &InternalSummaryTarget,
    ) -> Result<(), HandlerError> {
        let existing = self
            .internal_summaries
            .get1(target)
            .map(|request| (request.operation_id, &request.state));
        match existing {
            None => self.start_internal_summary_request(target),
            Some((operation_id, InternalSummaryState::Retryable)) => {
                self.enquire_internal_summary_delivery(operation_id)
            }
            Some((operation_id, InternalSummaryState::Acknowledged { reserved_until }))
                if self.ctx.system().now() >= *reserved_until =>
            {
                self.remove_internal_summary(operation_id)?;
                self.start_internal_summary_request(target)
            }
            Some(_) => {
                // Admission, response or an enquiry timer is pending, or the ID is reserved.
                Ok(())
            }
        }
    }

    /// Require a fresh observation after direct routes become available.
    ///
    /// Any indexed operation predates this availability transition. Its response or a confirmed
    /// delivery acknowledgement permits a fresh request. Enquire about delivery if the response
    /// wait has already timed out and no enquiry is pending.
    /// Returns an unrecoverable error if removal or insertion violates the operation indexes.
    fn refresh_internal_summary_on_availability(
        &mut self,
        target: &InternalSummaryTarget,
    ) -> Result<(), HandlerError> {
        /// Describes what to do once the operation index is available for mutation again.
        enum ReconnectAction {
            /// Starts a new operation for a target without one.
            Start,
            /// Submits a delivery enquiry for the timed-out or pending operation.
            Enquire(Uuid),
            /// Finishes the acknowledged operation and considers a fresh request.
            Finish(Uuid),
            /// Lets the outstanding admission reply or timer consider the refresh.
            Wait,
        }

        let action = if let Some(mut request) = self.internal_summaries.get1_mut(target) {
            request.refresh_requested = true;
            match request.state {
                InternalSummaryState::Retryable => ReconnectAction::Enquire(request.operation_id),
                InternalSummaryState::Acknowledged { .. } => {
                    ReconnectAction::Finish(request.operation_id)
                }
                InternalSummaryState::Submitting
                | InternalSummaryState::AwaitingResponse(_)
                | InternalSummaryState::EnquiryScheduled(_) => ReconnectAction::Wait,
            }
        } else {
            ReconnectAction::Start
        };
        match action {
            ReconnectAction::Start => self.start_internal_summary_request(target),
            ReconnectAction::Enquire(operation_id) => {
                self.enquire_internal_summary_delivery(operation_id)
            }
            ReconnectAction::Finish(operation_id) => self.finish_internal_summary(operation_id),
            ReconnectAction::Wait => {
                // The operation has recorded the refresh request and is already waiting.
                Ok(())
            }
        }
    }

    /// Start tracking and submit a new internal summary operation.
    fn start_internal_summary_request(
        &mut self,
        target: &InternalSummaryTarget,
    ) -> Result<(), HandlerError> {
        let operation_id = Uuid::new_v4();
        let request = InternalSummaryRequest {
            target: target.clone(),
            operation_id,
            state: InternalSummaryState::Submitting,
            refresh_requested: false,
        };
        if self.internal_summaries.insert_unique(request).is_ok() {
            debug!(self.log(), "Starting peer synchronisation with a summary request";
                "peer" => %target.peer, "group" => %target.group_id, "operation" => %operation_id);
            self.submit_internal_summary_message(target, operation_id);
            Ok(())
        } else {
            None.whatever_unrecoverable(format!(
                "new internal summary operation unexpectedly conflicts for group {} and peer {}",
                target.group_id, target.peer
            ))
        }
    }

    /// Enquire about delivery with the existing message ID. The operation must be indexed in
    /// the retryable state, and the caller must have checked current eligibility and reachability.
    /// Returns an unrecoverable error if the operation is missing or cannot submit in its state.
    fn enquire_internal_summary_delivery(
        &mut self,
        operation_id: Uuid,
    ) -> Result<(), HandlerError> {
        let target = {
            let mut request = self
                .internal_summaries
                .get2_mut(operation_id)
                .with_whatever_unrecoverable(|| {
                    format!("internal summary operation {operation_id} disappeared before enquiry")
                })?;
            if !matches!(request.state, InternalSummaryState::Retryable) {
                return None.whatever_unrecoverable(format!(
                    "internal summary operation {operation_id} cannot enquire while waiting"
                ));
            }
            request.state = InternalSummaryState::Submitting;
            request.target.clone()
        };
        debug!(self.log(), "Enquiring about delivery of a peer summary request";
            "peer" => %target.peer, "group" => %target.group_id, "operation" => %operation_id);
        self.submit_internal_summary_message(&target, operation_id);
        Ok(())
    }

    /// Schedules either a response deadline or a paced delivery enquiry for the operation.
    fn schedule_internal_summary_timer(
        &mut self,
        operation_id: Uuid,
        delay: Duration,
    ) -> ScheduledTimer {
        self.schedule_once(delay, move |component, expected_timer| {
            component.handle_internal_summary_timer(operation_id, &expected_timer)
        })
    }

    /// Submit one internal request with the operation identity already assigned to it.
    fn submit_internal_summary_message(
        &mut self,
        target: &InternalSummaryTarget,
        operation_id: Uuid,
    ) {
        let message = RuntimeMessage::SummaryRequest(SummaryRequestMessage {
            group_id: target.group_id,
            correlation_id: operation_id,
        });
        let reply_to = self
            .actor_ref()
            .recipient_with(SummaryRequestManagerMessage::SummarySubmission);
        self.submit_reliable_runtime_message(
            target.peer.clone(),
            MessageId(operation_id),
            &message,
            Some(reply_to),
        );
    }

    /// Updates the operation after its one outstanding admission reply and ignores obsolete feedback.
    ///
    /// Returns an unrecoverable error if the operation disappears after confirming it is submitting.
    fn handle_summary_submission(&mut self, result: ReliableDeliverySubmitResult) -> HandlerResult {
        let operation_id = result.message_id.0;
        if let Some(request) = self.internal_summaries.get2(&operation_id)
            && matches!(request.state, InternalSummaryState::Submitting)
        {
            // Delivery sends one reply per submission and we never overlap admissions for this
            // ID. A response can still remove the operation before the admission reply arrives.
            let state = match result.outcome {
                ReliableDeliverySubmitOutcome::Admitted => {
                    let timer =
                        self.schedule_internal_summary_timer(operation_id, self.request_timeout);
                    InternalSummaryState::AwaitingResponse(timer)
                }
                ReliableDeliverySubmitOutcome::Duplicate(
                    ReliableDeliveryDuplicateStatus::Pending,
                ) => {
                    if request.refresh_requested {
                        let delay = self.request_timeout.max(MIN_SUMMARY_ENQUIRY_INTERVAL);
                        let timer = self.schedule_internal_summary_timer(operation_id, delay);
                        InternalSummaryState::EnquiryScheduled(timer)
                    } else {
                        InternalSummaryState::Retryable
                    }
                }
                ReliableDeliverySubmitOutcome::Duplicate(
                    ReliableDeliveryDuplicateStatus::Acknowledged { reserved_until },
                ) => {
                    if request.refresh_requested {
                        self.finish_internal_summary(operation_id)?;
                        return Handled::OK;
                    }
                    InternalSummaryState::Acknowledged { reserved_until }
                }
                ReliableDeliverySubmitOutcome::Duplicate(
                    ReliableDeliveryDuplicateStatus::PermanentlyFailed { reason, .. },
                ) => {
                    // Reliable delivery already logs the failure at Error. Log our decision at
                    // Debug to avoid reporting the same failure again at Warning.
                    debug!(self.log(), "Abandoning peer summary request after permanent delivery failure";
                        "operation" => %operation_id, "reason" => ?reason);
                    self.remove_internal_summary(operation_id)?;
                    return Handled::OK;
                }
            };
            self.set_internal_summary_state(operation_id, state)?;
        }
        Handled::OK
    }

    /// Assigns the next state of an indexed operation whose admission or timer just completed.
    ///
    /// Returns an unrecoverable error if the checked operation is missing.
    fn set_internal_summary_state(
        &mut self,
        operation_id: Uuid,
        state: InternalSummaryState,
    ) -> Result<(), HandlerError> {
        let mut request = self
            .internal_summaries
            .get2_mut(operation_id)
            .with_whatever_unrecoverable(|| {
                format!("internal summary operation {operation_id} disappeared before state update")
            })?;
        request.state = state;
        Ok(())
    }

    /// Removes an operation that the caller has confirmed is indexed.
    ///
    /// Returns an unrecoverable error if the checked operation cannot be removed.
    fn remove_internal_summary(
        &mut self,
        operation_id: Uuid,
    ) -> Result<InternalSummaryRequest, HandlerError> {
        self.internal_summaries
            .remove2(operation_id)
            .with_whatever_unrecoverable(|| {
                format!("internal summary operation {operation_id} disappeared before removal")
            })
    }

    /// Stops tracking an operation after a matching summary or a delivery acknowledgement.
    ///
    /// Starts a deferred refresh if the peer is reachable and the group still qualifies.
    /// Returns an unrecoverable error if the operation is missing or the refresh conflicts
    /// with another indexed operation.
    fn finish_internal_summary(&mut self, operation_id: Uuid) -> Result<(), HandlerError> {
        let request = self.remove_internal_summary(operation_id)?;
        if let Some(timer) = request.state.timer() {
            self.cancel_timer(timer.clone());
        }
        if self.has_eligible_summary_refresh(&request) {
            self.start_internal_summary_request(&request.target)?;
        }
        Ok(())
    }

    /// Returns `true` when a refresh is requested, the peer is directly reachable and it is
    /// still a member of a group accepting replication. Returns `false` otherwise.
    fn has_eligible_summary_refresh(&self, request: &InternalSummaryRequest) -> bool {
        if request.refresh_requested && self.available_direct_peers.contains(&request.target.peer) {
            let snapshot = self.group_state.runtime_snapshot();
            let group_id = &request.target.group_id;
            snapshot
                .group(group_id)
                .is_some_and(|group| group.lifecycle().accepts_inbound_replication())
                && snapshot
                    .members(group_id)
                    .is_some_and(|members| members.contains(&request.target.peer))
        } else {
            false
        }
    }

    /// Request a summary from each currently reachable member of the opened group.
    fn handle_group_opened(&mut self, group_id: GroupId) -> HandlerResult {
        let snapshot = self.group_state.runtime_snapshot();
        if let Some(group) = snapshot
            .group(&group_id)
            .filter(|group| group.lifecycle().accepts_inbound_replication())
        {
            for peer in group.members() {
                if self.available_direct_peers.contains(&peer) {
                    // A route event may already have observed the newly published open group.
                    self.submit_internal_summary_request(&InternalSummaryTarget {
                        group_id,
                        peer,
                    })?;
                }
            }
        }
        Handled::OK
    }

    /// Request a fresh summary for each eligible shared group when direct routes become available.
    fn synchronise_with_available_peer(
        &mut self,
        peer: &MemberIdentity,
    ) -> Result<(), HandlerError> {
        self.synchronise_shared_groups(peer, Self::refresh_internal_summary_on_availability)
    }

    /// Apply the submission policy to each group that shares `peer` and accepts inbound replication.
    fn synchronise_shared_groups(
        &mut self,
        peer: &MemberIdentity,
        submit: fn(&mut Self, &InternalSummaryTarget) -> Result<(), HandlerError>,
    ) -> Result<(), HandlerError> {
        let snapshot = self.group_state.runtime_snapshot();
        let mut eligible_groups = snapshot
            .groups_with_member(peer)
            .filter(|group_id| {
                snapshot
                    .group(group_id)
                    .is_some_and(|group| group.lifecycle().accepts_inbound_replication())
            })
            .peekable();
        if eligible_groups.peek().is_none() {
            trace!(self.log(), "Reachable peer has no shared group ready to synchronise"; "peer" => %peer);
        }
        for group_id in eligible_groups {
            let target = InternalSummaryTarget {
                group_id,
                peer: peer.clone(),
            };
            submit(self, &target)?;
        }
        Ok(())
    }

    /// Track direct-route availability and synchronise when a peer becomes available or renews.
    fn handle_route_update(
        &mut self,
        update: DiscoveryRouteUpdate<TransportRouteKey>,
    ) -> HandlerResult {
        match update {
            DiscoveryRouteUpdate::PeerRoutes { peer, routes } if peer != self.local_member => {
                if routes.is_empty() {
                    self.available_direct_peers.remove(&peer);
                } else if self.available_direct_peers.insert(peer.clone()) {
                    self.synchronise_with_available_peer(&peer)?;
                } // else: The peer stayed available, so there is no transition to synchronise.
            }
            DiscoveryRouteUpdate::PeerRouteRenewed { peer } => {
                if peer != self.local_member && self.available_direct_peers.contains(&peer) {
                    self.synchronise_shared_groups(&peer, Self::submit_internal_summary_request)?;
                } // else: Only directly available remote peers qualify for synchronisation.
            }
            DiscoveryRouteUpdate::PeerRoutes { .. } | DiscoveryRouteUpdate::RelayRoutes { .. } => {
                // Local-peer snapshots and relay routes do not establish direct remote work.
            }
        }
        Handled::OK
    }

    fn fulfil_pending_summary(
        &mut self,
        correlation_id: Uuid,
        summary: Summary,
    ) -> Result<(), HandlerError> {
        if let Some(pending) = self.pending_summaries.remove(&correlation_id) {
            if summary.group_id != pending.group_id || summary.responder != pending.target {
                trace!(
                    self.log(),
                    "ignoring mismatched summary response for group {} from {}",
                    summary.group_id,
                    summary.responder
                );
                self.pending_summaries.insert(correlation_id, pending);
            } else {
                self.cancel_timer(pending.timeout_timer);
                reply_api(self.log(), pending.promise, Ok(summary));
            }
        } else {
            self.fulfil_internal_summary(correlation_id, &summary)?;
        }
        Ok(())
    }

    /// Complete a matching internal summary operation. Ignore mismatched responses and leave
    /// the operation pending.
    fn fulfil_internal_summary(
        &mut self,
        correlation_id: Uuid,
        summary: &Summary,
    ) -> Result<(), HandlerError> {
        if let Some(request) = self.internal_summaries.get2(&correlation_id) {
            if summary.group_id != request.target.group_id
                || summary.responder != request.target.peer
            {
                trace!(
                    self.log(),
                    "ignoring mismatched internal summary response for group {} from {}",
                    summary.group_id,
                    summary.responder
                );
            } else {
                debug!(self.log(), "Received matching peer summary";
                    "peer" => %summary.responder, "group" => %summary.group_id, "operation" => %correlation_id);
                self.finish_internal_summary(correlation_id)?;
            }
        }
        Ok(())
    }

    /// Marks the operation retryable when its response wait or enquiry delay ends. Only a
    /// reachable, eligible peer with an outstanding refresh prompts a delivery enquiry.
    fn handle_internal_summary_timer(
        &mut self,
        operation_id: Uuid,
        expected_timer: &ScheduledTimer,
    ) -> HandlerResult {
        if let Some(request) = self.internal_summaries.get2(&operation_id)
            && request.state.timer() == Some(expected_timer)
        {
            if matches!(request.state, InternalSummaryState::AwaitingResponse(_)) {
                debug!(self.log(), "Peer summary request timed out";
                    "peer" => %request.target.peer, "group" => %request.target.group_id, "operation" => %operation_id);
            }
            let refresh_ready = self.has_eligible_summary_refresh(request);
            self.set_internal_summary_state(operation_id, InternalSummaryState::Retryable)?;
            if refresh_ready {
                self.enquire_internal_summary_delivery(operation_id)?;
            }
        }
        Handled::OK
    }

    fn handle_summary_timeout(
        &mut self,
        correlation_id: Uuid,
        expected_timer: &ScheduledTimer,
    ) -> HandlerResult {
        let Some(pending) = self.pending_summaries.get(&correlation_id) else {
            return Handled::OK;
        };
        if &pending.timeout_timer != expected_timer {
            return Handled::OK;
        }
        let pending = self
            .pending_summaries
            .remove(&correlation_id)
            .whatever_unrecoverable("checked pending summary must still exist")?;
        let reply = Err(SummaryFailure::TimedOut {
            group_id: pending.group_id,
            target: pending.target,
        }
        .into());
        reply_api(self.log(), pending.promise, reply);
        Handled::OK
    }

    fn record_inbound_failure(&self, failure: &SummaryInboundFailure) -> InboundFailureAction {
        let action = failure.error.failure_action();
        match action {
            InboundFailureAction::Drop => {
                trace!(
                    self.log(),
                    "dropping inbound {} after recoverable error: {}",
                    failure.context,
                    failure.error
                );
            }
            InboundFailureAction::Fatal => {
                error!(
                    self.log(),
                    "fatal inbound {} failure: {}", failure.context, failure.error
                );
            }
        }
        action
    }

    fn handle_summary(
        &mut self,
        context: SummaryInboundContext,
        sender: MemberIdentity,
        processed: KClaimablePromise<()>,
        message: SummaryMessage,
    ) -> HandlerResult {
        let summary = Summary {
            group_id: message.group_id,
            responder: sender,
            has_versions: message.has_versions,
        };
        self.fulfil_pending_summary(message.correlation_id, summary)?;
        let reply = processed
            .complete()
            .context(inbound::CompleteProcessedPromiseSnafu {
                group_id: message.group_id,
            });
        if let Err(error) = reply {
            let failure = SummaryInboundFailure::new(context, error);
            let action = self.record_inbound_failure(&failure);
            return handled_after_inbound_failure(action, &failure);
        }
        Handled::OK
    }

    fn handle_reliable_delivery(&mut self, deliver: ReliableDeliveryDeliver) -> HandlerResult {
        let context = SummaryInboundContext::reliable(&deliver.envelope.header);
        let memberships = self.group_state.runtime_snapshot();
        let decode_context = RuntimeMessageDecodeContext::new(memberships.as_ref());
        let message_res = RuntimeMessage::decode_proto_view_from_slice_with(
            &deliver.envelope.payload.bytes,
            decode_context,
        )
        .context(inbound::DecodeMessageSnafu);
        let message = match message_res {
            Ok(message) => message,
            Err(error) => {
                let failure = SummaryInboundFailure::new(context, error);
                let action = self.record_inbound_failure(&failure);
                return handled_after_inbound_failure(action, &failure);
            }
        };
        match message {
            RuntimeMessage::Summary(message) => {
                let sender = deliver.envelope.header.sender.clone();
                self.handle_summary(context, sender, deliver.processed, message)
            }
            RuntimeMessage::Update(_)
            | RuntimeMessage::SummaryRequest(_)
            | RuntimeMessage::NeedRange(_)
            | RuntimeMessage::UpdateBatch(_)
            | RuntimeMessage::GroupInvitation(_)
            | RuntimeMessage::MigrationProposal(_) => Handled::OK,
        }
    }

    fn handle_request_summary(
        &mut self,
        ask: Ask<SummaryRequest, Result<Summary, SummaryError>>,
    ) -> HandlerResult {
        let (promise, request) = ask.take();
        if let Err(error) = validate_summary_membership(self.group_state.as_ref(), &request) {
            reply_api(self.log(), promise, Err(error.into()));
            return Handled::OK;
        }

        let correlation_id = Uuid::new_v4();
        let timeout_group_id = request.group_id;
        let timeout_target = request.target.clone();
        let timeout_timer =
            self.schedule_once(self.request_timeout, move |component, expected_timer| {
                component.handle_summary_timeout(correlation_id, &expected_timer)
            });
        self.pending_summaries.insert(
            correlation_id,
            PendingSummaryRequest {
                group_id: timeout_group_id,
                target: timeout_target,
                promise,
                timeout_timer,
            },
        );
        let message = RuntimeMessage::SummaryRequest(SummaryRequestMessage {
            group_id: request.group_id,
            correlation_id,
        });
        self.submit_reliable_runtime_message(
            request.target,
            MessageId(correlation_id),
            &message,
            None,
        );
        Handled::OK
    }
}

impl ComponentLifecycle for SummaryRequestManagerComponent {
    fn on_kill(&mut self) -> HandlerResult {
        // A stopped component can resume its waits when restarted. A killed component will
        // never process another timer, even if a handle keeps the definition alive.
        let timers: Vec<_> = self
            .internal_summaries
            .iter()
            .filter_map(|request| request.state.timer().cloned())
            .collect();
        for timer in timers {
            self.cancel_timer(timer);
        }
        Handled::OK
    }
}

impl Require<ReliableDeliveryPort> for SummaryRequestManagerComponent {
    fn handle(&mut self, indication: ReliableDeliveryPortIndication) -> HandlerResult {
        let ReliableDeliveryPortIndication::Deliver(deliver) = indication;
        self.handle_reliable_delivery(deliver)
    }
}

impl Require<RouteDiscoveryPort<TransportRouteKey>> for SummaryRequestManagerComponent {
    fn handle(&mut self, indication: DiscoveryRouteUpdate<TransportRouteKey>) -> HandlerResult {
        self.handle_route_update(indication)
    }
}

impl Actor for SummaryRequestManagerComponent {
    type Message = SummaryRequestManagerMessage;

    fn receive_local(&mut self, msg: Self::Message) -> HandlerResult {
        match msg {
            SummaryRequestManagerMessage::RequestSummary(ask) => self.handle_request_summary(ask),
            SummaryRequestManagerMessage::GroupOpened { group_id } => {
                self.handle_group_opened(group_id)
            }
            SummaryRequestManagerMessage::SummarySubmission(result) => {
                self.handle_summary_submission(result)
            }
        }
    }
}

/// Keeps pending-delivery enquiries paced even with a short response timeout.
const MIN_SUMMARY_ENQUIRY_INTERVAL: Duration = Duration::from_secs(1);

/// Internal summary operations indexed by semantic target and operation UUID.
type InternalSummaryRequests = BiHashMap<InternalSummaryRequest, RandomState>;

fn panic_if_fatal_inbound_failure(action: InboundFailureAction, failure: &SummaryInboundFailure) {
    if matches!(action, InboundFailureAction::Fatal) {
        panic!(
            "fatal inbound {} failure: {}",
            failure.context, failure.error
        );
    }
}

fn handled_after_inbound_failure(
    action: InboundFailureAction,
    failure: &SummaryInboundFailure,
) -> HandlerResult {
    panic_if_fatal_inbound_failure(action, failure);
    Handled::OK
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        api::{
            ApplicationSchemas,
            ReplicationGroupLifecycle,
            ReplicationGroupRecord,
            current_slice_placeholder_group_security_material,
        },
        runtime::group_state::RuntimeGroupStateSnapshot,
        test_support::{TestGroupMemberships, test_group_member_keys},
    };
    use flotsync_core::{membership::GroupMembers, versions::VersionVector};
    use flotsync_io::{
        kompact::shutdown_system_bounded,
        test_support::{WAIT_TIMEOUT, start_component},
    };
    use flotsync_routes::{
        DatagramRouteScope,
        RoutePreferenceRank,
        RouteSharingKind,
        SendRouteCandidate,
        UdpRouteKey,
        test_support::build_delivery_test_system,
    };
    use flotsync_utils::kompact_testing::{
        PortTesterComponent,
        PortTestingExt as _,
        PortTestingRefExt as _,
        eventually_component_state,
    };
    use std::{cell::Cell, collections::HashSet, net::SocketAddr, num::NonZeroUsize};

    const NO_REQUEST_WINDOW: Duration = Duration::from_millis(100);

    fn member(name: &'static str) -> MemberIdentity {
        MemberIdentity::from_array([name])
    }

    fn group_members(members: impl IntoIterator<Item = MemberIdentity>) -> GroupMembers {
        GroupMembers::from_ordered_members(members).expect("test group members should build")
    }

    fn group_record(
        group_id: GroupId,
        members: &GroupMembers,
        local_member: &MemberIdentity,
    ) -> ReplicationGroupRecord {
        ReplicationGroupRecord {
            group_id,
            member_keys: test_group_member_keys(members.ordered_members()),
            local_member_index: members
                .member_index(local_member)
                .expect("test group includes local member"),
            version_vector: VersionVector::initial(
                NonZeroUsize::new(members.len()).expect("test group has members"),
            ),
            security_material: current_slice_placeholder_group_security_material(group_id),
            ..Default::default()
        }
    }

    /// Builds a test group snapshot from complete group records.
    fn group_snapshot(
        local_member: &MemberIdentity,
        records: impl IntoIterator<Item = ReplicationGroupRecord>,
    ) -> RuntimeGroupStateSnapshot {
        RuntimeGroupStateSnapshot::from_records(local_member, ApplicationSchemas::EMPTY, records)
            .expect("test group state should build")
    }

    fn test_route(port: u16) -> SendRouteCandidate<TransportRouteKey> {
        SendRouteCandidate {
            coverage_key: TransportRouteKey::Udp(UdpRouteKey {
                remote_addr: SocketAddr::from(([127, 0, 0, 1], port)),
                scope: DatagramRouteScope::Unicast,
                local_bind: None,
            }),
            sharing: RouteSharingKind::Exclusive,
            preference_rank: RoutePreferenceRank::new(1),
        }
    }

    /// Decoded identity of one submitted summary request.
    #[derive(Clone, Debug, Eq, Hash, PartialEq)]
    struct SubmittedSummaryRequest {
        group_id: GroupId,
        recipient: MemberIdentity,
        correlation_id: Uuid,
        message_id: MessageId,
    }

    /// Component harness exposing route indications and reliable-delivery submissions.
    struct SummaryRequestManagerHarness {
        /// Kompact system owning every harness component.
        system: KompactSystem,
        /// Summary manager whose internal completion state is under test.
        manager: Arc<Component<SummaryRequestManagerComponent>>,
        /// Test provider for reliable-delivery requests.
        reliable_delivery: Arc<Component<PortTesterComponent<ReliableDeliveryPort>>>,
        /// Manager route-discovery port used for direct indication injection.
        route_discovery: RequiredRef<RouteDiscoveryPort<TransportRouteKey>>,
        /// Shared state used by the manager and to decode its submitted messages.
        group_state: Arc<SharedGroupState>,
        /// First reliable-delivery request not yet consumed by the test.
        reliable_delivery_cursor: Cell<usize>,
    }

    impl SummaryRequestManagerHarness {
        fn new(local_member: MemberIdentity, group_memberships: &dyn GroupMemberships) -> Self {
            Self::with_request_timeout(local_member, group_memberships, Duration::from_secs(1))
        }

        fn with_request_timeout(
            local_member: MemberIdentity,
            group_memberships: &dyn GroupMemberships,
            request_timeout: Duration,
        ) -> Self {
            let records = group_memberships
                .groups()
                .map(|(group_id, members)| group_record(group_id, members, &local_member));
            let snapshot = group_snapshot(&local_member, records);
            Self::with_group_snapshot(local_member, snapshot, request_timeout)
        }

        /// Builds a manager with the supplied group snapshot and response deadline.
        fn with_group_snapshot(
            local_member: MemberIdentity,
            snapshot: RuntimeGroupStateSnapshot,
            request_timeout: Duration,
        ) -> Self {
            let system = build_delivery_test_system();
            let group_state = Arc::new(SharedGroupState::new(ApplicationSchemas::EMPTY));
            group_state.replace(snapshot);
            let manager_state = group_state.clone();
            let manager = system.create(move || {
                SummaryRequestManagerComponent::new(local_member, manager_state, request_timeout)
            });
            let reliable_delivery = system.create(ReliableDeliveryPort::tester_component_sidecar);
            let route_discovery =
                manager.on_definition(|component| component.route_discovery_port.share());

            biconnect_components::<ReliableDeliveryPort, _, _>(&reliable_delivery, &manager)
                .expect("summary manager must connect to reliable-delivery probe");

            start_component(&system, &manager);
            start_component(&system, &reliable_delivery);

            Self {
                system,
                manager,
                reliable_delivery,
                route_discovery,
                group_state,
                reliable_delivery_cursor: Cell::new(0),
            }
        }

        fn publish_route_update(&self, update: DiscoveryRouteUpdate<TransportRouteKey>) {
            self.system.trigger_i(update, &self.route_discovery);
        }

        /// Processes a renewal indication before the test advances to the next manager event.
        fn renew_peer_route(&self, peer: &MemberIdentity) {
            self.manager.on_definition(|component| {
                let _handled = component
                    .handle_route_update(DiscoveryRouteUpdate::PeerRouteRenewed {
                        peer: peer.clone(),
                    })
                    .expect("process peer route renewal");
            });
        }

        /// Changes direct availability and waits for the summary manager to observe the change.
        fn change_peer_route(&self, peer: &MemberIdentity, route: Option<u16>) {
            self.publish_route_update(DiscoveryRouteUpdate::PeerRoutes {
                peer: peer.clone(),
                routes: route.map(test_route).into_iter().collect(),
            });
            eventually_component_state(
                WAIT_TIMEOUT,
                &self.manager,
                |component| component.knows_direct_route(peer) == route.is_some(),
                "the manager should observe the peer availability change",
            );
        }

        fn receive_summary_request(&self) -> SubmittedSummaryRequest {
            self.receive_summary_submission().0
        }

        /// Observes a new operation for the same group and recipient.
        fn receive_fresh_summary_request(
            &self,
            previous: &SubmittedSummaryRequest,
        ) -> SubmittedSummaryRequest {
            let fresh = self.receive_summary_request();
            assert_eq!(fresh.group_id, previous.group_id);
            assert_eq!(fresh.recipient, previous.recipient);
            assert_ne!(fresh.correlation_id, previous.correlation_id);
            assert_ne!(fresh.message_id, previous.message_id);
            assert_eq!(fresh.message_id, MessageId(fresh.correlation_id));
            fresh
        }

        /// Observes an ordinary submission and returns its decoded request and optional reply recipient.
        fn receive_summary_submission(
            &self,
        ) -> (
            SubmittedSummaryRequest,
            Option<Recipient<ReliableDeliverySubmitResult>>,
        ) {
            let observed = self
                .reliable_delivery
                .actor_ref()
                .observe_request_from(self.reliable_delivery_cursor.get(), |_| true)
                .wait_timeout(WAIT_TIMEOUT)
                .expect("summary request should be submitted")
                .expect("reliable-delivery probe should stay live");
            self.reliable_delivery_cursor.set(observed.index() + 1);
            let ReliableDeliveryPortRequest::Submit { submit, reply_to } = observed.request()
            else {
                panic!("summary request should use ordinary reliable delivery");
            };
            let memberships = self.group_state.runtime_snapshot();
            let decode_context = RuntimeMessageDecodeContext::new(memberships.as_ref());
            let message = RuntimeMessage::decode_proto_view_from_slice_with(
                &submit.envelope.payload.bytes,
                decode_context,
            )
            .expect("submitted summary request should decode");
            let RuntimeMessage::SummaryRequest(message) = message else {
                panic!("expected SummaryRequest runtime message");
            };
            (
                SubmittedSummaryRequest {
                    group_id: message.group_id,
                    recipient: submit.envelope.header.recipient.clone(),
                    correlation_id: message.correlation_id,
                    message_id: submit.envelope.header.message_id,
                },
                reply_to.clone(),
            )
        }

        fn deliver_summary(
            &self,
            group_id: GroupId,
            responder: MemberIdentity,
            correlation_id: Uuid,
        ) {
            self.manager.on_definition(|component| {
                component
                    .fulfil_pending_summary(
                        correlation_id,
                        Summary {
                            group_id,
                            responder,
                            has_versions: VersionVector::initial(
                                NonZeroUsize::new(2).expect("test group must have members"),
                            ),
                        },
                    )
                    .expect("summary completion should preserve manager invariants");
            });
        }

        fn wait_for_internal_summary_retryable(&self, group_id: GroupId, peer: MemberIdentity) {
            let target = InternalSummaryTarget { group_id, peer };
            eventually_component_state(
                WAIT_TIMEOUT,
                &self.manager,
                |component| {
                    matches!(
                        component.internal_summaries.get1(&target),
                        Some(request) if matches!(request.state, InternalSummaryState::Retryable)
                    )
                },
                "internal summary request should become retryable",
            );
        }

        fn expect_internal_summary_indexed(
            &self,
            group_id: GroupId,
            peer: MemberIdentity,
            operation_id: Uuid,
        ) {
            let target = InternalSummaryTarget { group_id, peer };
            self.manager.on_definition(|component| {
                let by_target = component
                    .internal_summaries
                    .get1(&target)
                    .expect("internal summary should be indexed by target");
                let by_operation = component
                    .internal_summaries
                    .get2(&operation_id)
                    .expect("internal summary should be indexed by operation id");
                assert_eq!(by_target.operation_id, operation_id);
                assert_eq!(by_operation.target, target);
            });
        }

        /// Fires the current response or enquiry timer without waiting for wall-clock expiry.
        ///
        /// The supplied operation must be indexed and waiting on a timer. Returns the
        /// timer identity so the test can simulate a stale callback.
        fn fire_internal_summary_timer(&self, operation_id: Uuid) -> ScheduledTimer {
            self.manager.on_definition(|component| {
                let request = component
                    .internal_summaries
                    .get2(&operation_id)
                    .expect("internal summary should be indexed by operation id");
                let timer = request
                    .state
                    .timer()
                    .expect("summary timer must exist")
                    .clone();
                component.cancel_timer(timer.clone());
                let _handled = component
                    .handle_internal_summary_timer(operation_id, &timer)
                    .expect("process the fired summary timer");
                timer
            })
        }

        /// Reports one admission outcome before the test proceeds to its next event.
        fn report_summary_submission(
            &self,
            request: &SubmittedSummaryRequest,
            outcome: ReliableDeliverySubmitOutcome,
        ) {
            self.manager.on_definition(|component| {
                let _handled = component
                    .handle_summary_submission(ReliableDeliverySubmitResult {
                        message_id: request.message_id,
                        outcome,
                    })
                    .expect("process summary admission feedback");
            });
        }

        /// Sets the existing acknowledgement reservation to expire at the current time.
        fn expire_summary_reservation(&self, target: &InternalSummaryTarget) {
            self.manager.on_definition(|component| {
                let mut request = component
                    .internal_summaries
                    .get1_mut(target)
                    .expect("track acknowledged summary");
                assert!(matches!(
                    request.state,
                    InternalSummaryState::Acknowledged { .. }
                ));
                request.state = InternalSummaryState::Acknowledged {
                    reserved_until: component.ctx.system().now(),
                };
            });
        }

        fn expect_no_summary_request(&self) {
            self.reliable_delivery
                .actor_ref()
                .fail_if_request_observed_from(
                    self.reliable_delivery_cursor.get(),
                    NO_REQUEST_WINDOW,
                    |_| true,
                )
                .wait_timeout(WAIT_TIMEOUT)
                .expect("summary-request absence check should complete")
                .expect("reliable-delivery probe should stay live")
                .expect("summary manager should not submit another request");
        }

        fn shutdown(self) {
            let Self {
                system,
                manager: _,
                reliable_delivery: _,
                route_discovery: _,
                group_state: _,
                reliable_delivery_cursor: _,
            } = self;
            shutdown_system_bounded(system, WAIT_TIMEOUT, false);
        }
    }

    #[test]
    fn application_summary_accepts_only_a_matching_reply() {
        let alice = member("alice");
        let bob = member("bob");
        let group_id = GroupId(Uuid::from_u128(1));
        let other_group = GroupId(Uuid::from_u128(2));
        let memberships = TestGroupMemberships::from_groups([(
            group_id,
            group_members([alice.clone(), bob.clone()]),
        )]);
        let harness = SummaryRequestManagerHarness::with_request_timeout(
            alice.clone(),
            &memberships,
            WAIT_TIMEOUT,
        );
        let request = SummaryRequest {
            group_id,
            target: bob.clone(),
        };
        let reply = harness.manager.actor_ref().ask_with(|promise| {
            SummaryRequestManagerMessage::RequestSummary(Ask::new(promise, request))
        });
        let (submitted, reply_to) = harness.receive_summary_submission();
        assert!(reply_to.is_none());
        harness.deliver_summary(group_id, bob.clone(), Uuid::new_v4());
        harness.deliver_summary(other_group, bob.clone(), submitted.correlation_id);
        harness.deliver_summary(group_id, alice, submitted.correlation_id);
        harness.manager.on_definition(|component| {
            assert!(
                component
                    .pending_summaries
                    .contains_key(&submitted.correlation_id)
            );
        });

        harness.deliver_summary(group_id, bob.clone(), submitted.correlation_id);
        let summary = reply
            .wait_timeout(WAIT_TIMEOUT)
            .expect("the matching reply should arrive")
            .expect("the query should succeed");
        assert_eq!(summary.group_id, group_id);
        assert_eq!(summary.responder, bob);
        harness.shutdown();
    }

    #[test]
    fn available_peer_requests_summaries_only_for_shared_hosted_groups() {
        let alice = member("alice");
        let bob = member("bob");
        let carol = member("carol");
        let first_shared_group = GroupId(Uuid::from_u128(1));
        let second_shared_group = GroupId(Uuid::from_u128(2));
        let unshared_group = GroupId(Uuid::from_u128(3));
        let memberships = TestGroupMemberships::from_groups([
            (
                first_shared_group,
                group_members([alice.clone(), bob.clone()]),
            ),
            (
                second_shared_group,
                group_members([bob.clone(), alice.clone()]),
            ),
            (
                unshared_group,
                group_members([alice.clone(), carol.clone()]),
            ),
        ]);
        let harness = SummaryRequestManagerHarness::new(alice.clone(), &memberships);

        harness.publish_route_update(DiscoveryRouteUpdate::PeerRoutes {
            peer: bob.clone(),
            routes: vec![test_route(10_001)],
        });
        let observed = HashSet::from([
            harness.receive_summary_request(),
            harness.receive_summary_request(),
        ]);
        assert!(
            observed
                .iter()
                .all(|request| request.message_id == MessageId(request.correlation_id))
        );
        let observed_groups = observed
            .iter()
            .map(|request| (request.group_id, request.recipient.clone()))
            .collect::<HashSet<_>>();
        assert_eq!(
            observed_groups,
            HashSet::from([
                (first_shared_group, bob.clone()),
                (second_shared_group, bob),
            ])
        );

        harness.publish_route_update(DiscoveryRouteUpdate::PeerRoutes {
            peer: member("dave"),
            routes: vec![test_route(10_002)],
        });
        harness.publish_route_update(DiscoveryRouteUpdate::PeerRoutes {
            peer: alice,
            routes: vec![test_route(10_003)],
        });
        harness.expect_no_summary_request();
        harness.shutdown();
    }

    #[test]
    fn renewal_requests_summaries_only_for_eligible_shared_groups_with_an_available_peer() {
        let alice = member("alice");
        let bob = member("bob");
        let shared_groups = [GroupId(Uuid::from_u128(20)), GroupId(Uuid::from_u128(21))];
        let shared_members = group_members([alice.clone(), bob.clone()]);
        let unshared_members = group_members([alice.clone(), member("carol")]);
        let unshared = group_record(GroupId(Uuid::from_u128(22)), &unshared_members, &alice);
        let mut distributing = group_record(GroupId(Uuid::from_u128(23)), &shared_members, &alice);
        distributing.lifecycle = ReplicationGroupLifecycle::Distributing;
        let records = shared_groups
            .map(|group_id| group_record(group_id, &shared_members, &alice))
            .into_iter()
            .chain([unshared, distributing]);
        let snapshot = group_snapshot(&alice, records);
        let harness = SummaryRequestManagerHarness::with_group_snapshot(
            alice,
            snapshot,
            Duration::from_mins(2),
        );

        let port = 10_024;
        harness.change_peer_route(&bob, Some(port));
        let initial_requests = shared_groups.map(|_| harness.receive_summary_request());
        for request in &initial_requests {
            harness.deliver_summary(request.group_id, bob.clone(), request.correlation_id);
        }

        harness.manager.on_definition(|component| {
            let _handled = component
                .handle_route_update(DiscoveryRouteUpdate::PeerRoutes {
                    peer: bob.clone(),
                    routes: vec![test_route(port)],
                })
                .expect("process unchanged route update");
            assert!(component.internal_summaries.is_empty());
        });
        harness.publish_route_update(DiscoveryRouteUpdate::PeerRouteRenewed { peer: bob.clone() });

        let renewed_groups = shared_groups.map(|_| {
            let request = harness.receive_summary_request();
            assert_eq!(request.recipient, bob);
            assert_eq!(request.message_id, MessageId(request.correlation_id));
            assert!(
                initial_requests
                    .iter()
                    .all(|initial| { initial.correlation_id != request.correlation_id })
            );
            harness.deliver_summary(request.group_id, bob.clone(), request.correlation_id);
            request.group_id
        });
        assert_eq!(HashSet::from(renewed_groups), HashSet::from(shared_groups));

        harness.change_peer_route(&bob, None);
        harness.renew_peer_route(&bob);
        harness.expect_no_summary_request();
        harness.shutdown();
    }

    #[test]
    fn peer_route_flaps_coalesce_into_one_refresh_after_response() {
        let alice = member("alice");
        let bob = member("bob");
        let group_id = GroupId(Uuid::from_u128(4));
        let memberships = TestGroupMemberships::from_groups([(
            group_id,
            group_members([alice.clone(), bob.clone()]),
        )]);
        let harness = SummaryRequestManagerHarness::new(alice, &memberships);

        harness.publish_route_update(DiscoveryRouteUpdate::PeerRoutes {
            peer: bob.clone(),
            routes: vec![test_route(10_004)],
        });
        let first = harness.receive_summary_request();

        for port in [10_007, 10_008] {
            harness.change_peer_route(&bob, None);
            harness.change_peer_route(&bob, Some(port));
        }
        harness.expect_no_summary_request();
        harness.deliver_summary(group_id, bob.clone(), first.correlation_id);

        let second = harness.receive_fresh_summary_request(&first);
        harness.report_summary_submission(&first, ReliableDeliverySubmitOutcome::Admitted);
        harness.deliver_summary(group_id, bob, second.correlation_id);
        harness.expect_no_summary_request();
        harness.shutdown();
    }

    #[test]
    fn distributing_group_skips_route_sync_and_opening_does_not_duplicate_it() {
        let alice = member("alice");
        let bob = member("bob");
        let group_id = GroupId(Uuid::from_u128(9));
        let members = group_members([alice.clone(), bob.clone()]);
        let memberships = TestGroupMemberships::from_groups([(group_id, members.clone())]);
        let harness = SummaryRequestManagerHarness::new(alice.clone(), &memberships);
        let publish_lifecycle = |lifecycle| {
            let mut record = group_record(group_id, &members, &alice);
            record.lifecycle = lifecycle;
            harness
                .group_state
                .replace(group_snapshot(&alice, [record]));
        };
        publish_lifecycle(ReplicationGroupLifecycle::Distributing);
        harness.publish_route_update(DiscoveryRouteUpdate::PeerRoutes {
            peer: bob.clone(),
            routes: vec![test_route(10_012)],
        });
        eventually_component_state(
            WAIT_TIMEOUT,
            &harness.manager,
            |component| component.knows_direct_route(&bob),
            "the peer should be available before opening",
        );
        harness.expect_no_summary_request();

        publish_lifecycle(ReplicationGroupLifecycle::Open);
        // A route event may observe the published lifecycle before the opening message arrives.
        harness.manager.on_definition(|component| {
            component
                .synchronise_with_available_peer(&bob)
                .expect("route synchronisation should start");
        });
        harness
            .manager
            .actor_ref()
            .tell(SummaryRequestManagerMessage::GroupOpened { group_id });
        assert_eq!(harness.receive_summary_request().recipient, bob);
        harness.expect_no_summary_request();
        harness.shutdown();
    }

    #[test]
    fn completed_internal_summary_permits_later_reconnect_request() {
        let alice = member("alice");
        let bob = member("bob");
        let group_id = GroupId(Uuid::from_u128(5));
        let memberships = TestGroupMemberships::from_groups([(
            group_id,
            group_members([alice.clone(), bob.clone()]),
        )]);
        let harness = SummaryRequestManagerHarness::new(alice, &memberships);

        harness.publish_route_update(DiscoveryRouteUpdate::PeerRoutes {
            peer: bob.clone(),
            routes: vec![test_route(10_008)],
        });
        let first = harness.receive_summary_request();
        assert_eq!(first.message_id, MessageId(first.correlation_id));
        harness.expect_internal_summary_indexed(group_id, bob.clone(), first.correlation_id);
        harness.deliver_summary(group_id, member("carol"), first.correlation_id);
        harness.expect_internal_summary_indexed(group_id, bob.clone(), first.correlation_id);
        harness.manager.on_definition(|component| {
            for update in [
                DiscoveryRouteUpdate::PeerRoutes {
                    peer: bob.clone(),
                    routes: vec![test_route(10_005)],
                },
                DiscoveryRouteUpdate::RelayRoutes {
                    relay: member("relay"),
                    routes: vec![test_route(10_006)],
                },
            ] {
                let _handled = component
                    .handle_route_update(update)
                    .expect("handle a route change while the peer remains available");
            }
        });
        harness.deliver_summary(group_id, bob.clone(), first.correlation_id);
        harness.expect_no_summary_request();

        harness.publish_route_update(DiscoveryRouteUpdate::PeerRoutes {
            peer: bob.clone(),
            routes: Vec::new(),
        });
        harness.publish_route_update(DiscoveryRouteUpdate::PeerRoutes {
            peer: bob,
            routes: vec![test_route(10_009)],
        });
        let _second = harness.receive_fresh_summary_request(&first);
        harness.shutdown();
    }

    #[test]
    fn reconnect_enquires_about_timed_out_summary_with_the_same_id() {
        let alice = member("alice");
        let bob = member("bob");
        let group_id = GroupId(Uuid::from_u128(6));
        let memberships = TestGroupMemberships::from_groups([(
            group_id,
            group_members([alice.clone(), bob.clone()]),
        )]);
        let harness = SummaryRequestManagerHarness::with_request_timeout(
            alice,
            &memberships,
            Duration::from_millis(25),
        );

        harness.publish_route_update(DiscoveryRouteUpdate::PeerRoutes {
            peer: bob.clone(),
            routes: vec![test_route(10_010)],
        });
        let (first, reply_to) = harness.receive_summary_submission();
        assert_eq!(first.message_id, MessageId(first.correlation_id));
        harness.expect_internal_summary_indexed(group_id, bob.clone(), first.correlation_id);
        reply_to
            .expect("internal submission reports admission")
            .tell(ReliableDeliverySubmitResult {
                message_id: first.message_id,
                outcome: ReliableDeliverySubmitOutcome::Admitted,
            });
        harness.wait_for_internal_summary_retryable(group_id, bob.clone());
        harness.expect_no_summary_request();

        harness.publish_route_update(DiscoveryRouteUpdate::PeerRoutes {
            peer: bob.clone(),
            routes: Vec::new(),
        });
        harness.publish_route_update(DiscoveryRouteUpdate::PeerRoutes {
            peer: bob,
            routes: vec![test_route(10_011)],
        });
        assert_eq!(harness.receive_summary_request(), first);
        harness.expect_no_summary_request();
        harness.shutdown();
    }

    #[test]
    fn missing_internal_summary_enquiry_is_unrecoverable() {
        let harness =
            SummaryRequestManagerHarness::new(member("alice"), &TestGroupMemberships::default());
        let handled = harness.manager.on_definition(|component| {
            component.enquire_internal_summary_delivery(Uuid::from_u128(8))
        });

        assert!(matches!(handled, Err(HandlerError::Unrecoverable(_))));
        harness.shutdown();
    }

    /// Starts an internal summary and observes its first submission without replying.
    fn start_summary_without_feedback() -> (
        SummaryRequestManagerHarness,
        InternalSummaryTarget,
        SubmittedSummaryRequest,
    ) {
        // These tests drive expiry explicitly after observing the required route transitions.
        start_summary_with_timeout(Duration::from_mins(2))
    }

    /// Starts an internal summary with a response deadline selected by the test.
    fn start_summary_with_timeout(
        request_timeout: Duration,
    ) -> (
        SummaryRequestManagerHarness,
        InternalSummaryTarget,
        SubmittedSummaryRequest,
    ) {
        let alice = member("alice");
        let bob = member("bob");
        let group_id = GroupId(Uuid::from_u128(10));
        let memberships = TestGroupMemberships::from_groups([(
            group_id,
            group_members([alice.clone(), bob.clone()]),
        )]);
        let harness = SummaryRequestManagerHarness::with_request_timeout(
            alice,
            &memberships,
            request_timeout,
        );
        let target = InternalSummaryTarget {
            group_id,
            peer: bob,
        };
        harness.change_peer_route(&target.peer, Some(10_013));
        let first = harness.receive_summary_request();
        assert_eq!(first.group_id, target.group_id);
        assert_eq!(first.recipient, target.peer);
        (harness, target, first)
    }

    #[test]
    fn renewals_during_an_in_flight_summary_do_not_queue_a_refresh() {
        let (harness, target, first) = start_summary_without_feedback();

        harness.renew_peer_route(&target.peer);
        harness.report_summary_submission(&first, ReliableDeliverySubmitOutcome::Admitted);
        harness.renew_peer_route(&target.peer);
        harness.expect_internal_summary_indexed(
            target.group_id,
            target.peer.clone(),
            first.correlation_id,
        );
        harness.deliver_summary(target.group_id, target.peer, first.correlation_id);

        harness.expect_no_summary_request();
        harness.shutdown();
    }

    #[test]
    fn renewal_enquires_with_the_same_id_and_waits_for_the_acknowledgement_reservation() {
        let (harness, target, first) = start_summary_without_feedback();
        harness.report_summary_submission(&first, ReliableDeliverySubmitOutcome::Admitted);
        let _response_timer = harness.fire_internal_summary_timer(first.correlation_id);

        harness.renew_peer_route(&target.peer);
        let enquiry = harness.receive_summary_request();
        assert_eq!(enquiry, first);
        harness.renew_peer_route(&target.peer);
        harness.report_summary_submission(
            &enquiry,
            ReliableDeliverySubmitOutcome::Duplicate(ReliableDeliveryDuplicateStatus::Pending),
        );
        harness.wait_for_internal_summary_retryable(target.group_id, target.peer.clone());
        harness.renew_peer_route(&target.peer);
        assert_eq!(harness.receive_summary_request(), first);

        harness.report_summary_submission(
            &first,
            ReliableDeliverySubmitOutcome::Duplicate(
                ReliableDeliveryDuplicateStatus::Acknowledged {
                    reserved_until: Instant::now() + Duration::from_mins(2),
                },
            ),
        );
        harness.renew_peer_route(&target.peer);
        harness.expect_no_summary_request();

        harness.expire_summary_reservation(&target);
        harness.renew_peer_route(&target.peer);
        let _fresh = harness.receive_fresh_summary_request(&first);
        harness.shutdown();
    }

    #[test]
    fn reconnect_before_admission_enquires_after_response_timeout() {
        let (harness, target, first) = start_summary_without_feedback();
        harness.change_peer_route(&target.peer, None);
        harness.change_peer_route(&target.peer, Some(10_014));
        harness.expect_no_summary_request();
        harness.report_summary_submission(&first, ReliableDeliverySubmitOutcome::Admitted);
        harness.expect_no_summary_request();

        let old_timer = harness.fire_internal_summary_timer(first.correlation_id);
        let enquiry = harness.receive_summary_request();
        assert_eq!(enquiry, first);
        harness.report_summary_submission(&enquiry, ReliableDeliverySubmitOutcome::Admitted);
        // A re-admitted request waits for its response with a new timer and the same ID.
        harness.manager.on_definition(|component| {
            let _handled = component
                .handle_internal_summary_timer(first.correlation_id, &old_timer)
                .expect("ignore stale timeout");
            let current = component
                .internal_summaries
                .get1(&target)
                .expect("re-admitted request should still be waiting");
            assert!(matches!(
                current.state,
                InternalSummaryState::AwaitingResponse(_)
            ));
        });
        harness.deliver_summary(target.group_id, target.peer.clone(), first.correlation_id);
        let fresh = harness.receive_fresh_summary_request(&first);
        harness.report_summary_submission(&fresh, ReliableDeliverySubmitOutcome::Admitted);
        harness.manager.on_definition(|component| {
            let _handled = component
                .handle_internal_summary_timer(fresh.correlation_id, &old_timer)
                .expect("ignore old operation's timer for the fresh request");
            assert!(matches!(
                component
                    .internal_summaries
                    .get2(&fresh.correlation_id)
                    .unwrap()
                    .state,
                InternalSummaryState::AwaitingResponse(_)
            ));
        });
        harness.deliver_summary(target.group_id, target.peer.clone(), first.correlation_id);
        harness.expect_internal_summary_indexed(target.group_id, target.peer, fresh.correlation_id);
        harness.expect_no_summary_request();
        harness.shutdown();
    }

    #[test]
    fn deferred_refresh_times_out_offline_and_waits_for_reconnection() {
        let (harness, target, first) = start_summary_without_feedback();
        harness.report_summary_submission(&first, ReliableDeliverySubmitOutcome::Admitted);
        harness.change_peer_route(&target.peer, None);
        harness.change_peer_route(&target.peer, Some(10_015));
        harness.change_peer_route(&target.peer, None);
        let _timer = harness.fire_internal_summary_timer(first.correlation_id);
        harness.expect_no_summary_request();

        harness.change_peer_route(&target.peer, Some(10_015));
        assert_eq!(harness.receive_summary_request(), first);
        harness.expect_no_summary_request();
        harness.shutdown();
    }

    #[test]
    fn reconnect_during_enquiry_uses_duplicate_delivery_status() {
        use crate::delivery::contracts::ReliableDeliveryPermanentFailure;

        let reserved_until = Instant::now() + WAIT_TIMEOUT;
        for status in [
            ReliableDeliveryDuplicateStatus::Pending,
            ReliableDeliveryDuplicateStatus::Acknowledged { reserved_until },
            ReliableDeliveryDuplicateStatus::PermanentlyFailed {
                reason: ReliableDeliveryPermanentFailure::PreparationRejected,
                reserved_until,
            },
        ] {
            let (harness, target, first) = start_summary_without_feedback();
            harness.report_summary_submission(&first, ReliableDeliverySubmitOutcome::Admitted);
            let _timer = harness.fire_internal_summary_timer(first.correlation_id);
            harness.manager.on_definition(|component| {
                let _handled = component
                    .handle_group_opened(target.group_id)
                    .expect("group opening should enquire about the timed-out request");
            });
            let enquiry = harness.receive_summary_request();
            assert_eq!(enquiry, first);
            harness.change_peer_route(&target.peer, None);
            harness.change_peer_route(&target.peer, Some(10_016));
            harness.expect_no_summary_request();
            harness.report_summary_submission(
                &enquiry,
                ReliableDeliverySubmitOutcome::Duplicate(status),
            );

            match status {
                ReliableDeliveryDuplicateStatus::Pending => {
                    harness.expect_no_summary_request();
                    let _timer = harness.fire_internal_summary_timer(first.correlation_id);
                    assert_eq!(harness.receive_summary_request(), first);
                }
                ReliableDeliveryDuplicateStatus::Acknowledged { .. } => {
                    let _fresh = harness.receive_fresh_summary_request(&first);
                }
                ReliableDeliveryDuplicateStatus::PermanentlyFailed { .. } => {
                    harness.expect_no_summary_request();
                    harness.manager.on_definition(|component| {
                        assert!(component.internal_summaries.get1(&target).is_none());
                        assert!(
                            component
                                .internal_summaries
                                .get2(&first.correlation_id)
                                .is_none()
                        );
                    });
                }
            }
            harness.shutdown();
        }
    }

    #[test]
    fn silent_reconnects_keep_the_same_operation_during_pending_delivery() {
        let (harness, target, first) = start_summary_without_feedback();
        harness.report_summary_submission(&first, ReliableDeliverySubmitOutcome::Admitted);
        let _response_timer = harness.fire_internal_summary_timer(first.correlation_id);
        harness.change_peer_route(&target.peer, None);

        for port in [10_018, 10_019, 10_020] {
            harness.change_peer_route(&target.peer, Some(port));
            let enquiry = harness.receive_summary_request();
            assert_eq!(enquiry, first);

            // Report Pending after route loss. Reconnecting before the timer must still wait.
            harness.change_peer_route(&target.peer, None);
            harness.report_summary_submission(
                &enquiry,
                ReliableDeliverySubmitOutcome::Duplicate(ReliableDeliveryDuplicateStatus::Pending),
            );
            harness.change_peer_route(&target.peer, Some(port));
            harness.expect_no_summary_request();

            // A timer that fires offline must neither submit nor discard the operation.
            harness.change_peer_route(&target.peer, None);
            let _enquiry_timer = harness.fire_internal_summary_timer(first.correlation_id);
            harness.expect_no_summary_request();
            harness.expect_internal_summary_indexed(
                target.group_id,
                target.peer.clone(),
                first.correlation_id,
            );
        }

        harness.change_peer_route(&target.peer, Some(10_021));
        let enquiry = harness.receive_summary_request();
        assert_eq!(enquiry, first);
        // A delayed response permits one refresh before the enquiry reports admission.
        harness.deliver_summary(target.group_id, target.peer.clone(), first.correlation_id);
        let fresh = harness.receive_fresh_summary_request(&first);
        harness.report_summary_submission(
            &enquiry,
            ReliableDeliverySubmitOutcome::Duplicate(ReliableDeliveryDuplicateStatus::Pending),
        );
        harness.deliver_summary(target.group_id, target.peer, fresh.correlation_id);
        harness.expect_no_summary_request();
        harness.shutdown();
    }

    #[test]
    fn stable_route_enquiries_continue_until_delivery_is_acknowledged() {
        let (harness, target, first) = start_summary_with_timeout(Duration::ZERO);
        harness.change_peer_route(&target.peer, None);
        harness.change_peer_route(&target.peer, Some(10_022));
        harness.report_summary_submission(&first, ReliableDeliverySubmitOutcome::Admitted);
        assert_eq!(harness.receive_summary_request(), first);

        for _ in 0..2 {
            let before_pending_feedback = Instant::now();
            harness.report_summary_submission(
                &first,
                ReliableDeliverySubmitOutcome::Duplicate(ReliableDeliveryDuplicateStatus::Pending),
            );
            assert_eq!(harness.receive_summary_request(), first);
            assert!(
                before_pending_feedback.elapsed() >= MIN_SUMMARY_ENQUIRY_INTERVAL / 2,
                "even a zero response timeout must leave a delay before the next enquiry"
            );
        }

        harness.report_summary_submission(
            &first,
            ReliableDeliverySubmitOutcome::Duplicate(
                ReliableDeliveryDuplicateStatus::Acknowledged {
                    reserved_until: Instant::now() + WAIT_TIMEOUT,
                },
            ),
        );
        let fresh = harness.receive_fresh_summary_request(&first);
        harness.deliver_summary(target.group_id, target.peer, fresh.correlation_id);
        harness.expect_no_summary_request();
        harness.shutdown();
    }

    #[test]
    fn scheduled_enquiry_rechecks_group_eligibility() {
        let (harness, target, first) = start_summary_without_feedback();
        harness.change_peer_route(&target.peer, None);
        harness.change_peer_route(&target.peer, Some(10_023));
        harness.report_summary_submission(
            &first,
            ReliableDeliverySubmitOutcome::Duplicate(ReliableDeliveryDuplicateStatus::Pending),
        );
        harness
            .group_state
            .replace(RuntimeGroupStateSnapshot::new());

        let _timer = harness.fire_internal_summary_timer(first.correlation_id);
        harness.expect_internal_summary_indexed(target.group_id, target.peer, first.correlation_id);
        harness.expect_no_summary_request();
        harness.shutdown();
    }

    #[test]
    fn reconnect_refreshes_acknowledged_request_before_reservation_expires() {
        let (harness, target, first) = start_summary_without_feedback();
        harness.report_summary_submission(
            &first,
            ReliableDeliverySubmitOutcome::Duplicate(
                ReliableDeliveryDuplicateStatus::Acknowledged {
                    reserved_until: Instant::now() + WAIT_TIMEOUT,
                },
            ),
        );
        harness.change_peer_route(&target.peer, None);
        harness.change_peer_route(&target.peer, Some(10_017));

        let _fresh = harness.receive_fresh_summary_request(&first);
        harness.shutdown();
    }

    #[test]
    fn pending_duplicate_can_enquire_on_next_trigger_and_acknowledgement_suppresses_it() {
        let (harness, target, first) = start_summary_without_feedback();
        harness.manager.on_definition(|component| {
            // While admission is outstanding, another trigger is suppressed.
            component
                .submit_internal_summary_request(&target)
                .expect("suppress trigger");
            let _handled = component
                .handle_summary_submission(ReliableDeliverySubmitResult {
                    message_id: first.message_id,
                    outcome: ReliableDeliverySubmitOutcome::Duplicate(
                        ReliableDeliveryDuplicateStatus::Pending,
                    ),
                })
                .expect("report pending");
            assert!(matches!(
                component.internal_summaries.get1(&target).unwrap().state,
                InternalSummaryState::Retryable
            ));
            component
                .submit_internal_summary_request(&target)
                .expect("enquire with the same ID");
        });
        let enquiry = harness.receive_summary_request();
        assert_eq!(enquiry, first);
        harness.manager.on_definition(|component| {
            let reserved_until = component.ctx.system().now() + WAIT_TIMEOUT;
            let _handled = component
                .handle_summary_submission(ReliableDeliverySubmitResult {
                    message_id: enquiry.message_id,
                    outcome: ReliableDeliverySubmitOutcome::Duplicate(
                        ReliableDeliveryDuplicateStatus::Acknowledged { reserved_until },
                    ),
                })
                .expect("report acknowledgement");
            component
                .submit_internal_summary_request(&target)
                .expect("suppress trigger before expiry");
        });
        harness.expect_no_summary_request();
        harness.expire_summary_reservation(&target);
        harness.manager.on_definition(|component| {
            component
                .submit_internal_summary_request(&target)
                .expect("start new operation after expiry");
        });
        let _renewed = harness.receive_fresh_summary_request(&first);
        harness.shutdown();
    }

    #[test]
    fn late_feedback_for_completed_summary_cannot_change_a_new_operation() {
        let (harness, target, first) = start_summary_without_feedback();
        harness.deliver_summary(target.group_id, target.peer.clone(), first.correlation_id);
        harness.manager.on_definition(|component| {
            component
                .submit_internal_summary_request(&target)
                .expect("start a new operation after response");
            let _handled = component
                .handle_summary_submission(ReliableDeliverySubmitResult {
                    message_id: first.message_id,
                    outcome: ReliableDeliverySubmitOutcome::Admitted,
                })
                .expect("ignore delayed feedback");
            let current = component
                .internal_summaries
                .get1(&target)
                .expect("new operation must be indexed");
            assert_ne!(current.operation_id, first.correlation_id);
            assert!(matches!(current.state, InternalSummaryState::Submitting));
        });
        let second = harness.receive_summary_request();
        harness.manager.on_definition(|component| {
            use crate::delivery::contracts::ReliableDeliveryPermanentFailure;

            let status = ReliableDeliveryDuplicateStatus::PermanentlyFailed {
                reason: ReliableDeliveryPermanentFailure::PreparationRejected,
                reserved_until: component.ctx.system().now() + WAIT_TIMEOUT,
            };
            let outcome = ReliableDeliverySubmitOutcome::Duplicate(status);
            let _handled = component
                .handle_summary_submission(ReliableDeliverySubmitResult {
                    message_id: second.message_id,
                    outcome,
                })
                .expect("end failed operation");
            assert!(component.internal_summaries.get1(&target).is_none());
            assert!(
                component
                    .internal_summaries
                    .get2(&second.correlation_id)
                    .is_none()
            );
        });
        harness.expect_no_summary_request();
        harness.shutdown();
    }
}

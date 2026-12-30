//! Kompact component implementing route establishment probes and introductions.

use super::{
    ConfiguredRouteMembers,
    DiscoveryCredentials,
    DiscoveryKeyMaterialStatus,
    RouteDiagnostic,
    RouteDiagnosticPhase,
    RouteEstablishmentDiagnostics,
    config::{ConcreteRoutes, RouteEstablishmentTiming},
    state::{
        ManualMemberFilter,
        ManualRenewalAttempts,
        ManualRouteWatchError,
        PendingClaimVerification,
        PendingProbe,
        ProbeState,
        RouteInterestReconciliation,
        RouteTimer,
        RouteTimers,
        RouteVerificationState,
        VerifiedRoute,
        WatchedRoute,
        WatchedRouteState,
    },
    wire::prepare_claim_for_verification,
};
use crate::{
    DatagramRouteScope,
    DiscoveryRouteUpdate,
    RouteDiscoveryPort,
    RouteEndpointBinding,
    RouteEndpointLifecycle,
    RouteEndpointLifecyclePort,
    RouteEndpointUnavailableReason,
    RoutePreferenceRank,
    RouteSharingKind,
    RouteTransportActorMessage,
    RouteTransportInboundDeliver,
    RouteTransportPort,
    RouteTransportSubmitResult,
    SendRouteCandidate,
    TransportRouteKey,
    UdpRouteKey,
    endpoint_discovery::{
        LocalUdpEndpointBinding,
        LocalUdpEndpointState,
        endpoint_discovery_submit_succeeded,
        route_transport_inbound_source,
        submit_endpoint_discovery_frame,
    },
    key_material_discovery::{FetchKeyMaterial, KeyMaterialDiscoveryPort},
    protocol::{
        DecodedIntroductionClaimPayload,
        DiscoveryEndpointFrameView,
        decode_endpoint_discovery_frame_from_buf,
        decode_introduction_claim_payload_view,
        encode_member_key_selector_fields,
    },
};
use flotsync_core::{
    GroupId,
    MemberIdentity,
    member::{TrieMap, TrieSet},
    membership::{GroupMemberships, SharedGroupMemberships},
};
use flotsync_discovery::{
    endpoint_selection::{EndpointSelection, EndpointSelectionPort},
    protocol::DiscoveryRoute,
    services::{PeerAnnouncementObservationPort, PeerAnnouncementObserved},
};
use flotsync_io::prelude::IoPayload;
use flotsync_messages::{
    buffa::{Message as _, MessageField},
    discovery as discovery_proto,
    proto::{DecodeProtoView, EncodeProto},
    serialisation::FlotsyncSerializable,
    wire::{group_id_to_wire_bytes, uuid_from_wire_bytes, uuid_to_wire_bytes},
};
use flotsync_utils::{BoxError, DurationExt, option_when};
use kompact::prelude::*;
use snafu::{ResultExt, Snafu};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};
use uuid::Uuid;

/// Wait this long after the first unsuccessful renewal before trying again for a manual watch.
const MANUAL_RENEWAL_RETRY_DELAY: Duration = Duration::from_secs(5);

/// Actor messages accepted by [`RouteEstablishmentComponent`].
#[derive(Debug)]
pub enum RouteEstablishmentMessage {
    /// Return one read-only snapshot of current route-establishment state.
    Diagnostics(Ask<(), RouteEstablishmentDiagnostics>),
    /// Replace all manual route watches currently configured on this component.
    ///
    /// A successful reply confirms that the watches are installed and any immediately eligible
    /// probes have been dispatched.
    /// Mixing constrained and unconstrained watches for one route returns an error
    /// and leaves all existing watches unchanged.
    ReplaceManualRouteWatches(Ask<Vec<WatchedRoute>, Result<(), ManualRouteWatchError>>),
    /// Test hook that withdraws one route without waiting for a wall-clock timer.
    #[cfg(test)]
    ExpireRouteForTest {
        /// Exact route endpoint to withdraw.
        route: DiscoveryRoute,
    },
}

/// Failures after a claim signature has already verified.
#[derive(Debug, Snafu)]
enum VerifiedIntroductionClaimError {
    /// Full payload decoding disagreed with the selector decoded before signature verification.
    #[snafu(display(
        "verified introduction claim selector field '{field}' changed during full decode"
    ))]
    SelectorMismatch {
        /// Selector field that disagreed.
        field: &'static str,
    },
    /// Full payload decoding failed after signature verification.
    #[snafu(display("verified introduction claim payload could not be decoded: {source}"))]
    DecodePayload {
        /// Protocol-level payload decode failure.
        source: flotsync_discovery::protocol::DiscoveryProtocolError,
    },
}

/// Route establishment route source for signed peer introductions.
#[derive(ComponentDefinition)]
pub struct RouteEstablishmentComponent {
    /// Kompact component context.
    ctx: ComponentContext<Self>,
    /// Publishes verified peer route sets and lease extensions.
    discovery_port: ProvidedPort<RouteDiscoveryPort<TransportRouteKey>>,
    /// Key-material fetch request path for direct key-material discovery.
    key_material_discovery_port: RequiredPort<KeyMaterialDiscoveryPort>,
    /// Peer-announcement input from one or more announcement protocols.
    announcement_port: RequiredPort<PeerAnnouncementObservationPort>,
    /// Reassembled route-transport payloads sharing the runtime endpoint.
    route_transport_port: RequiredPort<RouteTransportPort<TransportRouteKey>>,
    /// Accepted route endpoint lifecycle from route transport.
    route_endpoint_lifecycle_port: RequiredPort<RouteEndpointLifecyclePort>,
    /// Actor interface used for directed introduction request/response submits.
    route_transport: ActorRefStrong<RouteTransportActorMessage<TransportRouteKey>>,
    /// Receives selected local endpoints used for signed introduction claims.
    endpoint_selection_port: RequiredPort<EndpointSelectionPort>,
    /// Static runtime settings for this discovery source.
    config: super::RouteEstablishmentConfig,
    /// Concrete local routes that this component may sign in introduction claims.
    claim_routes: ConcreteRoutes,
    /// Local member identity whose keys sign outgoing introduction claims.
    local_member: MemberIdentity,
    /// Discovery claim signing and verification provider.
    credentials: Arc<dyn DiscoveryCredentials>,
    /// Shared local group membership snapshot used for outgoing and accepted discovery claims.
    group_memberships: Arc<dyn SharedGroupMemberships>,
    /// Configured route establishment timing values.
    timing: RouteEstablishmentTiming,
    /// Runtime endpoint socket used for `IntroductionRequest`, `Introduction`, and replication.
    local_endpoint: LocalUdpEndpointState,
    /// Per route interest and verification state.
    route_state: HashMap<DiscoveryRoute, WatchedRouteState>,
    /// Routes with active manual watch interest, used to avoid scanning all route state on replace.
    manual_route_watch_routes: HashSet<DiscoveryRoute>,
    /// Last published route snapshot, rebuilt from route verification state.
    member_route_snapshots: TrieMap<BTreeSet<SocketAddr>>,
}

impl RouteEstablishmentComponent {
    /// Build one route establishment tracker.
    #[must_use]
    pub fn new(
        config: super::RouteEstablishmentConfig,
        route_transport: ActorRefStrong<RouteTransportActorMessage<TransportRouteKey>>,
        local_member: MemberIdentity,
        credentials: Arc<dyn DiscoveryCredentials>,
        group_memberships: Arc<dyn SharedGroupMemberships>,
    ) -> Self {
        let claim_routes = config.advertised_routes().clone();
        Self {
            ctx: ComponentContext::uninitialised(),
            discovery_port: ProvidedPort::uninitialised(),
            key_material_discovery_port: RequiredPort::uninitialised(),
            announcement_port: RequiredPort::uninitialised(),
            route_transport_port: RequiredPort::uninitialised(),
            route_endpoint_lifecycle_port: RequiredPort::uninitialised(),
            route_transport,
            endpoint_selection_port: RequiredPort::uninitialised(),
            config,
            claim_routes,
            local_member,
            credentials,
            group_memberships,
            timing: RouteEstablishmentTiming::default(),
            local_endpoint: LocalUdpEndpointState::Unbound,
            route_state: HashMap::new(),
            manual_route_watch_routes: HashSet::new(),
            member_route_snapshots: TrieMap::new(),
        }
    }

    /// Return the observed local UDP endpoint state without exposing writable internals.
    #[cfg(test)]
    pub(super) fn local_endpoint(&self) -> LocalUdpEndpointState {
        self.local_endpoint
    }

    /// Return the currently configured local routes that may be signed in introduction claims.
    #[cfg(test)]
    pub(super) fn advertised_routes(&self) -> &BTreeSet<SocketAddr> {
        self.claim_routes.routes()
    }

    /// Build one read-only diagnostic snapshot from authoritative component state.
    fn diagnostics(&self) -> RouteEstablishmentDiagnostics {
        let routes = self
            .route_state
            .iter()
            .map(|(route, state)| RouteDiagnostic {
                route: *route,
                peer_announced: state.interest.peer_announced,
                configured_members: configured_route_members(&state.interest.manual),
                phase: route_diagnostic_phase(&state.verification),
                identified_members: collect_members(&state.identified_members),
                reachable_members: state
                    .reachable_members()
                    .map_or_else(Vec::new, collect_members),
            })
            .collect::<Vec<_>>();
        RouteEstablishmentDiagnostics {
            local_endpoint: self
                .local_endpoint
                .binding()
                .map(|binding| binding.local_addr),
            advertised_endpoints: self.claim_routes.routes().iter().copied().collect(),
            routes,
        }
    }

    /// Return the endpoint-selection port reference used by tests to inject selected endpoints.
    #[cfg(test)]
    pub(super) fn endpoint_selection_port(&mut self) -> RequiredRef<EndpointSelectionPort> {
        self.endpoint_selection_port.share()
    }

    /// Return the route-endpoint lifecycle port reference used by tests to inject endpoint state.
    #[cfg(test)]
    pub(super) fn route_endpoint_lifecycle_port(
        &mut self,
    ) -> RequiredRef<RouteEndpointLifecyclePort> {
        self.route_endpoint_lifecycle_port.share()
    }

    /// Record the route endpoint authorised for introduction traffic.
    fn handle_route_endpoint_available(&mut self, binding: RouteEndpointBinding) -> HandlerResult {
        let binding = LocalUdpEndpointBinding {
            socket_id: binding.socket_id,
            local_addr: binding.socket_bound_addr,
        };
        if self.local_endpoint.binding() == Some(binding) {
            return Handled::OK;
        }
        info!(
            self.log(),
            "route establishment accepted local endpoint bind local_addr={} socket_id={}",
            binding.local_addr,
            binding.socket_id
        );
        self.local_endpoint = LocalUdpEndpointState::Bound(binding);
        self.invalidate_route_verification_for_endpoint_change();
        self.probe_routes_on_endpoint_binding();
        Handled::OK
    }

    /// Clear route endpoint state when the endpoint owner withdraws authorisation.
    fn handle_route_endpoint_unavailable(
        &mut self,
        binding: RouteEndpointBinding,
        reason: RouteEndpointUnavailableReason,
    ) -> HandlerResult {
        let binding = LocalUdpEndpointBinding {
            socket_id: binding.socket_id,
            local_addr: binding.socket_bound_addr,
        };
        if self.local_endpoint.binding() != Some(binding) {
            return Handled::OK;
        }
        info!(
            self.log(),
            "route establishment endpoint became unavailable local_addr={} socket_id={}: {:?}",
            binding.local_addr,
            binding.socket_id,
            reason
        );
        self.local_endpoint = LocalUdpEndpointState::Unbound;
        self.invalidate_route_verification_for_endpoint_change();
        Handled::OK
    }

    /// Record advertised routes and return the routes eligible for a probe when bound.
    pub(super) fn record_peer_announcement(
        &mut self,
        peer: PeerAnnouncementObserved,
    ) -> Vec<DiscoveryRoute> {
        if peer.instance_id == self.config.instance_id {
            trace!(self.log(), "Ignored own peer announcement"; "discovery_instance" => %peer.instance_id);
            return Vec::new();
        }
        if peer.routes.is_empty() {
            trace!(self.log(), "Ignored peer announcement without advertised routes"; "peer_instance" => %peer.instance_id);
        }

        let mut probes = Vec::with_capacity(peer.routes.len());
        let endpoint_available = self.local_endpoint.binding().is_some();
        for route in peer.routes {
            self.expire_due_route_work(route);
            let now = self.ctx.system().now();
            let route_state = self.route_state.entry(route).or_default();
            let first_announcement = !route_state.interest.peer_announced;
            route_state.interest.peer_announced = true;
            if !endpoint_available {
                route_state.probe_on_binding = true;
            } else if route_state.verification.can_start_probe(now) {
                probes.push(route);
            }
            if first_announcement {
                trace!(self.log(), "Observed advertised peer route";
                    "peer_instance" => %peer.instance_id, "route" => ?route);
            }
        }
        probes
    }

    /// Replace manual route watches and dispatch any immediately eligible probes when bound.
    ///
    /// Returns an error before changing watches if a route has conflicting member filters.
    fn replace_manual_route_watches(
        &mut self,
        watches: Vec<WatchedRoute>,
    ) -> Result<(), ManualRouteWatchError> {
        let mut manual_filters = manual_filters_from_watches(watches)?;

        let new_manual_route_watch_routes = manual_filters.keys().copied().collect::<HashSet<_>>();
        let old_and_new_routes: HashSet<DiscoveryRoute> = self
            .manual_route_watch_routes
            .union(&new_manual_route_watch_routes)
            .copied()
            .collect();

        self.manual_route_watch_routes = new_manual_route_watch_routes;

        let mut timers_to_cancel = Vec::new();
        let mut should_rebuild_published_routes = false;
        let mut probes = Vec::new();
        let mut schedule_manual_probes = Vec::new();
        for route in old_and_new_routes {
            // The default is `None`, so for old routes not present in the new watches,
            // this effectively removes the manual filter.
            let new_manual_filter = manual_filters.remove(&route).unwrap_or_default();
            self.expire_due_route_work(route);
            let route_state = self.route_state.entry(route).or_default();
            if route_state.interest.manual == new_manual_filter {
                continue;
            }
            let was_manually_watched = route_state.interest.manual.should_watch();
            let manually_watched = new_manual_filter.should_watch();
            route_state.interest.manual = new_manual_filter;

            if !route_state.should_watch() {
                route_state.probe_on_binding = false;
                should_rebuild_published_routes |= route_state.reachable_members().is_some();
                timers_to_cancel
                    .push(route_state.replace_verification(RouteVerificationState::Stale));
                continue;
            }

            match route_state.reconcile_reachable_members_with_interest() {
                RouteInterestReconciliation::Unchanged => {
                    // The published member set remains eligible under the new filter.
                }
                RouteInterestReconciliation::Narrowed => {
                    should_rebuild_published_routes = true;
                }
                RouteInterestReconciliation::Withdraw => {
                    timers_to_cancel
                        .push(route_state.replace_verification(RouteVerificationState::Stale));
                    should_rebuild_published_routes = true;
                }
            }

            if manually_watched {
                if route_state.verification.is_inactive() {
                    probes.push(route);
                } else if !was_manually_watched {
                    if matches!(
                        route_state.verification,
                        RouteVerificationState::Renewing { .. }
                    ) {
                        route_state.manual_renewal_attempts.count_attempt();
                    }
                    schedule_manual_probes.push(route);
                }
            } else {
                timers_to_cancel.push(RouteTimers {
                    manual_probe: route_state.manual_probe_timer.take(),
                    ..RouteTimers::default()
                });
                route_state.manual_renewal_attempts = ManualRenewalAttempts::Unstarted;
            }
        }
        for timers in timers_to_cancel {
            self.cancel_route_timers(timers);
        }
        if should_rebuild_published_routes {
            self.rebuild_published_member_routes();
        }
        for route in schedule_manual_probes {
            self.schedule_manual_probe(route);
        }
        self.send_introduction_requests(probes);
        Ok(())
    }

    /// Probe manual watches and announcements that still warrant a probe after binding.
    fn probe_routes_on_endpoint_binding(&mut self) {
        let routes = self
            .route_state
            .iter()
            .filter_map(|(route, state)| {
                option_when!(
                    state.interest.manual.should_watch() || state.probe_on_binding,
                    *route
                )
            })
            .collect::<Vec<_>>();
        debug!(
            self.log(),
            "route establishment probing {} inactive watched route(s)",
            routes.len()
        );
        self.send_introduction_requests(routes);
    }

    /// Dispatch an introduction probe for each eligible route.
    fn send_introduction_requests(&mut self, routes: impl IntoIterator<Item = DiscoveryRoute>) {
        for route in routes {
            self.send_introduction_request(route);
        }
    }

    /// Record and dispatch an introduction probe selected by current route interest.
    ///
    /// The caller must select routes eligible to establish or renew. This is a no-op when no
    /// local endpoint is bound, the route is untracked or unwatched, a probe is already active,
    /// or the existing lease has expired.
    fn send_introduction_request(&mut self, route: DiscoveryRoute) {
        let Some(endpoint) = self.local_endpoint.binding() else {
            return;
        };
        let now = self.ctx.system().now();
        let Some(state) = self.route_state.get_mut(&route) else {
            return;
        };
        if !state.should_watch()
            || state.pending_probe().is_some()
            || state
                .verification
                .verified_route()
                .is_some_and(|verified| verified.expiry.at <= now)
        {
            return;
        }
        state.probe_on_binding = false;
        if state.interest.manual.should_watch() && state.verification.verified_route().is_some() {
            state.manual_renewal_attempts.count_attempt();
        }
        let manual_timer = state.manual_probe_timer.take();
        let nonce = Uuid::new_v4();
        state.verification.start_probe(nonce);
        self.cancel_optional_timer(manual_timer);

        let DiscoveryRoute::Udp(target) = route;
        trace!(self.log(), "Attempting peer introduction request";
            "destination" => %target, "nonce" => %nonce, "discovery_instance" => %self.config.instance_id);
        let frame = DiscoveryEndpointFrameView::IntroductionRequest {
            request_nonce: nonce,
        }
        .encode_proto();
        let submit = self.submit_endpoint_frame(endpoint, target, Arc::new(frame));
        self.spawn_local(move |mut async_self| async move {
            let result = submit.await;
            let sent = endpoint_discovery_submit_succeeded(
                result,
                async_self.log(),
                "route establishment",
                target,
                "introduction request",
            );
            async_self.finish_probe_submission(route, nonce, sent);
            Handled::OK
        });
    }

    /// Apply a transport outcome only while the matching probe is still being submitted.
    fn finish_probe_submission(&mut self, route: DiscoveryRoute, nonce: Uuid, sent: bool) {
        let still_submitting = self.pending_probe(route).is_some_and(|probe| {
            probe.nonce == nonce && matches!(probe.state, ProbeState::Submitting)
        });
        if !still_submitting {
            return;
        }

        let now = self.ctx.system().now();
        if self.expire_verified_route_if_due(route, now) {
            return;
        }
        if !sent {
            self.finish_failed_probe(route);
            return;
        }

        let delay = self.timing.probe_timeout;
        let at = now + delay;
        let handle = self.schedule_once(delay.ceil_to_millis(), move |component, timer| {
            let current = component
                .pending_probe(route)
                .and_then(PendingProbe::timeout)
                .is_some_and(|timeout| timeout.handle == timer);
            let now = component.ctx.system().now();
            if current && !component.expire_verified_route_if_due(route, now) {
                component.finish_failed_probe(route);
            }
            Handled::OK
        });
        let timeout = RouteTimer { handle, at };
        self.route_state
            .get_mut(&route)
            .expect("the matching probe is still tracked")
            .verification
            .record_probe_sent(timeout);
    }

    /// Return the active probe for the route, or `None` if the route has no active probe.
    pub(super) fn pending_probe(&self, route: DiscoveryRoute) -> Option<&PendingProbe> {
        self.route_state
            .get(&route)
            .and_then(WatchedRouteState::pending_probe)
    }

    /// Dispatch one route-establishment endpoint frame and return its send observer.
    fn submit_endpoint_frame(
        &self,
        endpoint: LocalUdpEndpointBinding,
        target: SocketAddr,
        payload: Arc<dyn FlotsyncSerializable>,
    ) -> KFuture<RouteTransportSubmitResult<TransportRouteKey>> {
        submit_endpoint_discovery_frame(&self.route_transport, endpoint, target, payload)
    }

    /// Complete a failed attempt and schedule any outstanding manual retry or rediscovery.
    fn finish_failed_probe(&mut self, route: DiscoveryRoute) {
        let timer = self
            .route_state
            .get_mut(&route)
            .expect("only a tracked route can have a failed probe")
            .verification
            .fail_probe();
        self.cancel_optional_timer(timer);
        self.schedule_manual_probe(route);
    }

    /// Schedule the next eligible manual renewal, retry, or rediscovery.
    ///
    /// Each route owns at most one manual timer. Active probes serve both interest sources, so
    /// this timer waits for the current attempt to finish before scheduling another.
    fn schedule_manual_probe(&mut self, route: DiscoveryRoute) {
        let Some(state) = self.route_state.get(&route) else {
            return;
        };
        if self.local_endpoint.binding().is_none()
            || !state.interest.manual.should_watch()
            || state.manual_probe_timer.is_some()
            || state.pending_probe().is_some()
        {
            return;
        }
        let now = self.ctx.system().now();
        let Some(at) = self.next_manual_probe_at(state, now) else {
            return;
        };

        if at <= now {
            self.send_introduction_request(route);
        } else {
            let delay = at.duration_since(now).ceil_to_millis();
            let timer = self.schedule_once(delay, move |component, timer| {
                component.start_scheduled_manual_probe(route, &timer);
                Handled::OK
            });
            self.route_state
                .get_mut(&route)
                .expect("manual watch was checked before scheduling")
                .manual_probe_timer = Some(timer);
        }
    }

    /// Return when the next manual probe is due, or `None` if no attempt fits this lease.
    ///
    /// The caller must confirm that a manual watch and endpoint are active and there is no probe
    /// already scheduled or waiting for a response.
    fn next_manual_probe_at(&self, state: &WatchedRouteState, now: Instant) -> Option<Instant> {
        if let Some(verified) = state.verification.verified_route() {
            let attempt_at = match state.manual_renewal_attempts {
                ManualRenewalAttempts::Unstarted => verified.renewal_at,
                ManualRenewalAttempts::One => now + MANUAL_RENEWAL_RETRY_DELAY,
                ManualRenewalAttempts::TwoOrMore => return None,
            };
            let attempt_at = now.max(attempt_at);
            option_when!(attempt_at < verified.expiry.at, attempt_at)
        } else {
            Some(now + self.timing.reachable_lease)
        }
    }

    /// Start a manual probe if expiry did not discard its scheduled callback.
    fn start_scheduled_manual_probe(
        &mut self,
        route: DiscoveryRoute,
        actual_timer: &ScheduledTimer,
    ) {
        self.expire_due_route_work(route);
        if let Some(state) = self.route_state.get_mut(&route)
            && state.manual_probe_timer.as_ref() == Some(actual_timer)
        {
            state.manual_probe_timer = None;
            self.send_introduction_request(route);
        }
    }

    /// Try to interpret one shared-endpoint payload as a discovery frame.
    fn handle_possible_endpoint_discovery_frame(
        &mut self,
        source: SocketAddr,
        payload: &IoPayload,
    ) -> HandlerResult {
        let mut cursor = payload.cursor();
        let Some(discovery_frame) =
            decode_endpoint_discovery_frame_from_buf(&mut cursor).benign_err()?
        else {
            // Valid endpoint traffic for another semantic layer shares this socket.
            return Handled::OK;
        };
        match discovery_frame.body {
            Some(discovery_proto::discovery_frame::Body::IntroductionRequest(request)) => {
                Handled::block_on(self, async move |mut async_self| {
                    async_self
                        .answer_introduction_request_async(source, *request)
                        .await
                })
            }
            Some(discovery_proto::discovery_frame::Body::Introduction(introduction)) => {
                Handled::block_on(self, async move |mut async_self| {
                    async_self
                        .handle_introduction_async(source, *introduction)
                        .await;
                    Handled::OK
                })
            }
            Some(
                discovery_proto::discovery_frame::Body::KeyBundleLookupRequest(_)
                | discovery_proto::discovery_frame::Body::KeyBundleLookupResponse(_),
            ) => {
                trace!(
                    self.log(),
                    "route establishment ignored key-material discovery frame from {}", source
                );
                Handled::OK
            }
            None => {
                trace!(
                    self.log(),
                    "ignored discovery endpoint frame from {} without a discovery body", source
                );
                Handled::OK
            }
        }
    }

    /// Dispatch one route-transport payload that may contain a discovery endpoint frame.
    fn handle_route_transport_inbound(
        &mut self,
        inbound: &RouteTransportInboundDeliver<TransportRouteKey>,
    ) -> HandlerResult {
        let Some(source) = route_transport_inbound_source(inbound) else {
            trace!(
                self.log(),
                "ignored route establishment transport payload without UDP source metadata"
            );
            return Handled::OK;
        };
        self.handle_possible_endpoint_discovery_frame(source, &inbound.payload)
    }

    /// Build and send a signed introduction response for a valid introduction request.
    async fn answer_introduction_request_async(
        &mut self,
        source: SocketAddr,
        request: discovery_proto::IntroductionRequest,
    ) -> HandlerResult {
        let request_nonce =
            match uuid_from_wire_bytes(&request.request_nonce, "IntroductionRequest.request_nonce")
            {
                Ok(request_nonce) => request_nonce,
                Err(error) => {
                    trace!(
                        self.log(),
                        "ignored introduction request from {} with malformed nonce: {}",
                        source,
                        error
                    );
                    return Handled::OK;
                }
            };
        let Some(endpoint) = self.local_endpoint.binding() else {
            trace!(
                self.log(),
                "ignored introduction request from {} while local endpoint was not bound", source
            );
            return Handled::OK;
        };
        let group_ids = local_claim_group_ids(self.group_memberships.as_ref(), &self.local_member);
        if self.claim_routes.is_empty() {
            trace!(
                self.log(),
                "ignored introduction request from {} because there are no routes to advertise",
                source
            );
            return Handled::OK;
        }
        trace!(self.log(), "Received peer introduction request";
            "source" => %source, "nonce" => %request_nonce, "discovery_instance" => %self.config.instance_id);

        let instance_uuid = uuid_to_wire_bytes(self.config.instance_id);
        let request_nonce = uuid_to_wire_bytes(request_nonce);
        let group_ids = group_ids
            .iter()
            .copied()
            .map(group_id_to_wire_bytes)
            .collect::<Vec<_>>();
        let (member_id, key_fingerprint) = encode_member_key_selector_fields(
            &self.local_member,
            self.credentials.local_discovery_key_fingerprint(),
        );
        let mut claims = Vec::with_capacity(self.claim_routes.len());
        for route in self.claim_routes.iter() {
            let route = DiscoveryRoute::Udp(*route).encode_proto();
            let claim_payload = discovery_proto::IntroductionClaimPayload {
                instance_uuid: instance_uuid.clone(),
                request_nonce: request_nonce.clone(),
                route: MessageField::some(route),
                group_ids: group_ids.clone(),
                member_id: MessageField::some(member_id.clone()),
                key_fingerprint: key_fingerprint.clone(),
                ..discovery_proto::IntroductionClaimPayload::default()
            };
            let claim_payload = claim_payload.encode_to_vec();
            let signature = match self.credentials.sign_discovery_payload(&claim_payload) {
                Ok(signature) => signature,
                Err(error) => {
                    trace!(
                        self.log(),
                        "failed to sign route establishment introduction for {}: {}", source, error
                    );
                    return Handled::OK;
                }
            };
            claims.push(discovery_proto::SignedIntroductionClaim {
                claim_payload,
                signature: MessageField::some(signature.encode_proto()),
                ..discovery_proto::SignedIntroductionClaim::default()
            });
        }
        let introduction = discovery_proto::Introduction {
            instance_uuid,
            request_nonce,
            claims,
            ..discovery_proto::Introduction::default()
        };
        let frame = DiscoveryEndpointFrameView::Introduction {
            introduction: &introduction,
        }
        .encode_proto();
        let result = self
            .submit_endpoint_frame(endpoint, source, Arc::new(frame))
            .await;
        endpoint_discovery_submit_succeeded(
            result,
            self.log(),
            "route establishment",
            source,
            "introduction response",
        );
        Handled::OK
    }

    /// Verify a signed introduction response and publish each permitted member route.
    async fn handle_introduction_async(
        &mut self,
        source: SocketAddr,
        introduction: discovery_proto::Introduction,
    ) {
        self.expire_due_route_work(DiscoveryRoute::Udp(source));
        let Some(prepared) = self.collect_verifiable_claims_for_active_probe(source, introduction)
        else {
            return;
        };
        let memberships = self.group_memberships.snapshot();
        let mut authenticated_members = TrieSet::new();
        let mut accepted_members = TrieSet::new();
        for claim in prepared.claims {
            if let Some(outcome) = self
                .authenticate_prepared_introduction_claim(
                    source,
                    prepared.route,
                    memberships.as_ref(),
                    claim,
                )
                .await
            {
                let AuthenticatedClaimOutcome {
                    authenticated_member,
                    publishable_member,
                } = outcome;
                authenticated_members.insert(authenticated_member);
                if let Some(member) = publishable_member {
                    accepted_members.insert(member);
                }
            }
        }
        // The lease deadline and probe timeout still apply when async key or policy checks
        // prevent the component from processing timer callbacks.
        self.expire_due_route_work(prepared.route);
        let Some(state) = self.route_state.get(&prepared.route) else {
            return;
        };
        if state
            .pending_probe()
            .is_none_or(|probe| probe.nonce != prepared.nonce)
        {
            return;
        }
        if authenticated_members.is_empty() {
            trace!(
                self.log(),
                "ignored introduction from {} because it contained no authenticated claims", source
            );
            if state.verification.verified_route().is_none() {
                self.finish_failed_probe(prepared.route);
            }
        } else {
            self.replace_identified_members(prepared.route, authenticated_members);
            // TODO(flotsync-urm1): Rate-limit rejected introduction logs before raising their level.
            if accepted_members.is_empty() {
                trace!(
                    self.log(),
                    "withdrew verification for {} because no authenticated claim was publishable",
                    source
                );
                self.mark_route_stale(prepared.route);
                self.schedule_manual_probe(prepared.route);
            } else {
                self.mark_route_reachable(prepared.route, accepted_members);
            }
        }
    }

    /// Authenticate one prepared claim and classify whether its member is publishable.
    async fn authenticate_prepared_introduction_claim(
        &mut self,
        source: SocketAddr,
        route: DiscoveryRoute,
        memberships: &dyn GroupMemberships,
        claim: PendingClaimVerification,
    ) -> Option<AuthenticatedClaimOutcome> {
        if !self.route_interest_permits_member(route, &claim.member) {
            trace!(
                self.log(),
                "ignored introduction claim from {} for uninterested member {} on route {:?}",
                source,
                claim.member,
                route
            );
            return None;
        }
        match self
            .credentials
            .discovery_key_material_status(&claim.member, claim.key_fingerprint)
            .await
        {
            Ok(DiscoveryKeyMaterialStatus::Available) => {
                // Key material is present; continue to signature verification below.
            }
            Ok(DiscoveryKeyMaterialStatus::Missing) => {
                trace!(
                    self.log(),
                    "requested missing key material for introduction claim from {}: {} {}",
                    source,
                    claim.member,
                    claim.key_fingerprint
                );
                self.fetch_key_material(route, &claim.member, claim.key_fingerprint);
                return None;
            }
            Ok(DiscoveryKeyMaterialStatus::Unusable) => {
                trace!(
                    self.log(),
                    "ignored introduction claim from {} with unusable key material {} {}",
                    source,
                    claim.member,
                    claim.key_fingerprint
                );
                return None;
            }
            Err(error) => {
                trace!(
                    self.log(),
                    "ignored introduction claim from {} after key-material status check failed: {}",
                    source,
                    error
                );
                return None;
            }
        }
        match verify_prepared_claim(self.credentials.as_ref(), claim).await {
            Ok(verified_claim) => {
                let authenticated_member = verified_claim.member.clone();
                trace!(self.log(), "Verified peer introduction claim"; "source" => %source, "peer" => %authenticated_member);
                let publishable_member = self
                    .member_accepted_for_route_publication(source, memberships, verified_claim)
                    .await;
                Some(AuthenticatedClaimOutcome {
                    authenticated_member,
                    publishable_member,
                })
            }
            Err(error) => {
                trace!(
                    self.log(),
                    "ignored unverifiable introduction claim from {}: {}", source, error
                );
                None
            }
        }
    }

    /// Return the claim member when its group context is locally consistent and policy permits it.
    async fn member_accepted_for_route_publication(
        &mut self,
        source: SocketAddr,
        memberships: &dyn GroupMemberships,
        verified_claim: VerifiedIntroductionClaim,
    ) -> Option<MemberIdentity> {
        if !claim_is_consistent_with_group_memberships(
            memberships,
            &verified_claim.member,
            &verified_claim.group_ids,
        ) {
            trace!(
                self.log(),
                "ignored introduction claim for {} from {} because its group context contradicts local membership state",
                verified_claim.member,
                source
            );
            return None;
        }
        let route_publication = self
            .credentials
            .permit_member_route_publication(&verified_claim.member, verified_claim.key_fingerprint)
            .await;
        match route_publication {
            Ok(()) => Some(verified_claim.member),
            Err(error) => {
                trace!(
                    self.log(),
                    "ignored introduction claim for {} from {} without route-publication permission: {}",
                    verified_claim.member,
                    source,
                    error
                );
                None
            }
        }
    }

    /// Collect introduction claims that match the currently active probe.
    fn collect_verifiable_claims_for_active_probe(
        &self,
        source: SocketAddr,
        introduction: discovery_proto::Introduction,
    ) -> Option<super::state::PartiallyVerifiedIntroduction> {
        let route = DiscoveryRoute::Udp(source);
        let Some(route_state) = self.route_state.get(&route) else {
            trace!(
                self.log(),
                "ignored unsolicited introduction from {} for unwatched route", source
            );
            return None;
        };
        let Some(probe) = route_state.pending_probe() else {
            trace!(
                self.log(),
                "ignored introduction from {} without an active probe", source
            );
            return None;
        };
        let Ok(instance_id) =
            uuid_from_wire_bytes(&introduction.instance_uuid, "Introduction.instance_uuid")
        else {
            trace!(
                self.log(),
                "ignored introduction from {} with malformed instance id", source
            );
            return None;
        };
        let Ok(introduction_nonce) =
            uuid_from_wire_bytes(&introduction.request_nonce, "Introduction.request_nonce")
        else {
            trace!(
                self.log(),
                "ignored introduction from {} with malformed probe nonce", source
            );
            return None;
        };
        if introduction_nonce != probe.nonce {
            trace!(
                self.log(),
                "ignored introduction from {} with mismatched probe nonce", source
            );
            return None;
        }
        trace!(self.log(), "Received response for peer introduction probe";
            "source" => %source, "peer_instance" => %instance_id, "nonce" => %introduction_nonce);

        let claims = introduction
            .claims
            .into_iter()
            .filter_map(|claim| {
                match prepare_claim_for_verification(
                    route,
                    instance_id,
                    probe.nonce,
                    &self.local_member,
                    claim,
                ) {
                    Ok(Some(claim)) => Some(claim),
                    Ok(None) => {
                        trace!(self.log(), "Ignored introduction claim naming the local member"; "source" => %source);
                        None
                    }
                    Err(error) => {
                        trace!(
                            self.log(),
                            "ignored invalid introduction claim from {}: {}", source, error
                        );
                        None
                    }
                }
            })
            .collect();
        Some(super::state::PartiallyVerifiedIntroduction {
            route,
            nonce: introduction_nonce,
            claims,
        })
    }

    /// Request one direct key-material fetch.
    fn fetch_key_material(
        &mut self,
        route: DiscoveryRoute,
        member: &MemberIdentity,
        key_fingerprint: flotsync_security::KeyFingerprint,
    ) {
        self.key_material_discovery_port.trigger(FetchKeyMaterial {
            route,
            member: member.clone(),
            key_fingerprint,
        });
    }

    /// Publish one route for the verified members until the reachable lease expires.
    ///
    /// After publishing any route set replacements, a successful renewal publishes a lease
    /// renewal indication for each peer that remained reachable on the same route.
    pub(super) fn mark_route_reachable(
        &mut self,
        route: DiscoveryRoute,
        accepted_members: TrieSet,
    ) {
        let Some(state) = self.route_state.get(&route) else {
            return;
        };
        let published_members_changed = state.reachable_members() != Some(&accepted_members);
        let now = self.ctx.system().now();
        let expires_at = now + self.timing.reachable_lease;
        let renewal_at = expires_at
            .checked_sub(self.timing.renewal_window)
            .expect("the validated renewal window is shorter than the lease");
        let delay = self.timing.reachable_lease.ceil_to_millis();
        let handle = self.schedule_once(delay, move |component, timer| {
            if component
                .route_state
                .get(&route)
                .and_then(|state| state.verification.verified_route())
                .is_some_and(|verified| verified.expiry.handle == timer)
            {
                component.expire_verified_route(route);
            }
            Handled::OK
        });
        let expiry = RouteTimer {
            handle,
            at: expires_at,
        };
        let state = self
            .route_state
            .get_mut(&route)
            .expect("reachable route was checked before scheduling");
        let previous_members = match &mut state.verification {
            RouteVerificationState::Renewing { verified, .. }
                if now < verified.expiry.at && verified.expiry.at < expires_at =>
            {
                Some(std::mem::take(&mut verified.published_members))
            }
            _ => None,
        };
        let previous_timers =
            state.replace_verification(RouteVerificationState::Reachable(VerifiedRoute {
                expiry,
                renewal_at,
                published_members: accepted_members,
            }));
        self.cancel_route_timers(previous_timers);
        self.schedule_manual_probe(route);
        if published_members_changed {
            self.rebuild_published_member_routes();
        }
        if let Some(previous_members) = previous_members {
            self.publish_peer_route_renewals(route, &previous_members, published_members_changed);
        }
    }

    /// Publish an indication for each peer that remained reachable on the renewed route.
    fn publish_peer_route_renewals(
        &mut self,
        route: DiscoveryRoute,
        previous_members: &TrieSet,
        published_members_changed: bool,
    ) {
        // Equal member sets already establish that each previous peer stayed reachable.
        let current_members = option_when!(
            published_members_changed,
            self.route_state[&route]
                .reachable_members()
                .expect("the renewed route has a published member set")
        );
        let mut previous = previous_members.keys();
        while let Some(peer) = previous.next() {
            if current_members.is_none_or(|members| members.contains(&peer)) {
                self.discovery_port
                    .trigger(DiscoveryRouteUpdate::PeerRouteRenewed {
                        peer: MemberIdentity::from(peer.to_owned()),
                    });
            }
        }
    }

    /// Replace identified members if `route` remains tracked; otherwise this is a no-op.
    pub(super) fn replace_identified_members(&mut self, route: DiscoveryRoute, members: TrieSet) {
        if let Some(route_state) = self.route_state.get_mut(&route) {
            route_state.replace_identified_members(members);
        }
    }

    /// Enforce current lease and probe deadlines independently of callback delivery.
    fn expire_due_route_work(&mut self, route: DiscoveryRoute) {
        let now = self.ctx.system().now();
        if !self.expire_verified_route_if_due(route, now)
            && let Some(probe) = self.pending_probe(route)
            && probe.timeout().is_some_and(|timeout| timeout.at <= now)
        {
            trace!(self.log(), "Peer introduction probe timed out"; "route" => ?route, "nonce" => %probe.nonce);
            self.finish_failed_probe(route);
        }
    }

    /// Withdraw verification at the hard deadline even if its expiry callback is delayed.
    ///
    /// Returns `true` if a verified route expired and outstanding work was discarded.
    fn expire_verified_route_if_due(&mut self, route: DiscoveryRoute, now: Instant) -> bool {
        let is_due = self
            .route_state
            .get(&route)
            .and_then(|state| state.verification.verified_route())
            .is_some_and(|verified| verified.expiry.at <= now);
        if is_due {
            self.expire_verified_route(route);
        }
        is_due
    }

    /// Withdraw the expired route and schedule rediscovery for any manual watch.
    fn expire_verified_route(&mut self, route: DiscoveryRoute) {
        trace!(self.log(), "Peer route lease expired"; "route" => ?route);
        self.mark_route_stale(route);
        self.schedule_manual_probe(route);
    }

    /// Withdraw one route and cancel its scheduled work.
    pub(super) fn mark_route_stale(&mut self, route: DiscoveryRoute) {
        if let Some(state) = self.route_state.get_mut(&route) {
            state.probe_on_binding = false;
            let timers = state.replace_verification(RouteVerificationState::Stale);
            self.cancel_route_timers(timers);
            self.rebuild_published_member_routes();
        }
    }

    /// Withdraw all verified routes because the local endpoint changed.
    fn invalidate_route_verification_for_endpoint_change(&mut self) {
        let now = self.ctx.system().now();
        let mut timers_to_cancel = Vec::with_capacity(self.route_state.len());
        for route_state in self.route_state.values_mut() {
            // Reverify an advertised route that loses its local socket while it is still live.
            // An earlier expiry or probe failure requires a fresh advertisement to start again.
            let was_live = if let Some(verified) = route_state.verification.verified_route() {
                now < verified.expiry.at
            } else {
                route_state
                    .pending_probe()
                    .is_some_and(|probe| probe.timeout().is_none_or(|timeout| now < timeout.at))
            };
            route_state.probe_on_binding |= route_state.interest.peer_announced && was_live;
            timers_to_cancel.push(route_state.replace_verification(RouteVerificationState::Stale));
        }
        for timers in timers_to_cancel {
            self.cancel_route_timers(timers);
        }
        self.rebuild_published_member_routes();
    }

    /// Cancel timers collected when replacing route state.
    fn cancel_route_timers(&mut self, timers: RouteTimers) {
        let RouteTimers {
            probe_timeout,
            lease_expiry,
            manual_probe,
        } = timers;
        self.cancel_optional_timer(probe_timeout);
        self.cancel_optional_timer(lease_expiry);
        self.cancel_optional_timer(manual_probe);
    }

    /// Cancel a scheduled callback if the route previously owned one.
    fn cancel_optional_timer(&mut self, timer: Option<ScheduledTimer>) {
        if let Some(timer) = timer {
            self.cancel_timer(timer);
        }
    }

    /// Recompute the member-to-routes snapshot and publish only members whose route set changed.
    fn rebuild_published_member_routes(&mut self) {
        let new_member_routes = self.published_member_routes_from_state();
        if new_member_routes == self.member_route_snapshots {
            return;
        }
        let mut changed_members = TrieSet::new();
        let mut existing_routes = self.member_route_snapshots.entries();
        while let Some((member, routes)) = existing_routes.next() {
            if new_member_routes.get(&member) != Some(routes) {
                changed_members.insert(member.to_owned());
            }
        }
        let mut new_routes = new_member_routes.entries();
        while let Some((member, routes)) = new_routes.next() {
            if self.member_route_snapshots.get(&member) != Some(routes) {
                changed_members.insert(member.to_owned());
            }
        }
        self.member_route_snapshots = new_member_routes;
        for member in changed_members.owned_keys() {
            self.publish_member_routes(MemberIdentity::from(member));
        }
    }

    /// Build the currently publishable member route map from reachable route state.
    fn published_member_routes_from_state(&self) -> TrieMap<BTreeSet<SocketAddr>> {
        let mut member_routes: TrieMap<BTreeSet<SocketAddr>> = TrieMap::new();
        for (route, route_state) in &self.route_state {
            let DiscoveryRoute::Udp(route) = route;
            if let Some(members) = route_state.reachable_members() {
                for member in members.owned_keys() {
                    let mut routes = member_routes.remove(&member).unwrap_or_default();
                    routes.insert(*route);
                    member_routes.insert(member, routes);
                }
            }
        }
        member_routes
    }

    /// Return whether current route interest allows publishing `member`.
    fn route_interest_permits_member(
        &self,
        route: DiscoveryRoute,
        member: &MemberIdentity,
    ) -> bool {
        self.route_state
            .get(&route)
            .is_some_and(|state| state.interest.permits_member(member))
    }

    /// Publish the latest route set for one member.
    fn publish_member_routes(&mut self, member: MemberIdentity) {
        let local_bind = self
            .local_endpoint
            .binding()
            .map(|endpoint| endpoint.local_addr);
        let endpoints = self.member_route_snapshots.get(&member);
        trace!(self.log(), "Peer reachability changed";
            "peer" => %member, "reachable" => endpoints.is_some(), "endpoints" => ?endpoints);
        let routes = endpoints
            .into_iter()
            .flat_map(|routes| routes.iter().copied())
            .map(|remote_addr| SendRouteCandidate {
                coverage_key: TransportRouteKey::Udp(UdpRouteKey {
                    remote_addr,
                    scope: DatagramRouteScope::Unicast,
                    local_bind,
                }),
                sharing: RouteSharingKind::Exclusive,
                preference_rank: RoutePreferenceRank::new(1),
            })
            .collect();
        self.discovery_port
            .trigger(DiscoveryRouteUpdate::PeerRoutes {
                peer: member,
                routes,
            });
    }
}

impl ComponentLifecycle for RouteEstablishmentComponent {
    fn on_start(&mut self) -> HandlerResult {
        self.timing = RouteEstablishmentTiming::load(self.ctx.config()).unrecoverable_err()?;
        info!(self.log(), "Route establishment started";
            "discovery_instance" => %self.config.instance_id, "local_member" => %self.local_member);
        Handled::OK
    }
}

ignore_requests!(
    RouteDiscoveryPort<TransportRouteKey>,
    RouteEstablishmentComponent
);
ignore_indications!(KeyMaterialDiscoveryPort, RouteEstablishmentComponent);

impl Require<RouteTransportPort<TransportRouteKey>> for RouteEstablishmentComponent {
    fn handle(
        &mut self,
        indication: RouteTransportInboundDeliver<TransportRouteKey>,
    ) -> HandlerResult {
        self.handle_route_transport_inbound(&indication)
    }
}

impl Require<RouteEndpointLifecyclePort> for RouteEstablishmentComponent {
    fn handle(&mut self, indication: RouteEndpointLifecycle) -> HandlerResult {
        match indication {
            RouteEndpointLifecycle::Available(binding) => {
                self.handle_route_endpoint_available(binding)
            }
            RouteEndpointLifecycle::Unavailable { binding, reason } => {
                self.handle_route_endpoint_unavailable(binding, reason)
            }
        }
    }
}

impl Require<PeerAnnouncementObservationPort> for RouteEstablishmentComponent {
    fn handle(&mut self, indication: PeerAnnouncementObserved) -> HandlerResult {
        let probes = self.record_peer_announcement(indication);
        self.send_introduction_requests(probes);
        Handled::OK
    }
}

impl Require<EndpointSelectionPort> for RouteEstablishmentComponent {
    fn handle(&mut self, indication: EndpointSelection) -> HandlerResult {
        match ConcreteRoutes::from_routes(indication.endpoints) {
            Ok(routes) => {
                self.claim_routes = routes;
                Handled::OK
            }
            // Endpoint selection is produced by local runtime code. A non-concrete endpoint here is
            // a producer bug, so fail noisily and recoverably instead of silently dropping it.
            Err(error) => Err(HandlerError::recoverable(error)),
        }
    }
}

impl Actor for RouteEstablishmentComponent {
    type Message = RouteEstablishmentMessage;

    fn receive_local(&mut self, msg: Self::Message) -> HandlerResult {
        match msg {
            RouteEstablishmentMessage::Diagnostics(diagnostics) => {
                let (promise, ()) = diagnostics.take();
                if promise.fulfil(self.diagnostics()).is_err() {
                    debug!(
                        self.log(),
                        "route-establishment diagnostics promise was dropped before reply"
                    );
                }
                Handled::OK
            }
            RouteEstablishmentMessage::ReplaceManualRouteWatches(watches) => {
                let (promise, watches) = watches.take();
                let result = self.replace_manual_route_watches(watches);
                if promise.fulfil(result).is_err() {
                    debug!(
                        self.log(),
                        "manual route watch replacement promise was dropped before reply"
                    );
                }
                Handled::OK
            }
            #[cfg(test)]
            RouteEstablishmentMessage::ExpireRouteForTest { route } => {
                self.mark_route_stale(route);
                Handled::OK
            }
        }
    }
}

/// Convert one manual route filter into its diagnostic representation.
fn configured_route_members(filter: &ManualMemberFilter) -> Option<ConfiguredRouteMembers> {
    match filter {
        ManualMemberFilter::None => None,
        ManualMemberFilter::Any => Some(ConfiguredRouteMembers::Any),
        ManualMemberFilter::Member(member) => {
            Some(ConfiguredRouteMembers::Members(vec![member.clone()]))
        }
        ManualMemberFilter::Members(members) => {
            Some(ConfiguredRouteMembers::Members(collect_members(members)))
        }
    }
}

/// Return the public diagnostic phase corresponding to one internal verification state.
fn route_diagnostic_phase(state: &RouteVerificationState) -> RouteDiagnosticPhase {
    match state {
        RouteVerificationState::Known => RouteDiagnosticPhase::Known,
        RouteVerificationState::Probing(_) => RouteDiagnosticPhase::Probing,
        RouteVerificationState::Reachable(_) => RouteDiagnosticPhase::Reachable,
        RouteVerificationState::Renewing { .. } => RouteDiagnosticPhase::Renewing,
        RouteVerificationState::Stale => RouteDiagnosticPhase::Stale,
    }
}

/// Copy one trie-backed member set into a diagnostic collection.
fn collect_members(members: &TrieSet) -> Vec<MemberIdentity> {
    members.owned_keys().map(MemberIdentity::from).collect()
}

/// Collapse caller-provided watches into one manual filter per route.
///
/// Multiple constrained watches union their expected members. Mixing constrained and
/// unconstrained watches for one route is rejected.
fn manual_filters_from_watches(
    watches: Vec<WatchedRoute>,
) -> Result<HashMap<DiscoveryRoute, ManualMemberFilter>, ManualRouteWatchError> {
    let mut filters = HashMap::with_capacity(watches.len());
    for watch in watches {
        filters
            .entry(watch.route)
            .or_insert_with(ManualMemberFilter::default)
            .try_add_expected_member(watch.route, watch.expected_member)?;
    }
    Ok(filters)
}

/// Verify the signature and selector consistency of a prepared claim.
async fn verify_prepared_claim(
    credentials: &dyn DiscoveryCredentials,
    claim: PendingClaimVerification,
) -> Result<VerifiedIntroductionClaim, BoxError> {
    let PendingClaimVerification {
        member,
        key_fingerprint,
        claim,
        signature,
    } = claim;
    credentials
        .verify_discovery_claim_payload(&member, key_fingerprint, &claim.claim_payload, &signature)
        .await?;
    let payload =
        decode_introduction_claim_payload_view(&claim.claim_payload).context(DecodePayloadSnafu)?;
    let decoded =
        DecodedIntroductionClaimPayload::decode_proto_view(&payload).context(DecodePayloadSnafu)?;
    if decoded.member != member {
        return Err(Box::new(VerifiedIntroductionClaimError::SelectorMismatch {
            field: "member_id",
        }));
    }
    if decoded.key_fingerprint != key_fingerprint {
        return Err(Box::new(VerifiedIntroductionClaimError::SelectorMismatch {
            field: "key_fingerprint",
        }));
    }
    Ok(VerifiedIntroductionClaim {
        member,
        key_fingerprint,
        group_ids: decoded.group_ids,
    })
}

/// Return the local groups whose current membership snapshot includes the local member.
pub(super) fn local_claim_group_ids(
    group_memberships: &dyn SharedGroupMemberships,
    local_member: &MemberIdentity,
) -> Vec<GroupId> {
    let memberships = group_memberships.snapshot();
    memberships.groups_with_member(local_member).collect()
}

/// Return whether every locally known claimed group contains `member`.
///
/// Empty and locally unknown group sets return `true`: they provide no locally
/// verifiable membership evidence, but also do not contradict local state.
pub(super) fn claim_is_consistent_with_group_memberships(
    memberships: &dyn GroupMemberships,
    member: &MemberIdentity,
    group_ids: &HashSet<GroupId>,
) -> bool {
    group_ids.iter().all(|group_id| {
        memberships
            .members(group_id)
            .is_none_or(|members| members.contains(member))
    })
}

/// Introduction claim whose signature matched its claimed member.
struct VerifiedIntroductionClaim {
    /// Member whose selected key material verified the signed claim payload.
    member: MemberIdentity,
    /// Exact public key bundle fingerprint that verified the signed claim payload.
    key_fingerprint: flotsync_security::KeyFingerprint,
    /// Records the signed group context for local consistency validation.
    group_ids: HashSet<GroupId>,
}

/// Result of authenticating one introduction claim before route-publication aggregation.
struct AuthenticatedClaimOutcome {
    /// Member whose signature authenticated the route claim.
    authenticated_member: MemberIdentity,
    /// Same member when group context and local policy also permit route publication.
    publishable_member: Option<MemberIdentity>,
}

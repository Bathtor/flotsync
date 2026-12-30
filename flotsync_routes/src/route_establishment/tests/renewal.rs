//! Tests for verified route renewal and hard lease expiry.

use super::{
    super::config::{RouteEstablishmentStartupError, RouteEstablishmentTiming},
    fixtures::*,
    *,
};
use crate::{
    RouteTransportNackReason,
    config_keys::{
        ROUTE_ESTABLISHMENT_PROBE_TIMEOUT,
        ROUTE_ESTABLISHMENT_REACHABLE_LEASE,
        ROUTE_ESTABLISHMENT_RENEWAL_WINDOW,
    },
};
use flotsync_io::test_support::eventually_value;
use kompact::config::parse_config_str;
use std::net::{IpAddr, Ipv4Addr};

const LOCAL_ENDPOINT: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 49_140);
const LOCAL_SOCKET: SocketId = SocketId(120);
const REMOTE_ROUTE: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 62_201);
const REMOTE_INSTANCE: Uuid = Uuid::from_u128(201);

#[test]
fn advertised_renewal_uses_one_probe_and_keeps_the_route_published() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let harness = RouteEstablishmentHarness::new(alice.clone(), shared_memberships(&alice, &bob));
    establish_advertised_route(&harness, &bob);
    harness.expect_no_route_update("initial verification should only publish the route");

    harness.advance_time(Duration::from_secs(32));
    announce_route(&harness);
    harness.expect_no_transport_submit("an early advertisement should leave the lease alone");
    harness.expect_no_route_update("an unchanged advertisement should leave the lease alone");

    harness.advance_time(Duration::from_secs(1));
    harness.expect_no_transport_submit("advertised routes should wait for an announcement");
    announce_route(&harness);
    let nonce = expect_probe(&harness);
    let renewing = expect_phase(&harness, RouteDiagnosticPhase::Renewing);
    assert_eq!(renewing.identified_members, vec![bob.clone()]);
    assert_eq!(renewing.reachable_members, vec![bob.clone()]);

    announce_route(&harness);
    harness.expect_no_transport_submit("an active renewal probe should cover duplicate interest");
    reply(&harness, &bob, nonce);
    expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    harness.expect_peer_route_renewal(&bob);

    harness.advance_time(Duration::from_secs(12));
    harness.expect_no_route_update("the old deadline should neither withdraw nor renew the route");
    harness.expect_no_transport_submit("the old lease deadline should not start a probe");
    harness.shutdown();
}

#[test]
fn pending_renewal_submission_allows_unrelated_lease_expiry() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let carol = member(["carol"]);
    let memberships = single_group_memberships([alice.clone(), bob.clone(), carol.clone()]);
    let harness = RouteEstablishmentHarness::new(alice, memberships);
    let other_route = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 62_202);
    harness.bind_endpoint(LOCAL_SOCKET, LOCAL_ENDPOINT);
    verify_advertised_route(&harness, &carol, other_route, Uuid::from_u128(202));
    harness.advance_time(Duration::from_secs(10));
    verify_advertised_route(&harness, &bob, REMOTE_ROUTE, REMOTE_INSTANCE);

    harness.advance_time(Duration::from_secs(33));
    let gate = harness.gate_next_transport_submit();
    announce_route(&harness);
    let (nonce, send) = harness.expect_gated_transport_probe(gate, LOCAL_ENDPOINT, REMOTE_ROUTE);

    harness.advance_time(Duration::from_secs(3));
    harness.expect_peer_route_update(&carol, &[], None);
    harness.assert_probe_submitting(REMOTE_ROUTE, nonce);
    let renewing = expect_phase(&harness, RouteDiagnosticPhase::Renewing);
    assert_eq!(renewing.reachable_members, vec![bob]);

    harness.complete_transport_submit(send, Ok(()));
    harness.wait_for_probe_response_timer(REMOTE_ROUTE, nonce);
    harness.advance_time(Duration::from_secs(1));
    expect_phase(&harness, RouteDiagnosticPhase::Renewing);
    harness.advance_time(Duration::from_secs(1));
    expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    harness.expect_no_route_update("a renewal timeout should preserve the original lease");
    harness.shutdown();
}

#[test]
fn adding_a_watch_in_the_renewal_window_probes_without_waiting_for_transport() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let harness = RouteEstablishmentHarness::new(alice.clone(), shared_memberships(&alice, &bob));
    establish_advertised_route(&harness, &bob);
    harness.advance_time(Duration::from_secs(33));

    let gate = harness.gate_next_transport_submit();
    let watch = watched_udp_route(REMOTE_ROUTE, Some(bob.clone()));
    harness
        .replace_manual_route_watches([watch.clone()])
        .expect("watch should be acknowledged while transport is pending");
    let (nonce, send) = harness.expect_gated_transport_probe(gate, LOCAL_ENDPOINT, REMOTE_ROUTE);
    harness
        .replace_manual_route_watches([watch])
        .expect("watch replacement should share the pending probe");
    announce_route(&harness);
    harness.expect_no_transport_submit("duplicate interest should share the pending probe");
    harness.assert_probe_submitting(REMOTE_ROUTE, nonce);

    reply(&harness, &bob, nonce);
    expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    harness.expect_peer_route_renewal(&bob);
    harness.complete_transport_submit(send, Err(RouteTransportNackReason::Backpressure));
    harness.advance_time(Duration::from_secs(12));
    expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    harness.expect_no_route_update("the verified response should replace the original lease");
    harness.expect_no_transport_submit("the obsolete rejection should not schedule a retry");
    harness.shutdown();
}

#[test]
fn verified_response_can_complete_an_initial_probe_before_transport_accepts() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let harness = RouteEstablishmentHarness::new(alice.clone(), shared_memberships(&alice, &bob));
    let gate = harness.gate_next_transport_submit();
    harness.bind_endpoint(LOCAL_SOCKET, LOCAL_ENDPOINT);
    announce_route(&harness);
    let (nonce, send) = harness.expect_gated_transport_probe(gate, LOCAL_ENDPOINT, REMOTE_ROUTE);
    expect_phase(&harness, RouteDiagnosticPhase::Probing);
    harness.assert_probe_submitting(REMOTE_ROUTE, nonce);

    reply(&harness, &bob, nonce);
    harness.expect_peer_route_update(&bob, &[REMOTE_ROUTE], Some(LOCAL_ENDPOINT));
    harness.complete_transport_submit(send, Ok(()));
    harness.advance_time(Duration::from_secs(2));
    expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    harness
        .expect_no_route_update("the obsolete success should leave the verified route published");
    harness.shutdown();
}

#[test]
fn advertised_renewal_timeout_allows_another_advertisement_before_hard_expiry() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let harness = RouteEstablishmentHarness::new(alice.clone(), shared_memberships(&alice, &bob));
    establish_advertised_route(&harness, &bob);

    harness.advance_time(Duration::from_secs(33));
    announce_route(&harness);
    let obsolete_nonce = expect_probe(&harness);
    harness.wait_for_probe_response_timer(REMOTE_ROUTE, obsolete_nonce);

    harness.advance_time(Duration::from_secs(2));
    expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    harness.expect_no_route_update("renewal timeout should preserve the original lease");

    harness.advance_time(Duration::from_secs(9));
    let gate = harness.gate_next_transport_submit();
    announce_route(&harness);
    let (current_nonce, send) =
        harness.expect_gated_transport_probe(gate, LOCAL_ENDPOINT, REMOTE_ROUTE);
    assert_ne!(obsolete_nonce, current_nonce);
    harness.assert_probe_submitting(REMOTE_ROUTE, current_nonce);
    reply(&harness, &bob, obsolete_nonce);
    harness.expect_no_route_update("a response to the expired probe should not change routes");

    harness.advance_time(Duration::from_secs(1));
    harness.expect_peer_route_update(&bob, &[], None);
    let stale = expect_phase(&harness, RouteDiagnosticPhase::Stale);
    assert_eq!(stale.identified_members, vec![bob.clone()]);
    assert_eq!(stale.reachable_members, Vec::<MemberIdentity>::new());
    harness.complete_transport_submit(send, Ok(()));
    reply(&harness, &bob, current_nonce);
    harness.expect_no_route_update("a renewal reply after the original lease cannot restore it");
    harness.expect_no_transport_submit("advertised routes should not probe on lease expiry");

    announce_route(&harness);
    reply(&harness, &bob, expect_probe(&harness));
    harness.expect_peer_route_update(&bob, &[REMOTE_ROUTE], Some(LOCAL_ENDPOINT));
    harness.expect_no_route_update("verification after expiry should only publish the route");
    harness.shutdown();
}

#[test]
fn passive_announcements_leave_the_lease_deadline_unchanged() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let harness = RouteEstablishmentHarness::new(alice.clone(), shared_memberships(&alice, &bob));
    establish_advertised_route(&harness, &bob);

    harness.advance_time(Duration::from_secs(30));
    announce_route(&harness);
    harness.expect_no_transport_submit("an advertisement before the window cannot renew a route");
    harness.advance_time(Duration::from_secs(14));
    harness.expect_no_route_update("the route should stay published until its original deadline");

    harness.advance_time(Duration::from_secs(1));
    harness.expect_peer_route_update(&bob, &[], None);
    harness.expect_no_transport_submit("passive expiry should wait for the next announcement");
    harness.shutdown();
}

#[test]
fn manual_renewal_retries_once_and_rediscovery_recovers_a_stale_route() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let harness = RouteEstablishmentHarness::new(alice.clone(), shared_memberships(&alice, &bob));
    establish_manual_route(&harness, &bob);

    harness.advance_time(Duration::from_secs(32));
    harness.expect_no_transport_submit("manual renewal should wait for the window to open");
    harness.advance_time(Duration::from_secs(1));
    let first_nonce = expect_probe(&harness);
    harness.wait_for_probe_response_timer(REMOTE_ROUTE, first_nonce);

    harness.advance_time(Duration::from_secs(2));
    expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    harness.advance_time(Duration::from_secs(4));
    harness.expect_no_transport_submit("retry should wait five seconds after probe failure");
    harness.advance_time(Duration::from_secs(1));
    let retry_nonce = expect_probe(&harness);
    assert_ne!(first_nonce, retry_nonce);
    harness.wait_for_probe_response_timer(REMOTE_ROUTE, retry_nonce);

    harness.advance_time(Duration::from_secs(2));
    expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    harness.advance_time(Duration::from_secs(3));
    harness.expect_peer_route_update(&bob, &[], None);
    harness.expect_no_transport_submit("the manual renewal budget should stop after one retry");
    expect_phase(&harness, RouteDiagnosticPhase::Stale);

    harness.advance_time(Duration::from_secs(44));
    harness.expect_no_transport_submit("stale rediscovery should wait a full lease interval");
    harness.advance_time(Duration::from_secs(1));
    let rediscovery_nonce = expect_probe(&harness);
    assert_ne!(retry_nonce, rediscovery_nonce);
    reply(&harness, &bob, rediscovery_nonce);
    harness.expect_peer_route_update(&bob, &[REMOTE_ROUTE], Some(LOCAL_ENDPOINT));
    harness.shutdown();
}

#[test]
fn rejected_renewal_send_preserves_the_lease_and_retries_from_send_failure() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let harness = RouteEstablishmentHarness::new(alice.clone(), shared_memberships(&alice, &bob));
    establish_manual_route(&harness, &bob);

    let gate = harness.gate_next_transport_submit();
    harness.advance_time(Duration::from_secs(33));
    let (rejected_nonce, send) =
        harness.expect_gated_transport_probe(gate, LOCAL_ENDPOINT, REMOTE_ROUTE);
    harness.advance_time(Duration::from_secs(1));
    harness.assert_probe_submitting(REMOTE_ROUTE, rejected_nonce);
    harness.complete_transport_submit(send, Err(RouteTransportNackReason::Backpressure));
    expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    harness.expect_no_route_update("a rejected send should leave the verified route published");

    harness.advance_time(Duration::from_secs(4));
    harness.expect_no_transport_submit("a failed send should use the manual retry delay");
    harness.advance_time(Duration::from_secs(1));
    let retry_nonce = expect_probe(&harness);
    assert_ne!(retry_nonce, rejected_nonce);
    reply(&harness, &bob, retry_nonce);
    expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    harness.expect_peer_route_renewal(&bob);

    harness.advance_time(Duration::from_secs(7));
    harness.expect_no_route_update("a verified retry should renew without withdrawing the route");
    harness.shutdown();
}

#[test]
fn adding_and_removing_a_manual_watch_reconciles_renewal_on_an_advertised_route() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let carol = member(["carol"]);
    let memberships = single_group_memberships([alice.clone(), bob.clone(), carol.clone()]);
    let harness = RouteEstablishmentHarness::new(alice, memberships);
    establish_advertised_route(&harness, &bob);

    harness.advance_time(Duration::from_secs(32));
    harness
        .replace_manual_route_watches([watched_udp_route(REMOTE_ROUTE, Some(bob.clone()))])
        .expect("watch should be accepted");
    harness.expect_no_transport_submit("adding a matching watch should preserve the lease");

    harness.advance_time(Duration::from_secs(1));
    let nonce = expect_probe(&harness);
    announce_route(&harness);
    harness.expect_no_transport_submit("the manual watch and announcement should share the probe");
    let payload = claim(&bob).encode_with_claims(nonce, [claim(&carol)]);
    harness.receive_transport(REMOTE_ROUTE, payload);
    let reachable = expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    assert_eq!(reachable.reachable_members, vec![bob.clone()]);
    harness.expect_peer_route_renewal(&bob);
    harness.expect_no_route_update("the manual member filter should still govern renewal");

    harness.clear_manual_route_watches();
    harness.advance_time(Duration::from_secs(33));
    harness.expect_no_transport_submit("removing the watch should cancel manual renewal");
    announce_route(&harness);
    let nonce = expect_probe(&harness);
    let payload = claim(&bob).encode_with_claims(nonce, [claim(&carol)]);
    harness.receive_transport(REMOTE_ROUTE, payload);
    harness.expect_peer_route_update(&carol, &[REMOTE_ROUTE], Some(LOCAL_ENDPOINT));
    harness.expect_peer_route_renewal(&bob);
    harness
        .expect_no_route_update("removing the watch should preserve the already published member");
    harness.shutdown();
}

#[test]
fn narrowing_a_watch_during_renewal_updates_the_published_members_immediately() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let carol = member(["carol"]);
    let memberships = single_group_memberships([alice.clone(), bob.clone(), carol.clone()]);
    let harness = RouteEstablishmentHarness::new(alice, memberships);
    establish_advertised_route(&harness, &bob);

    harness.advance_time(Duration::from_secs(33));
    announce_route(&harness);
    let first_nonce = expect_probe(&harness);
    let payload = claim(&bob).encode_with_claims(first_nonce, [claim(&carol)]);
    harness.receive_transport(REMOTE_ROUTE, payload);
    harness.expect_peer_route_update(&carol, &[REMOTE_ROUTE], Some(LOCAL_ENDPOINT));
    harness.expect_peer_route_renewal(&bob);

    harness.advance_time(Duration::from_secs(33));
    announce_route(&harness);
    let second_nonce = expect_probe(&harness);
    expect_phase(&harness, RouteDiagnosticPhase::Renewing);
    harness
        .replace_manual_route_watches([watched_udp_route(REMOTE_ROUTE, Some(bob.clone()))])
        .expect("watch should be accepted");
    harness.expect_peer_route_update(&carol, &[], None);
    let renewing = expect_phase(&harness, RouteDiagnosticPhase::Renewing);
    assert_eq!(renewing.reachable_members, vec![bob.clone()]);
    harness.expect_no_transport_submit("the filter change should use the current probe");

    let payload = claim(&bob).encode_with_claims(second_nonce, [claim(&carol)]);
    harness.receive_transport(REMOTE_ROUTE, payload);
    let reachable = expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    assert_eq!(reachable.reachable_members, vec![bob.clone()]);
    harness.expect_peer_route_renewal(&bob);
    harness.expect_no_route_update("the new filter should still govern the accepted response");
    harness.shutdown();
}

#[test]
fn renewal_indicates_members_published_before_and_after_in_route_update_order() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let carol = member(["carol"]);
    let dave = member(["dave"]);
    let memberships =
        single_group_memberships([alice.clone(), bob.clone(), carol.clone(), dave.clone()]);
    let harness = RouteEstablishmentHarness::new(alice, memberships);
    establish_advertised_route(&harness, &bob);

    let renew = |member: &MemberIdentity, other_members: &[&MemberIdentity]| {
        harness.advance_time(Duration::from_secs(33));
        announce_route(&harness);
        let nonce = expect_probe(&harness);
        let other_claims = other_members.iter().copied().map(claim);
        let payload = claim(member).encode_with_claims(nonce, other_claims);
        harness.receive_transport(REMOTE_ROUTE, payload);
    };

    renew(&bob, &[&carol]);
    harness.expect_peer_route_update(&carol, &[REMOTE_ROUTE], Some(LOCAL_ENDPOINT));
    harness.expect_peer_route_renewal(&bob);
    harness.expect_no_route_update("only Bob had a route lease when Carol joined");

    renew(&bob, &[&carol]);
    harness.expect_peer_route_renewals(&[&bob, &carol]);
    harness.expect_no_route_update("unchanged members should each have one renewal indication");

    renew(&bob, &[&carol, &dave]);
    harness.expect_peer_route_update(&dave, &[REMOTE_ROUTE], Some(LOCAL_ENDPOINT));
    harness.expect_peer_route_renewals(&[&bob, &carol]);
    harness.expect_no_route_update("adding Dave should renew each continuing member once");

    renew(&carol, &[&dave]);
    harness.expect_peer_route_update(&bob, &[], None);
    harness.expect_peer_route_renewals(&[&carol, &dave]);
    harness.expect_no_route_update("withdrawing Bob should renew each continuing member once");
    let reachable = expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    let published_members = HashSet::from([carol, dave]);
    assert_eq!(
        reachable
            .identified_members
            .into_iter()
            .collect::<HashSet<_>>(),
        published_members,
    );
    assert_eq!(
        reachable
            .reachable_members
            .into_iter()
            .collect::<HashSet<_>>(),
        published_members,
    );
    harness.shutdown();
}

#[test]
fn authenticated_renewal_contradicting_membership_withdraws_the_route_immediately() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let carol = member(["carol"]);
    let memberships = TestGroupMemberships::from_groups([
        (group_id(1), group_members([alice.clone(), bob.clone()])),
        (group_id(2), group_members([alice.clone(), carol])),
    ]);
    let harness = RouteEstablishmentHarness::new(alice, memberships.shared());
    establish_manual_route(&harness, &bob);

    harness.advance_time(Duration::from_secs(33));
    let nonce = expect_probe(&harness);
    let contradictory = IntroductionSpec::new(&bob, REMOTE_INSTANCE, REMOTE_ROUTE, [group_id(2)]);
    harness.receive_transport(REMOTE_ROUTE, contradictory.encode(nonce));
    harness.expect_peer_route_update(&bob, &[], None);
    let stale = expect_phase(&harness, RouteDiagnosticPhase::Stale);
    assert_eq!(stale.identified_members, vec![bob]);
    assert_eq!(stale.reachable_members, Vec::<MemberIdentity>::new());

    harness.advance_time(Duration::from_secs(45));
    expect_probe(&harness);
    harness.shutdown();
}

#[test]
fn removing_the_last_watch_during_renewal_cancels_the_probe_and_future_retries() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let harness = RouteEstablishmentHarness::new(alice.clone(), shared_memberships(&alice, &bob));
    establish_manual_route(&harness, &bob);

    let gate = harness.gate_next_transport_submit();
    harness.advance_time(Duration::from_secs(33));
    let (nonce, send) = harness.expect_gated_transport_probe(gate, LOCAL_ENDPOINT, REMOTE_ROUTE);
    harness.clear_manual_route_watches();
    harness.expect_peer_route_update(&bob, &[], None);
    harness.complete_transport_submit(send, Err(RouteTransportNackReason::Backpressure));
    reply(&harness, &bob, nonce);
    harness.expect_no_route_update("a reply cannot restore a route without interest");
    harness.advance_time(Duration::from_secs(90));
    harness.expect_no_transport_submit("removed watches should never retry or rediscover");
    harness.expect_no_route_update("a removed watch should produce no subsequent route updates");
    harness.shutdown();
}

#[test]
fn malformed_and_unauthenticated_renewal_responses_leave_the_probe_current() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let credentials = Arc::new(RouteEstablishmentTestCredentials::allow_all());
    let harness = RouteEstablishmentHarness::with_credentials(
        alice.clone(),
        shared_memberships(&alice, &bob),
        credentials.clone(),
    );
    establish_advertised_route(&harness, &bob);

    harness.advance_time(Duration::from_secs(33));
    announce_route(&harness);
    let nonce = expect_probe(&harness);
    let malformed = claim(&bob).with_claim_nonce(Uuid::nil()).encode(nonce);
    harness.receive_transport(REMOTE_ROUTE, malformed);

    let (observed, release) = credentials.gate_next_claim_verification();
    reply(&harness, &bob, nonce);
    observed
        .wait_timeout(Duration::from_secs(1))
        .expect("the malformed response should leave the probe current");
    release
        .fulfil(Err(io::Error::other("signature rejected").into()))
        .expect("the signature check should still be waiting");
    expect_phase(&harness, RouteDiagnosticPhase::Renewing);
    reply(&harness, &bob, nonce);
    expect_phase(&harness, RouteDiagnosticPhase::Reachable);
    harness.expect_peer_route_renewal(&bob);

    harness.advance_time(Duration::from_secs(12));
    harness.expect_no_route_update("only the verified response should change the lease deadline");
    harness.shutdown();
}

#[test]
fn renewal_verification_completing_after_lease_deadline_cannot_republish() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let credentials = Arc::new(RouteEstablishmentTestCredentials::allow_all());
    let harness = RouteEstablishmentHarness::with_credentials(
        alice.clone(),
        shared_memberships(&alice, &bob),
        credentials.clone(),
    );
    establish_advertised_route(&harness, &bob);

    harness.advance_time(Duration::from_secs(33));
    announce_route(&harness);
    let nonce = expect_probe(&harness);
    harness.wait_for_probe_response_timer(REMOTE_ROUTE, nonce);
    let (observed, release) = credentials.gate_next_claim_verification();
    reply(&harness, &bob, nonce);
    observed
        .wait_timeout(Duration::from_secs(1))
        .expect("signature verification should start before advancing the clock");

    // Both timer callbacks are due while the component awaits this signature check.
    harness.advance_time(Duration::from_secs(12));
    release
        .fulfil(Ok(()))
        .expect("the signature check should still be waiting");
    harness.expect_peer_route_update(&bob, &[], None);
    expect_phase(&harness, RouteDiagnosticPhase::Stale);
    harness.expect_no_route_update("the late verified reply should not restore the expired route");
    harness.shutdown();
}

#[test]
fn endpoint_loss_cancels_the_renewal_and_new_binding_requires_a_new_probe() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let harness = RouteEstablishmentHarness::new(alice.clone(), shared_memberships(&alice, &bob));
    establish_manual_route(&harness, &bob);

    let gate = harness.gate_next_transport_submit();
    harness.advance_time(Duration::from_secs(33));
    let (obsolete_nonce, old_send) =
        harness.expect_gated_transport_probe(gate, LOCAL_ENDPOINT, REMOTE_ROUTE);
    harness.close_endpoint(LOCAL_SOCKET, LOCAL_ENDPOINT);
    harness.expect_peer_route_update(&bob, &[], None);

    let new_endpoint = SocketAddr::from(([127, 0, 0, 1], 49_141));
    let gate = harness.gate_next_transport_submit();
    harness.bind_endpoint(SocketId(121), new_endpoint);
    let (current_nonce, new_send) =
        harness.expect_gated_transport_probe(gate, new_endpoint, REMOTE_ROUTE);
    assert_ne!(obsolete_nonce, current_nonce);
    harness.complete_transport_submit(old_send, Err(RouteTransportNackReason::Backpressure));
    reply(&harness, &bob, obsolete_nonce);
    harness.expect_no_route_update("the old nonce should not verify the new endpoint");
    harness.assert_probe_submitting(REMOTE_ROUTE, current_nonce);
    harness.complete_transport_submit(new_send, Ok(()));
    harness.wait_for_probe_response_timer(REMOTE_ROUTE, current_nonce);
    reply(&harness, &bob, current_nonce);
    harness.expect_peer_route_update(&bob, &[REMOTE_ROUTE], Some(new_endpoint));

    harness.advance_time(Duration::from_secs(12));
    harness.expect_no_route_update("the old lease callback should leave the new endpoint up");
    harness.expect_no_transport_submit("the old renewal timers should have been cancelled");
    harness.shutdown();
}

#[test]
fn configured_renewal_window_controls_manual_probe_timing() {
    let alice = member(["alice"]);
    let bob = member(["bob"]);
    let harness = RouteEstablishmentHarness::with_kompact_config(
        alice.clone(),
        shared_memberships(&alice, &bob),
        Arc::new(RouteEstablishmentTestCredentials::allow_all()),
        |config| {
            config.set_config_value(
                &ROUTE_ESTABLISHMENT_REACHABLE_LEASE,
                Duration::from_secs(20),
            );
            config.set_config_value(&ROUTE_ESTABLISHMENT_RENEWAL_WINDOW, Duration::from_secs(8));
        },
    );
    establish_manual_route(&harness, &bob);

    harness.advance_time(Duration::from_secs(11));
    harness.expect_no_transport_submit("manual renewal should wait for the configured window");
    harness.advance_time(Duration::from_secs(1));
    expect_probe(&harness);
    expect_phase(&harness, RouteDiagnosticPhase::Renewing);
    harness.shutdown();
}

#[test]
fn route_timing_rejects_zero_durations() {
    let keys = [
        ROUTE_ESTABLISHMENT_PROBE_TIMEOUT.key,
        ROUTE_ESTABLISHMENT_REACHABLE_LEASE.key,
        ROUTE_ESTABLISHMENT_RENEWAL_WINDOW.key,
    ];
    for key in keys {
        let config = parse_config_str(&format!("{key} = \"0s\""))
            .expect("zero is syntactically valid duration input");
        let error = RouteEstablishmentTiming::load(&config).expect_err("zero duration is invalid");
        assert!(matches!(
            error,
            RouteEstablishmentStartupError::ZeroDuration { key: actual_key, .. } if actual_key == key
        ));
    }
}

#[test]
fn route_timing_rejects_renewal_windows_at_least_as_long_as_the_lease() {
    for window in [45, 46] {
        let key = ROUTE_ESTABLISHMENT_RENEWAL_WINDOW.key;
        let config = parse_config_str(&format!("{key} = \"{window}s\""))
            .expect("the renewal window should parse as a duration");
        let error =
            RouteEstablishmentTiming::load(&config).expect_err("renewal window is too long");
        assert!(matches!(
            error,
            RouteEstablishmentStartupError::RenewalWindowExceedsLease {
                renewal_window,
                reachable_lease,
                ..
            } if renewal_window == Duration::from_secs(window)
                && reachable_lease == Duration::from_secs(45)
        ));
    }
}

/// Announces the shared test route on the announcement input port.
fn announce_route(harness: &RouteEstablishmentHarness) {
    harness.announce_peer_route(REMOTE_INSTANCE, REMOTE_ROUTE);
}

fn claim(member: &MemberIdentity) -> IntroductionSpec<'_> {
    IntroductionSpec::new(member, REMOTE_INSTANCE, REMOTE_ROUTE, [group_id(1)])
}

fn reply(harness: &RouteEstablishmentHarness, member: &MemberIdentity, nonce: Uuid) {
    harness.receive_transport(REMOTE_ROUTE, claim(member).encode(nonce));
}

fn expect_probe(harness: &RouteEstablishmentHarness) -> Uuid {
    harness.expect_transport_probe_with_nonce(LOCAL_ENDPOINT, REMOTE_ROUTE)
}

/// Waits for the timed or asynchronous event that enters the expected phase.
fn expect_phase(
    harness: &RouteEstablishmentHarness,
    phase: RouteDiagnosticPhase,
) -> RouteDiagnostic {
    eventually_value(
        Duration::from_secs(1),
        || {
            harness.diagnostics().routes.into_iter().find(|route| {
                route.route == DiscoveryRoute::Udp(REMOTE_ROUTE) && route.phase == phase
            })
        },
        format!("route should enter {phase:?}"),
    )
}

/// Verifies an advertised route and consumes its initial publication.
fn establish_advertised_route(harness: &RouteEstablishmentHarness, member: &MemberIdentity) {
    harness.bind_endpoint(LOCAL_SOCKET, LOCAL_ENDPOINT);
    verify_advertised_route(harness, member, REMOTE_ROUTE, REMOTE_INSTANCE);
}

/// Announces and verifies an advertised route on the bound endpoint.
fn verify_advertised_route(
    harness: &RouteEstablishmentHarness,
    member: &MemberIdentity,
    route: SocketAddr,
    instance: Uuid,
) {
    harness.announce_peer_route(instance, route);
    let nonce = harness.expect_transport_probe_with_nonce(LOCAL_ENDPOINT, route);
    harness.wait_for_probe_response_timer(route, nonce);
    let claim = IntroductionSpec::new(member, instance, route, [group_id(1)]);
    harness.receive_transport(route, claim.encode(nonce));
    harness.expect_peer_route_update(member, &[route], Some(LOCAL_ENDPOINT));
}

/// Verifies a manual watch restricted to this member and consumes its initial publication.
fn establish_manual_route(harness: &RouteEstablishmentHarness, member: &MemberIdentity) {
    let nonce = harness.probe_manual_route(
        LOCAL_SOCKET,
        LOCAL_ENDPOINT,
        [watched_udp_route(REMOTE_ROUTE, Some(member.clone()))],
        REMOTE_ROUTE,
    );
    harness.wait_for_probe_response_timer(REMOTE_ROUTE, nonce);
    reply(harness, member, nonce);
    harness.expect_peer_route_update(member, &[REMOTE_ROUTE], Some(LOCAL_ENDPOINT));
}

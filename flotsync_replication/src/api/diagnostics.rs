//! Application-facing diagnostics for a running Flotsync runtime.

use super::ApiError;
use flotsync_utils::FutureResult;
use std::convert::Infallible;

pub use flotsync_routes::route_establishment::{
    ConfiguredRouteMembers,
    DiscoveryRoute,
    RouteDiagnostic,
    RouteDiagnosticPhase,
    RouteEstablishmentDiagnostics,
};

/// Read-only operational diagnostics separated from replication control operations.
pub trait FlotsyncDiagnostics: Send + Sync {
    /// Request a snapshot of the route manager's local view.
    ///
    /// The request is dispatched immediately and observes the route manager's state when it
    /// processes the query. A route observation can become stale immediately. It provides no
    /// evidence of a particular request's attempt or delivery, a peer's replication frontier,
    /// or application listener health.
    ///
    /// Socket addresses are local diagnostic information. Applications should sanitise them
    /// before exporting this snapshot into telemetry or other externally visible reports.
    ///
    /// # Errors
    ///
    /// Returns [`ApiError::RuntimeUnavailable`] after shutdown or when route establishment can no
    /// longer answer the query. Returns another [`ApiError`] when runtime lifecycle access fails.
    fn peer_routes(&self) -> FutureResult<RouteEstablishmentDiagnostics, ApiError<Infallible>>;
}

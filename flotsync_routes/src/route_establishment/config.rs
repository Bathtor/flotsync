//! Route-establishment configuration and advertised-route validation.

use crate::config_keys::{
    ROUTE_ESTABLISHMENT_PROBE_TIMEOUT,
    ROUTE_ESTABLISHMENT_REACHABLE_LEASE,
    ROUTE_ESTABLISHMENT_RENEWAL_WINDOW,
};
use flotsync_discovery::DEFAULT_DISCOVERY_PORT;
use kompact::config::{Config, ConfigEntry, ConfigError, DurationValue};
use snafu::{Location, ResultExt, Snafu, ensure};
use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};
use uuid::Uuid;

/// Configuration failures for route establishment components.
#[derive(Clone, Debug, PartialEq, Eq, Snafu)]
pub enum RouteEstablishmentConfigError {
    /// A route configured for signed advertisement is not externally reachable.
    #[snafu(display(
        "Route establishment advertised route {route} is not concrete; wildcard addresses and port 0 cannot be signed."
    ))]
    InvalidAdvertisedRoute { route: SocketAddr },
}

/// Runtime configuration for route establishment components.
#[derive(Clone, Debug)]
pub struct RouteEstablishmentConfig {
    /// Local UDP socket address used to receive plaintext `Peer` announcement messages.
    ///
    /// This is the peer-announcement discovery socket. It does not control the delivery endpoint
    /// address, the advertised delivery routes signed in introductions, or the peer-announcement
    /// broadcast destination port.
    pub peer_announcement_bind_addr: SocketAddr,
    /// Local process instance id used in outgoing peer announcements and introductions.
    pub instance_id: Uuid,
    /// Initial concrete routes this endpoint is allowed to claim in signed introductions.
    advertised_routes: ConcreteRoutes,
}

impl RouteEstablishmentConfig {
    /// Build a default route-establishment config.
    #[must_use]
    pub fn new() -> Self {
        Self {
            peer_announcement_bind_addr: SocketAddr::new(
                IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                *DEFAULT_DISCOVERY_PORT,
            ),
            instance_id: Uuid::new_v4(),
            advertised_routes: ConcreteRoutes::default(),
        }
    }

    /// Replace the advertised routes used in signed introduction claims.
    ///
    /// # Errors
    ///
    /// Returns [`RouteEstablishmentConfigError`] when any route uses a wildcard address or port
    /// `0`, because those are bind instructions rather than remotely reachable routes.
    pub fn with_advertised_routes(
        mut self,
        routes: impl IntoIterator<Item = SocketAddr>,
    ) -> Result<Self, RouteEstablishmentConfigError> {
        self.advertised_routes = ConcreteRoutes::from_routes(routes)?;
        Ok(self)
    }

    /// Return concrete routes this endpoint may claim in signed introductions.
    #[must_use]
    pub fn advertised_routes(&self) -> &ConcreteRoutes {
        &self.advertised_routes
    }

    /// Replace the local process instance id.
    #[cfg(test)]
    #[must_use]
    pub fn with_instance_id(mut self, instance_id: Uuid) -> Self {
        self.instance_id = instance_id;
        self
    }
}

impl Default for RouteEstablishmentConfig {
    fn default() -> Self {
        Self::new()
    }
}

/// Concrete UDP routes that can be claimed in signed route-establishment introductions.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConcreteRoutes {
    /// Validated concrete UDP socket addresses.
    routes: BTreeSet<SocketAddr>,
}

impl ConcreteRoutes {
    /// Build a validated concrete route set.
    ///
    /// # Errors
    ///
    /// Returns [`RouteEstablishmentConfigError`] when any route uses a wildcard address or port
    /// `0`, because those are bind instructions rather than remotely reachable routes.
    pub fn from_routes(
        routes: impl IntoIterator<Item = SocketAddr>,
    ) -> Result<Self, RouteEstablishmentConfigError> {
        let mut concrete_routes = BTreeSet::new();
        for route in routes {
            if !is_concrete_advertised_route(route) {
                return Err(RouteEstablishmentConfigError::InvalidAdvertisedRoute { route });
            }
            concrete_routes.insert(route);
        }
        Ok(Self {
            routes: concrete_routes,
        })
    }

    /// Return whether the set contains no concrete routes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.routes.is_empty()
    }

    /// Return how many concrete routes are currently in the set.
    #[must_use]
    pub fn len(&self) -> usize {
        self.routes.len()
    }

    /// Iterate over the concrete routes in stable address order.
    pub fn iter(&self) -> impl Iterator<Item = &SocketAddr> {
        self.routes.iter()
    }

    /// Return the underlying concrete route set.
    #[must_use]
    pub fn routes(&self) -> &BTreeSet<SocketAddr> {
        &self.routes
    }
}

/// Stores the durations used to verify and renew routes.
#[derive(Clone, Copy, Debug)]
pub(super) struct RouteEstablishmentTiming {
    /// Bounds the wait for a verified introduction response.
    pub(super) probe_timeout: Duration,
    /// Bounds how long a route may be published without a new verified response.
    pub(super) reachable_lease: Duration,
    /// Defines the final interval of the reachable lease in which a renewal probe can start.
    pub(super) renewal_window: Duration,
}

impl RouteEstablishmentTiming {
    /// Load and validate the durations configured for route establishment.
    ///
    /// Returns an error when a value cannot be read, a duration is zero, or the renewal window
    /// is at least as long as the reachable lease.
    pub(super) fn load(config: &Config) -> Result<Self, RouteEstablishmentStartupError> {
        let probe_timeout = read_duration(config, &ROUTE_ESTABLISHMENT_PROBE_TIMEOUT)?;
        let reachable_lease = read_duration(config, &ROUTE_ESTABLISHMENT_REACHABLE_LEASE)?;
        let renewal_window = read_duration(config, &ROUTE_ESTABLISHMENT_RENEWAL_WINDOW)?;
        ensure!(
            renewal_window < reachable_lease,
            RenewalWindowExceedsLeaseSnafu {
                renewal_window,
                reachable_lease,
            }
        );
        Ok(Self {
            probe_timeout,
            reachable_lease,
            renewal_window,
        })
    }
}

impl Default for RouteEstablishmentTiming {
    fn default() -> Self {
        Self {
            probe_timeout: ROUTE_ESTABLISHMENT_PROBE_TIMEOUT
                .default()
                .expect("route establishment probe timeout has a default"),
            reachable_lease: ROUTE_ESTABLISHMENT_REACHABLE_LEASE
                .default()
                .expect("route establishment reachable lease has a default"),
            renewal_window: ROUTE_ESTABLISHMENT_RENEWAL_WINDOW
                .default()
                .expect("route establishment renewal window has a default"),
        }
    }
}

/// Describes why route establishment could not start.
#[derive(Debug, Snafu)]
pub(super) enum RouteEstablishmentStartupError {
    /// A Kompact config value could not be read.
    #[snafu(display("could not load route-establishment config {key}: {source}"))]
    ConfigurationFailed {
        /// Identifies the config value that failed to load.
        key: &'static str,
        /// Describes the config lookup failure.
        source: ConfigError,
        /// Identifies the Rust call site that read the config value.
        #[snafu(implicit)]
        location: Location,
    },
    /// A configured duration was zero.
    #[snafu(display("route-establishment duration {key} must be positive"))]
    ZeroDuration {
        /// Identifies the duration that was zero.
        key: &'static str,
        /// Identifies the Rust call site that detected the invalid duration.
        #[snafu(implicit)]
        location: Location,
    },
    /// A configured renewal window was at least as long as its lease.
    #[snafu(display(
        "route-establishment renewal window {renewal_window:?} must be shorter than the reachable lease {reachable_lease:?}"
    ))]
    RenewalWindowExceedsLease {
        /// Records the configured window.
        renewal_window: Duration,
        /// Records the configured lease duration.
        reachable_lease: Duration,
        /// Identifies the Rust call site that compared the durations.
        #[snafu(implicit)]
        location: Location,
    },
}

/// Read a positive duration from configuration or return the applicable error.
fn read_duration(
    config: &Config,
    entry: &ConfigEntry<DurationValue>,
) -> Result<Duration, RouteEstablishmentStartupError> {
    let duration = config
        .read_or_default(entry)
        .context(ConfigurationFailedSnafu { key: entry.key })?;
    ensure!(!duration.is_zero(), ZeroDurationSnafu { key: entry.key });
    Ok(duration)
}

/// Returns whether `route` can be advertised as a remotely reachable endpoint.
fn is_concrete_advertised_route(route: SocketAddr) -> bool {
    route.port() != 0 && !route.ip().is_unspecified()
}

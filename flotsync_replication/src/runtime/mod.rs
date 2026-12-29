//! Replication runtime component, host, and runtime protocol support.

use kompact::{
    KompactLogger,
    config::{DurationValue, UsizeValue},
    kompact_config,
    prelude::*,
};
use std::time::Duration;

/// Default maximum group size for inlining public key bundles in bootstrap messages.
pub const DEFAULT_MAX_INLINE_BOOTSTRAP_PUBLIC_KEY_BUNDLES: usize = 10;

const DEFAULT_GROUP_DISTRIBUTION_RETRY_DELAY: Duration = Duration::from_secs(60);

/// Kompact configuration keys consumed by the replication runtime.
pub mod config_keys {
    use super::{
        DEFAULT_GROUP_DISTRIBUTION_RETRY_DELAY,
        DEFAULT_MAX_INLINE_BOOTSTRAP_PUBLIC_KEY_BUNDLES,
        DurationValue,
        UsizeValue,
        kompact_config,
    };

    kompact_config! {
        BOOTSTRAP_MAX_INLINE_PUBLIC_KEY_BUNDLES,
        key = "flotsync.replication.runtime.bootstrap.max-inline-public-key-bundles",
        type = UsizeValue,
        default = DEFAULT_MAX_INLINE_BOOTSTRAP_PUBLIC_KEY_BUNDLES,
        doc = "Maximum group size for including inline public key bundles in bootstrap messages. Larger groups carry fingerprints only. Set to 0 to always elide inline bundles.",
        version = "0.0.1"
    }

    kompact_config! {
        GROUP_DISTRIBUTION_RETRY_DELAY,
        key = "flotsync.replication.runtime.group-distribution.retry-delay",
        type = DurationValue,
        default = DEFAULT_GROUP_DISTRIBUTION_RETRY_DELAY,
        doc = "Delay before retrying a transient failure while distributing setup for an already active group.",
        version = "0.0.1"
    }
}

mod catch_up_manager;
mod component;
mod errors;
mod group_state;
pub mod handle;
pub(crate) mod host;
mod in_memory;
mod logging;
mod pending_group;
mod replay;
mod store_security_validation;
mod summary_request_manager;
mod synchronisation;

pub use component::{ReplicationRuntimeComponent, ReplicationRuntimeMessage};
pub(crate) use errors::BoxedError;
#[cfg(any(test, feature = "test-support"))]
pub(crate) use group_state::application_snapshot_from_records;
pub use handle::{
    ApplicationSynchronisation,
    GroupChangesSynchronisation,
    GroupSnapshotSynchronisation,
    ReplicationRuntime,
    ReplicationRuntimeBuilder,
    ReplicationRuntimeLoad,
    RetiredGroupSynchronisation,
    SingleGroupSynchronisation,
};
pub use logging::{FileLogging, LogLevel, RuntimeLogging, RuntimeLoggingError};

/// Deliver an API reply and record the caller's location if its observer was dropped.
#[track_caller]
fn reply_api<T: Send + 'static>(logger: &KompactLogger, promise: KPromise<T>, reply: T) {
    if promise.fulfil(reply).is_err() {
        let location = snafu::location!();
        debug!(logger, "dropping API reply at {location}");
    }
}

#[cfg(test)]
mod tests;

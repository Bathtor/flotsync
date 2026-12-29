//! Application-facing replication runtime and API contracts.
//!
//! The `runtime_log_filtering` feature keeps Trace and higher available for runtime filtering,
//! including in release builds. Other dependencies can still select stricter compile-time
//! `slog` limits for the application.

/// Highest producer/group version accepted by the replication runtime.
///
/// The protocol reserves `u64::MAX` as an exhaustion sentinel. Decode paths
/// reject it before runtime code can derive catch-up intervals from the value.
pub const MAX_VERSION_VALUE: u64 = u64::MAX - 1;

pub mod api;
pub(crate) mod codecs;
pub mod delivery;
/// Whole-crate re-exports for types and traits used by the public replication API.
///
/// Import through this module to use the same dependency instances as the
/// replication API. For example, use `deps::flotsync_core::GroupId` for group
/// identities and `deps::flotsync_data_types::Schema` to define schemas.
/// Credential errors are available through `deps::flotsync_security`, which
/// also exposes `deps::keyring_core` with `local-secret-manager` enabled.
///
/// Utilities outside the replication API, such as the socket broker in
/// `flotsync_io::test_support`, are available from their own crates.
pub mod deps {
    pub use base64;
    pub use bytes;
    pub use enumset;
    pub use flotsync_core;
    pub use flotsync_data_types;
    pub use flotsync_discovery;
    pub use flotsync_messages;
    pub use flotsync_routes;
    pub use flotsync_security;
    pub use flotsync_utils;
    pub use kompact;
    pub use smallvec;
    pub use snafu;
    pub use uuid;
}
mod local_identity;
pub mod runtime;
pub(crate) mod security_store;
pub mod store;
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

pub use api::*;
pub use codecs::messages::{
    VersionVectorDecodingError,
    VersionVectorEncodingError,
    decode_version_vector,
    encode_version_vector,
};
pub use local_identity::{
    ProvisionLocalIdentityError,
    ProvisionedLocalIdentity,
    provision_local_identity,
};
pub use runtime::{
    ApplicationSynchronisation,
    FileLogging,
    GroupChangesSynchronisation,
    GroupSnapshotSynchronisation,
    LogLevel,
    ReplicationRuntime,
    ReplicationRuntimeBuilder,
    ReplicationRuntimeLoad,
    RetiredGroupSynchronisation,
    RuntimeLogging,
    RuntimeLoggingError,
    SingleGroupSynchronisation,
};
pub use store::{SqliteReplicationStore, SqliteReplicationStoreProvisioner};

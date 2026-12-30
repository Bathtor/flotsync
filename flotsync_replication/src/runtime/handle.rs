//! Public replication runtime handle, lifecycle ownership, and test-only controls.

#[cfg(any(test, feature = "test-support"))]
use super::host::DeliveryRuntimeHostTestSupportExt;
#[cfg(test)]
use super::host::{DeliveryRuntimeHostTestExt, RuntimeHostTestSupport};
use super::{
    ReplicationRuntimeMessage,
    host::{DeliveryRuntimeHost, DeliveryRuntimeHostPrepareArgs, RuntimeHostError},
    logging::{RuntimeLog, RuntimeLogging},
    store_security_validation::{
        load_security_error_from_local_member,
        load_security_error_from_runtime,
        security_load_error,
        validate_loaded_group_security,
    },
    synchronisation::{
        ClaimedGroupSynchronisation,
        PreparedApplicationState,
        StoreGroupChangeProvider,
        StoreGroupSnapshotProvider,
        StoreSynchronisationProvider,
        prepare_application_state,
    },
};
use crate::{
    api::{
        ApiError,
        ApiOperationFailure,
        ApiResult,
        ApplicationReadToken,
        ApplicationSchemas,
        ChangeGroupMembershipError,
        ChangeGroupMembershipRequest,
        CreateGroupError,
        CreateGroupRequest,
        ErrorClass,
        ErrorClassification,
        ErrorOperation,
        ErrorResolution,
        ErrorScope,
        FlotsyncDiagnostics,
        GroupReadToken,
        LoadError,
        MemberKeyId,
        MigrationId,
        PublishChangesRequest,
        PublishError,
        PublishReceipt,
        RECONCILE_PUBLICATION_REQUEST,
        ReplicationApi,
        ReplicationConfig,
        ReplicationEventListener,
        ReplicationGroupSnapshot,
        ReplicationSecuritySecrets,
        ReplicationStore,
        RouteEstablishmentDiagnostics,
        SnapshotRowProvider,
        Summary,
        SummaryError,
        SummaryRequest,
        api_operation_failure,
        load_error,
        security::{
            AssessPublicKeyBundleRequest,
            KnownMemberKeysFailure,
            KnownMemberKeysReport,
            KnownPublicKeyBundleFailure,
            PublicKeyBundleAssessmentFailure,
            PublicKeyBundleAssessmentStorage,
            PublicKeyBundleFeedbackFailure,
            PublicKeyBundleReport,
            RECONCILE_KEY_REQUEST,
            RecordPublicKeyBundleFeedbackRequest,
        },
    },
    delivery::security::DeliverySecurity,
    security_store::SecurityStore,
};
#[cfg(any(test, feature = "test-support"))]
use flotsync_core::MemberIdentity;
#[cfg(any(test, feature = "test-support"))]
use flotsync_core::membership::{GroupMembers, GroupMemberships};
use flotsync_core::{ApplicationId, GroupId};
use flotsync_routes::route_establishment::RouteEstablishmentMessage;
use flotsync_security::PublicKeyBundle;
use flotsync_utils::{BoxFuture, EagerFuture, FutureResult};
use futures_util::{FutureExt, future::Shared};
use kompact::{KompactLogger, prelude::*};
use smallvec::SmallVec;
use snafu::prelude::*;
use std::{
    convert::Infallible,
    error::Error as StdError,
    future::Future,
    mem,
    sync::{Arc, RwLock, RwLockReadGuard, Weak},
};

#[cfg(any(test, feature = "test-support"))]
use super::errors::GroupInstallError;
#[cfg(test)]
use super::errors::InboundDeliveryError;
#[cfg(test)]
use crate::api::PendingGroupDecisionRecord;
#[cfg(test)]
use crate::codecs::messages::{GroupSetupMessage, UpdateBatchMessage, UpdateMessage};
#[cfg(any(test, feature = "test-support"))]
use std::time::Duration;

type FutureApiResult<T, E = ApiOperationFailure> = FutureResult<T, ApiError<E>>;
/// Unit-valued result used when adapting independent cleanup failures.
type UnitResult<E> = Result<(), E>;
/// Completion of the sole shutdown attempt, retained for current and future waiters.
type ShutdownCompletion = Shared<BoxFuture<'static, UnitResult<Arc<RuntimeHostError>>>>;

#[cfg(any(test, feature = "test-support"))]
const TEST_REPLY_TIMEOUT: Duration = Duration::from_secs(5);

/// Primary application entry point for configuring and loading one replication runtime.
///
/// Create this builder with [`ReplicationRuntime::builder`]. It collects application-facing
/// inputs without accessing the store or starting runtime resources; those operations begin only
/// when [`Self::load`] is awaited.
///
/// # Required inputs
///
/// Callers must explicitly supply:
///
/// - [`Self::store`], containing the local replication identity and state;
/// - [`Self::listener`], receiving live replication events; and
/// - [`Self::security_secrets`], opening the stored replication security material.
///
/// [`Self::load`] reports every omitted required setter together before performing I/O, loading
/// security material, or creating runtime resources.
///
/// # Defaults and replacement
///
/// The builder starts with these defaults:
///
/// - no application schemas, which disables process-static schema reuse;
/// - no application read token, which requests complete reconciliation from stored state;
/// - [`ReplicationConfig::default`] for runtime policy; and
/// - no additional runtime configuration fragments.
///
/// Every setter consumes and returns the builder. Repeating a value setter replaces its earlier
/// value. The runtime configuration setter instead appends fragments which are merged in call
/// order.
///
/// # Loading and lifecycle
///
/// Loading validates and opens the caller-owned store, loads replication security, and prepares a
/// coherent store cut. [`ReplicationRuntimeLoad::Ready`] means the application already represents
/// that cut and live listener delivery has started. [`ReplicationRuntimeLoad::Synchronising`]
/// retains the partly started runtime while the application applies the returned reconciliation;
/// listener delivery starts only after [`ApplicationSynchronisation::complete`] succeeds.
///
/// A loaded runtime or outstanding synchronisation retains store access. See the lifecycle types
/// returned by [`Self::load`] for completion and shutdown obligations.
#[must_use = "the runtime builder does nothing until load is called"]
pub struct ReplicationRuntimeBuilder {
    application_id: ApplicationId,
    application_schemas: &'static ApplicationSchemas,
    store: Option<Arc<dyn ReplicationStore>>,
    listener: Option<Arc<dyn ReplicationEventListener>>,
    security_secrets: Option<ReplicationSecuritySecrets>,
    application_read_token: Option<ApplicationReadToken>,
    config: ReplicationConfig,
    /// Selects per-runtime output when supplied. Omission uses the Kompact defaults.
    logging: Option<RuntimeLogging>,
    /// Ordered TOML fragments merged while building the runtime system.
    ///
    /// TODO: Replace this temporary representation with a proper runtime configuration builder
    /// once <https://github.com/kompics/kompact/issues/232> is resolved.
    runtime_config_fragments: SmallVec<[String; 1]>,
}

impl ReplicationRuntimeBuilder {
    /// Return the application identity this runtime represents.
    #[must_use]
    pub fn application_id(&self) -> &ApplicationId {
        &self.application_id
    }

    /// Return the process-static schemas currently configured for this builder.
    ///
    /// This returns [`ApplicationSchemas::EMPTY`] when no schemas were supplied explicitly.
    #[must_use]
    pub fn application_schemas_ref(&self) -> &'static ApplicationSchemas {
        self.application_schemas
    }

    /// Return the replication store currently configured for this builder.
    ///
    /// `Some(store)` contains the store supplied through [`Self::store`]. `None` means the required
    /// store setter has not been called.
    #[must_use]
    pub fn store_ref(&self) -> Option<&Arc<dyn ReplicationStore>> {
        self.store.as_ref()
    }

    /// Return the replication event listener currently configured for this builder.
    ///
    /// `Some(listener)` contains the listener supplied through [`Self::listener`]. `None` means the
    /// required listener setter has not been called.
    #[must_use]
    pub fn listener_ref(&self) -> Option<&Arc<dyn ReplicationEventListener>> {
        self.listener.as_ref()
    }

    /// Return the replication security secrets currently configured for this builder.
    ///
    /// `Some(secrets)` contains the value supplied through [`Self::security_secrets`]. `None` means
    /// the required security setter has not been called.
    #[must_use]
    pub fn security_secrets_ref(&self) -> Option<&ReplicationSecuritySecrets> {
        self.security_secrets.as_ref()
    }

    /// Return the application read token currently configured for this builder.
    ///
    /// `Some(token)` contains the position supplied through [`Self::application_read_token`] or
    /// [`Self::maybe_application_read_token`]. `None` means loading will request complete
    /// reconciliation from stored state.
    #[must_use]
    pub fn application_read_token_ref(&self) -> Option<&ApplicationReadToken> {
        self.application_read_token.as_ref()
    }

    /// Return the public runtime policy currently configured for this builder.
    #[must_use]
    pub fn config_ref(&self) -> &ReplicationConfig {
        &self.config
    }

    /// Iterate over additional runtime configuration fragments in merge order.
    ///
    /// The iterator is empty when no fragments were supplied. Later items take precedence over
    /// earlier items when the runtime configuration is assembled.
    pub fn runtime_configs(&self) -> impl Iterator<Item = &str> {
        self.runtime_config_fragments.iter().map(String::as_str)
    }

    /// Set the process-static schemas understood by this application build.
    ///
    /// This optional registry associates locally understood dataset identifiers with schema
    /// definitions. Stored group schemas remain authoritative. During loading, the runtime reuses
    /// a process-static schema reference only when its complete definition matches the stored
    /// definition; supplying a schema with the same identifier does not replace stored metadata.
    ///
    /// Applications normally construct one registry in [`std::sync::LazyLock`] and share its
    /// `&'static` reference across every runtime they load. Omitting this setter is equivalent to
    /// passing [`ApplicationSchemas::EMPTY`].
    pub fn application_schemas(mut self, application_schemas: &'static ApplicationSchemas) -> Self {
        self.application_schemas = application_schemas;
        self
    }

    /// Set the caller-owned store containing the local identity and replication state.
    ///
    /// This required store must already represent exactly one authoritative local member identity
    /// and its provisioned security records. Loading reads that identity, validates stored group
    /// security, and opens the coherent read transaction used for application reconciliation.
    ///
    /// Runtime components retain clones of this [`Arc`]. The application must await
    /// [`ReplicationApi::shutdown`], shut down any outstanding [`ApplicationSynchronisation`], and
    /// finish or drop row providers before closing the underlying store.
    pub fn store(mut self, store: Arc<dyn ReplicationStore>) -> Self {
        self.store = Some(store);
        self
    }

    /// Set the application listener which accepts live replication events.
    ///
    /// This required listener is installed immediately when loading returns
    /// [`ReplicationRuntimeLoad::Ready`]. A synchronising load retains it without delivering live
    /// events until [`ApplicationSynchronisation::complete`] activates the runtime.
    ///
    /// Callbacks originate from the internally owned runtime and may run on a different thread or
    /// executor from the caller. The runtime awaits each returned callback future, so listeners
    /// should perform a bounded hand-off to application state rather than blocking the runtime.
    pub fn listener(mut self, listener: Arc<dyn ReplicationEventListener>) -> Self {
        self.listener = Some(listener);
        self
    }

    /// Set the device-local store secret used to open replication security records.
    ///
    /// This required value supplies the store-secret key and identifier used to decrypt the local
    /// member's private keys and validate stored group security. The identifier and key must match
    /// the records provisioned in [`Self::store`]; a missing or mismatched record is reported as a
    /// [`LoadError::Security`] failure.
    ///
    /// This setter does not provision an identity or create security records. Applications using
    /// the platform local-secret store normally obtain this value with
    /// [`ReplicationSecuritySecrets::load_or_create_local`].
    pub fn security_secrets(mut self, security_secrets: ReplicationSecuritySecrets) -> Self {
        self.security_secrets = Some(security_secrets);
        self
    }

    /// Describe the replication position already represented by application state.
    ///
    /// Applications may supply an aggregate token persisted atomically with their complete
    /// materialised state, or rebuild one from independently persisted group positions with
    /// [`ApplicationReadToken::from_group_tokens`]. Loading compares this position with a coherent
    /// store cut. Compatible positions behind that cut produce coalesced group-local changes;
    /// positions which cannot be reconstructed safely produce complete group snapshots instead.
    /// The returned [`ApplicationSynchronisation`] identifies the exact work to apply.
    pub fn application_read_token(mut self, application_read_token: ApplicationReadToken) -> Self {
        self.application_read_token = Some(application_read_token);
        self
    }

    /// Set or clear the replication position already represented by application state.
    ///
    /// `Some(token)` has the reconciliation behaviour documented by
    /// [`Self::application_read_token`]. `None` clears any token set earlier and requests a complete
    /// reconciliation from stored state.
    pub fn maybe_application_read_token(
        mut self,
        application_read_token: Option<ApplicationReadToken>,
    ) -> Self {
        self.application_read_token = application_read_token;
        self
    }

    /// Set the public policy used during loading and by the live runtime.
    ///
    /// The configuration controls trust evaluation, invitation and group-transition policy, local
    /// group-close behaviour, and the maximum startup synchronisation batch size. Its trust policy
    /// is applied while loading security, so changing this value can make existing stored keys
    /// acceptable or reject them before runtime startup. When this setter is omitted, loading uses
    /// [`ReplicationConfig::default`].
    pub fn config(mut self, config: ReplicationConfig) -> Self {
        self.config = config;
        self
    }

    /// Configures diagnostic output for this runtime instance.
    ///
    /// Output is opened during runtime loading. When this setter is omitted, the runtime uses
    /// the Kompact logging defaults. With `runtime_log_filtering` enabled, standard output is
    /// filtered to Trace and higher with debug assertions, and Info and higher otherwise.
    pub fn logging(mut self, logging: RuntimeLogging) -> Self {
        self.logging = Some(logging);
        self
    }

    /// Append one TOML fragment to the runtime configuration.
    ///
    /// This low-level override configures the runtime system and its transport components; it is
    /// independent of the application-facing policy in [`Self::config`]. The builder owns a copy
    /// of the fragment. Repeated calls append fragments in order, with later values taking
    /// precedence when the runtime merges them.
    pub fn runtime_config_toml(mut self, runtime_config_toml: &str) -> Self {
        self.runtime_config_fragments
            .push(runtime_config_toml.to_owned());
        self
    }

    /// Validate the builder, load security, and prepare the replication runtime.
    ///
    /// This asynchronous entry point returns a `Send` future which may move between executor
    /// threads. Clones of a successfully loaded handle share one runtime and lifecycle.
    ///
    /// The builder is consumed whether or not loading succeeds.
    ///
    /// A store cut which already matches the supplied application state returns
    /// [`ReplicationRuntimeLoad::Ready`]. Otherwise the caller must exhaust and apply every
    /// group returned by [`ApplicationSynchronisation::next_group`] before calling
    /// [`ApplicationSynchronisation::complete`].
    ///
    /// # Errors
    ///
    /// Returns [`LoadError::Logging`] if the selected log output cannot be opened, or
    /// [`LoadError::MissingBuilderInputs`] if required setters were omitted. Both checks
    /// happen before store access. See [`LoadError`] for other loading failures.
    pub async fn load(mut self) -> Result<ReplicationRuntimeLoad, LoadError> {
        let options = self.logging.take();
        #[cfg(feature = "runtime_log_filtering")]
        let options = options.or_else(|| Some(RuntimeLogging::with_kompact_defaults()));
        let logging = match options {
            Some(options) => {
                let logging = options
                    .open(self.application_id.clone())
                    .await
                    .with_context(|_| load_error::LoggingSnafu {
                        application_id: self.application_id.clone(),
                    })?;
                info!(logging.logger(), "Loading replication runtime");
                Some(logging)
            }
            None => None,
        };
        let security = self.security_secrets.take();
        let result = match self.into_validated_inputs(security, "security_secrets") {
            Ok(inputs) => load_replication_runtime_typed(inputs, logging.clone()).await,
            Err(error) => Err(error),
        };
        match result {
            Ok(load) => Ok(load.into_public()),
            Err(error) => {
                if let Some(logging) = logging {
                    error!(
                        logging.logger(),
                        "Replication runtime failed to load: {error}"
                    );
                    logging.close().await;
                }
                Err(error)
            }
        }
    }

    /// Validate this builder and pair its runtime inputs with already loaded test security.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn into_validated_with_security(
        self,
        security: DeliverySecurity,
    ) -> Result<ValidatedRuntimeInputs<DeliverySecurity>, LoadError> {
        self.into_validated_inputs(Some(security), "security")
    }

    /// Validate required application inputs before constructing the internal runtime payload.
    ///
    /// `Some(security)` supplies the security stage represented by `S`. `None` reports
    /// `security_field` alongside any other missing required builder inputs.
    fn into_validated_inputs<S>(
        self,
        security: Option<S>,
        security_field: &'static str,
    ) -> Result<ValidatedRuntimeInputs<S>, LoadError> {
        let mut missing_fields = SmallVec::<[&'static str; 3]>::new();
        if self.store.is_none() {
            missing_fields.push("store");
        }
        if self.listener.is_none() {
            missing_fields.push("listener");
        }
        if security.is_none() {
            missing_fields.push(security_field);
        }

        if missing_fields.is_empty() {
            Ok(ValidatedRuntimeInputs {
                application_id: self.application_id,
                application_schemas: self.application_schemas,
                store: self.store.expect("validated store must be present"),
                application_read_token: self.application_read_token,
                listener: self.listener.expect("validated listener must be present"),
                config: self.config,
                runtime_config_fragments: self.runtime_config_fragments,
                security: security.expect("validated security input must be present"),
            })
        } else {
            Err(LoadError::MissingBuilderInputs {
                application_id: self.application_id,
                missing_fields: missing_fields.into_vec().into_boxed_slice(),
            })
        }
    }
}

/// Complete runtime inputs whose security stage is represented by `S`.
pub(crate) struct ValidatedRuntimeInputs<S> {
    application_id: ApplicationId,
    application_schemas: &'static ApplicationSchemas,
    store: Arc<dyn ReplicationStore>,
    application_read_token: Option<ApplicationReadToken>,
    listener: Arc<dyn ReplicationEventListener>,
    config: ReplicationConfig,
    runtime_config_fragments: SmallVec<[String; 1]>,
    security: S,
}

/// Result of preparing one replication runtime at the application startup boundary.
#[must_use = "a loaded runtime or staged synchronisation must be completed or shut down"]
#[non_exhaustive]
pub enum ReplicationRuntimeLoad<R = Arc<dyn ReplicationApi>> {
    /// No application reconciliation is required and listener delivery is active.
    Ready(R),
    /// Application state must reach the prepared store cut before listener delivery starts.
    Synchronising(ApplicationSynchronisation),
}

impl<R> std::fmt::Debug for ReplicationRuntimeLoad<R> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Ready(_) => formatter.debug_tuple("Ready").field(&"<runtime>").finish(),
            Self::Synchronising(synchronisation) => formatter
                .debug_tuple("Synchronising")
                .field(synchronisation)
                .finish(),
        }
    }
}

/// Partly started runtime and coherent application reconciliation prepared from local storage.
///
/// Apply each group reconciliation and record its resulting position before
/// requesting the next group. Record a group position only after applying
/// the complete group entry and exhausting its row provider, including for
/// an empty stream. Applications may persist positions independently per
/// group, or persist [`Self::final_read_token`] atomically after applying
/// the complete reconciliation.
/// Call [`Self::complete`] only after every group is exhausted; completion then
/// begins live replication operations.
#[must_use = "startup synchronisation must be completed or explicitly shut down"]
pub struct ApplicationSynchronisation {
    /// Private ownership state kept indirect so the public load enum remains compact.
    state: Box<ApplicationSynchronisationState>,
}

impl ApplicationSynchronisation {
    /// Build the intermediate application handle from prepared state and host ownership.
    fn new(
        final_read_token: ApplicationReadToken,
        groups: StoreSynchronisationProvider,
        pending: PendingReplicationRuntime,
    ) -> Self {
        Self {
            state: Box::new(ApplicationSynchronisationState {
                final_read_token,
                groups,
                pending,
            }),
        }
    }

    /// Prepare and return the next group reconciliation in deterministic group-id order.
    ///
    /// Snapshot and change providers must be exhausted before this method can
    /// yield a later group. `Ok(None)` means no further group can be claimed.
    /// It permits completion only when every claimed provider was exhausted
    /// naturally; dropping an incomplete provider also causes subsequent calls
    /// to return `Ok(None)`, but leaves this synchronisation incomplete.
    ///
    /// Cancelling this future during incremental preparation leaves the group
    /// queued for the next call.
    ///
    /// An error classified as [`ErrorScope::Operation`](crate::ErrorScope::Operation)
    /// with [`ErrorResolution::Retry`](crate::ErrorResolution::Retry) leaves the
    /// current group unclaimed and the read transaction usable. Repeat this
    /// method on the same synchronisation to attempt the same group. For other
    /// failures, address any prerequisite indicated by the classification, shut
    /// down this staged runtime, then load again. A fresh load can reuse fully
    /// applied checkpoints. Roll back or reconcile partial writes before relying
    /// on the saved position.
    ///
    /// # Errors
    ///
    /// Returns [`crate::RowProviderError`] when preparing incremental changes
    /// or releasing the naturally exhausted store cut fails.
    pub async fn next_group(
        &mut self,
    ) -> Result<Option<SingleGroupSynchronisation<'_>>, crate::api::RowProviderError> {
        let group = self.state.groups.claim_next_group().await?;
        let group = group.map(|group| match group {
            ClaimedGroupSynchronisation::Snapshot {
                group_id,
                read_token,
                rows,
            } => {
                let snapshot = GroupSnapshotSynchronisation {
                    group_id,
                    read_token,
                    rows,
                };
                SingleGroupSynchronisation::Snapshot(snapshot)
            }
            ClaimedGroupSynchronisation::Changes { position, rows } => {
                let changes = GroupChangesSynchronisation { position, rows };
                SingleGroupSynchronisation::Changes(changes)
            }
            ClaimedGroupSynchronisation::Retired { group_id } => {
                let retired = RetiredGroupSynchronisation { group_id };
                SingleGroupSynchronisation::Retired(retired)
            }
        });
        Ok(group)
    }

    /// Return the aggregate position which may optionally be persisted after
    /// full reconciliation.
    ///
    /// Applications which persist state independently per group may instead
    /// store the position carried by each snapshot, change, or retirement
    /// entry and do not need to store this aggregate token.
    #[must_use]
    pub fn final_read_token(&self) -> &ApplicationReadToken {
        &self.state.final_read_token
    }

    /// Complete application synchronisation and begin live replication operations.
    ///
    /// # Errors
    ///
    /// Returns [`LoadError::SynchronisationIncomplete`] if not every group
    /// entry was consumed through natural provider exhaustion, even if
    /// [`Self::next_group`] already returned `Ok(None)`. Failed completion shuts
    /// down the staged runtime and requires a fresh load. Recover any partially
    /// applied group before reusing its saved position. Runtime startup or
    /// cleanup failures are returned through other [`LoadError`] variants.
    pub async fn complete(self) -> Result<Arc<dyn ReplicationApi>, LoadError> {
        let runtime = self.complete_typed().await?;
        Ok(runtime)
    }

    /// Shut down this partly started host without enabling listener delivery.
    ///
    /// # Errors
    ///
    /// Returns [`LoadError`] when releasing the retained store cut or shutting
    /// down the host fails. Every applicable cleanup step is still attempted.
    pub async fn shutdown(self) -> Result<(), LoadError> {
        let ApplicationSynchronisationState {
            groups, pending, ..
        } = *self.state;
        let PendingReplicationRuntime {
            application_id,
            mut host,
            ..
        } = pending;
        let provider_result = groups.abort().await;
        let host_result = host.shutdown().await;
        match (provider_result, host_result) {
            (Ok(()), Ok(())) => Ok(()),
            (Ok(()), Err(source)) => UnitResult::Err(source)
                .boxed()
                .context(load_error::RuntimeSnafu { application_id }),
            (Err(source), Ok(())) => UnitResult::Err(source)
                .boxed()
                .context(load_error::RuntimeSnafu { application_id }),
            (Err(source), Err(host_error)) => {
                log::warn!(
                    "replication host shutdown also failed after synchronisation provider cleanup failed: {host_error}"
                );
                UnitResult::Err(source)
                    .boxed()
                    .context(load_error::RuntimeSnafu { application_id })
            }
        }
    }

    /// Drain every prepared reconciliation without applying it and complete startup.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) async fn complete_discarding_synchronisation(
        mut self,
    ) -> Result<Arc<ReplicationRuntime>, LoadError> {
        let drain_result = self.discard_synchronisation().await;
        if let Err(error) = drain_result {
            if let Err(cleanup_error) = self.shutdown().await {
                log::warn!(
                    "replication synchronisation shutdown also failed after reconciliation draining failed: {cleanup_error}"
                );
            }
            return Err(error);
        }
        self.complete_typed().await
    }

    /// Discard every prepared group reconciliation while preserving drain errors.
    #[cfg(any(test, feature = "test-support"))]
    async fn discard_synchronisation(&mut self) -> Result<(), LoadError> {
        let application_id = self.state.pending.application_id.clone();
        while let Some(mut group) =
            self.next_group()
                .await
                .boxed()
                .with_context(|_| load_error::RuntimeSnafu {
                    application_id: application_id.clone(),
                })?
        {
            match &mut group {
                SingleGroupSynchronisation::Snapshot(snapshot) => {
                    while snapshot
                        .rows()
                        .next_batch()
                        .await
                        .boxed()
                        .with_context(|_| load_error::RuntimeSnafu {
                            application_id: application_id.clone(),
                        })?
                        .is_some()
                    {
                        // Test-support callers deliberately discard each snapshot batch.
                    }
                }
                SingleGroupSynchronisation::Changes(changes) => {
                    while changes
                        .rows()
                        .next_batch()
                        .await
                        .boxed()
                        .with_context(|_| load_error::RuntimeSnafu {
                            application_id: application_id.clone(),
                        })?
                        .is_some()
                    {
                        // Test-support callers deliberately discard each change batch.
                    }
                }
                SingleGroupSynchronisation::Retired(_) => {
                    // Merely receiving a retirement entry consumes its row-free work.
                }
            }
        }
        Ok(())
    }

    /// Complete startup while retaining the concrete runtime for internal tests.
    async fn complete_typed(self) -> Result<Arc<ReplicationRuntime>, LoadError> {
        let ApplicationSynchronisationState {
            groups, pending, ..
        } = *self.state;
        let exhausted = groups.is_exhausted();
        if exhausted {
            pending.start().await
        } else {
            let PendingReplicationRuntime {
                application_id,
                mut host,
                ..
            } = pending;
            warn!(
                host.logger(),
                "Runtime startup was not completed because application reconciliation was not fully consumed"
            );
            if let Err(error) = groups.abort().await {
                log::warn!(
                    "synchronisation provider cleanup also failed after premature completion: {error}"
                );
            }
            if let Err(error) = host.shutdown().await {
                log::warn!(
                    "replication host shutdown also failed after premature synchronisation completion: {error}"
                );
            }
            Err(LoadError::SynchronisationIncomplete { application_id })
        }
    }

    /// Return the staged host address which a test peer should use.
    #[cfg(test)]
    pub(super) fn advertised_loopback_udp_addr_for_test(&self) -> std::net::SocketAddr {
        self.state.pending.host.advertised_loopback_udp_addr()
    }

    /// Wait until group broadcast hands one inbound message to inactive runtime logic.
    #[cfg(test)]
    pub(super) fn wait_for_group_broadcast_inbound_for_test(&self) {
        self.state.pending.host.wait_for_group_broadcast_inbound();
    }

    /// Inject one captured group-broadcast message into inactive runtime logic.
    #[cfg(test)]
    pub(super) fn inject_group_broadcast_inbound_for_test(
        &self,
        indication: crate::delivery::contracts::GroupBroadcastPortIndication,
    ) {
        self.state
            .pending
            .host
            .inject_group_broadcast_inbound(indication);
    }
}

impl std::fmt::Debug for ApplicationSynchronisation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ApplicationSynchronisation")
            .field("final_read_token", &self.state.final_read_token)
            .field("groups_exhausted", &self.state.groups.is_exhausted())
            .finish_non_exhaustive()
    }
}

/// One explicit group-level application reconciliation prepared at startup.
#[must_use = "snapshot and change providers must be exhausted before synchronisation can complete"]
#[non_exhaustive]
pub enum SingleGroupSynchronisation<'a> {
    /// Complete current rows for one readable group.
    Snapshot(GroupSnapshotSynchronisation<'a>),
    /// Coalesced current changes since one compatible supplied position.
    Changes(GroupChangesSynchronisation<'a>),
    /// One supplied group which is absent from the current readable store cut.
    Retired(RetiredGroupSynchronisation),
}

impl SingleGroupSynchronisation<'_> {
    /// Return the replication group affected by this reconciliation entry.
    #[must_use]
    pub const fn group_id(&self) -> GroupId {
        match self {
            Self::Snapshot(snapshot) => snapshot.group_id(),
            Self::Changes(changes) => changes.group_id(),
            Self::Retired(retired) => retired.group_id(),
        }
    }
}

/// One readable replication group's complete startup snapshot.
pub struct GroupSnapshotSynchronisation<'a> {
    /// Replication group represented by this snapshot.
    group_id: GroupId,
    /// Group position reached after applying the complete snapshot.
    read_token: GroupReadToken,
    /// Bounded snapshot rows restricted to `group_id`.
    rows: StoreGroupSnapshotProvider<'a>,
}

impl GroupSnapshotSynchronisation<'_> {
    /// Return the replication group represented by this snapshot.
    #[must_use]
    pub const fn group_id(&self) -> GroupId {
        self.group_id
    }

    /// Return the group position reached after applying this complete snapshot.
    #[must_use]
    pub const fn read_token(&self) -> &GroupReadToken {
        &self.read_token
    }

    /// Return this group's bounded snapshot-row provider.
    ///
    /// After natural exhaustion, further reads return `Ok(None)`. Cancelling
    /// a read in progress can invalidate its store cursor. The snapshot
    /// remains incomplete until the provider reaches natural exhaustion.
    pub fn rows(&mut self) -> &mut SnapshotRowProvider<'_> {
        &mut self.rows
    }
}

/// One readable replication group's coalesced incremental startup changes.
pub struct GroupChangesSynchronisation<'a> {
    /// Position reached after applying the complete change collection.
    position: crate::api::DataChangeReadPosition,
    /// In-memory changes exposed through the ordinary application row-provider contract.
    rows: StoreGroupChangeProvider<'a>,
}

impl GroupChangesSynchronisation<'_> {
    /// Return the replication group represented by these changes.
    #[must_use]
    pub const fn group_id(&self) -> GroupId {
        self.position.group_read_token().group_id()
    }

    /// Return the group-local position reached after applying every change.
    #[must_use]
    pub const fn position(&self) -> &crate::api::DataChangeReadPosition {
        &self.position
    }

    /// Return this group's coalesced row-change provider.
    ///
    /// The provider must be called through natural exhaustion even when it
    /// contains no rows, because an empty collection can still advance the
    /// application position. Further reads after exhaustion return `Ok(None)`.
    pub fn rows(
        &mut self,
    ) -> &mut (dyn crate::api::BatchProvider<Batch = crate::api::RowChangeBatch> + '_) {
        &mut self.rows
    }
}

/// Explicit retirement of one group from the supplied application state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetiredGroupSynchronisation {
    /// Group which is absent from the current readable store cut.
    group_id: GroupId,
}

impl RetiredGroupSynchronisation {
    /// Return the group whose application state and read token must be removed.
    #[must_use]
    pub const fn group_id(&self) -> GroupId {
        self.group_id
    }
}

/// Internal concrete-runtime counterpart of [`ReplicationRuntimeLoad`].
pub(crate) type TypedReplicationRuntimeLoad = ReplicationRuntimeLoad<Arc<ReplicationRuntime>>;

impl ReplicationRuntimeLoad<Arc<ReplicationRuntime>> {
    /// Erase the concrete ready-runtime type at the public boundary.
    fn into_public(self) -> ReplicationRuntimeLoad {
        match self {
            Self::Ready(runtime) => ReplicationRuntimeLoad::Ready(runtime),
            Self::Synchronising(synchronisation) => {
                ReplicationRuntimeLoad::Synchronising(synchronisation)
            }
        }
    }
}

/// Resources which exist together for the complete staged-startup lifetime.
struct ApplicationSynchronisationState {
    /// Aggregate position which applications may optionally persist after applying all groups.
    final_read_token: ApplicationReadToken,
    /// Per-group work retaining the store cut until exhausted or dropped.
    groups: StoreSynchronisationProvider,
    /// Partly started host and real listener retained until completion or shutdown.
    pending: PendingReplicationRuntime,
}

/// Host ownership retained between network preparation and runtime activation.
struct PendingReplicationRuntime {
    /// Application identity used in public load errors and the final runtime.
    application_id: ApplicationId,
    /// Real application listener installed immediately before runtime start.
    listener: Arc<dyn ReplicationEventListener>,
    /// Partly started host whose runtime logic remains inactive.
    host: DeliveryRuntimeHost,
    /// Runtime configuration retained for the final application handle.
    config: ReplicationConfig,
}

impl PendingReplicationRuntime {
    /// Activate runtime logic and build the concrete application handle.
    async fn start(self) -> Result<Arc<ReplicationRuntime>, LoadError> {
        // Split ownership up front so the host can be moved into the live handle on success or
        // mutably shut down on failure without cloning the independent identity/configuration.
        let Self {
            application_id,
            listener,
            mut host,
            config,
        } = self;
        let start_result = host.activate_runtime(listener).await;
        if let Err(error) = &start_result {
            error!(
                host.logger(),
                "Replication runtime activation failed: {error}"
            );
        } else {
            info!(host.logger(), "Replication runtime is ready");
        }
        if start_result.is_err()
            && let Err(shutdown_error) = host.shutdown().await
        {
            log::warn!(
                "replication host shutdown also failed after runtime activation failure: {shutdown_error}"
            );
        }
        match start_result {
            Ok(()) => Ok(replication_runtime_from_host(application_id, config, host)),
            Err(source) => Result::<Arc<ReplicationRuntime>, _>::Err(source)
                .boxed()
                .context(load_error::RuntimeSnafu { application_id }),
        }
    }
}

async fn load_replication_runtime_typed(
    inputs: ValidatedRuntimeInputs<ReplicationSecuritySecrets>,
    logging: Option<RuntimeLog>,
) -> Result<TypedReplicationRuntimeLoad, LoadError> {
    let ValidatedRuntimeInputs {
        application_id,
        application_schemas,
        store,
        application_read_token,
        listener,
        config,
        runtime_config_fragments,
        security: security_secrets,
    } = inputs;
    let local_member =
        store
            .local_member_identity()
            .await
            .context(load_error::StoreAccessSnafu {
                application_id: application_id.clone(),
            })?;
    let security_store = SecurityStore::new(store.clone(), config.trust_policy.clone());
    let security_f = DeliverySecurity::load(
        security_store,
        &local_member,
        security_secrets.store_secret_key().clone(),
        *security_secrets.store_secret_key_id(),
    );
    let security = security_f
        .await
        .map_err(|source| load_security_error_from_local_member(&local_member, source))
        .map_err(|source| security_load_error(application_id.clone(), source))?;
    let validation_f = validate_loaded_group_security(
        application_id.clone(),
        store.clone(),
        security_secrets.store_secret_key_id(),
    );
    validation_f
        .await
        .map_err(load_security_error_from_runtime)
        .map_err(|source| security_load_error(application_id.clone(), source))?;
    let inputs = ValidatedRuntimeInputs {
        application_id,
        application_schemas,
        store,
        application_read_token,
        listener,
        config,
        runtime_config_fragments,
        security,
    };
    load_replication_runtime_typed_with_security(
        inputs,
        logging,
        #[cfg(test)]
        None,
    )
    .await
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) async fn load_replication_runtime_typed_with_security_for_test(
    inputs: ValidatedRuntimeInputs<DeliverySecurity>,
) -> Result<Arc<ReplicationRuntime>, LoadError> {
    let load = load_replication_runtime_typed_with_security(
        inputs,
        None,
        #[cfg(test)]
        None,
    )
    .await?;
    match load {
        ReplicationRuntimeLoad::Ready(runtime) => Ok(runtime),
        ReplicationRuntimeLoad::Synchronising(synchronisation) => {
            synchronisation.complete_discarding_synchronisation().await
        }
    }
}

/// Prepare one observed staged runtime with a strict inactive-listener policy.
///
/// The returned host alone inserts a proxy at the group-broadcast/runtime boundary so the focused
/// lifecycle test can observe inbound work while runtime logic remains inactive.
#[cfg(test)]
pub(super) async fn load_replication_runtime_typed_with_observed_startup_for_test(
    inputs: ValidatedRuntimeInputs<DeliverySecurity>,
) -> Result<TypedReplicationRuntimeLoad, LoadError> {
    load_replication_runtime_typed_with_security(
        inputs,
        None,
        Some(RuntimeHostTestSupport::observing_group_broadcast_runtime()),
    )
    .await
}

/// Shared implementation for ordinary loading and the focused unit-test host seam.
async fn load_replication_runtime_typed_with_security(
    inputs: ValidatedRuntimeInputs<DeliverySecurity>,
    logging: Option<RuntimeLog>,
    #[cfg(test)] runtime_host_test_support: Option<RuntimeHostTestSupport>,
) -> Result<TypedReplicationRuntimeLoad, LoadError> {
    let ValidatedRuntimeInputs {
        application_id,
        application_schemas,
        store,
        application_read_token,
        listener,
        config,
        runtime_config_fragments,
        security,
    } = inputs;
    let local_member =
        store
            .local_member_identity()
            .await
            .context(load_error::StoreAccessSnafu {
                application_id: application_id.clone(),
            })?;
    let logging = logging.map(|log| log.with_local_member(&local_member));
    if let Some(log) = &logging {
        info!(log.logger(), "Loaded replication identity and security");
    }
    let prepared = prepare_application_state(
        &local_member,
        application_schemas,
        &store,
        application_read_token,
        config.application_synchronisation_batch_size,
    )
    .await
    .boxed()
    .context(load_error::RuntimeSnafu {
        application_id: application_id.clone(),
    })?;
    let group_state = match &prepared {
        PreparedApplicationState::Ready { group_state }
        | PreparedApplicationState::Synchronising { group_state, .. } => group_state.clone(),
    };
    let host_args = DeliveryRuntimeHostPrepareArgs {
        local_member: &local_member,
        group_memberships: group_state,
        store,
        config: config.clone(),
        security,
        runtime_config_fragments,
        logging,
    };
    let host_result = cfg_select! {
        test => match runtime_host_test_support {
            Some(test_support) => {
                DeliveryRuntimeHost::prepare_with_test_support(host_args, test_support).await
            }
            None => DeliveryRuntimeHost::prepare(host_args).await,
        },
        _ => DeliveryRuntimeHost::prepare(host_args).await,
    };
    let host = host_result.boxed().context(load_error::RuntimeSnafu {
        application_id: application_id.clone(),
    })?;
    let pending = PendingReplicationRuntime {
        application_id,
        listener,
        host,
        config,
    };
    match prepared {
        PreparedApplicationState::Ready { .. } => {
            let runtime = pending.start().await?;
            Ok(TypedReplicationRuntimeLoad::Ready(runtime))
        }
        PreparedApplicationState::Synchronising {
            final_read_token,
            synchronisation,
            ..
        } => {
            info!(
                pending.host.logger(),
                "Replication runtime is awaiting application reconciliation"
            );
            Ok(TypedReplicationRuntimeLoad::Synchronising(
                ApplicationSynchronisation::new(final_read_token, *synchronisation, pending),
            ))
        }
    }
}

/// Construct the application-facing runtime around one fully started host.
fn replication_runtime_from_host(
    application_id: ApplicationId,
    config: ReplicationConfig,
    host: DeliveryRuntimeHost,
) -> Arc<ReplicationRuntime> {
    let runtime_component = host.runtime_component().clone();
    let runtime_ref = runtime_component
        .actor_ref()
        .hold()
        .expect("replication runtime component must expose a strong actor ref");
    let route_establishment_ref = host
        .route_establishment_component()
        .actor_ref()
        .hold()
        .expect("route establishment must expose a strong actor ref");
    let logger = host.logger().clone();
    // The weak self-view permits independently owned trait-object handles without either a
    // second runtime allocation or a strong reference cycle.
    Arc::new_cyclic(move |self_weak| ReplicationRuntime {
        _application_id: application_id,
        self_weak: self_weak.clone(),
        lifecycle: RwLock::new(RuntimeLifecycle::Running(Box::new(RunningRuntime {
            runtime_ref,
            route_establishment_ref,
            host,
        }))),
        logger,
        _config: config,
    })
}

/// Concrete application-facing replication runtime.
///
/// Use [`Self::builder`] to configure and load a runtime. Successfully loaded instances are
/// exposed through [`ReplicationRuntimeLoad`] as [`ReplicationApi`] handles.
pub struct ReplicationRuntime {
    _application_id: ApplicationId,
    /// Non-owning self-view used to expose another trait object for this exact allocation.
    self_weak: Weak<Self>,
    /// Live runtime ownership or the shared result of shutting it down.
    lifecycle: RwLock<RuntimeLifecycle>,
    /// Logger clone kept outside the lifecycle lock for hot-path diagnostics.
    logger: KompactLogger,
    _config: ReplicationConfig,
}

/// State shared by every public handle to the runtime.
enum RuntimeLifecycle {
    /// The runtime accepts requests and owns its host.
    Running(Box<RunningRuntime>),
    /// The runtime is shutting down or has finished its sole shutdown attempt.
    Shutdown(ShutdownCompletion),
}

impl RuntimeLifecycle {
    /// Return the live resources or report unavailability once shutdown starts.
    fn running<E: StdError + 'static>(&self) -> ApiResult<&RunningRuntime, E> {
        match self {
            Self::Running(runtime) => Ok(runtime),
            Self::Shutdown(_) => Err(ApiError::RuntimeUnavailable {
                classification: None,
            }),
        }
    }
}

/// Live runtime resources that are created and shut down as one unit.
struct RunningRuntime {
    /// Strong actor ref used by public API calls while the runtime is live.
    runtime_ref: ActorRefStrong<ReplicationRuntimeMessage>,
    /// Strong actor reference used by read-only peer-route diagnostic queries.
    route_establishment_ref: ActorRefStrong<RouteEstablishmentMessage>,
    /// Internal Kompact runtime host that owns component topology and system shutdown.
    host: DeliveryRuntimeHost,
}

impl ReplicationRuntime {
    /// Begin configuring a replication runtime for `application_id` without performing I/O.
    ///
    /// The application identity scopes this runtime in errors and diagnostics. The returned
    /// builder contains only the documented optional defaults; callers must provide its required
    /// store, listener, and security inputs before calling [`ReplicationRuntimeBuilder::load`].
    pub fn builder(application_id: ApplicationId) -> ReplicationRuntimeBuilder {
        ReplicationRuntimeBuilder {
            application_id,
            application_schemas: ApplicationSchemas::EMPTY,
            store: None,
            listener: None,
            security_secrets: None,
            application_read_token: None,
            config: ReplicationConfig::default(),
            logging: None,
            runtime_config_fragments: SmallVec::new(),
        }
    }

    /// Read the lifecycle or log the failing call site before reporting poisoning.
    #[track_caller]
    fn read_lifecycle<E: StdError + 'static>(
        &self,
    ) -> ApiResult<RwLockReadGuard<'_, RuntimeLifecycle>, E> {
        let location = snafu::location!();
        self.lifecycle.read().map_err(|_| {
            error!(
                self.logger,
                "Replication runtime lifecycle lock was poisoned at {location}"
            );
            ApiError::RuntimeLifecyclePoisoned {
                classification: None,
            }
        })
    }

    /// Return the live runtime actor or report why lifecycle access failed.
    #[track_caller]
    fn runtime_ref<E: StdError + 'static>(
        &self,
    ) -> ApiResult<ActorRefStrong<ReplicationRuntimeMessage>, E> {
        let lifecycle = self.read_lifecycle()?;
        let running = lifecycle.running()?;
        Ok(running.runtime_ref.clone())
    }

    /// Dispatch eagerly and keep handle failure distinct from loss of a dispatched reply.
    fn ask<T, E, B>(
        &self,
        build: B,
    ) -> EagerFuture<impl Future<Output = ApiResult<T, E>> + Send + 'static + use<T, E, B>>
    where
        T: Send + 'static,
        E: StdError + Send + 'static,
        B: FnOnce(KPromise<ApiResult<T, E>>) -> ReplicationRuntimeMessage + Send + 'static,
    {
        let runtime_ref = self.runtime_ref();
        let dispatched = runtime_ref.map(|runtime_ref| runtime_ref.ask_with(build));
        let logger = self.logger.clone();
        EagerFuture::from_started(async move {
            let reply = dispatched?;
            match reply.await {
                Ok(reply) => reply,
                Err(error) => {
                    warn!(logger, "replication runtime ask failed: {error}");
                    Err(ApiError::ReplyLost {
                        classification: ErrorClassification::UNKNOWN,
                    })
                }
            }
        })
    }

    /// Return the live route-establishment actor used by diagnostic queries.
    fn route_establishment_ref(
        &self,
    ) -> ApiResult<ActorRefStrong<RouteEstablishmentMessage>, Infallible> {
        let lifecycle = self.read_lifecycle()?;
        let running = lifecycle.running()?;
        Ok(running.route_establishment_ref.clone())
    }

    /// Transfer the live host to a detached shutdown worker or join the existing attempt.
    fn start_or_join_shutdown(&self) -> ShutdownCompletion {
        let mut lifecycle = self.lifecycle.write().unwrap_or_else(|poisoned| {
            warn!(self.logger, "replication runtime lifecycle lock was poisoned during shutdown; continuing cleanup");
            let lifecycle = poisoned.into_inner();
            self.lifecycle.clear_poison();
            lifecycle
        });
        if let RuntimeLifecycle::Shutdown(completion) = &*lifecycle {
            return completion.clone();
        }

        let (promise, reply) = promise::<UnitResult<Arc<RuntimeHostError>>>();
        let completion = reply
            .map(|reply| match reply {
                Ok(result) => result,
                Err(_) => Err(Arc::new(RuntimeHostError::ShutdownWorkerLost)),
            })
            .boxed()
            .shared();
        let previous = mem::replace(
            &mut *lifecycle,
            RuntimeLifecycle::Shutdown(completion.clone()),
        );
        let RuntimeLifecycle::Running(runtime) = previous else {
            unreachable!("existing shutdown attempts are joined before replacing the lifecycle");
        };
        let RunningRuntime { mut host, .. } = *runtime;
        // The shutdown task must finish even if every observer is dropped.
        // Run it on the async executor so Kompact can use the blocking pool
        // to finish scheduler shutdown.
        smol::spawn(async move {
            let result = host.shutdown().await.map_err(Arc::new);
            drop(host);
            // The reply may be discarded once every handle and waiter has been dropped.
            let _ = promise.fulfil(result);
        })
        .detach();
        completion
    }
}

/// Recommends replacing an unavailable runtime before attempting further work.
const RESTORE_RUNTIME: ErrorClassification = ErrorClassification::UNKNOWN
    .with_scope(ErrorScope::Runtime)
    .with_class(ErrorClass::Unavailable)
    .with_resolution(ErrorResolution::Recreate);

/// Classify dispatch failures and preserve errors delivered by the operation.
fn classify_dispatch_error<E: StdError + 'static>(
    mut error: ApiError<E>,
    before_dispatch: ErrorClassification,
    reply_lost: ErrorClassification,
) -> ApiError<E> {
    match &mut error {
        ApiError::RuntimeUnavailable { classification }
        | ApiError::RuntimeLifecyclePoisoned { classification } => {
            *classification = Some(before_dispatch);
        }
        ApiError::ReplyLost { classification } => *classification = reply_lost,
        ApiError::OperationFailed { .. } | ApiError::UnsupportedOperation { .. } => {
            // The runtime delivered an operation outcome with its own recovery advice.
        }
    }
    error
}

/// Require reconciliation if the runtime lost the result of a submitted publication.
fn classify_publication_dispatch_error(error: PublishError) -> PublishError {
    classify_dispatch_error(
        error,
        RESTORE_RUNTIME.with_operation(ErrorOperation::Publish),
        RECONCILE_PUBLICATION_REQUEST.with_class(ErrorClass::Unavailable),
    )
}

/// Restore runtime access before reissuing a summary request whose reply was lost.
fn classify_summary_dispatch_error(error: SummaryError) -> SummaryError {
    let restore_runtime = RESTORE_RUNTIME.with_operation(ErrorOperation::RequestSummary);
    classify_dispatch_error(error, restore_runtime, restore_runtime)
}

/// Require reconciliation if the runtime lost the result of a submitted creation.
fn classify_group_creation_dispatch_error(error: CreateGroupError) -> CreateGroupError {
    classify_group_write_dispatch_error(error, ErrorOperation::CreateGroup)
}

/// Require reconciliation if the runtime lost the result of a submitted replacement.
fn classify_membership_dispatch_error(
    error: ChangeGroupMembershipError,
) -> ChangeGroupMembershipError {
    classify_group_write_dispatch_error(error, ErrorOperation::ChangeGroupMembership)
}

/// Classify a group write that can commit before the runtime reply is lost.
fn classify_group_write_dispatch_error<E: StdError + 'static>(
    error: ApiError<E>,
    operation: ErrorOperation,
) -> ApiError<E> {
    let restore_runtime = RESTORE_RUNTIME.with_operation(operation);
    let reply_lost = restore_runtime
        .with_scope(ErrorScope::Request)
        .with_resolution(ErrorResolution::Reconcile);
    classify_dispatch_error(error, restore_runtime, reply_lost)
}

/// Classify key-management dispatch outcomes according to whether the request can change state.
fn classify_key_dispatch_error<E: StdError + 'static>(
    error: ApiError<E>,
    mode: KeyRequestMode,
) -> ApiError<E> {
    let restore_runtime = RESTORE_RUNTIME.with_operation(ErrorOperation::ManagePublicKeys);
    let reply_lost = match mode {
        KeyRequestMode::Read => restore_runtime,
        KeyRequestMode::Write => RECONCILE_KEY_REQUEST.with_class(ErrorClass::Unavailable),
    };
    classify_dispatch_error(error, restore_runtime, reply_lost)
}

/// Records whether a key request can change persisted key state.
#[derive(Clone, Copy)]
enum KeyRequestMode {
    /// The request only observes key state.
    Read,
    /// The request may commit changes to key state.
    Write,
}

impl ReplicationApi for ReplicationRuntime {
    fn diagnostics(&self) -> Arc<dyn FlotsyncDiagnostics> {
        self.self_weak
            .upgrade()
            .expect("a live replication runtime reference must have a strong Arc owner")
    }

    fn group_state(&self) -> ApiResult<Arc<dyn ReplicationGroupSnapshot>, Infallible> {
        let lifecycle = self.read_lifecycle()?;
        let running = lifecycle.running()?;
        Ok(running.host.group_state_snapshot())
    }

    fn shutdown(&self) -> FutureApiResult<()> {
        let completion = self.start_or_join_shutdown();
        FutureResult::from_completion(async move {
            completion
                .await
                .boxed()
                .context(api_operation_failure::ApiExternalSnafu)
                .map_err(ApiError::from)
        })
    }

    fn local_public_key_bundle(&self) -> FutureApiResult<PublicKeyBundle, Infallible> {
        self.ask(|promise| ReplicationRuntimeMessage::LocalPublicKeyBundle(Ask::new(promise, ())))
            .map_err(|error| classify_key_dispatch_error(error, KeyRequestMode::Read))
            .boxed()
    }

    fn assess_public_key_bundle(
        &self,
        request: AssessPublicKeyBundleRequest,
    ) -> FutureApiResult<PublicKeyBundleReport, PublicKeyBundleAssessmentFailure> {
        let mode = match request.material_storage {
            PublicKeyBundleAssessmentStorage::ReadOnly => KeyRequestMode::Read,
            PublicKeyBundleAssessmentStorage::StoreCandidateBindings => KeyRequestMode::Write,
        };
        self.ask(move |promise| {
            ReplicationRuntimeMessage::AssessPublicKeyBundle(Ask::new(promise, request))
        })
        .map_err(move |error| classify_key_dispatch_error(error, mode))
        .boxed()
    }

    fn record_public_key_bundle_feedback(
        &self,
        request: RecordPublicKeyBundleFeedbackRequest,
    ) -> FutureApiResult<(), PublicKeyBundleFeedbackFailure> {
        self.ask(move |promise| {
            ReplicationRuntimeMessage::RecordPublicKeyBundleFeedback(Ask::new(promise, request))
        })
        .map_err(|error| classify_key_dispatch_error(error, KeyRequestMode::Write))
        .boxed()
    }

    fn known_member_keys(&self) -> FutureApiResult<KnownMemberKeysReport, KnownMemberKeysFailure> {
        self.ask(|promise| ReplicationRuntimeMessage::KnownMemberKeys(Ask::new(promise, ())))
            .map_err(|error| classify_key_dispatch_error(error, KeyRequestMode::Read))
            .boxed()
    }

    fn known_public_key_bundle(
        &self,
        key_id: MemberKeyId,
    ) -> FutureApiResult<Option<PublicKeyBundle>, KnownPublicKeyBundleFailure> {
        self.ask(move |promise| {
            ReplicationRuntimeMessage::KnownPublicKeyBundle(Ask::new(promise, key_id))
        })
        .map_err(|error| classify_key_dispatch_error(error, KeyRequestMode::Read))
        .boxed()
    }

    fn publish_changes(
        &self,
        request: PublishChangesRequest,
    ) -> FutureResult<PublishReceipt, PublishError> {
        self.ask(move |promise| {
            ReplicationRuntimeMessage::PublishChanges(Ask::new(promise, request))
        })
        .map_err(classify_publication_dispatch_error)
        .boxed()
    }

    fn request_summary(&self, request: SummaryRequest) -> FutureResult<Summary, SummaryError> {
        self.ask(move |promise| {
            ReplicationRuntimeMessage::RequestSummary(Ask::new(promise, request))
        })
        .map_err(classify_summary_dispatch_error)
        .boxed()
    }

    fn create_group(&self, req: CreateGroupRequest) -> FutureResult<GroupId, CreateGroupError> {
        self.ask(move |promise| ReplicationRuntimeMessage::CreateGroup(Ask::new(promise, req)))
            .map_err(classify_group_creation_dispatch_error)
            .boxed()
    }

    fn change_group_membership(
        &self,
        req: ChangeGroupMembershipRequest,
    ) -> FutureResult<MigrationId, ChangeGroupMembershipError> {
        self.ask(move |promise| {
            ReplicationRuntimeMessage::ChangeGroupMembership(Ask::new(promise, req))
        })
        .map_err(classify_membership_dispatch_error)
        .boxed()
    }
}

impl FlotsyncDiagnostics for ReplicationRuntime {
    fn peer_routes(&self) -> FutureApiResult<RouteEstablishmentDiagnostics, Infallible> {
        let route_establishment_ref = self.route_establishment_ref();
        let route_establishment_ref = match route_establishment_ref {
            Ok(route_establishment_ref) => route_establishment_ref,
            Err(error) => return FutureResult::ready_err(error),
        };
        let future = route_establishment_ref
            .ask_with(|promise| RouteEstablishmentMessage::Diagnostics(Ask::new(promise, ())));
        let logger = self.logger.clone();
        FutureResult::from_completion(async move {
            match future.await {
                Ok(snapshot) => Ok(snapshot),
                Err(error) => {
                    warn!(
                        logger,
                        "route-establishment diagnostics ask failed: {error}"
                    );
                    Err(ApiError::RuntimeUnavailable {
                        classification: None,
                    })
                }
            }
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn wait_for_test_reply<F>(future: F) -> F::Output
where
    F: std::future::Future,
{
    flotsync_io::test_support::wait_for_future(
        TEST_REPLY_TIMEOUT,
        future,
        "timed out waiting for test reply",
    )
}

#[cfg(any(test, feature = "test-support"))]
impl ReplicationRuntime {
    fn with_host_for_test<T>(&self, read: impl FnOnce(&DeliveryRuntimeHost) -> T) -> T {
        let lifecycle = self
            .lifecycle
            .read()
            .expect("replication runtime lifecycle lock should not be poisoned");
        let lifecycle = lifecycle
            .running::<Infallible>()
            .expect("replication runtime host should be live during test access");
        read(&lifecycle.host)
    }

    pub(crate) fn membership_snapshot_for_test(&self) -> Arc<dyn GroupMemberships> {
        self.with_host_for_test(DeliveryRuntimeHost::membership_snapshot)
    }

    /// Expose runtime logic so scheduler tests can drive a queued turn while a read is paused.
    #[cfg(test)]
    pub(super) fn runtime_component_for_test(
        &self,
    ) -> Arc<Component<super::ReplicationRuntimeComponent>> {
        self.with_host_for_test(|host| host.runtime_component().clone())
    }

    pub(crate) fn advertised_loopback_udp_addr_for_test(&self) -> std::net::SocketAddr {
        self.with_host_for_test(DeliveryRuntimeHostTestSupportExt::advertised_loopback_udp_addr)
    }

    pub(crate) fn publish_direct_peer_route_for_test(
        &self,
        peer: MemberIdentity,
        remote_addr: std::net::SocketAddr,
    ) {
        self.with_host_for_test(|host| host.publish_direct_peer_route(peer, remote_addr));
    }

    #[cfg(test)]
    pub(crate) fn withdraw_direct_peer_routes_for_test(&self, peer: MemberIdentity) {
        self.with_host_for_test(|host| host.withdraw_direct_peer_routes(peer));
    }

    #[cfg(test)]
    pub(crate) fn replace_route_establishment_watches_for_test(
        &self,
        watches: Vec<flotsync_routes::route_establishment::WatchedRoute>,
    ) {
        self.with_host_for_test(|host| host.replace_route_establishment_watches(watches));
    }

    // These route assertion helpers are only used by in-crate runtime tests.
    // Building them for the broader `test-support` feature leaves dead code.
    #[cfg(test)]
    pub(crate) fn knows_direct_peer_route_for_test(&self, peer: &MemberIdentity) -> bool {
        self.with_host_for_test(|host| host.knows_direct_peer_route(peer))
    }

    #[cfg(test)]
    pub(crate) fn wait_for_direct_peer_route_for_test(&self, peer: &MemberIdentity) {
        self.with_host_for_test(|host| host.wait_for_direct_peer_route(peer));
    }

    /// Wait until an unrecoverable handler error marks the runtime component as faulty or destroyed.
    #[cfg(test)]
    pub(super) fn wait_for_fault_for_test(&self) {
        self.with_host_for_test(|host| {
            let component = host.runtime_component();
            flotsync_io::test_support::eventually(
                TEST_REPLY_TIMEOUT,
                || component.is_faulty() || component.is_destroyed(),
                "runtime component should fault",
            );
        });
    }

    /// Capture one inbound message at an explicitly observed runtime boundary.
    #[cfg(test)]
    pub(super) fn capture_group_broadcast_inbound_for_test(
        &self,
    ) -> crate::delivery::contracts::GroupBroadcastPortIndication {
        self.with_host_for_test(DeliveryRuntimeHostTestExt::capture_group_broadcast_inbound)
    }

    pub(crate) fn install_group_for_test(
        &self,
        group_id: GroupId,
        members: GroupMembers,
    ) -> Result<(), GroupInstallError> {
        let runtime_ref = self
            .runtime_ref::<Infallible>()
            .expect("replication runtime should be live during test install");
        let future = runtime_ref.ask_with(|promise| {
            ReplicationRuntimeMessage::test_install_group(promise, group_id, members)
        });
        match wait_for_test_reply(future) {
            Ok(reply) => reply,
            Err(error) => {
                panic!(
                    "replication runtime component became unavailable during test install: {error:?}"
                )
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn group_read_token_for_test(&self, group_id: GroupId) -> GroupReadToken {
        let runtime_ref = self
            .runtime_ref::<Infallible>()
            .expect("replication runtime should be live during test token loading");
        let future = runtime_ref.ask_with(|promise| {
            ReplicationRuntimeMessage::test_read_group_token(promise, group_id)
        });
        wait_for_test_reply(future)
            .expect("replication runtime component should answer test token loading")
            .expect("test group token should load from the replication store")
            .expect("test group should exist in the replication store")
    }

    #[cfg(test)]
    pub(super) fn apply_update_for_test(
        &self,
        sender: MemberIdentity,
        message: UpdateMessage,
    ) -> Result<(), InboundDeliveryError> {
        let runtime_ref = self
            .runtime_ref::<Infallible>()
            .expect("replication runtime should be live during test update injection");
        let future = runtime_ref.ask_with(|promise| {
            ReplicationRuntimeMessage::test_apply_update(promise, sender, message)
        });
        match wait_for_test_reply(future) {
            Ok(reply) => reply,
            Err(error) => {
                panic!(
                    "replication runtime component became unavailable during test apply_update: {error:?}"
                )
            }
        }
    }

    #[cfg(test)]
    pub(super) fn apply_update_batch_for_test(
        &self,
        sender: MemberIdentity,
        message: UpdateBatchMessage,
    ) -> Result<(), InboundDeliveryError> {
        let runtime_ref = self
            .runtime_ref::<Infallible>()
            .expect("replication runtime should be live during test batch injection");
        let future = runtime_ref.ask_with(|promise| {
            ReplicationRuntimeMessage::test_apply_update_batch(promise, sender, message)
        });
        match wait_for_test_reply(future) {
            Ok(reply) => reply,
            Err(error) => {
                panic!(
                    "replication runtime component became unavailable during test apply_update_batch: {error:?}"
                )
            }
        }
    }

    /// Inject one pending-group delivery without transport for runtime logic tests.
    #[cfg(test)]
    pub(super) fn apply_pending_group_for_test(
        &self,
        sender: MemberIdentity,
        record: PendingGroupDecisionRecord,
        group_setup: Arc<GroupSetupMessage>,
    ) -> Result<(), InboundDeliveryError> {
        let runtime_ref = self
            .runtime_ref::<Infallible>()
            .expect("replication runtime should be live during pending-group test injection");
        let future = runtime_ref.ask_with(|promise| {
            ReplicationRuntimeMessage::test_apply_pending_group(
                promise,
                sender,
                record,
                group_setup,
            )
        });
        match wait_for_test_reply(future) {
            Ok(reply) => reply,
            Err(error) => {
                panic!(
                    "replication runtime component became unavailable during pending-group test injection: {error:?}"
                )
            }
        }
    }
}

#[cfg(test)]
mod tests {
    //! Runtime request failure translation and shared shutdown results.

    use super::*;
    use crate::{api::ErrorClassificationSource, runtime::host::RuntimeControlError};
    use kompact::test_support::captured_kompact_logger;

    #[test]
    fn key_request_reply_loss_distinguishes_reads_from_writes() {
        let restore = RESTORE_RUNTIME.with_operation(ErrorOperation::ManagePublicKeys);
        for (mode, expected_reply) in [
            (KeyRequestMode::Read, restore),
            (
                KeyRequestMode::Write,
                restore
                    .with_scope(ErrorScope::Request)
                    .with_resolution(ErrorResolution::Reconcile),
            ),
        ] {
            let undispatched = classify_key_dispatch_error::<Infallible>(
                ApiError::RuntimeUnavailable {
                    classification: None,
                },
                mode,
            );
            assert_eq!(undispatched.error_classification(), Some(restore));
            let lost = classify_key_dispatch_error::<Infallible>(
                ApiError::ReplyLost {
                    classification: ErrorClassification::UNKNOWN,
                },
                mode,
            );
            assert!(matches!(lost, ApiError::ReplyLost { .. }));
            assert_eq!(lost.error_classification(), Some(expected_reply));
        }
    }

    /// Construct a handle whose lifecycle has already handed off shutdown to a worker.
    fn runtime_with_shutdown_completion(completion: ShutdownCompletion) -> Arc<ReplicationRuntime> {
        Arc::new_cyclic(|self_weak| ReplicationRuntime {
            _application_id: ApplicationId::from_array(["shutdown-test"]),
            self_weak: self_weak.clone(),
            lifecycle: RwLock::new(RuntimeLifecycle::Shutdown(completion)),
            logger: captured_kompact_logger(),
            _config: ReplicationConfig::default(),
        })
    }

    #[test]
    fn create_group_after_shutdown_reports_pre_dispatch_failure() {
        let completion = std::future::ready(Ok(())).boxed().shared();
        let runtime = runtime_with_shutdown_completion(completion);

        let error = wait_for_test_reply(runtime.create_group(CreateGroupRequest::default()))
            .expect_err("creation should fail before dispatch");
        assert!(matches!(error, ApiError::RuntimeUnavailable { .. }));
        assert_eq!(
            error.error_classification(),
            Some(RESTORE_RUNTIME.with_operation(ErrorOperation::CreateGroup))
        );
    }

    #[test]
    fn membership_replacement_after_shutdown_reports_pre_dispatch_failure() {
        let completion = std::future::ready(Ok(())).boxed().shared();
        let runtime = runtime_with_shutdown_completion(completion);
        let error = wait_for_test_reply(
            runtime.change_group_membership(ChangeGroupMembershipRequest::default()),
        )
        .expect_err("replacement should fail before dispatch");
        assert!(matches!(error, ApiError::RuntimeUnavailable { .. }));
        assert_eq!(
            error.error_classification(),
            Some(RESTORE_RUNTIME.with_operation(ErrorOperation::ChangeGroupMembership))
        );
    }

    #[test]
    fn lost_replies_preserve_operation_recovery_advice() {
        let classification = ErrorClassification::UNKNOWN;
        let publication =
            classify_publication_dispatch_error(ApiError::ReplyLost { classification });
        assert!(matches!(&publication, ApiError::ReplyLost { .. }));
        assert_eq!(
            publication.to_string(),
            "Publication outcome is unknown: The dispatched request did not return a reply. It may have committed."
        );
        assert_eq!(
            publication.error_classification(),
            Some(
                ErrorClassification::UNKNOWN
                    .with_operation(ErrorOperation::Publish)
                    .with_scope(ErrorScope::Request)
                    .with_class(ErrorClass::Unavailable)
                    .with_resolution(ErrorResolution::Reconcile)
            )
        );

        let summary = classify_summary_dispatch_error(ApiError::ReplyLost { classification });
        assert!(matches!(&summary, ApiError::ReplyLost { .. }));
        assert_eq!(
            summary.to_string(),
            "The dispatched summary request did not return a runtime reply."
        );
        assert_eq!(
            summary.error_classification(),
            Some(
                ErrorClassification::UNKNOWN
                    .with_operation(ErrorOperation::RequestSummary)
                    .with_scope(ErrorScope::Runtime)
                    .with_class(ErrorClass::Unavailable)
                    .with_resolution(ErrorResolution::Recreate)
            )
        );

        let creation =
            classify_group_creation_dispatch_error(ApiError::ReplyLost { classification });
        assert!(matches!(&creation, ApiError::ReplyLost { .. }));
        assert_eq!(
            creation.error_classification(),
            Some(
                ErrorClassification::UNKNOWN
                    .with_operation(ErrorOperation::CreateGroup)
                    .with_scope(ErrorScope::Request)
                    .with_class(ErrorClass::Unavailable)
                    .with_resolution(ErrorResolution::Reconcile)
            )
        );

        let replacement =
            classify_membership_dispatch_error(ApiError::ReplyLost { classification });
        assert!(matches!(&replacement, ApiError::ReplyLost { .. }));
        assert_eq!(
            replacement.error_classification(),
            Some(
                ErrorClassification::UNKNOWN
                    .with_operation(ErrorOperation::ChangeGroupMembership)
                    .with_scope(ErrorScope::Request)
                    .with_class(ErrorClass::Unavailable)
                    .with_resolution(ErrorResolution::Reconcile)
            )
        );
    }

    #[test]
    fn poisoned_lifecycle_reports_a_public_error_without_the_call_site() {
        let completion = std::future::ready(Ok(())).boxed().shared();
        let runtime = runtime_with_shutdown_completion(completion);
        std::thread::scope(|scope| {
            let poisoned = scope.spawn(|| {
                let _lifecycle = runtime.lifecycle.write().expect("lifecycle starts usable");
                panic!("inject lifecycle poisoning");
            });
            assert!(poisoned.join().is_err());
        });

        let Err(error) = runtime.group_state() else {
            panic!("poisoned lifecycle should prevent group state access");
        };
        assert!(matches!(
            error,
            ApiError::RuntimeLifecyclePoisoned {
                classification: None
            }
        ));
        assert_eq!(
            error.to_string(),
            "Replication runtime lifecycle state was poisoned."
        );
    }

    #[test]
    fn shutdown_waits_for_and_replays_the_same_result() {
        block_on(async {
            let failure = Arc::new(RuntimeHostError::ShutdownSystem {
                source: RuntimeControlError::Failed {
                    message: "injected shutdown failure".into(),
                },
            });
            for result in [Ok(()), Err(failure)] {
                let (promise, reply) = promise();
                let completion = reply
                    .map(|reply| reply.expect("test result"))
                    .boxed()
                    .shared();
                let runtime = runtime_with_shutdown_completion(completion);
                let clone = runtime.clone();
                let mut first = runtime.shutdown();
                let mut second = clone.shutdown();
                assert!(futures_util::poll!(&mut first).is_pending());
                assert!(futures_util::poll!(&mut second).is_pending());
                assert!(matches!(
                    clone.group_state(),
                    Err(ApiError::RuntimeUnavailable {
                        classification: None
                    })
                ));
                drop(first);
                promise
                    .fulfil(result.clone())
                    .expect("send shutdown result");

                let joined = second
                    .now_or_never()
                    .expect("waiting caller should receive the completed result");
                let replayed = runtime
                    .shutdown()
                    .now_or_never()
                    .expect("later caller should receive the retained result");
                for observed in [joined, replayed] {
                    match (&result, observed) {
                        (Ok(()), Ok(())) => (), // The injected shutdown succeeded.
                        (
                            Err(expected),
                            Err(ApiError::OperationFailed {
                                source: ApiOperationFailure::ApiExternal { source },
                            }),
                        ) => {
                            let observed = source.downcast_ref().expect("shared host error");
                            assert!(Arc::ptr_eq(expected, observed));
                        }
                        (_, observed) => panic!("unexpected shutdown result: {observed:?}"),
                    }
                }
            }
        });
    }
}

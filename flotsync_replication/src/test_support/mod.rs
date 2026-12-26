//! Shared replication fixtures for tokens, stores, memberships, listeners and runtimes.

use crate::{
    MAX_VERSION_VALUE,
    ReplicationRuntime,
    ReplicationRuntimeBuilder,
    ReplicationRuntimeLoad,
    SqliteReplicationStore,
    SqliteReplicationStoreProvisioner,
    api::{
        ApplicationSchemas,
        DataChangeLineage,
        DataChangeReadPosition,
        DatasetId,
        DatasetSchema,
        EncryptedLocalMemberPrivateKeys,
        EncryptedStoreSecret,
        GroupMemberKeys,
        GroupReadToken,
        GroupSchema,
        ListenerError,
        ListenerExternalSnafu,
        LoadError,
        LocalIdentityProvisioningStore,
        LocalMemberPrivateKeysRecord,
        MemberKeyId,
        MemberKeyTrustEvidenceKind,
        MemberKeyTrustEvidenceRecord,
        MemberPublicKeysRecord,
        ProviderExternalSnafu,
        PublishChangesRequest,
        PublishReceipt,
        ReplicationApi,
        ReplicationConfig,
        ReplicationEvent,
        ReplicationEventListener,
        ReplicationGroupRecord,
        ReplicationGroupSnapshot,
        ReplicationSecuritySecrets,
        ReplicationStore,
        ReplicationStoreTransaction,
        RowChange,
        RowChangeBatch,
        RowChangeKind,
        RowId,
        RowMutation,
        SchemaSource,
        StoreSecretKeyId,
        load_error::RuntimeSnafu,
        process_batches,
    },
    delivery::security::DeliverySecurity,
    runtime::{
        application_snapshot_from_records,
        handle::load_replication_runtime_typed_with_security_for_test,
    },
    security_store::SecurityStore,
};
#[cfg(test)]
use flotsync_core::membership::{GroupMemberships, SharedGroupMemberships};
use flotsync_core::{
    ApplicationId,
    GroupId,
    MemberIdentity,
    membership::GroupMembers,
    versions::{UpdateId, VersionVector},
};
use flotsync_data_types::{Field, RowOperations, Schema};
use flotsync_security::{
    GroupKey,
    PublicMemberKeys,
    STORE_SECRET_CRYPTO_VERSION_V1,
    STORE_SECRET_NONCE_LENGTH,
    StoreSecretContext,
    StoreSecretKey,
    public_member_keys_from_public_bundle,
    seal_store_secret_for_test,
    test_group_key_from_id,
    test_support::{TEST_MEMBER_KEY_SEED_LENGTH, member_key_bundles_from_seed},
};
use flotsync_utils::BoxFuture;
use futures_util::FutureExt;
use snafu::prelude::*;
use std::{
    collections::HashMap,
    num::NonZeroUsize,
    ops::{Deref, DerefMut},
    sync::{Arc, Mutex, mpsc},
    time::Duration,
};

mod delivery_paging;
mod metadata_paging;
mod row_paging;
mod update_paging;

pub use delivery_paging::assert_delivery_metadata_paging_contract;
pub use metadata_paging::{MetadataPagingFixtures, assert_metadata_paging_contract};
pub use row_paging::{
    assert_requested_row_paging_contract,
    assert_row_scan_paging_contract,
    assert_transition_paging_contract,
};
pub use update_paging::{UpdatePagingFixtures, assert_update_paging_contract};

/// How a backend established exhaustion at an exact page boundary in a contract check.
#[derive(Debug, PartialEq, Eq)]
pub enum ExactPageCompletion {
    /// The backend knew the last non-empty page had no remaining records.
    WithLastRecord,
    /// The backend confirmed exhaustion with a subsequent empty page.
    AfterEmptyPage,
}

const TEST_STORE_SECRET_KEY_ID: StoreSecretKeyId = StoreSecretKeyId::from_u128_for_test(1);
const TEST_STORE_SECRET_KEY_BYTES: [u8; 32] = [149; 32];
const TEST_WAIT_TIMEOUT: Duration = Duration::from_secs(5);

/// Application namespace used when deterministic test support provisions a standalone store.
#[must_use]
pub fn test_application_id() -> ApplicationId {
    ApplicationId::from_array(["flotsync", "replication", "test-support"])
}

/// Project complete active-group records through the production runtime snapshot implementation.
///
/// # Panics
///
/// Panics if production runtime projection rejects an invalid record or duplicate group id.
#[must_use]
pub fn replication_group_snapshot(
    local_member: &MemberIdentity,
    records: impl IntoIterator<Item = ReplicationGroupRecord>,
) -> Arc<dyn ReplicationGroupSnapshot> {
    application_snapshot_from_records(local_member, ApplicationSchemas::EMPTY, records)
        .expect("test group records should pass production runtime projection")
}

/// Build a read token for a single-member group at the supplied applied version.
///
/// The member has node index `0`. Version `0` represents the initial position
/// before the group has published any updates.
///
/// # Panics
/// Panics if `version` exceeds [`MAX_VERSION_VALUE`].
#[must_use]
pub fn group_read_token(group_id: GroupId, version: u64) -> GroupReadToken {
    assert!(
        version <= MAX_VERSION_VALUE,
        "fixture read-token version {version} exceeds {MAX_VERSION_VALUE}"
    );
    let group_version = VersionVector::initial(NonZeroUsize::MIN).with_version_at(0, version);
    GroupReadToken::from_group_version(group_id, group_version)
}

/// Build a successful publish receipt for a single-member group.
///
/// The token records the position immediately after the update at `version`
/// was applied. The publishing member has node index `0`.
///
/// # Panics
/// Panics if `version` is zero or exceeds [`MAX_VERSION_VALUE`].
#[must_use]
pub fn publish_receipt(group_id: GroupId, version: u64) -> PublishReceipt {
    assert!(version > 0, "fixture publish version must be positive");
    PublishReceipt {
        update_id: UpdateId {
            version,
            node_index: 0,
        },
        read_token: group_read_token(group_id, version),
    }
}

/// Bind listener lineage to a group read token for an externally constructed test event.
///
/// Use [`group_read_token`] to build the position reached by an ordinary update
/// or by a group replacement. For [`DataChangeLineage::GroupReplacement`],
/// build the token for the successor group named by the migration ID.
///
/// # Panics
///
/// Panics if replacement lineage names a successor other than the token's group.
#[must_use]
pub fn data_change_read_position(
    lineage: DataChangeLineage,
    read_token: GroupReadToken,
) -> DataChangeReadPosition {
    DataChangeReadPosition::new(lineage, read_token)
}

/// Fixed membership snapshot used by delivery, codec, and runtime unit tests.
#[cfg(test)]
#[derive(Clone, Debug, Default)]
pub(crate) struct TestGroupMemberships {
    /// Fixed member sets keyed by group identifier.
    groups: HashMap<GroupId, GroupMembers>,
}

#[cfg(test)]
impl TestGroupMemberships {
    /// Build one fixed snapshot from complete group membership entries.
    pub(crate) fn from_groups(groups: impl IntoIterator<Item = (GroupId, GroupMembers)>) -> Self {
        Self {
            groups: groups.into_iter().collect(),
        }
    }

    /// Wrap this fixed snapshot in the shared component-facing interface.
    pub(crate) fn shared(self) -> Arc<dyn SharedGroupMemberships> {
        Arc::new(TestSharedGroupMemberships {
            snapshot: Arc::new(self),
        })
    }
}

#[cfg(test)]
impl GroupMemberships for TestGroupMemberships {
    fn members(&self, group_id: &GroupId) -> Option<&GroupMembers> {
        self.groups.get(group_id)
    }

    fn groups(&self) -> Box<dyn Iterator<Item = (GroupId, &GroupMembers)> + '_> {
        Box::new(
            self.groups
                .iter()
                .map(|(group_id, members)| (*group_id, members)),
        )
    }

    fn groups_with_member<'a>(
        &'a self,
        member: &'a MemberIdentity,
    ) -> Box<dyn Iterator<Item = GroupId> + 'a> {
        Box::new(
            self.groups
                .iter()
                .filter(move |(_, members)| members.contains(member))
                .map(|(group_id, _)| *group_id),
        )
    }
}

/// Shared source retaining one fixed test membership snapshot.
#[cfg(test)]
struct TestSharedGroupMemberships {
    /// Fixed snapshot returned by every load.
    snapshot: Arc<TestGroupMemberships>,
}

#[cfg(test)]
impl SharedGroupMemberships for TestSharedGroupMemberships {
    fn snapshot(&self) -> Arc<dyn GroupMemberships> {
        self.snapshot.clone()
    }
}

/// Dataset id used by the common title-schema fixtures.
///
/// # Panics
///
/// Panics if the hard-coded fixture dataset id no longer satisfies
/// [`DatasetId`] validation.
#[must_use]
pub fn docs_dataset_id() -> DatasetId {
    DatasetId::try_from_static("docs").expect("test dataset id should build")
}

/// Dataset schema entry with one replicated linear `title` field.
#[must_use]
pub fn docs_dataset_schema() -> DatasetSchema {
    DatasetSchema {
        dataset_id: docs_dataset_id(),
        schema: docs_schema_source(),
    }
}

/// Schema source with one replicated linear `title` field.
#[must_use]
pub fn docs_schema_source() -> SchemaSource {
    SchemaSource::from(Schema::from_fields([Field::linear_string("title")]))
}

/// Group schema containing only the common docs dataset schema.
#[must_use]
pub fn docs_group_schema() -> GroupSchema {
    let dataset_schema = docs_dataset_schema();
    GroupSchema::new(HashMap::from([(
        dataset_schema.dataset_id,
        dataset_schema.schema,
    )]))
}

/// Load a configured replication runtime after provisioning deterministic test security.
///
/// This helper provisions deterministic local-private member keys into the
/// supplied store, loads runtime security from those records, and then starts
/// the same concrete runtime host used by normal runtime tests. It is temporary
/// test scaffolding for slices before replicated-checklist security setup
/// lands.
///
/// # Errors
///
/// Returns [`LoadError`] when store access, deterministic key generation,
/// local-private-key sealing, or runtime startup fails.
///
/// # Panics
///
/// Panics if the builder has no store. This helper is test scaffolding and requires a store before
/// it can provision deterministic security.
pub async fn load_replication_runtime_with_test_security(
    builder: ReplicationRuntimeBuilder,
) -> Result<Arc<dyn ReplicationApi>, LoadError> {
    let application_id = builder.application_id().clone();
    let store = builder
        .store_ref()
        .expect("test-security runtime builder must provide a store")
        .clone();
    let local_member = store
        .local_member_identity()
        .await
        .boxed()
        .context(RuntimeSnafu {
            application_id: application_id.clone(),
        })?;
    provision_test_security(
        application_id.clone(),
        store.as_ref(),
        &local_member,
        std::iter::empty::<MemberIdentity>(),
    )
    .await?;
    let builder = builder.security_secrets(test_replication_security_secrets());
    let runtime = builder.load().await?;
    match runtime {
        ReplicationRuntimeLoad::Ready(runtime) => Ok(runtime),
        ReplicationRuntimeLoad::Synchronising(synchronisation) => {
            let runtime = synchronisation
                .complete_discarding_synchronisation()
                .await?;
            Ok(runtime)
        }
    }
}

/// Wait for one test future to resolve within the standard replication timeout.
pub fn wait_for_test_future<F>(future: F) -> F::Output
where
    F: std::future::Future,
{
    flotsync_io::test_support::wait_for_future(
        TEST_WAIT_TIMEOUT,
        future,
        "timed out waiting for test future to resolve",
    )
}

/// Wait for one test reply to resolve within the standard replication timeout.
pub fn wait_for_test_reply<F>(future: F) -> F::Output
where
    F: std::future::Future,
{
    flotsync_io::test_support::wait_for_future(
        TEST_WAIT_TIMEOUT,
        future,
        "timed out waiting for test reply",
    )
}

/// Own a test value together with the concrete SQLite store that backs it.
///
/// The retained value is dropped before the store is closed, so passive store users such as
/// security facades cannot outlive their backing connections. Fixtures requiring an asynchronous
/// shutdown step before store closure should keep an explicit `Drop` implementation instead.
pub struct SqliteStoreTestOwner<T> {
    /// Retained value, present until this owner starts dropping.
    value: Option<T>,
    /// Concrete store closed after the retained value has been released.
    store: Arc<SqliteReplicationStore>,
}

impl<T> SqliteStoreTestOwner<T> {
    /// Retain one test value and close its backing store at teardown.
    #[must_use]
    pub fn new(value: T, store: Arc<SqliteReplicationStore>) -> Self {
        Self {
            value: Some(value),
            store,
        }
    }
}

impl SqliteStoreTestOwner<Arc<SqliteReplicationStore>> {
    /// Own one concrete store directly and close it at teardown.
    #[must_use]
    pub fn from_store(store: Arc<SqliteReplicationStore>) -> Self {
        Self::new(store.clone(), store)
    }
}

impl<T> Deref for SqliteStoreTestOwner<T> {
    type Target = T;

    fn deref(&self) -> &Self::Target {
        self.value
            .as_ref()
            .expect("SQLite test owner value should exist before drop")
    }
}

impl<T> DerefMut for SqliteStoreTestOwner<T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.value
            .as_mut()
            .expect("SQLite test owner value should exist before drop")
    }
}

impl<T> Drop for SqliteStoreTestOwner<T> {
    fn drop(&mut self) {
        drop(self.value.take());
        wait_for_test_future(self.store.close()).expect("test SQLite store should close");
    }
}

/// Publish one set of row mutations and wait for the API reply.
///
/// # Panics
///
/// Panics if the publish request is rejected or the runtime does not reply
/// within the test timeout.
pub fn publish_changes(
    runtime: &dyn ReplicationApi,
    read_token: GroupReadToken,
    changes: Vec<RowMutation>,
) -> PublishReceipt {
    wait_for_test_reply(runtime.publish_changes(PublishChangesRequest {
        read_token,
        changes,
    }))
    .expect("publish should succeed")
}

/// Row change captured by [`TestEventListener`] from title-schema tests.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CapturedRowChange {
    /// A visible upsert with the row id and decoded `title` field.
    Upsert {
        /// Replicated row id.
        row_id: RowId,
        /// Decoded `title` field value.
        title: String,
    },
    /// A delete/tombstone for one row id.
    Delete {
        /// Replicated row id.
        row_id: RowId,
    },
}

impl CapturedRowChange {
    fn capture(change: RowChange) -> Result<Self, ListenerError> {
        match change.change {
            RowChangeKind::Upsert { row_id, row, .. } => {
                let title = row
                    .get_field_value::<str>("title")
                    .boxed()
                    .context(ListenerExternalSnafu)?
                    .into_owned();
                Ok(Self::Upsert { row_id, title })
            }
            RowChangeKind::Delete { row_id } => Ok(Self::Delete { row_id }),
        }
    }
}

/// Data-change event captured by [`TestEventListener`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CapturedDataChange {
    /// Decoded row changes in delivery order.
    pub rows: Vec<CapturedRowChange>,
}

/// Event listener used by runtime integration tests.
pub struct TestEventListener {
    data_changes: Mutex<Vec<CapturedDataChange>>,
    data_change_lineages: Mutex<Vec<DataChangeLineage>>,
    data_change_read_tokens: Mutex<Vec<GroupReadToken>>,
    buffered_events: Mutex<mpsc::Receiver<CapturedDataChange>>,
    buffered_event_tx: mpsc::Sender<CapturedDataChange>,
}

impl Default for TestEventListener {
    fn default() -> Self {
        let (buffered_event_tx, buffered_events) = mpsc::channel();
        Self {
            data_changes: Mutex::new(Vec::new()),
            data_change_lineages: Mutex::new(Vec::new()),
            data_change_read_tokens: Mutex::new(Vec::new()),
            buffered_events: Mutex::new(buffered_events),
            buffered_event_tx,
        }
    }
}

impl TestEventListener {
    fn drain_buffered_events(&self) {
        let receiver = self
            .buffered_events
            .lock()
            .expect("listener event receiver mutex must not be poisoned");
        let mut data_changes = self
            .data_changes
            .lock()
            .expect("listener capture mutex must not be poisoned");
        while let Ok(change) = receiver.try_recv() {
            data_changes.push(change);
        }
    }

    /// Wait for and return the next captured data-change event.
    ///
    /// # Panics
    ///
    /// Panics if no event arrives within the test timeout or the listener state
    /// mutex is poisoned.
    #[must_use]
    pub fn wait_for_next_data_change(&self) -> CapturedDataChange {
        let change = self
            .buffered_events
            .lock()
            .expect("listener event receiver mutex must not be poisoned")
            .recv_timeout(TEST_WAIT_TIMEOUT)
            .expect("timed out waiting for listener data-change event");
        self.data_changes
            .lock()
            .expect("listener capture mutex must not be poisoned")
            .push(change.clone());
        change
    }

    /// Wait until at least `count` data-change events have been captured.
    ///
    /// # Panics
    ///
    /// Panics if the expected event count is not reached within the test
    /// timeout or the listener state mutex is poisoned.
    pub fn wait_for_data_change_count(&self, count: usize) {
        flotsync_io::test_support::eventually(
            TEST_WAIT_TIMEOUT,
            || {
                self.drain_buffered_events();
                self.data_changes
                    .lock()
                    .expect("listener capture mutex must not be poisoned")
                    .len()
                    >= count
            },
            format!("timed out waiting for {count} listener data-change events"),
        );
    }

    /// Return all captured data-change events observed so far.
    ///
    /// # Panics
    ///
    /// Panics if the listener state mutex is poisoned.
    #[must_use]
    pub fn captured_data_changes(&self) -> Vec<CapturedDataChange> {
        self.drain_buffered_events();
        self.data_changes
            .lock()
            .expect("listener capture mutex must not be poisoned")
            .clone()
    }

    /// Return read tokens attached to captured data-change events.
    ///
    /// # Panics
    ///
    /// Panics if the listener state mutex is poisoned.
    #[must_use]
    pub fn captured_data_change_read_tokens(&self) -> Vec<GroupReadToken> {
        self.drain_buffered_events();
        self.data_change_read_tokens
            .lock()
            .expect("listener read-token capture mutex must not be poisoned")
            .clone()
    }

    /// Return batch lineage values captured from all data-change events.
    ///
    /// # Panics
    ///
    /// Panics if the listener state mutex is poisoned.
    #[must_use]
    pub fn captured_data_change_lineages(&self) -> Vec<DataChangeLineage> {
        self.drain_buffered_events();
        self.data_change_lineages
            .lock()
            .expect("listener lineage capture mutex must not be poisoned")
            .clone()
    }
}

impl ReplicationEventListener for TestEventListener {
    fn on_event(&self, event: ReplicationEvent) -> BoxFuture<'_, Result<(), ListenerError>> {
        async move {
            match event {
                ReplicationEvent::DataChanged { position, mut rows } => {
                    let lineage = position.lineage();
                    let read_token = position.group_read_token().clone();
                    let mut captured_rows = Vec::new();
                    process_batches::<RowChangeBatch>(rows.as_mut(), |batch| {
                        for change in batch.drain(..) {
                            let captured = CapturedRowChange::capture(change)
                                .boxed()
                                .context(ProviderExternalSnafu)?;
                            captured_rows.push(captured);
                        }
                        Ok(())
                    })
                    .await
                    .boxed()
                    .context(ListenerExternalSnafu)?;
                    self.data_change_read_tokens
                        .lock()
                        .expect("listener read-token capture mutex must not be poisoned")
                        .push(read_token);
                    self.data_change_lineages
                        .lock()
                        .expect("listener lineage capture mutex must not be poisoned")
                        .push(lineage);
                    self.buffered_event_tx
                        .send(CapturedDataChange {
                            rows: captured_rows,
                        })
                        .expect("listener event channel must remain open while tests are running");
                }
                ReplicationEvent::GroupInvitation { .. }
                | ReplicationEvent::MigrationProposals { .. } => {
                    // This listener captures data changes only; group workflow has separate probes.
                }
            }
            Ok(())
        }
        .boxed()
    }
}

/// Concrete runtime fixture for integration tests that need delivery host access.
///
/// In `test-support` builds, the runtime host reserves and owns its UDP socket
/// through the socket broker internally. Callers should not reserve a separate
/// endpoint for this fixture; doing so would not affect the host bind address.
pub struct RuntimeTestFixture {
    /// Local member identity loaded from the store.
    pub local_member: MemberIdentity,
    runtime: Arc<ReplicationRuntime>,
    listener: Arc<TestEventListener>,
    store: Arc<SqliteReplicationStore>,
}

impl RuntimeTestFixture {
    /// Build one in-memory SQLite-backed runtime fixture with deterministic security.
    ///
    /// # Panics
    ///
    /// Panics if the store cannot be created, deterministic security cannot be
    /// provisioned, or the runtime cannot be loaded.
    #[must_use]
    pub fn load(
        application_id: ApplicationId,
        local_member: &MemberIdentity,
        application_schemas: &'static ApplicationSchemas,
        trusted_members: impl IntoIterator<Item = MemberIdentity>,
    ) -> Self {
        Self::load_with_config(
            application_id,
            local_member,
            application_schemas,
            trusted_members,
            ReplicationConfig::default(),
        )
    }

    /// Build one in-memory SQLite-backed runtime fixture with custom runtime policy.
    ///
    /// # Panics
    ///
    /// Panics if the store cannot be created, deterministic security cannot be
    /// provisioned, or the runtime cannot be loaded.
    #[must_use]
    pub fn load_with_config(
        application_id: ApplicationId,
        local_member: &MemberIdentity,
        application_schemas: &'static ApplicationSchemas,
        trusted_members: impl IntoIterator<Item = MemberIdentity>,
        config: ReplicationConfig,
    ) -> Self {
        let store = provisioned_sqlite_store(local_member);
        wait_for_test_reply(provision_test_security(
            application_id.clone(),
            store.as_ref(),
            local_member,
            trusted_members,
        ))
        .expect("test security should provision");
        Self::load_from_store_with_config(application_id, application_schemas, store, config)
    }

    /// Build one runtime fixture from an already provisioned `SQLite` store.
    ///
    /// `application_schemas` has the same matching and reuse semantics as the production API.
    ///
    /// # Panics
    ///
    /// Panics if the local member cannot be loaded, deterministic runtime
    /// security cannot be loaded, or the runtime cannot be started.
    #[must_use]
    pub fn load_from_store(
        application_id: ApplicationId,
        application_schemas: &'static ApplicationSchemas,
        store: Arc<SqliteReplicationStore>,
    ) -> Self {
        let local_member = wait_for_test_reply(store.local_member_identity())
            .expect("local member identity should load");
        let security = wait_for_test_reply(load_test_delivery_security(
            application_id.clone(),
            store.clone(),
            &local_member,
        ))
        .expect("runtime security state should load");
        Self::load_from_store_with_loaded_security(
            application_id,
            application_schemas,
            store,
            local_member,
            ReplicationConfig::default(),
            security,
        )
    }

    /// Build one runtime fixture from an already provisioned `SQLite` store
    /// with custom runtime policy.
    ///
    /// `application_schemas` has the same matching and reuse semantics as the production API.
    ///
    /// # Panics
    ///
    /// Panics if the local member cannot be loaded, deterministic runtime
    /// security cannot be loaded, or the runtime cannot be started.
    #[must_use]
    pub fn load_from_store_with_config(
        application_id: ApplicationId,
        application_schemas: &'static ApplicationSchemas,
        store: Arc<SqliteReplicationStore>,
        config: ReplicationConfig,
    ) -> Self {
        let local_member = wait_for_test_reply(store.local_member_identity())
            .expect("local member identity should load");
        let security = wait_for_test_reply(load_test_delivery_security_with_config(
            application_id.clone(),
            store.clone(),
            &local_member,
            &config,
        ))
        .expect("runtime security state should load");
        Self::load_from_store_with_loaded_security(
            application_id,
            application_schemas,
            store,
            local_member,
            config,
            security,
        )
    }

    /// Finish loading a fixture once local member identity and security are available.
    fn load_from_store_with_loaded_security(
        application_id: ApplicationId,
        application_schemas: &'static ApplicationSchemas,
        store: Arc<SqliteReplicationStore>,
        local_member: MemberIdentity,
        config: ReplicationConfig,
        security: DeliverySecurity,
    ) -> Self {
        let listener = Arc::new(TestEventListener::default());
        let store_for_runtime: Arc<dyn ReplicationStore> = store.clone();
        let listener_for_runtime: Arc<dyn ReplicationEventListener> = listener.clone();
        let builder = ReplicationRuntime::builder(application_id)
            .application_schemas(application_schemas)
            .store(store_for_runtime)
            .listener(listener_for_runtime)
            .config(config);
        let inputs = builder
            .into_validated_with_security(security)
            .expect("test runtime inputs should be complete");
        let runtime = wait_for_test_reply(load_replication_runtime_typed_with_security_for_test(
            inputs,
        ))
        .expect("runtime should load");
        Self {
            local_member,
            runtime,
            listener,
            store,
        }
    }

    /// Return the runtime as the public replication API.
    #[must_use]
    pub fn api(&self) -> &dyn ReplicationApi {
        self.runtime.as_ref()
    }

    /// Return the listener that captures runtime data-change events.
    #[must_use]
    pub fn listener(&self) -> &TestEventListener {
        self.listener.as_ref()
    }

    /// Return the backing store.
    #[must_use]
    pub fn store(&self) -> &Arc<SqliteReplicationStore> {
        &self.store
    }

    /// Publish direct peer routes between this fixture and another runtime.
    pub fn connect_direct_peer_routes(&self, peer: &Self) {
        self.runtime.publish_direct_peer_route_for_test(
            peer.local_member.clone(),
            peer.runtime.advertised_loopback_udp_addr_for_test(),
        );
        peer.runtime.publish_direct_peer_route_for_test(
            self.local_member.clone(),
            self.runtime.advertised_loopback_udp_addr_for_test(),
        );
    }

    /// Wait until this runtime has installed one group.
    pub fn wait_for_group_install(&self, group_id: GroupId) {
        flotsync_io::test_support::eventually(
            TEST_WAIT_TIMEOUT,
            || self.contains_group(group_id),
            "timed out waiting for runtime to install group",
        );
    }

    /// Assert this runtime does not install one group during the observation window.
    pub fn assert_group_never_installed(&self, group_id: GroupId) {
        flotsync_io::test_support::assert_never(
            TEST_WAIT_TIMEOUT,
            || self.contains_group(group_id),
            "runtime should not install group",
        );
    }

    /// Return whether this runtime's delivery view contains one group.
    #[must_use]
    pub fn contains_group(&self, group_id: GroupId) -> bool {
        self.runtime
            .membership_snapshot_for_test()
            .contains_group(&group_id)
    }

    /// Return a cloned member set for one installed group.
    #[must_use]
    pub fn group_members(&self, group_id: GroupId) -> Option<GroupMembers> {
        self.runtime
            .membership_snapshot_for_test()
            .members(&group_id)
            .cloned()
    }

    /// Return one installed group's current test publication position.
    ///
    /// # Panics
    ///
    /// Panics if the store transaction cannot be opened, read, or released, or
    /// if `group_id` does not identify a stored group.
    #[must_use]
    pub fn group_read_token(&self, group_id: GroupId) -> GroupReadToken {
        let mut transaction = wait_for_test_reply(self.store.begin_read_transaction())
            .expect("test group token read transaction should open");
        let group = wait_for_test_reply(transaction.load_replication_group(&group_id))
            .expect("test group token should load from the replication store")
            .expect("test group should exist in the replication store");
        wait_for_test_reply(transaction.release())
            .expect("test group token read transaction should release");
        GroupReadToken::from_group_version(group_id, group.version_vector)
    }

    /// Temporarily install one group with deterministic group security material.
    ///
    /// TODO(flotsync-sec.9): Remove this helper once production group creation
    /// installs real group secrets through the normal API.
    ///
    /// # Panics
    ///
    /// Panics if the runtime rejects the test group installation or does not
    /// reply within the test timeout.
    pub fn install_group_for_test(&self, group_id: GroupId, members: GroupMembers) {
        self.runtime
            .install_group_for_test(group_id, members)
            .expect("test group should install");
    }
}

impl Drop for RuntimeTestFixture {
    fn drop(&mut self) {
        wait_for_test_reply(self.runtime.shutdown())
            .expect("test replication runtime should shut down");
        wait_for_test_future(self.store.close()).expect("test SQLite store should close");
    }
}

/// Build one replication-ready in-memory SQLite store with deterministic local identity material.
///
/// # Panics
///
/// Panics if the provisioner cannot be created, identity material cannot be stored, or activation
/// does not discover the provisioned local identity.
#[must_use]
pub fn provisioned_sqlite_store(local_member: &MemberIdentity) -> Arc<SqliteReplicationStore> {
    let provisioner = wait_for_test_future(SqliteReplicationStoreProvisioner::in_memory())
        .expect("store provisioner should build");
    wait_for_test_future(provision_test_identity(
        test_application_id(),
        &provisioner,
        local_member,
        [],
    ))
    .expect("local test identity should provision");
    let store = wait_for_test_future(provisioner.into_replication_store())
        .expect("provisioned store should activate");
    Arc::new(store)
}

/// Provision deterministic local-private keys and trusted peer keys into one store.
///
/// # Errors
///
/// Returns [`LoadError`] when store-secret sealing or any store transaction
/// operation fails.
pub async fn provision_test_security(
    application_id: ApplicationId,
    store: &dyn ReplicationStore,
    local_member: &MemberIdentity,
    trusted_members: impl IntoIterator<Item = MemberIdentity>,
) -> Result<(), LoadError> {
    let transaction = store
        .begin_transaction()
        .await
        .boxed()
        .context(RuntimeSnafu {
            application_id: application_id.clone(),
        })?;
    provision_test_security_transaction(application_id, transaction, local_member, trusted_members)
        .await
}

/// Provision deterministic identity material through a store that is not replication-ready yet.
///
/// # Errors
///
/// Returns [`LoadError`] when store-secret sealing or any store transaction operation fails.
pub async fn provision_test_identity(
    application_id: ApplicationId,
    store: &dyn LocalIdentityProvisioningStore,
    local_member: &MemberIdentity,
    trusted_members: impl IntoIterator<Item = MemberIdentity>,
) -> Result<(), LoadError> {
    let transaction = store
        .begin_transaction()
        .await
        .boxed()
        .context(RuntimeSnafu {
            application_id: application_id.clone(),
        })?;
    provision_test_security_transaction(application_id, transaction, local_member, trusted_members)
        .await
}

/// Write deterministic identity and trust records through one already-open transaction.
async fn provision_test_security_transaction(
    application_id: ApplicationId,
    mut transaction: Box<dyn ReplicationStoreTransaction>,
    local_member: &MemberIdentity,
    trusted_members: impl IntoIterator<Item = MemberIdentity>,
) -> Result<(), LoadError> {
    let local_seed = test_member_seed(local_member);
    let generated = member_key_bundles_from_seed(local_member.clone(), &local_seed);
    let row_id = local_member.to_string();
    let context = StoreSecretContext {
        table: "local_member",
        column: "private_keys",
        row_id: row_id.as_bytes(),
        key_id: TEST_STORE_SECRET_KEY_ID.as_bytes(),
        crypto_version: STORE_SECRET_CRYPTO_VERSION_V1,
    };
    let sealed = seal_store_secret_for_test(
        &test_store_secret_key(),
        context,
        generated.local_private_bundle.as_bytes(),
        test_store_secret_nonce(local_member),
    )
    .boxed()
    .context(RuntimeSnafu {
        application_id: application_id.clone(),
    })?;
    let record = LocalMemberPrivateKeysRecord {
        member_id: local_member.clone(),
        private_keys: EncryptedLocalMemberPrivateKeys {
            secret: EncryptedStoreSecret::from_store_secret_ciphertext(
                TEST_STORE_SECRET_KEY_ID,
                sealed,
            ),
        },
    };
    transaction
        .ensure_local_member_private_keys(record)
        .await
        .boxed()
        .context(RuntimeSnafu {
            application_id: application_id.clone(),
        })?;
    let local_public_keys = test_public_member_keys(local_member);
    transaction
        .ensure_member_public_keys(MemberPublicKeysRecord::from_public_keys(&local_public_keys))
        .await
        .boxed()
        .context(RuntimeSnafu {
            application_id: application_id.clone(),
        })?;
    for trusted_member in trusted_members {
        let trusted_keys = test_public_member_keys(&trusted_member);
        let record = MemberPublicKeysRecord::from_public_keys(&trusted_keys);
        let key_id = record.key_id.clone();
        transaction
            .ensure_member_public_keys(record)
            .await
            .boxed()
            .context(RuntimeSnafu {
                application_id: application_id.clone(),
            })?;
        transaction
            .ensure_member_key_trust_evidence(MemberKeyTrustEvidenceRecord {
                key_id,
                evidence_kind: MemberKeyTrustEvidenceKind::LocalExplicitTrust,
            })
            .await
            .boxed()
            .context(RuntimeSnafu {
                application_id: application_id.clone(),
            })?;
    }
    transaction
        .commit()
        .await
        .boxed()
        .context(RuntimeSnafu { application_id })
}

/// Provision one trusted public-key record into an already prepared test store.
///
/// This is used by security integration tests that need present-but-wrong trust
/// records rather than the deterministic keys derived from the member id.
///
/// # Errors
///
/// Returns [`LoadError`] when the store transaction or trust-evidence write fails.
pub async fn provision_test_trusted_public_keys(
    application_id: ApplicationId,
    store: &dyn ReplicationStore,
    member_id: MemberIdentity,
    public_keys: &PublicMemberKeys,
) -> Result<(), LoadError> {
    let mut record = MemberPublicKeysRecord::from_public_keys(public_keys);
    record.key_id.member_id = member_id;
    let key_id = record.key_id.clone();
    let mut transaction = store
        .begin_transaction()
        .await
        .boxed()
        .context(RuntimeSnafu {
            application_id: application_id.clone(),
        })?;
    transaction
        .ensure_member_public_keys(record)
        .await
        .boxed()
        .context(RuntimeSnafu {
            application_id: application_id.clone(),
        })?;
    transaction
        .ensure_member_key_trust_evidence(MemberKeyTrustEvidenceRecord {
            key_id,
            evidence_kind: MemberKeyTrustEvidenceKind::LocalExplicitTrust,
        })
        .await
        .boxed()
        .context(RuntimeSnafu {
            application_id: application_id.clone(),
        })?;
    transaction
        .commit()
        .await
        .boxed()
        .context(RuntimeSnafu { application_id })
}

/// Load delivery security from deterministic test records already provisioned in a store.
#[cfg(any(test, feature = "test-support"))]
pub(crate) async fn load_test_delivery_security(
    application_id: ApplicationId,
    store: Arc<dyn ReplicationStore>,
    local_member: &MemberIdentity,
) -> Result<DeliverySecurity, LoadError> {
    load_test_delivery_security_with_config(
        application_id,
        store,
        local_member,
        &ReplicationConfig::default(),
    )
    .await
}

/// Load delivery security from deterministic test records with custom policy.
#[cfg(any(test, feature = "test-support"))]
async fn load_test_delivery_security_with_config(
    application_id: ApplicationId,
    store: Arc<dyn ReplicationStore>,
    local_member: &MemberIdentity,
    config: &ReplicationConfig,
) -> Result<DeliverySecurity, LoadError> {
    DeliverySecurity::load(
        SecurityStore::new(store, config.trust_policy.clone()),
        local_member,
        Arc::new(test_store_secret_key()),
        TEST_STORE_SECRET_KEY_ID,
    )
    .await
    .boxed()
    .context(RuntimeSnafu { application_id })
}

/// Build the deterministic runtime security input used by test runtime support.
#[must_use]
pub fn test_replication_security_secrets() -> ReplicationSecuritySecrets {
    ReplicationSecuritySecrets::new(TEST_STORE_SECRET_KEY_ID, Arc::new(test_store_secret_key()))
}

/// Build deterministic seed material for one test member identity.
fn test_member_seed(member: &MemberIdentity) -> [u8; TEST_MEMBER_KEY_SEED_LENGTH] {
    let mut seed = [0u8; TEST_MEMBER_KEY_SEED_LENGTH];
    for (index, byte) in member.to_string().bytes().enumerate() {
        let slot = index % seed.len();
        seed[slot] = seed[slot]
            .wrapping_add(byte)
            .wrapping_add(u8::try_from(index % 251).expect("modulo bounds the test seed offset"));
    }
    seed
}

/// Build deterministic public keys for one test member identity.
///
/// # Panics
///
/// Panics if public-key parsing fails.
#[must_use]
pub fn test_public_member_keys(member: &MemberIdentity) -> PublicMemberKeys {
    let seed = test_member_seed(member);
    let generated = member_key_bundles_from_seed(member.clone(), &seed);
    public_member_keys_from_public_bundle(&generated.public_bundle, member.clone())
        .expect("test public keys should parse")
}

/// Build the deterministic key reference for one test member identity.
pub(crate) fn test_member_key_id(member_id: MemberIdentity) -> MemberKeyId {
    let fingerprint = test_public_member_keys(&member_id).fingerprint();
    MemberKeyId {
        member_id,
        fingerprint,
    }
}

/// Build exact test key references in the supplied canonical member order.
pub(crate) fn test_group_member_keys(
    members: impl IntoIterator<Item = MemberIdentity>,
) -> GroupMemberKeys {
    GroupMemberKeys::from_ordered_member_keys(members.into_iter().map(test_member_key_id))
        .expect("test group members should build")
}

/// Build a deterministic test group key from the full group id.
#[cfg(any(test, feature = "test-support"))]
#[must_use]
pub(crate) fn test_group_key(group_id: GroupId) -> GroupKey {
    test_group_key_from_id(group_id.0)
}

/// Build the deterministic store-secret key used by test runtime support.
fn test_store_secret_key() -> StoreSecretKey {
    StoreSecretKey::from_bytes(TEST_STORE_SECRET_KEY_BYTES)
}

/// Build the deterministic nonce used for one member's encrypted local keys.
fn test_store_secret_nonce(member: &MemberIdentity) -> [u8; STORE_SECRET_NONCE_LENGTH] {
    [test_member_seed(member)[0]; STORE_SECRET_NONCE_LENGTH]
}

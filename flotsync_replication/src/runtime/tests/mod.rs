use super::{
    catch_up_manager::CatchUpManagerComponent,
    component::ReplicationRuntimeComponent,
    errors::{GroupInstallError, InboundDeliveryError, RuntimeStartupError},
    group_state::{RuntimeGroupStateSnapshot, SharedGroupState},
    handle::{
        ReplicationRuntime,
        ReplicationRuntimeBuilder,
        ReplicationRuntimeLoad,
        TypedReplicationRuntimeLoad,
        load_replication_runtime_typed_with_observed_startup_for_test,
        load_replication_runtime_typed_with_security_for_test,
        wait_for_test_reply,
    },
    host::{
        DeliveryRuntimeHost,
        DeliveryRuntimeHostPrepareArgs,
        DeliveryRuntimeHostTestExt,
        RuntimeHostError,
        StartupEventPolicy,
    },
    in_memory::{
        LoadedGroupMeta,
        LocalDataset,
        PendingUpdateSet,
        UpdateDependency,
        apply_local_delete,
        apply_local_upsert,
        apply_rebased_local_upsert,
        load_scheduled_pending_update,
        load_update_dependencies,
        validate_inbound_update_read_versions,
        validate_update_mapping,
    },
    synchronisation::prepare_application_state,
};
use crate::{
    MAX_VERSION_VALUE,
    SqliteReplicationStore,
    SqliteReplicationStoreProvisioner,
    api::{
        ApiError,
        ApplicationReadToken,
        ApplicationSchemas,
        AuthorityScope,
        ChangeGroupMembershipError,
        ChangeGroupMembershipFailure,
        ChangeGroupMembershipRequest,
        CreateGroupFailure,
        CreateGroupRequest,
        DataChangeLineage,
        DatasetId,
        DatasetRowPageBatch,
        DatasetRowPageMetadata,
        DatasetRowStatePatch,
        DatasetRowStateSlice,
        DatasetRowTransitionPageBatch,
        DatasetRowTransitionPageMetadata,
        DatasetRowTransitionQuery,
        DatasetRowsQuery,
        DatasetUpdateRecord,
        EncryptedGroupSecurityMaterial,
        ErrorClass,
        ErrorClassification,
        ErrorResolution,
        ErrorScope,
        GroupActivationMode,
        GroupCreationStatus,
        GroupDatasetSchemaRef,
        GroupInvitation,
        GroupInvitationPolicy,
        GroupInvitationResponder,
        GroupInvitationSource,
        GroupNameUpdate,
        GroupReadToken,
        GroupSchema,
        InMemoryStateRowView,
        InitialDatasetValueRows,
        InitialGroupValueRows,
        InitialSnapshot,
        InitialSnapshotMetadata,
        InitialValueRow,
        ListenerError,
        ListenerExternalSnafu,
        LoadError,
        LoadSecurityError,
        LocalMemberPrivateKeysRecord,
        LocalStoreSecretProfile,
        MemberKeyId,
        MemberKeyTrustEvidenceKind,
        MemberKeyTrustEvidenceRecord,
        MemberKeyTrustEvidenceSet,
        MemberKeyTrustRequirement,
        MemberPublicKeyPredicate,
        MemberPublicKeysRecord,
        MembershipReplacementStatus,
        MigrationId,
        MigrationProposal,
        MigrationProposalResponder,
        OwnedPageBatchInput,
        PageBatch,
        PageCursor,
        PageEnd,
        PageError,
        PageLimit,
        PendingGroupActivationRecord,
        PendingGroupDecisionRecord,
        PendingGroupDistribution,
        PendingGroupWorkKey,
        PermissionDenialReason,
        PolicyDecision,
        ProviderExternalSnafu,
        PublicationFailure,
        PublishChangesRequest,
        PublishFailure,
        PublishFieldRejection,
        PublishGroupFailure,
        PublishGroupRejection,
        PublishReceipt,
        PublishRejection,
        PublishUncertainty,
        RejectionReason,
        ReplicationApi,
        ReplicationConfig,
        ReplicationEvent,
        ReplicationEventListener,
        ReplicationGroupLifecycle,
        ReplicationGroupMaterialRecord,
        ReplicationGroupPredicate,
        ReplicationGroupRecord,
        ReplicationGroupSnapshot,
        ReplicationGroupView,
        ReplicationRowMetadata,
        ReplicationRowStateSnapshot,
        ReplicationSecuritySecrets,
        ReplicationStateRowBatch,
        ReplicationStateRowSource,
        ReplicationStateRowTransitionInput,
        ReplicationStore,
        ReplicationStoreReadTransaction,
        ReplicationStoreTransaction,
        ReplicationUpdateFilter,
        ReplicationUpdatePageInput,
        ReplicationUpdateRecord,
        ReplicationUpdatesQuery,
        RequestedDatasetRowPageBatch,
        RequestedDatasetRowsQuery,
        RowChange,
        RowChangeBatch,
        RowChangeKind,
        RowId,
        RowKey,
        RowMutation,
        RowProviderError,
        STORE_EXTERNAL_UNCLASSIFIED_SNAFU,
        STORE_UNKNOWN,
        SchemaSource,
        SnapshotRef,
        StoreError,
        StoreSecretCryptoVersion,
        StoreSecretKeyId,
        StoreTransactionId,
        SummaryRequest,
        TrustPolicy,
        WritableReplicationGroupVersionRecord,
        current_slice_placeholder_group_security_material,
        current_slice_placeholder_group_security_material_with_key_id,
        process_batches,
        security::{
            AssessPublicKeyBundleRequest,
            PublicKeyBundleAssessmentStorage,
            PublicKeyBundleFeedback,
            RecordPublicKeyBundleFeedbackRequest,
        },
    },
    codecs::messages::{
        BootstrapMemberKeyMessage,
        DatasetUpdateMessage,
        GroupSetupKey,
        GroupSetupMessage,
        UpdateBatchMessage,
        UpdateMessage,
    },
    delivery::{
        contracts::{
            ReliableDeliveryBatchId,
            ReliableDeliveryPublishError,
            ReliableDeliveryReadSession,
            ReliableDeliveryStore,
            StoredReliableDeliveryWork,
        },
        security::{DeliverySecurity, DeliverySecurityError},
        shared::MessageId,
    },
    provision_local_identity,
    security_store::SecurityStore,
    store::{SqliteTextPageContinuation, SqliteUpdatePageContinuation},
    test_support::{
        SqliteStoreTestOwner,
        load_test_delivery_security,
        provision_test_identity as provision_shared_test_identity,
        provision_test_security as provision_shared_test_security,
        provisioned_sqlite_store,
        test_group_key,
        test_group_member_keys,
        test_member_key_id,
        test_public_member_keys,
        test_replication_security_secrets,
        wait_for_test_future,
    },
};
use flotsync_core::{
    ApplicationId,
    GroupId,
    MemberIdentity,
    MemberIndex,
    member::TrieMap,
    membership::GroupMembers,
    versions::{PureVersionVector, UpdateId, VersionVector},
};
use flotsync_data_types::{
    Field,
    NullableBasicValue,
    RowOperations,
    RowValues,
    Schema,
    TableOperations,
};
use flotsync_io::test_support::{
    ReservedSocketKind,
    ReservedSocketLease,
    eventually,
    reserve_sockets,
};
use flotsync_security::{
    GROUP_CIPHER_SUITE_CHACHA20_POLY1305,
    KeyFingerprint,
    PublicMemberKeys,
    StoreSecretKey,
    install_local_store_secret_test_store,
};
use flotsync_utils::BoxFuture;
use futures_util::FutureExt;
use kompact::prelude::{Fulfillable as _, KFuture, KPromise, promise};
use snafu::ResultExt;
use std::{
    assert_matches,
    collections::{HashMap, HashSet, VecDeque},
    net::SocketAddr,
    num::NonZeroUsize,
    sync::{Arc, LazyLock, Mutex, mpsc},
    time::Duration,
};
use uuid::Uuid;

const TEST_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const ALICE_MEMBER_SEGMENTS: [&str; 2] = ["alice", "laptop"];
const BOB_MEMBER_SEGMENTS: [&str; 2] = ["bob", "laptop"];
const PROBE_MEMBER_SEGMENTS: [&str; 2] = ["probe", "laptop"];
const APP_ALICE_SEGMENTS: [&str; 2] = ["app", "alice"];
const APP_BOB_SEGMENTS: [&str; 2] = ["app", "bob"];
const APP_PROBE_SEGMENTS: [&str; 2] = ["app", "probe"];
static STATIC_TITLE_SCHEMA: LazyLock<Schema> =
    LazyLock::new(|| Schema::from_fields([Field::linear_string("title")]));
static STATIC_TITLE_NOTE_SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
    Schema::from_fields([Field::linear_string("title"), Field::linear_string("note")])
});
static STATIC_TITLE_EDIT_COUNT_SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
    Schema::from_fields([
        Field::linear_string("title"),
        Field::monotonic_counter("edit_count"),
    ])
});
static TITLE_APPLICATION_SCHEMAS: LazyLock<ApplicationSchemas> = LazyLock::new(|| {
    ApplicationSchemas::try_from_lazy_entry("docs", &STATIC_TITLE_SCHEMA)
        .expect("title application schemas should build")
});
static TWO_TITLE_APPLICATION_SCHEMAS: LazyLock<ApplicationSchemas> = LazyLock::new(|| {
    ApplicationSchemas::try_from_lazy_entries([
        ("docs", &STATIC_TITLE_SCHEMA),
        ("notes", &STATIC_TITLE_SCHEMA),
    ])
    .expect("two-dataset title application schemas should build")
});
static TITLE_NOTE_APPLICATION_SCHEMAS: LazyLock<ApplicationSchemas> = LazyLock::new(|| {
    ApplicationSchemas::try_from_lazy_entry("docs", &STATIC_TITLE_NOTE_SCHEMA)
        .expect("title/note application schemas should build")
});
static TITLE_EDIT_COUNT_APPLICATION_SCHEMAS: LazyLock<ApplicationSchemas> = LazyLock::new(|| {
    ApplicationSchemas::try_from_lazy_entry("docs", &STATIC_TITLE_EDIT_COUNT_SCHEMA)
        .expect("title/edit-count application schemas should build")
});

/// Find one present positional row in a point-load result.
pub(in crate::runtime) fn loaded_state_row<'a>(
    slice: &'a DatasetRowStateSlice,
    row_key: &RowKey,
) -> Option<InMemoryStateRowView<'a, ReplicationRowMetadata, UpdateId>> {
    slice
        .state_rows
        .rows()
        .find(|row| &row.metadata().row_key == row_key)
}

/// Owned row-state test fixture converted into positional store outputs.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::runtime) struct ReplicationRowStateFixture {
    /// Stable row key in the fixture dataset.
    pub(in crate::runtime) row_id: RowKey,
    /// Complete owned state snapshot.
    pub(in crate::runtime) snapshot: ReplicationRowStateSnapshot,
    /// Whether the row is retained as a tombstone.
    pub(in crate::runtime) tombstoned: bool,
    /// Update which created the row, when known.
    pub(in crate::runtime) created_by: Option<UpdateId>,
    /// Causal frontier of the last state change.
    pub(in crate::runtime) last_changed_versions: VersionVector,
}

/// Owned transition fixture converted into one borrowed transition view.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::runtime) struct DatasetRowStateTransitionFixture {
    /// Shared row key.
    pub(in crate::runtime) row_key: RowKey,
    /// Previous occurrence, when present.
    pub(in crate::runtime) previous: Option<ReplicationRowStateFixture>,
    /// Current occurrence, when present.
    pub(in crate::runtime) current: Option<ReplicationRowStateFixture>,
}

/// Owned transition-page fixture used by provider tests.
#[derive(Clone, Debug, PartialEq)]
pub(in crate::runtime) struct DatasetRowStateTransitionPageFixture {
    /// Previous group identifier.
    pub(in crate::runtime) previous_group_id: GroupId,
    /// Current group identifier.
    pub(in crate::runtime) current_group_id: GroupId,
    /// Shared dataset identifier.
    pub(in crate::runtime) dataset_id: DatasetId,
    /// Whether the previous dataset exists.
    pub(in crate::runtime) previous_dataset_exists: bool,
    /// Whether the current dataset exists.
    pub(in crate::runtime) current_dataset_exists: bool,
    /// Owned row fixtures for this page.
    pub(in crate::runtime) rows: Vec<DatasetRowStateTransitionFixture>,
    /// Exclusive lower bound for the next page.
    pub(in crate::runtime) next_after: Option<RowKey>,
}

/// One retained-history query observed by the failure-injecting store wrapper.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ReplicationUpdateLoadRequest {
    /// Read transaction that served the request.
    transaction_id: StoreTransactionId,
    /// Group whose update history was queried.
    group_id: GroupId,
    /// History subset requested by the caller.
    filter: ReplicationUpdateFilter,
    /// Maximum records requested from the store.
    pub(super) limit: Option<NonZeroUsize>,
}

/// This pause lets the test hold a store operation at a defined boundary.
#[derive(Debug)]
struct PendingTestCompletion {
    /// Signals that the operation has reached the controlled boundary.
    entered: mpsc::Sender<()>,
    /// The operation awaits this outside control mutexes until the test releases the gate.
    release: KFuture<()>,
}

/// This gate releases the operation even if a test assertion unwinds.
struct TestCompletionGate {
    /// Signals that the operation has reached its completion boundary.
    entered: mpsc::Receiver<()>,
    /// Holds the release promise until cleanup takes it to resume the operation.
    release: Option<KPromise<()>>,
}

impl TestCompletionGate {
    /// Create a completion gate and its matching store-side pause.
    fn new() -> (Self, PendingTestCompletion) {
        let (entered_tx, entered) = mpsc::channel();
        let (release, release_future) = promise();
        let gate = Self {
            entered,
            release: Some(release),
        };
        let pause = PendingTestCompletion {
            entered: entered_tx,
            release: release_future,
        };
        (gate, pause)
    }

    /// Wait for the operation to reach the pause, with the usual test timeout.
    fn wait_until_entered(&self) {
        self.entered
            .recv_timeout(TEST_WAIT_TIMEOUT)
            .expect("operation should reach its gated completion boundary");
    }

    /// Allow the paused operation to complete before awaiting its result or shutdown.
    fn release(self) {
        drop(self);
    }
}

impl Drop for TestCompletionGate {
    fn drop(&mut self) {
        if let Some(release) = self.release.take() {
            // A failed operation may already have dropped the receiver; cleanup must not panic.
            let _released = release.fulfil(());
        }
    }
}

struct RuntimeFixture<S> {
    local_member: MemberIdentity,
    runtime: Arc<ReplicationRuntime>,
    listener: Arc<ListenerStub>,
    store: Arc<S>,
    sqlite_owner: TestSqliteStore,
}

impl<S> Drop for RuntimeFixture<S> {
    fn drop(&mut self) {
        wait_for_test_reply(self.runtime.shutdown()).expect("test runtime should shut down");
        wait_for_test_future(self.sqlite_owner.close()).expect("runtime test store should close");
    }
}

/// State machine for failing one selected future read transaction.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum ReadTransactionFailure {
    /// Do not inject a read-transaction failure.
    #[default]
    Disabled,
    /// Wait for the next transaction which commits an activation.
    AfterNextActivationCommit,
    /// Wait for the next transaction which opens a distributing group.
    AfterNextOpeningCommit,
    /// Fail the next read transaction, then disable the injection.
    NextReadTransaction,
    /// Fail the activation handler's next read. The handler starts opening it in the same poll
    /// that completes the commit, so concurrent delivery reads on other threads cannot take it.
    NextActivationRead(std::thread::ThreadId),
}

/// One injected outcome for an exact update-payload lookup.
#[derive(Clone, Copy)]
enum ExactUpdateLoadFault {
    /// Return an access error for the selected update.
    StoreError,
    /// Report the selected update as absent.
    Missing,
}

/// One injected outcome for an exact public-key lookup.
enum ExactPublicKeyLoadFault {
    /// Return a store read error with the selected classification.
    StoreError(ErrorClassification),
    /// Return a record supplied by the test in place of the requested binding.
    ReplaceRecord(MemberPublicKeysRecord),
}

/// Select which successful underlying commit the test store should report as failed.
#[derive(Clone, Copy)]
enum CommitReplyFault {
    /// Fail immediately after the next successful commit.
    NextCommit(ErrorClassification),
    /// Fail after a successful commit that writes pending group work.
    PendingGroupCommit,
    /// Fail after a successful commit that activates accepted group work.
    Activation,
}

/// Controls the next commit for a selected distribution checkpoint.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum DistributionWrite {
    Creation,
    Acceptance,
    Activation,
    Opening,
}

/// Simulates an ambiguous commit with and without a successful underlying write.
#[derive(Clone, Copy)]
pub(super) enum DistributionCommitFault {
    Rollback,
    Committed {
        readback_failure: Option<ErrorClassification>,
    },
}

/// Tracks when a read-only update-ID scan is paused and writes must be rejected.
#[derive(Default)]
enum UpdateIdReadPause {
    /// All reads and writes proceed normally.
    #[default]
    Disabled,
    /// The next read-only update-ID scan owns this completion pause.
    Waiting(PendingTestCompletion),
    /// A scan holds its transaction at the pause. Overlapping writes report a test fault.
    Paused,
}

/// Clears an active update-ID scan pause when the wait completes or is cancelled.
struct UpdateIdReadPauseGuard<'a> {
    /// Holds the store controls for the duration of the active pause.
    control: &'a Mutex<FailingStoreControlState>,
}

impl Drop for UpdateIdReadPauseGuard<'_> {
    fn drop(&mut self) {
        FailingStoreTransaction::lock_control(self.control).update_id_read_pause =
            UpdateIdReadPause::Disabled;
    }
}

/// Shared failure controls consulted by the store and its delegated transactions.
#[derive(Default)]
struct FailingStoreControlState {
    /// This injects an error after staging the next group insert. The insert consumes the
    /// fault when attempted. It is absent when no insert fault is scheduled.
    group_insert_failure: Option<ErrorClassification>,
    fail_next_apply_dataset_row_patch: Option<DatasetId>,
    /// Selected exact update lookup and its one-shot injected outcome.
    exact_update_load_fault: Option<(UpdateId, ExactUpdateLoadFault)>,
    /// Supplies a one-shot failure when activating the next group.
    activation_failure: Option<ErrorClassification>,
    /// Fail the next cleanup after a decision has been removed within its transaction.
    inactive_group_cleanup_failure: Option<ErrorClassification>,
    /// A one-shot error to report after a matching underlying commit succeeds.
    commit_reply_fault: Option<CommitReplyFault>,
    /// A one-shot failure after staging a binding for the selected fingerprint.
    key_write_failure: Option<(KeyFingerprint, ErrorClassification)>,
    /// A one-shot replacement of the outcome of an exact public-key lookup.
    exact_public_key_load_fault: Option<ExactPublicKeyLoadFault>,
    /// Supplies a store error classification that the next fingerprint block-list lookup consumes.
    /// This is absent when no block-list lookup failure is scheduled.
    fingerprint_block_lookup_failure: Option<ErrorClassification>,
    /// Counts fingerprint block-list lookup attempts, including failed lookups.
    fingerprint_block_lookup_count: usize,
    read_transaction_failure: ReadTransactionFailure,
    /// Holds the injected post-activation read failure until the test releases it.
    activation_read_failure_release: Option<KFuture<()>>,
    fail_next_read_release: Option<ErrorClassification>,
    /// The next read-only lookup of this group takes the failure for its transaction's release.
    /// This is absent until a test schedules a failure or after a matching lookup takes it.
    group_read_release_failure: Option<(GroupId, ErrorClassification)>,
    read_release_count: usize,
    snapshot_scan_failures: VecDeque<ErrorClassification>,
    replication_update_load_failures: VecDeque<ErrorClassification>,
    /// Leave the next snapshot page pending until its caller drops it.
    suspend_next_snapshot_scan: bool,
    /// Leave the next update page pending until its caller drops it.
    suspend_next_replication_update_load: bool,
    replication_update_load_requests: Vec<ReplicationUpdateLoadRequest>,
    /// Optional deterministic replacement for all-groups reads in malformed-store tests.
    loaded_groups_override: Option<Vec<ReplicationGroupRecord>>,
    /// Report an absent record on the next lookup of this group.
    hide_next_group_lookup: Option<GroupId>,
    /// Records a scheduled or active read-only update-ID scan pause.
    update_id_read_pause: UpdateIdReadPause,
    /// Holds the next reliable delivery batch publication before it accesses the store.
    batch_publication_pause: Option<PendingTestCompletion>,
    /// Supplies a one-shot failure before promotion of the next batch.
    batch_publication_failure: Option<ErrorClassification>,
    /// Supplies a one-shot failure when discarding a batch.
    batch_discard_failure: Option<ErrorClassification>,
    /// Fails this one-based stage attempt and clears the fault.
    batch_stage_failure: Option<(usize, ErrorClassification)>,
    /// Records stage requests, including unsuccessful attempts, in submission order.
    batch_stage_requests: Vec<MessageId>,
    /// Applies to the next commit writing the selected distribution checkpoint.
    distribution_commit_fault: Option<(DistributionWrite, DistributionCommitFault)>,
    /// Fails one distribution lookup during local commit reconciliation.
    distribution_readback_failure: Option<ErrorClassification>,
}

/// Test-only store wrapper that can fail selected future writes while
/// delegating all stored state to the wrapped `SQLite` store.
pub(super) struct FailingStore<S> {
    inner: Arc<S>,
    /// Whether delegated read transactions should hide all local-private key records.
    hide_local_private_keys: bool,
    /// Failure injection shared with every delegated transaction.
    control: Arc<Mutex<FailingStoreControlState>>,
}

impl<S> FailingStore<S> {
    /// Acquire shared failure-injection state with the store's poison invariant.
    fn lock_control(
        control: &Mutex<FailingStoreControlState>,
    ) -> std::sync::MutexGuard<'_, FailingStoreControlState> {
        control
            .lock()
            .expect("failing store mutex must not be poisoned")
    }

    pub(super) fn new(inner: Arc<S>) -> Self {
        Self {
            inner,
            hide_local_private_keys: false,
            control: Arc::new(Mutex::new(FailingStoreControlState::default())),
        }
    }

    /// Pauses the next read-only update-ID scan and rejects writes while it waits.
    fn gate_next_update_id_read(&self) -> TestCompletionGate {
        let (gate, pause) = TestCompletionGate::new();
        let mut control = Self::lock_control(&self.control);
        assert!(matches!(
            control.update_id_read_pause,
            UpdateIdReadPause::Disabled
        ));
        control.update_id_read_pause = UpdateIdReadPause::Waiting(pause);
        gate
    }

    /// Pause the next delivery batch publication before the store publishes any messages.
    fn gate_next_batch_publication(&self) -> TestCompletionGate {
        let (gate, pause) = TestCompletionGate::new();
        let previous = Self::lock_control(&self.control)
            .batch_publication_pause
            .replace(pause);
        assert_matches!(previous, None);
        gate
    }

    /// Fail promotion of the next batch with the given classification.
    fn fail_next_batch_publication(&self, classification: ErrorClassification) {
        Self::lock_control(&self.control).batch_publication_failure = Some(classification);
    }

    /// Leave an unpublished batch on disk by failing discard.
    fn fail_next_batch_discard(&self, classification: ErrorClassification) {
        Self::lock_control(&self.control).batch_discard_failure = Some(classification);
    }

    /// Fail a selected stage write, counting from one.
    fn fail_batch_stage(&self, attempt: usize, classification: ErrorClassification) {
        Self::lock_control(&self.control).batch_stage_failure = Some((attempt, classification));
    }

    /// Return the message IDs submitted for staging.
    fn batch_stage_requests(&self) -> Vec<MessageId> {
        Self::lock_control(&self.control)
            .batch_stage_requests
            .clone()
    }

    /// Change the outcome reported by the selected checkpoint's next commit.
    pub(super) fn fault_distribution_commit(
        &self,
        checkpoint: DistributionWrite,
        fault: DistributionCommitFault,
    ) {
        Self::lock_control(&self.control).distribution_commit_fault = Some((checkpoint, fault));
    }

    /// Configure this wrapper to emulate an unsupported store that exposes an identity without
    /// its corresponding local-private key record.
    fn with_hidden_local_private_keys(mut self) -> Self {
        self.hide_local_private_keys = true;
        self
    }

    fn fail_next_apply_dataset_row_patch(&self, dataset_id: DatasetId) {
        Self::lock_control(&self.control).fail_next_apply_dataset_row_patch = Some(dataset_id);
    }

    /// Fail after staging the next group insert so the caller must roll back.
    fn fail_after_next_group_insert(&self, classification: ErrorClassification) {
        Self::lock_control(&self.control).group_insert_failure = Some(classification);
    }

    /// Make the next exact payload lookup for this update report no record.
    fn omit_next_exact_update_load_for(&self, update_id: UpdateId) {
        Self::lock_control(&self.control).exact_update_load_fault =
            Some((update_id, ExactUpdateLoadFault::Missing));
    }

    /// Make the next exact payload lookup for this update return an access error.
    fn fail_next_exact_update_load_for(&self, update_id: UpdateId) {
        Self::lock_control(&self.control).exact_update_load_fault =
            Some((update_id, ExactUpdateLoadFault::StoreError));
    }

    fn fail_after_next_pending_group_commit(&self) {
        Self::lock_control(&self.control).commit_reply_fault =
            Some(CommitReplyFault::PendingGroupCommit);
    }

    /// Report an error after the next accepted activation commits.
    fn fail_after_next_activation_commit(&self) {
        Self::lock_control(&self.control).commit_reply_fault = Some(CommitReplyFault::Activation);
    }

    /// Fail the next attempt to remove inactive group material.
    fn fail_next_inactive_group_cleanup(&self, classification: ErrorClassification) {
        Self::lock_control(&self.control).inactive_group_cleanup_failure = Some(classification);
    }

    /// Report a commit error even though the underlying write completed.
    fn fail_after_next_commit(&self) {
        self.fail_after_next_commit_with(STORE_UNKNOWN);
    }

    /// Report a classified store error after the next commit succeeds.
    fn fail_after_next_commit_with(&self, classification: ErrorClassification) {
        Self::lock_control(&self.control).commit_reply_fault =
            Some(CommitReplyFault::NextCommit(classification));
    }

    /// Fail the report or trust write after the selected candidate binding was staged.
    fn fail_key_write_after_binding(
        &self,
        fingerprint: KeyFingerprint,
        classification: ErrorClassification,
    ) {
        Self::lock_control(&self.control).key_write_failure = Some((fingerprint, classification));
    }

    /// Replace the outcome of the next exact public-key lookup with the supplied fault.
    fn fault_next_exact_public_key_load(&self, fault: ExactPublicKeyLoadFault) {
        Self::lock_control(&self.control).exact_public_key_load_fault = Some(fault);
    }

    fn fail_next_activate_replication_group(&self) {
        self.fail_next_activation_with(
            STORE_UNKNOWN
                .with_scope(ErrorScope::Transaction)
                .with_class(ErrorClass::ConcurrentAccess)
                .with_resolution(ErrorResolution::Retry),
        );
    }

    /// Fail the next group activation using the selected recovery classification.
    fn fail_next_activation_with(&self, classification: ErrorClassification) {
        Self::lock_control(&self.control).activation_failure = Some(classification);
    }

    /// Fail the next read transaction opened after this call.
    fn fail_next_read_transaction(&self) {
        Self::lock_control(&self.control).read_transaction_failure =
            ReadTransactionFailure::NextReadTransaction;
    }

    /// Fail the provider read transaction opened after the next activation commit.
    fn fail_activation_read_after_next_commit(&self) {
        Self::lock_control(&self.control).read_transaction_failure =
            ReadTransactionFailure::AfterNextActivationCommit;
    }

    /// Hold the next post-opening read failure so the test can inspect concurrent delivery.
    fn pause_opening_read_failure(&self) -> KPromise<()> {
        let (release, resume) = promise();
        let mut control = Self::lock_control(&self.control);
        control.read_transaction_failure = ReadTransactionFailure::AfterNextOpeningCommit;
        control.activation_read_failure_release = Some(resume);
        release
    }

    /// Fail the next explicit read-transaction release.
    fn fail_next_read_release(&self, classification: ErrorClassification) {
        Self::lock_control(&self.control).fail_next_read_release = Some(classification);
    }

    /// Fails release of the next read-only transaction that looks up the specified group.
    fn fail_next_group_read_release(&self, group_id: GroupId, classification: ErrorClassification) {
        Self::lock_control(&self.control).group_read_release_failure =
            Some((group_id, classification));
    }

    /// Fail the next fingerprint block-list lookup with the selected store classification.
    fn fail_next_fingerprint_block_lookup(&self, classification: ErrorClassification) {
        Self::lock_control(&self.control).fingerprint_block_lookup_failure = Some(classification);
    }

    /// Returns the number of fingerprint block-list lookups attempted so far.
    fn fingerprint_block_lookup_count(&self) -> usize {
        Self::lock_control(&self.control).fingerprint_block_lookup_count
    }

    /// Fail the next snapshot scan with the selected store classification.
    fn fail_next_snapshot_scan(&self, classification: ErrorClassification) {
        Self::lock_control(&self.control)
            .snapshot_scan_failures
            .push_back(classification);
    }

    /// Start the next snapshot page attempt without resolving its future.
    fn suspend_next_snapshot_scan(&self) {
        Self::lock_control(&self.control).suspend_next_snapshot_scan = true;
    }

    /// Suspend the next update page load inside incremental preparation.
    fn suspend_next_replication_update_load(&self) {
        Self::lock_control(&self.control).suspend_next_replication_update_load = true;
    }

    /// Fail the next replication-update range load with the selected classification.
    fn fail_next_replication_update_load(&self, classification: ErrorClassification) {
        Self::lock_control(&self.control)
            .replication_update_load_failures
            .push_back(classification);
    }

    /// Return every retained-history query observed by this wrapper.
    pub(super) fn replication_update_load_requests(&self) -> Vec<ReplicationUpdateLoadRequest> {
        Self::lock_control(&self.control)
            .replication_update_load_requests
            .clone()
    }

    /// Return the number of delegated read transactions explicitly released.
    fn read_release_count(&self) -> usize {
        Self::lock_control(&self.control).read_release_count
    }

    /// Return the supplied records from every delegated all-groups read.
    fn override_loaded_groups(&self, groups: Vec<ReplicationGroupRecord>) {
        Self::lock_control(&self.control).loaded_groups_override = Some(groups);
    }

    /// Hide one stored group from a targeted read while retaining its membership.
    fn hide_next_group_lookup(&self, group_id: GroupId) {
        Self::lock_control(&self.control).hide_next_group_lookup = Some(group_id);
    }
}

impl<S> ReplicationStore for FailingStore<S>
where
    S: ReplicationStore + 'static,
{
    fn local_member_identity(&self) -> BoxFuture<'_, Result<MemberIdentity, StoreError>> {
        self.inner.local_member_identity()
    }

    fn begin_transaction(
        &self,
    ) -> BoxFuture<'_, Result<Box<dyn ReplicationStoreTransaction>, StoreError>> {
        let inner = self.inner.clone();
        let control = self.control.clone();
        let hide_local_private_keys = self.hide_local_private_keys;
        async move {
            let read_paused = matches!(
                Self::lock_control(&control).update_id_read_pause,
                UpdateIdReadPause::Paused
            );
            if read_paused {
                let source = std::io::Error::other("write attempted while summary read is paused");
                return Err::<Box<dyn ReplicationStoreTransaction>, _>(source)
                    .boxed()
                    .context(STORE_EXTERNAL_UNCLASSIFIED_SNAFU);
            }
            let inner = inner.begin_transaction().await?;
            Ok(Box::new(FailingStoreTransaction {
                standalone_transaction_id: StoreTransactionId::new_random(),
                inner: Some(FailingStoreTransactionInner::Write(inner)),
                group_read_release_failure: None,
                control,
                hide_local_private_keys,
                provider_scan: None,
                wrote_pending_group_work: false,
                removed_pending_group_activation: false,
                distribution_write: None,
            }) as Box<dyn ReplicationStoreTransaction>)
        }
        .boxed()
    }

    fn begin_read_transaction(
        &self,
    ) -> BoxFuture<'_, Result<Box<dyn ReplicationStoreReadTransaction>, StoreError>> {
        let (should_fail, release) = {
            let mut failure = Self::lock_control(&self.control);
            let should_fail = match failure.read_transaction_failure {
                ReadTransactionFailure::NextReadTransaction => true,
                ReadTransactionFailure::NextActivationRead(thread) => {
                    thread == std::thread::current().id()
                }
                _ => false,
            };
            if should_fail {
                failure.read_transaction_failure = ReadTransactionFailure::Disabled;
                (true, failure.activation_read_failure_release.take())
            } else {
                (false, None)
            }
        };
        if should_fail {
            return async move {
                if let Some(release) = release {
                    release
                        .await
                        .expect("test should release the provider read");
                }
                let source =
                    std::io::Error::other("failing store intentionally failed read transaction");
                Err::<Box<dyn ReplicationStoreReadTransaction>, _>(source)
                    .boxed()
                    .context(STORE_EXTERNAL_UNCLASSIFIED_SNAFU)
            }
            .boxed();
        }
        let inner = self.inner.clone();
        let control = self.control.clone();
        let hide_local_private_keys = self.hide_local_private_keys;
        async move {
            let inner = inner.begin_read_transaction().await?;
            Ok(Box::new(FailingStoreTransaction {
                standalone_transaction_id: StoreTransactionId::new_random(),
                inner: Some(FailingStoreTransactionInner::Read(inner)),
                group_read_release_failure: None,
                hide_local_private_keys,
                control,
                provider_scan: None,
                wrote_pending_group_work: false,
                removed_pending_group_activation: false,
                distribution_write: None,
            }) as Box<dyn ReplicationStoreReadTransaction>)
        }
        .boxed()
    }
}

impl<S> ReliableDeliveryStore for FailingStore<S>
where
    S: ReplicationStore + 'static,
{
    fn begin_read_session(
        &self,
    ) -> BoxFuture<'_, Result<Box<dyn ReliableDeliveryReadSession>, StoreError>> {
        self.inner.begin_read_session()
    }

    fn load_reliable_delivery_work(
        &self,
        message_id: MessageId,
    ) -> BoxFuture<'_, Result<Option<StoredReliableDeliveryWork>, StoreError>> {
        self.inner.load_reliable_delivery_work(message_id)
    }

    fn store_reliable_delivery_work(
        &self,
        work: StoredReliableDeliveryWork,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        self.inner.store_reliable_delivery_work(work)
    }

    fn remove_reliable_delivery_work(
        &self,
        message_id: MessageId,
    ) -> BoxFuture<'_, Result<bool, StoreError>> {
        self.inner.remove_reliable_delivery_work(message_id)
    }

    fn stage_reliable_delivery_work(
        &self,
        batch: ReliableDeliveryBatchId,
        work: StoredReliableDeliveryWork,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        let failure = {
            let mut control = Self::lock_control(&self.control);
            control.batch_stage_requests.push(work.metadata.message_id);
            if control
                .batch_stage_failure
                .is_some_and(|(attempt, _)| attempt == control.batch_stage_requests.len())
            {
                control
                    .batch_stage_failure
                    .take()
                    .map(|(_, classification)| classification)
            } else {
                None
            }
        };
        if let Some(classification) = failure {
            let source = std::io::Error::other("injected staged write failure");
            futures_util::future::ready(Err(StoreError::new(classification, source))).boxed()
        } else {
            self.inner.stage_reliable_delivery_work(batch, work)
        }
    }

    fn publish_reliable_delivery_batch(
        &self,
        batch: ReliableDeliveryBatchId,
        expected_count: u64,
    ) -> BoxFuture<'_, Result<(), ReliableDeliveryPublishError>> {
        async move {
            let (pause, failure) = {
                let mut control = Self::lock_control(&self.control);
                (
                    control.batch_publication_pause.take(),
                    control.batch_publication_failure.take(),
                )
            };
            if let Some(pause) = pause {
                let _entered = pause.entered.send(());
                pause
                    .release
                    .await
                    .expect("test should release the publication pause");
            }
            if let Some(classification) = failure {
                let source = std::io::Error::other("injected batch publication failure");
                Err(ReliableDeliveryPublishError::NotCommitted {
                    source: StoreError::new(classification, source),
                    location: snafu::location!(),
                })
            } else {
                self.inner
                    .publish_reliable_delivery_batch(batch, expected_count)
                    .await
            }
        }
        .boxed()
    }

    fn discard_reliable_delivery_batch(
        &self,
        batch: ReliableDeliveryBatchId,
    ) -> BoxFuture<'_, Result<u64, StoreError>> {
        let failure = Self::lock_control(&self.control)
            .batch_discard_failure
            .take();
        if let Some(classification) = failure {
            let source = std::io::Error::other("injected batch discard failure");
            futures_util::future::ready(Err(StoreError::new(classification, source))).boxed()
        } else {
            self.inner.discard_reliable_delivery_batch(batch)
        }
    }

    fn discard_all_unpublished_reliable_delivery_work(
        &self,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        self.inner.discard_all_unpublished_reliable_delivery_work()
    }
}

/// Actual store transaction kind retained by the shared failure-injection wrapper.
enum FailingStoreTransactionInner {
    /// Read-only transaction returned by `begin_read_transaction`.
    Read(Box<dyn ReplicationStoreReadTransaction>),
    /// Read-write transaction returned by `begin_transaction`.
    Write(Box<dyn ReplicationStoreTransaction>),
}

impl FailingStoreTransactionInner {
    /// Return the contained write transaction.
    fn write_mut(&mut self) -> &mut dyn ReplicationStoreTransaction {
        match self {
            Self::Write(transaction) => transaction.as_mut(),
            Self::Read(_) => panic!("a read-only transaction cannot perform delegated writes"),
        }
    }

    /// Consume and return the contained write transaction.
    fn into_write(self) -> Box<dyn ReplicationStoreTransaction> {
        match self {
            Self::Write(transaction) => transaction,
            Self::Read(_) => panic!("a read-only transaction cannot complete as a write"),
        }
    }

    /// Release either transaction kind using its matching terminal operation.
    fn release(self) -> BoxFuture<'static, Result<(), StoreError>> {
        match self {
            Self::Read(transaction) => transaction.release(),
            Self::Write(transaction) => transaction.rollback(),
        }
    }
}

impl std::ops::Deref for FailingStoreTransactionInner {
    type Target = dyn ReplicationStoreReadTransaction;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Read(transaction) => transaction.as_ref(),
            Self::Write(transaction) => transaction.as_ref(),
        }
    }
}

impl std::ops::DerefMut for FailingStoreTransactionInner {
    fn deref_mut(&mut self) -> &mut Self::Target {
        match self {
            Self::Read(transaction) => transaction.as_mut(),
            Self::Write(transaction) => transaction.as_mut(),
        }
    }
}

/// Read or write transaction wrapper sharing the store's failure controls.
struct FailingStoreTransaction {
    /// Identity for tests without an underlying transaction.
    standalone_transaction_id: StoreTransactionId,
    /// Actual store transaction, absent only in deterministic provider unit tests.
    inner: Option<FailingStoreTransactionInner>,
    /// A matching group lookup sets this failure for release. It is absent for other transactions.
    group_read_release_failure: Option<ErrorClassification>,
    /// Whether this transaction emulates an absent local-private key record.
    hide_local_private_keys: bool,
    /// Failure injection shared with the wrapping store.
    control: Arc<Mutex<FailingStoreControlState>>,
    /// Optional deterministic scan behaviour for replacement-provider tests.
    provider_scan: Option<ProviderTestScanBehaviour>,
    /// Whether this transaction wrote pending group work before committing.
    wrote_pending_group_work: bool,
    /// Whether this transaction removed a pending activation before committing.
    removed_pending_group_activation: bool,
    /// Records a distribution checkpoint written by this transaction.
    distribution_write: Option<DistributionWrite>,
}

impl FailingStoreTransaction {
    /// Consume the configured failure when a write reaches the selected fingerprint.
    fn take_key_write_failure(&self, fingerprint: KeyFingerprint) -> Option<StoreError> {
        let mut control = Self::lock_control(&self.control);
        if let Some((target, classification)) = control.key_write_failure
            && target == fingerprint
            && matches!(self.inner, Some(FailingStoreTransactionInner::Write(_)))
        {
            control.key_write_failure = None;
            Some(StoreError::new(
                classification,
                std::io::Error::other("injected key write failure"),
            ))
        } else {
            None
        }
    }

    /// Acquire shared failure-injection state with the transaction's poison invariant.
    fn lock_control(
        control: &Mutex<FailingStoreControlState>,
    ) -> std::sync::MutexGuard<'_, FailingStoreControlState> {
        control
            .lock()
            .expect("failing store mutex must not be poisoned")
    }

    /// Return the delegated write transaction; read wrappers never use this path.
    fn write_transaction(&mut self) -> &mut dyn ReplicationStoreTransaction {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated writes")
            .write_mut()
    }

    /// Consume the delegated write transaction; read wrappers never use this path.
    fn into_write_transaction(self) -> Box<dyn ReplicationStoreTransaction> {
        self.inner
            .expect("failing store transaction must remain open until completion")
            .into_write()
    }
}

impl ReplicationStoreReadTransaction for FailingStoreTransaction {
    fn transaction_id(&self) -> StoreTransactionId {
        self.inner
            .as_ref()
            .map_or(self.standalone_transaction_id, |inner| {
                inner.transaction_id()
            })
    }

    fn load_replication_group<'a>(
        &'a mut self,
        group_id: &'a GroupId,
    ) -> BoxFuture<'a, Result<Option<ReplicationGroupRecord>, StoreError>> {
        {
            let mut control = Self::lock_control(&self.control);
            if control.hide_next_group_lookup.as_ref() == Some(group_id) {
                control.hide_next_group_lookup = None;
                return futures_util::future::ready(Ok(None)).boxed();
            }
            if let Some((target, classification)) = control.group_read_release_failure
                && target == *group_id
                && matches!(self.inner, Some(FailingStoreTransactionInner::Read(_)))
            {
                self.group_read_release_failure = Some(classification);
                control.group_read_release_failure = None;
            }
        }
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_replication_group(group_id)
    }

    fn load_replication_groups_into<'call, 'predicate: 'call>(
        &'call mut self,
        cursor: &'call mut PageCursor<ReplicationGroupPredicate<'predicate>>,
        batch: &'call mut dyn PageBatch<Input = OwnedPageBatchInput<ReplicationGroupRecord>, Metadata = ()>,
    ) -> BoxFuture<'call, Result<(), PageError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_replication_groups_into(cursor, batch)
    }

    fn load_replication_groups(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<ReplicationGroupRecord>, StoreError>> {
        let groups = Self::lock_control(&self.control)
            .loaded_groups_override
            .clone();
        if let Some(groups) = groups {
            return futures_util::future::ready(Ok(groups)).boxed();
        }
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_replication_groups()
    }

    fn load_writable_replication_group_versions_into<'a>(
        &'a mut self,
        cursor: &'a mut PageCursor<()>,
        batch: &'a mut dyn PageBatch<
            Input = OwnedPageBatchInput<WritableReplicationGroupVersionRecord>,
            Metadata = (),
        >,
    ) -> BoxFuture<'a, Result<(), PageError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_writable_replication_group_versions_into(cursor, batch)
    }

    fn load_writable_replication_group_versions(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<WritableReplicationGroupVersionRecord>, StoreError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_writable_replication_group_versions()
    }

    fn load_replication_groups_for_ids<'a>(
        &'a mut self,
        group_ids: &'a HashSet<GroupId>,
    ) -> BoxFuture<'a, Result<Vec<ReplicationGroupRecord>, StoreError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_replication_groups_for_ids(group_ids)
    }

    fn load_group_dataset_schema<'a>(
        &'a mut self,
        group_id: &'a GroupId,
        dataset_id: &'a DatasetId,
    ) -> BoxFuture<'a, Result<Option<SchemaSource>, StoreError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_group_dataset_schema(group_id, dataset_id)
    }

    fn load_local_member_identity(
        &mut self,
    ) -> BoxFuture<'_, Result<Option<MemberIdentity>, StoreError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_local_member_identity()
    }

    fn load_local_member_private_keys<'a>(
        &'a mut self,
        member_id: &'a MemberIdentity,
    ) -> BoxFuture<'a, Result<Option<LocalMemberPrivateKeysRecord>, StoreError>> {
        if self.hide_local_private_keys {
            return futures_util::future::ready(Ok(None)).boxed();
        }
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_local_member_private_keys(member_id)
    }

    fn load_member_public_keys<'a>(
        &'a mut self,
        key_id: &'a MemberKeyId,
    ) -> BoxFuture<'a, Result<Option<MemberPublicKeysRecord>, StoreError>> {
        let fault = Self::lock_control(&self.control)
            .exact_public_key_load_fault
            .take();
        if let Some(fault) = fault {
            let result = match fault {
                ExactPublicKeyLoadFault::StoreError(classification) => Err(StoreError::new(
                    classification,
                    std::io::Error::other("injected exact public-key load failure"),
                )),
                ExactPublicKeyLoadFault::ReplaceRecord(record) => Ok(Some(record)),
            };
            return futures_util::future::ready(result).boxed();
        }
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_member_public_keys(key_id)
    }

    fn load_member_public_key_ids_into<'a>(
        &'a mut self,
        cursor: &'a mut PageCursor<()>,
        batch: &'a mut dyn PageBatch<Input = OwnedPageBatchInput<MemberKeyId>, Metadata = ()>,
    ) -> BoxFuture<'a, Result<(), PageError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_member_public_key_ids_into(cursor, batch)
    }

    fn load_member_public_key_ids(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<MemberKeyId>, StoreError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_member_public_key_ids()
    }

    fn load_member_public_keys_into<'call, 'predicate: 'call>(
        &'call mut self,
        cursor: &'call mut PageCursor<MemberPublicKeyPredicate<'predicate>>,
        batch: &'call mut dyn PageBatch<Input = OwnedPageBatchInput<MemberPublicKeysRecord>, Metadata = ()>,
    ) -> BoxFuture<'call, Result<(), PageError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_member_public_keys_into(cursor, batch)
    }

    fn load_member_public_keys_for_member<'a>(
        &'a mut self,
        member_id: &'a MemberIdentity,
    ) -> BoxFuture<'a, Result<Vec<MemberPublicKeysRecord>, StoreError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_member_public_keys_for_member(member_id)
    }

    fn load_member_public_keys_for_fingerprint<'a>(
        &'a mut self,
        fingerprint: &'a KeyFingerprint,
    ) -> BoxFuture<'a, Result<Vec<MemberPublicKeysRecord>, StoreError>> {
        if let Some(error) = self.take_key_write_failure(*fingerprint) {
            return futures_util::future::ready(Err(error)).boxed();
        }
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_member_public_keys_for_fingerprint(fingerprint)
    }

    fn load_member_key_trust_evidence_into<'call, 'predicate: 'call>(
        &'call mut self,
        cursor: &'call mut PageCursor<&'predicate MemberKeyId>,
        batch: &'call mut dyn PageBatch<
            Input = OwnedPageBatchInput<MemberKeyTrustEvidenceKind>,
            Metadata = (),
        >,
    ) -> BoxFuture<'call, Result<(), PageError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_member_key_trust_evidence_into(cursor, batch)
    }

    fn load_member_key_trust_evidence<'a>(
        &'a mut self,
        key_id: &'a MemberKeyId,
    ) -> BoxFuture<'a, Result<MemberKeyTrustEvidenceSet, StoreError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_member_key_trust_evidence(key_id)
    }

    fn is_key_fingerprint_blocked<'a>(
        &'a mut self,
        fingerprint: &'a KeyFingerprint,
    ) -> BoxFuture<'a, Result<bool, StoreError>> {
        let failure = {
            let mut control = Self::lock_control(&self.control);
            control.fingerprint_block_lookup_count += 1;
            control.fingerprint_block_lookup_failure.take()
        };
        if let Some(classification) = failure {
            let source = std::io::Error::other("failing store intentionally failed block lookup");
            let result = Err(StoreError::new(classification, source));
            futures_util::future::ready(result).boxed()
        } else {
            self.inner
                .as_mut()
                .expect("failing store transaction must remain open during delegated reads")
                .is_key_fingerprint_blocked(fingerprint)
        }
    }

    fn load_dataset_rows_into<'call, 'query: 'call>(
        &'call mut self,
        cursor: &'call mut PageCursor<RequestedDatasetRowsQuery<'query>>,
        batch: &'call mut RequestedDatasetRowPageBatch,
    ) -> BoxFuture<'call, Result<(), PageError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_dataset_rows_into(cursor, batch)
    }

    fn load_replication_update<'a>(
        &'a mut self,
        group_id: &'a GroupId,
        update_id: UpdateId,
    ) -> BoxFuture<'a, Result<Option<ReplicationUpdateRecord>, StoreError>> {
        let fault = {
            let mut control = Self::lock_control(&self.control);
            if control
                .exact_update_load_fault
                .is_some_and(|(selected_id, _)| selected_id == update_id)
            {
                control
                    .exact_update_load_fault
                    .take()
                    .map(|(_, fault)| fault)
            } else {
                None
            }
        };
        match fault {
            Some(ExactUpdateLoadFault::Missing) => futures_util::future::ready(Ok(None)).boxed(),
            Some(ExactUpdateLoadFault::StoreError) => {
                let source = std::io::Error::other("failing store rejected an exact update lookup");
                futures_util::future::ready(Err(StoreError::new(STORE_UNKNOWN, source))).boxed()
            }
            None => self
                .inner
                .as_mut()
                .expect("failing store transaction must remain open during delegated reads")
                .load_replication_update(group_id, update_id),
        }
    }

    fn load_replication_updates_into<'call, 'query: 'call>(
        &'call mut self,
        cursor: &'call mut PageCursor<ReplicationUpdatesQuery<'query>>,
        batch: &'call mut dyn PageBatch<Input = ReplicationUpdatePageInput, Metadata = ()>,
    ) -> BoxFuture<'call, Result<(), PageError>> {
        let transaction_id = self.transaction_id();
        let (suspend, has_injected_failure) = {
            let mut control = Self::lock_control(&self.control);
            control
                .replication_update_load_requests
                .push(ReplicationUpdateLoadRequest {
                    transaction_id,
                    group_id: cursor.params().group_id(),
                    filter: cursor.params().filter(),
                    limit: batch.page_limit().into_option(),
                });
            (
                std::mem::take(&mut control.suspend_next_replication_update_load),
                !control.replication_update_load_failures.is_empty(),
            )
        };
        if suspend {
            std::future::pending().boxed()
        } else if has_injected_failure {
            let result = execute_injected_sqlite_update_page_failure(
                transaction_id,
                cursor,
                batch,
                &self.control,
            );
            futures_util::future::ready(result).boxed()
        } else {
            self.inner
                .as_mut()
                .expect("failing store transaction must remain open during delegated reads")
                .load_replication_updates_into(cursor, batch)
        }
    }

    fn load_replication_update_ids_into<'call, 'query: 'call>(
        &'call mut self,
        cursor: &'call mut PageCursor<ReplicationUpdatesQuery<'query>>,
        batch: &'call mut dyn PageBatch<Input = OwnedPageBatchInput<UpdateId>, Metadata = ()>,
    ) -> BoxFuture<'call, Result<(), PageError>> {
        async move {
            let pause = if matches!(self.inner, Some(FailingStoreTransactionInner::Read(_))) {
                let mut control = Self::lock_control(&self.control);
                match std::mem::replace(
                    &mut control.update_id_read_pause,
                    UpdateIdReadPause::Paused,
                ) {
                    UpdateIdReadPause::Waiting(pause) => Some(pause),
                    state => {
                        control.update_id_read_pause = state;
                        None
                    }
                }
            } else {
                None
            };
            if let Some(pause) = pause {
                let _guard = UpdateIdReadPauseGuard {
                    control: &self.control,
                };
                let _entered = pause.entered.send(());
                pause
                    .release
                    .await
                    .expect("test should release the read pause");
            }
            self.inner
                .as_mut()
                .expect("failing store transaction must remain open during delegated reads")
                .load_replication_update_ids_into(cursor, batch)
                .await
        }
        .boxed()
    }

    fn scan_dataset_rows_into<'call, 'query: 'call>(
        &'call mut self,
        cursor: &'call mut PageCursor<DatasetRowsQuery<'query>>,
        batch: &'call mut DatasetRowPageBatch,
    ) -> BoxFuture<'call, Result<(), PageError>> {
        let transaction_id = self.transaction_id();
        if self.provider_scan.is_none() {
            let (suspend, has_injected_failure) = {
                let mut control = Self::lock_control(&self.control);
                (
                    std::mem::take(&mut control.suspend_next_snapshot_scan),
                    !control.snapshot_scan_failures.is_empty(),
                )
            };
            if suspend {
                return async move {
                    let _page = cursor
                        .begin_page::<SqliteTextPageContinuation, _>(transaction_id, batch)?;
                    std::future::pending().await
                }
                .boxed();
            }
            if has_injected_failure {
                let result = execute_injected_sqlite_row_scan_failure(
                    transaction_id,
                    cursor,
                    batch,
                    &self.control,
                );
                return futures_util::future::ready(result).boxed();
            }
            return self
                .inner
                .as_mut()
                .expect("failing store transaction must remain open during delegated reads")
                .scan_dataset_rows_into(cursor, batch);
        }

        let result = execute_provider_test_row_scan(
            transaction_id,
            cursor,
            batch,
            self.provider_scan
                .as_mut()
                .expect("provider scan presence was checked"),
        );
        futures_util::future::ready(result).boxed()
    }

    fn scan_dataset_row_transitions_into<'call, 'query: 'call>(
        &'call mut self,
        cursor: &'call mut PageCursor<DatasetRowTransitionQuery<'query>>,
        batch: &'call mut DatasetRowTransitionPageBatch,
    ) -> BoxFuture<'call, Result<(), PageError>> {
        if self.provider_scan.is_none() {
            return self
                .inner
                .as_mut()
                .expect("failing store transaction must remain open during delegated reads")
                .scan_dataset_row_transitions_into(cursor, batch);
        }

        let transaction_id = self.transaction_id();
        let result = execute_provider_test_transition_scan(
            transaction_id,
            cursor,
            batch,
            self.provider_scan
                .as_mut()
                .expect("provider scan presence was checked"),
        );
        futures_util::future::ready(result).boxed()
    }

    fn load_pending_group_decisions_into<'a>(
        &'a mut self,
        cursor: &'a mut PageCursor<()>,
        batch: &'a mut dyn PageBatch<
            Input = OwnedPageBatchInput<PendingGroupDecisionRecord>,
            Metadata = (),
        >,
    ) -> BoxFuture<'a, Result<(), PageError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_pending_group_decisions_into(cursor, batch)
    }

    fn load_pending_group_decisions(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<PendingGroupDecisionRecord>, StoreError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_pending_group_decisions()
    }

    fn load_pending_group_decision<'a>(
        &'a mut self,
        group_id: &'a GroupId,
    ) -> BoxFuture<'a, Result<Option<PendingGroupDecisionRecord>, StoreError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_pending_group_decision(group_id)
    }

    fn load_pending_group_activations_into<'a>(
        &'a mut self,
        cursor: &'a mut PageCursor<()>,
        batch: &'a mut dyn PageBatch<
            Input = OwnedPageBatchInput<PendingGroupActivationRecord>,
            Metadata = (),
        >,
    ) -> BoxFuture<'a, Result<(), PageError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_pending_group_activations_into(cursor, batch)
    }

    fn load_pending_group_activations(
        &mut self,
    ) -> BoxFuture<'_, Result<Vec<PendingGroupActivationRecord>, StoreError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_pending_group_activations()
    }

    fn load_pending_group_activation<'a>(
        &'a mut self,
        group_id: &'a GroupId,
    ) -> BoxFuture<'a, Result<Option<PendingGroupActivationRecord>, StoreError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_pending_group_activation(group_id)
    }

    fn load_replication_group_material<'a>(
        &'a mut self,
        group_id: &'a GroupId,
    ) -> BoxFuture<'a, Result<Option<ReplicationGroupMaterialRecord>, StoreError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_replication_group_material(group_id)
    }

    fn load_pending_group_distributions_into<'a>(
        &'a mut self,
        cursor: &'a mut PageCursor<()>,
        batch: &'a mut dyn PageBatch<Input = OwnedPageBatchInput<PendingGroupDistribution>, Metadata = ()>,
    ) -> BoxFuture<'a, Result<(), PageError>> {
        self.inner
            .as_mut()
            .expect("failing store transaction must remain open during delegated reads")
            .load_pending_group_distributions_into(cursor, batch)
    }

    fn load_pending_group_distribution<'a>(
        &'a mut self,
        group_id: &'a GroupId,
    ) -> BoxFuture<'a, Result<Option<PendingGroupDistribution>, StoreError>> {
        let failure = Self::lock_control(&self.control)
            .distribution_readback_failure
            .take();
        if let Some(classification) = failure {
            let source = std::io::Error::other("injected distribution readback failure");
            futures_util::future::ready(Err(StoreError::new(classification, source))).boxed()
        } else {
            self.inner
                .as_mut()
                .expect("failing store transaction must remain open during delegated reads")
                .load_pending_group_distribution(group_id)
        }
    }

    fn release(self: Box<Self>) -> BoxFuture<'static, Result<(), StoreError>> {
        let Self {
            inner,
            control,
            provider_scan,
            group_read_release_failure,
            ..
        } = *self;
        if let Some(provider_scan) = provider_scan {
            let mut state = provider_scan
                .state
                .lock()
                .expect("provider transaction state mutex must not be poisoned");
            state.release_count += 1;
            return futures_util::future::ready(state.release_error.take().map_or(Ok(()), Err))
                .boxed();
        }
        let release_failure = {
            let mut control = Self::lock_control(&control);
            control.read_release_count += 1;
            group_read_release_failure.or_else(|| control.fail_next_read_release.take())
        };
        if let Some(classification) = release_failure {
            let source = std::io::Error::other(
                "failing store intentionally failed read transaction release",
            );
            let result = Err(StoreError::new(classification, source));
            return futures_util::future::ready(result).boxed();
        }
        inner
            .expect("failing store transaction must remain open until release")
            .release()
    }
}

impl ReplicationStoreTransaction for FailingStoreTransaction {
    fn insert_replication_group(
        &mut self,
        group: ReplicationGroupRecord,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        let failure = Self::lock_control(&self.control)
            .group_insert_failure
            .take();
        let insert = self.write_transaction().insert_replication_group(group);
        async move {
            insert.await?;
            if let Some(classification) = failure {
                let source = std::io::Error::other("failing store reported a group insert failure");
                Err(StoreError::new(classification, source))
            } else {
                Ok(())
            }
        }
        .boxed()
    }

    fn ensure_replication_group_material(
        &mut self,
        material: ReplicationGroupMaterialRecord,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        self.write_transaction()
            .ensure_replication_group_material(material)
    }

    fn activate_replication_group(
        &mut self,
        group_id: GroupId,
        version_vector: VersionVector,
        mode: GroupActivationMode,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        let failure = Self::lock_control(&self.control).activation_failure.take();
        if let Some(classification) = failure {
            return async move {
                let source =
                    std::io::Error::other("failing store intentionally rejected group activation");
                Err(StoreError::new(classification, source))
            }
            .boxed();
        }
        self.write_transaction()
            .activate_replication_group(group_id, version_vector, mode)
    }

    fn ensure_local_member_private_keys(
        &mut self,
        record: LocalMemberPrivateKeysRecord,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        self.write_transaction()
            .ensure_local_member_private_keys(record)
    }

    fn ensure_member_public_keys(
        &mut self,
        record: MemberPublicKeysRecord,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        self.write_transaction().ensure_member_public_keys(record)
    }

    fn ensure_member_key_trust_evidence(
        &mut self,
        record: MemberKeyTrustEvidenceRecord,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        if let Some(error) = self.take_key_write_failure(record.key_id.fingerprint) {
            return futures_util::future::ready(Err(error)).boxed();
        }
        self.write_transaction()
            .ensure_member_key_trust_evidence(record)
    }

    fn ensure_blocked_key_fingerprint(
        &mut self,
        fingerprint: KeyFingerprint,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        self.write_transaction()
            .ensure_blocked_key_fingerprint(fingerprint)
    }

    fn update_replication_group_version_vector<'a>(
        &'a mut self,
        group_id: &'a GroupId,
        version_vector: VersionVector,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        self.write_transaction()
            .update_replication_group_version_vector(group_id, version_vector)
    }

    fn update_replication_group_lifecycle<'a>(
        &'a mut self,
        group_id: &'a GroupId,
        lifecycle: ReplicationGroupLifecycle,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        self.write_transaction()
            .update_replication_group_lifecycle(group_id, lifecycle)
    }

    fn apply_dataset_row_patch<'a>(
        &'a mut self,
        dataset: GroupDatasetSchemaRef<'a>,
        patch: &'a DatasetRowStatePatch,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        let control = self.control.clone();
        async move {
            let should_fail = {
                let mut control = Self::lock_control(&control);
                if control.fail_next_apply_dataset_row_patch.as_ref() == Some(&patch.dataset_id) {
                    control.fail_next_apply_dataset_row_patch = None;
                    true
                } else {
                    false
                }
            };
            if should_fail {
                self.inner
                    .take()
                    .expect("failing store transaction must remain open during rollback")
                    .into_write()
                    .rollback()
                    .await?;
                let source = std::io::Error::other(format!(
                    "failing store intentionally failed dataset row patch apply for '{}'",
                    patch.dataset_id
                ));
                return Err::<(), _>(source)
                    .boxed()
                    .context(STORE_EXTERNAL_UNCLASSIFIED_SNAFU);
            }
            self.write_transaction()
                .apply_dataset_row_patch(dataset, patch)
                .await
        }
        .boxed()
    }

    fn append_replication_update(
        &mut self,
        update: ReplicationUpdateRecord,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        self.write_transaction().append_replication_update(update)
    }

    fn mark_replication_update_applied<'a>(
        &'a mut self,
        group_id: &'a GroupId,
        update_id: UpdateId,
    ) -> BoxFuture<'a, Result<(), StoreError>> {
        self.write_transaction()
            .mark_replication_update_applied(group_id, update_id)
    }

    fn upsert_pending_group_decision(
        &mut self,
        record: PendingGroupDecisionRecord,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        self.wrote_pending_group_work = true;
        self.write_transaction()
            .upsert_pending_group_decision(record)
    }

    fn remove_pending_group_decision(
        &mut self,
        key: PendingGroupWorkKey,
    ) -> BoxFuture<'_, Result<bool, StoreError>> {
        self.write_transaction().remove_pending_group_decision(key)
    }

    fn upsert_pending_group_activation(
        &mut self,
        record: PendingGroupActivationRecord,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        self.wrote_pending_group_work = true;
        if matches!(record, PendingGroupActivationRecord::MigrationProposal(_)) {
            self.distribution_write = Some(DistributionWrite::Acceptance);
        }
        self.write_transaction()
            .upsert_pending_group_activation(record)
    }

    fn remove_pending_group_activation(
        &mut self,
        key: PendingGroupWorkKey,
    ) -> BoxFuture<'_, Result<bool, StoreError>> {
        self.removed_pending_group_activation = true;
        if matches!(key, PendingGroupWorkKey::MigrationProposal { .. }) {
            self.distribution_write = Some(DistributionWrite::Activation);
        }
        self.write_transaction()
            .remove_pending_group_activation(key)
    }

    fn insert_pending_group_creation_distribution(
        &mut self,
        invitation: GroupInvitation,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        self.wrote_pending_group_work = true;
        self.distribution_write = Some(DistributionWrite::Creation);
        self.write_transaction()
            .insert_pending_group_creation_distribution(invitation)
    }

    fn promote_pending_group_replacement_distribution(
        &mut self,
        key: PendingGroupWorkKey,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        self.wrote_pending_group_work = true;
        self.distribution_write = Some(DistributionWrite::Activation);
        self.write_transaction()
            .promote_pending_group_replacement_distribution(key)
    }

    fn complete_pending_group_distribution(
        &mut self,
        key: PendingGroupWorkKey,
    ) -> BoxFuture<'_, Result<(), StoreError>> {
        self.wrote_pending_group_work = true;
        self.distribution_write = Some(DistributionWrite::Opening);
        self.write_transaction()
            .complete_pending_group_distribution(key)
    }

    fn remove_inactive_replication_group_material(
        &mut self,
        group_id: GroupId,
    ) -> BoxFuture<'_, Result<bool, StoreError>> {
        let failure = Self::lock_control(&self.control)
            .inactive_group_cleanup_failure
            .take();
        async move {
            if let Some(classification) = failure {
                let source = std::io::Error::other("failing store rejected inactive group cleanup");
                Err(StoreError::new(classification, source))
            } else {
                self.write_transaction()
                    .remove_inactive_replication_group_material(group_id)
                    .await
            }
        }
        .boxed()
    }

    fn commit(self: Box<Self>) -> BoxFuture<'static, Result<(), StoreError>> {
        let Self {
            inner,
            control,
            wrote_pending_group_work,
            removed_pending_group_activation,
            distribution_write,
            ..
        } = *self;
        async move {
            let distribution_fault = {
                let mut control = Self::lock_control(&control);
                if control
                    .distribution_commit_fault
                    .is_some_and(|(checkpoint, _)| Some(checkpoint) == distribution_write)
                {
                    control
                        .distribution_commit_fault
                        .take()
                        .map(|(_, fault)| fault)
                } else {
                    None
                }
            };
            let transaction = inner
                .expect("failing store transaction must remain open until commit")
                .into_write();
            if matches!(distribution_fault, Some(DistributionCommitFault::Rollback)) {
                transaction.rollback().await?;
            } else {
                transaction.commit().await?;
            }
            if let Some(distribution_fault) = distribution_fault {
                if let DistributionCommitFault::Committed { readback_failure } = distribution_fault
                {
                    Self::lock_control(&control).distribution_readback_failure = readback_failure;
                }
                let classification = STORE_UNKNOWN
                    .with_scope(ErrorScope::Transaction)
                    .with_resolution(ErrorResolution::Retry);
                let source = std::io::Error::other("injected distribution commit failure");
                return Err(StoreError::new(classification, source));
            }
            let failure = {
                let mut control = Self::lock_control(&control);
                let ready_to_fail_read = match control.read_transaction_failure {
                    ReadTransactionFailure::AfterNextActivationCommit => {
                        removed_pending_group_activation
                    }
                    ReadTransactionFailure::AfterNextOpeningCommit => {
                        distribution_write == Some(DistributionWrite::Opening)
                    }
                    _ => false,
                };
                if ready_to_fail_read {
                    control.read_transaction_failure =
                        ReadTransactionFailure::NextActivationRead(std::thread::current().id());
                }
                let failure = match control.commit_reply_fault {
                    Some(CommitReplyFault::NextCommit(classification)) => Some(classification),
                    Some(CommitReplyFault::PendingGroupCommit) if wrote_pending_group_work => {
                        Some(STORE_UNKNOWN)
                    }
                    Some(CommitReplyFault::Activation) if removed_pending_group_activation => {
                        Some(STORE_UNKNOWN)
                    }
                    _ => None,
                };
                if failure.is_some() {
                    control.commit_reply_fault = None;
                }
                failure
            };
            if let Some(classification) = failure {
                let source = std::io::Error::other(
                    "failing store intentionally reported an error after committing",
                );
                return Err(StoreError::new(classification, source));
            }
            Ok(())
        }
        .boxed()
    }

    fn rollback(self: Box<Self>) -> BoxFuture<'static, Result<(), StoreError>> {
        (*self).into_write_transaction().rollback()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct CapturedDataChange {
    rows: Vec<CapturedRowChange>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum CapturedRowChange {
    Upsert {
        row_id: RowId,
        title: String,
    },
    /// Captures the exact projected value of the single-field register fixtures.
    Register {
        row_id: RowId,
        value: NullableBasicValue,
    },
    Delete {
        row_id: RowId,
    },
}

enum CapturedPendingGroupEvent {
    GroupInvitation {
        invitation: GroupInvitation,
        respond: Box<dyn GroupInvitationResponder>,
    },
    MigrationProposal {
        proposal: MigrationProposal,
        respond: Box<dyn MigrationProposalResponder>,
    },
}

impl CapturedRowChange {
    fn capture(change: RowChange) -> Result<Self, ListenerError> {
        match change.change {
            RowChangeKind::Upsert { row_id, row, .. } => {
                if let Some(value) = row.get_value("v") {
                    Ok(Self::Register {
                        row_id,
                        value: value.into_owned(),
                    })
                } else {
                    let title = row
                        .get_field_value::<str>("title")
                        .boxed()
                        .context(ListenerExternalSnafu)?
                        .into_owned();
                    Ok(Self::Upsert { row_id, title })
                }
            }
            RowChangeKind::Delete { row_id } => Ok(Self::Delete { row_id }),
        }
    }
}

/// Captures and controls protected together by the listener test double.
struct ListenerStubState {
    data_changes: Vec<CapturedDataChange>,
    data_change_batch_sizes: Vec<Vec<usize>>,
    data_change_lineages: Vec<DataChangeLineage>,
    data_change_read_tokens: Vec<GroupReadToken>,
    /// An optional release which holds the next data-change callback open.
    next_data_change_release: Option<KFuture<()>>,
    /// Reject the next data-change callback after observing its rows.
    reject_next_data_change: bool,
    pending_group_events: Vec<CapturedPendingGroupEvent>,
    migration_proposal_event_sizes: Vec<usize>,
    reject_pending_group_events: bool,
    rejected_pending_group_event_count: usize,
    buffered_events: mpsc::Receiver<CapturedDataChange>,
}

struct ListenerStub {
    state: Mutex<ListenerStubState>,
    buffered_event_tx: mpsc::Sender<CapturedDataChange>,
}

impl Default for ListenerStub {
    fn default() -> Self {
        let (buffered_event_tx, buffered_events) = mpsc::channel();
        Self {
            state: Mutex::new(ListenerStubState {
                data_changes: Vec::new(),
                data_change_batch_sizes: Vec::new(),
                data_change_lineages: Vec::new(),
                data_change_read_tokens: Vec::new(),
                next_data_change_release: None,
                reject_next_data_change: false,
                pending_group_events: Vec::new(),
                migration_proposal_event_sizes: Vec::new(),
                reject_pending_group_events: false,
                rejected_pending_group_event_count: 0,
                buffered_events,
            }),
            buffered_event_tx,
        }
    }
}

impl ListenerStub {
    /// Record the next data-change handoff and report that it failed.
    fn reject_next_data_change(&self) {
        self.state
            .lock()
            .expect("listener state mutex must not be poisoned")
            .reject_next_data_change = true;
    }

    /// Hold the next data-change callback until the returned promise is fulfilled.
    fn pause_next_data_change(&self) -> KPromise<()> {
        let (release, resume) = promise();
        let mut state = self
            .state
            .lock()
            .expect("listener state mutex must not be poisoned");
        assert!(state.next_data_change_release.is_none());
        state.next_data_change_release = Some(resume);
        release
    }

    fn drain_buffered_events(&self) {
        let mut state = self
            .state
            .lock()
            .expect("listener state mutex must not be poisoned");
        while let Ok(change) = state.buffered_events.try_recv() {
            state.data_changes.push(change);
        }
    }

    fn wait_for_data_change_count(&self, count: usize) {
        eventually(
            TEST_WAIT_TIMEOUT,
            || {
                self.drain_buffered_events();
                self.state
                    .lock()
                    .expect("listener state mutex must not be poisoned")
                    .data_changes
                    .len()
                    >= count
            },
            format!("timed out waiting for {count} listener data-change events"),
        );
    }

    fn captured_data_changes(&self) -> Vec<CapturedDataChange> {
        self.drain_buffered_events();
        self.state
            .lock()
            .expect("listener state mutex must not be poisoned")
            .data_changes
            .clone()
    }

    fn captured_data_change_read_tokens(&self) -> Vec<GroupReadToken> {
        self.drain_buffered_events();
        self.state
            .lock()
            .expect("listener state mutex must not be poisoned")
            .data_change_read_tokens
            .clone()
    }

    fn captured_data_change_batch_sizes(&self) -> Vec<Vec<usize>> {
        self.drain_buffered_events();
        self.state
            .lock()
            .expect("listener state mutex must not be poisoned")
            .data_change_batch_sizes
            .clone()
    }

    fn captured_data_change_lineages(&self) -> Vec<DataChangeLineage> {
        self.drain_buffered_events();
        self.state
            .lock()
            .expect("listener state mutex must not be poisoned")
            .data_change_lineages
            .clone()
    }

    fn take_pending_group_events(&self) -> Vec<CapturedPendingGroupEvent> {
        std::mem::take(
            &mut self
                .state
                .lock()
                .expect("listener state mutex must not be poisoned")
                .pending_group_events,
        )
    }

    fn migration_proposal_event_sizes(&self) -> Vec<usize> {
        self.state
            .lock()
            .expect("listener state mutex must not be poisoned")
            .migration_proposal_event_sizes
            .clone()
    }

    fn wait_for_pending_group_event_count(&self, count: usize) {
        eventually(
            TEST_WAIT_TIMEOUT,
            || {
                self.state
                    .lock()
                    .expect("listener state mutex must not be poisoned")
                    .pending_group_events
                    .len()
                    >= count
            },
            format!("timed out waiting for {count} pending-group listener events"),
        );
    }

    fn reject_pending_group_events(&self) {
        self.state
            .lock()
            .expect("listener state mutex must not be poisoned")
            .reject_pending_group_events = true;
    }

    fn rejected_pending_group_event_count(&self) -> usize {
        self.state
            .lock()
            .expect("listener state mutex must not be poisoned")
            .rejected_pending_group_event_count
    }
}

impl ReplicationEventListener for ListenerStub {
    fn on_event(&self, event: ReplicationEvent) -> BoxFuture<'_, Result<(), ListenerError>> {
        async move {
            match event {
                ReplicationEvent::DataChanged { position, mut rows } => {
                    let lineage = position.lineage();
                    let read_token = position.group_read_token().clone();
                    let mut captured_rows = Vec::new();
                    let mut batch_sizes = Vec::new();
                    process_batches::<RowChangeBatch>(rows.as_mut(), |batch| {
                        batch_sizes.push(batch.len());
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
                    let (release, should_reject) = {
                        let mut state = self
                            .state
                            .lock()
                            .expect("listener state mutex must not be poisoned");
                        state.data_change_batch_sizes.push(batch_sizes);
                        state.data_change_read_tokens.push(read_token);
                        state.data_change_lineages.push(lineage);
                        (
                            state.next_data_change_release.take(),
                            std::mem::take(&mut state.reject_next_data_change),
                        )
                    };
                    self.buffered_event_tx
                        .send(CapturedDataChange {
                            rows: captured_rows,
                        })
                        .expect("listener event channel must remain open while tests are running");
                    if let Some(release) = release {
                        release
                            .await
                            .expect("test should release the listener callback");
                    }
                    if should_reject {
                        return Err(ListenerError::Rejected {
                            message: "data change rejected by test listener".to_owned(),
                        });
                    }
                }
                ReplicationEvent::GroupInvitation {
                    invitation,
                    respond,
                } => {
                    let mut state = self
                        .state
                        .lock()
                        .expect("listener state mutex must not be poisoned");
                    if state.reject_pending_group_events {
                        state.rejected_pending_group_event_count += 1;
                        return Err(ListenerError::Rejected {
                            message: "pending group event rejected by test listener".to_owned(),
                        });
                    }
                    state
                        .pending_group_events
                        .push(CapturedPendingGroupEvent::GroupInvitation {
                            invitation,
                            respond,
                        });
                }
                ReplicationEvent::MigrationProposals { proposals } => {
                    let mut state = self
                        .state
                        .lock()
                        .expect("listener state mutex must not be poisoned");
                    if state.reject_pending_group_events {
                        state.rejected_pending_group_event_count += 1;
                        return Err(ListenerError::Rejected {
                            message: "pending group event rejected by test listener".to_owned(),
                        });
                    }
                    state.migration_proposal_event_sizes.push(proposals.len());
                    for proposal in proposals {
                        state.pending_group_events.push(
                            CapturedPendingGroupEvent::MigrationProposal {
                                proposal: proposal.proposal,
                                respond: proposal.respond,
                            },
                        );
                    }
                }
            }
            Ok(())
        }
        .boxed()
    }
}

/// Deterministic scan results used by the existing store-transaction test wrapper.
struct ProviderTestScanBehaviour {
    /// Observations retained after the transaction is consumed.
    state: Arc<Mutex<ProviderTestTransactionState>>,
    /// Results returned by ordinary current-group scans.
    row_results: VecDeque<Result<ProviderTestRowScanResult, StoreError>>,
    /// Results returned by hosted transition scans.
    transition_results: VecDeque<Result<DatasetRowStateTransitionPageFixture, StoreError>>,
}

/// One deterministic ordinary scan page and the fixtures decoded into its output batch.
pub(in crate::runtime) struct ProviderTestRowScanResult {
    /// Page metadata returned by the test transaction.
    pub(in crate::runtime) metadata: DatasetRowPageMetadata,
    /// Stored-row fixtures decoded into the caller-owned state batch.
    pub(in crate::runtime) rows: Vec<ReplicationRowStateFixture>,
    /// Exclusive lower bound retained when another page may remain.
    pub(in crate::runtime) next_after: Option<RowKey>,
}

/// Test-backend continuation for one ordered row scan.
#[derive(Clone, Copy)]
struct ProviderTestRowContinuation(RowKey);

/// Temporary fixture adapter accepted by the production positional page batch.
struct ProviderTestRowSource<'a> {
    /// Schema used to encode and decode the fixture snapshot.
    schema: &'a Schema,
    /// Fixture consumed when the page batch accepts this source.
    row: Option<ReplicationRowStateFixture>,
}

impl<'a> ProviderTestRowSource<'a> {
    /// Wrap one fixture for synchronous insertion into a page batch.
    fn new(schema: &'a Schema, row: ReplicationRowStateFixture) -> Self {
        Self {
            schema,
            row: Some(row),
        }
    }
}

impl ReplicationStateRowSource for ProviderTestRowSource<'_> {
    fn row_key(&self) -> RowKey {
        self.row
            .as_ref()
            .expect("provider test row source must not be consumed twice")
            .row_id
    }

    fn append_to(&mut self, output: &mut ReplicationStateRowBatch) -> Result<(), PageError> {
        let row = self
            .row
            .take()
            .expect("provider test row source must not be consumed twice");
        push_provider_test_row(output, self.schema, row);
        Ok(())
    }
}

/// Execute one deterministic ordinary scan through the production page contract.
fn execute_provider_test_row_scan(
    transaction_id: StoreTransactionId,
    cursor: &mut PageCursor<DatasetRowsQuery<'_>>,
    batch: &mut DatasetRowPageBatch,
    provider_scan: &mut ProviderTestScanBehaviour,
) -> Result<(), PageError> {
    let dataset = cursor.params().context();
    let dataset_id = dataset.dataset_id.clone();
    let schema = dataset.schema.clone();
    batch.prepare_for_schema(&schema);
    let mut page = cursor.begin_page::<ProviderTestRowContinuation, _>(transaction_id, batch)?;
    let after = page.after().map(|continuation| continuation.0);
    let PageLimit::Max(limit) = page.limit() else {
        panic!("provider traversal tests use bounded row pages");
    };

    provider_scan
        .state
        .lock()
        .expect("provider transaction state mutex must not be poisoned")
        .row_requests
        .push(ProviderTestScanRequest {
            dataset_id,
            after,
            limit,
        });
    let result = provider_scan
        .row_results
        .pop_front()
        .expect("provider test must supply one result per ordinary scan")
        .map_err(PageError::from_store_error)?;
    for row in result.rows {
        let mut source = ProviderTestRowSource::new(&schema, row);
        page.push(&mut source)?;
    }
    let end = result.next_after.map_or(PageEnd::Exhausted, |row_key| {
        PageEnd::MayHaveMore(ProviderTestRowContinuation(row_key))
    });
    page.finish(result.metadata, end)
}

/// Inject one SQLite scan failure after beginning the correctly typed page attempt.
fn execute_injected_sqlite_row_scan_failure(
    transaction_id: StoreTransactionId,
    cursor: &mut PageCursor<DatasetRowsQuery<'_>>,
    batch: &mut DatasetRowPageBatch,
    control: &Mutex<FailingStoreControlState>,
) -> Result<(), PageError> {
    let schema = cursor.params().context().schema.clone();
    batch.prepare_for_schema(&schema);
    let _page = cursor.begin_page::<SqliteTextPageContinuation, _>(transaction_id, batch)?;
    let classification = FailingStore::<SqliteReplicationStore>::lock_control(control)
        .snapshot_scan_failures
        .pop_front()
        .expect("injected SQLite row scan failure must remain configured");
    let source = std::io::Error::other("failing store intentionally failed one snapshot scan");
    Err(PageError::from_store_error(StoreError::new(
        classification,
        source,
    )))
}

/// Inject an update-page failure after beginning the SQLite-typed attempt.
fn execute_injected_sqlite_update_page_failure(
    transaction_id: StoreTransactionId,
    cursor: &mut PageCursor<ReplicationUpdatesQuery<'_>>,
    batch: &mut dyn PageBatch<Input = ReplicationUpdatePageInput, Metadata = ()>,
    control: &Mutex<FailingStoreControlState>,
) -> Result<(), PageError> {
    let _page = cursor.begin_page::<SqliteUpdatePageContinuation, _>(transaction_id, batch)?;
    let classification = FailingStore::<SqliteReplicationStore>::lock_control(control)
        .replication_update_load_failures
        .pop_front()
        .expect("injected update page failure must remain configured");
    let source = std::io::Error::other("failing store intentionally failed one update range load");
    Err(PageError::from_store_error(StoreError::new(
        classification,
        source,
    )))
}

/// Execute one deterministic transition scan through the production page contract.
fn execute_provider_test_transition_scan(
    transaction_id: StoreTransactionId,
    cursor: &mut PageCursor<DatasetRowTransitionQuery<'_>>,
    batch: &mut DatasetRowTransitionPageBatch,
    provider_scan: &mut ProviderTestScanBehaviour,
) -> Result<(), PageError> {
    let previous = cursor.params().previous().context();
    let current = cursor.params().current().context();
    assert_eq!(previous.dataset_id, current.dataset_id);
    let dataset_id = previous.dataset_id.clone();
    let previous_schema = previous.schema.clone();
    let current_schema = current.schema.clone();
    batch.prepare_for_schemas(&previous_schema, &current_schema);
    let mut page = cursor.begin_page::<ProviderTestRowContinuation, _>(transaction_id, batch)?;
    let after = page.after().map(|continuation| continuation.0);
    let PageLimit::Max(limit) = page.limit() else {
        panic!("provider traversal tests use bounded transition pages");
    };
    provider_scan
        .state
        .lock()
        .expect("provider transaction state mutex must not be poisoned")
        .transition_requests
        .push(ProviderTestScanRequest {
            dataset_id,
            after,
            limit,
        });
    let result = provider_scan
        .transition_results
        .pop_front()
        .expect("provider test must supply one result per transition scan")
        .map_err(PageError::from_store_error)?;
    let metadata = DatasetRowTransitionPageMetadata {
        previous_group_id: result.previous_group_id,
        current_group_id: result.current_group_id,
        dataset_id: result.dataset_id,
        previous_dataset_exists: result.previous_dataset_exists,
        current_dataset_exists: result.current_dataset_exists,
    };
    for transition in result.rows {
        let mut previous = transition
            .previous
            .map(|row| ProviderTestRowSource::new(&previous_schema, row));
        let mut current = transition
            .current
            .map(|row| ProviderTestRowSource::new(&current_schema, row));
        let input = ReplicationStateRowTransitionInput::new(
            transition.row_key,
            previous
                .as_mut()
                .map(|source| source as &mut dyn ReplicationStateRowSource),
            current
                .as_mut()
                .map(|source| source as &mut dyn ReplicationStateRowSource),
        );
        page.push(input)?;
    }
    let end = result.next_after.map_or(PageEnd::Exhausted, |row_key| {
        PageEnd::MayHaveMore(ProviderTestRowContinuation(row_key))
    });
    page.finish(metadata, end)
}

/// Decode one owned provider fixture into a reusable positional row batch.
fn push_provider_test_row(
    output: &mut ReplicationStateRowBatch,
    schema: &Schema,
    row: ReplicationRowStateFixture,
) -> usize {
    let encoded = flotsync_messages::codecs::datamodel::encode_row_snapshot(&row.snapshot, schema)
        .expect("provider test row must encode against its dataset schema");
    let mut decoder =
        flotsync_messages::snapshots::datamodel::ProtoSchemaSnapshotDecoder::new(encoded)
            .expect("provider test row must create a snapshot decoder");
    let row_index = output.len();
    output
        .push_decoded_row(
            ReplicationRowMetadata {
                row_key: row.row_id,
                tombstoned: row.tombstoned,
                created_by: row.created_by,
                last_changed_versions: row.last_changed_versions,
            },
            &mut decoder,
        )
        .expect("provider test row must decode into the reusable batch");
    row_index
}

impl Drop for ProviderTestScanBehaviour {
    fn drop(&mut self) {
        self.state
            .lock()
            .expect("provider transaction state mutex must not be poisoned")
            .drop_count += 1;
    }
}

/// Build the existing store transaction wrapper with deterministic provider scans.
pub(in crate::runtime) fn provider_test_read_transaction(
    row_results: impl IntoIterator<Item = Result<ProviderTestRowScanResult, StoreError>>,
    transition_results: impl IntoIterator<
        Item = Result<DatasetRowStateTransitionPageFixture, StoreError>,
    >,
) -> (
    Box<dyn ReplicationStoreReadTransaction>,
    Arc<Mutex<ProviderTestTransactionState>>,
) {
    let state = Arc::new(Mutex::new(ProviderTestTransactionState::default()));
    let transaction = FailingStoreTransaction {
        standalone_transaction_id: StoreTransactionId::new_random(),
        inner: None,
        group_read_release_failure: None,
        hide_local_private_keys: false,
        control: Arc::new(Mutex::new(FailingStoreControlState::default())),
        provider_scan: Some(ProviderTestScanBehaviour {
            state: state.clone(),
            row_results: row_results.into_iter().collect(),
            transition_results: transition_results.into_iter().collect(),
        }),
        wrote_pending_group_work: false,
        removed_pending_group_activation: false,
        distribution_write: None,
    };
    (Box::new(transaction), state)
}

/// One scan request observed by replacement-provider tests.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::runtime) struct ProviderTestScanRequest {
    /// Dataset requested by the provider.
    pub(in crate::runtime) dataset_id: DatasetId,
    /// Exclusive row-key lower bound supplied to storage.
    pub(in crate::runtime) after: Option<RowKey>,
    /// Requested page limit.
    pub(in crate::runtime) limit: NonZeroUsize,
}

/// Shared lifecycle and request observations for a provider test transaction.
#[derive(Default)]
pub(in crate::runtime) struct ProviderTestTransactionState {
    /// Ordinary current-group scans in call order.
    pub(in crate::runtime) row_requests: Vec<ProviderTestScanRequest>,
    /// Hosted transition scans in call order.
    pub(in crate::runtime) transition_requests: Vec<ProviderTestScanRequest>,
    /// Number of explicit release calls.
    pub(in crate::runtime) release_count: usize,
    /// Failure returned by the next explicit release, if configured.
    pub(in crate::runtime) release_error: Option<StoreError>,
    /// Number of transaction values dropped.
    pub(in crate::runtime) drop_count: usize,
}

/// Verify both the provider's recovery advice and the underlying store classification.
pub(in crate::runtime) fn assert_provider_store_failure(
    error: &RowProviderError,
    expected: ErrorClassification,
    store_classification: ErrorClassification,
) {
    use crate::ErrorClassificationSource as _;

    assert_eq!(error.error_classification(), Some(expected));
    let RowProviderError::Store { source, .. } = error else {
        panic!("expected a provider store error, got {error:?}");
    };
    let store_error = source
        .downcast_ref::<StoreError>()
        .expect("provider should retain the store error");
    assert_eq!(store_error.classification(), store_classification);
}

/// Build one valid stored update whose causal metadata is checked across a page boundary.
fn dependency_page_update(
    group_id: GroupId,
    dataset_id: DatasetId,
    sender: MemberIdentity,
    update_id: UpdateId,
    read_versions: VersionVector,
) -> ReplicationUpdateRecord {
    let (_, message) = title_update_message(
        group_id,
        dataset_id,
        u128::from(update_id.version),
        "page boundary",
        update_id,
        read_versions.clone(),
    );
    ReplicationUpdateRecord {
        group_id,
        update_id,
        sender,
        read_versions,
        dataset_updates: message
            .dataset_updates
            .into_iter()
            .map(|dataset| DatasetUpdateRecord {
                dataset_id: dataset.dataset_id,
                operations: dataset.operations,
            })
            .collect(),
        applied_locally: false,
    }
}

/// Check that a changed exact lookup reports both projected and observed metadata.
fn assert_scheduled_mismatch_diagnostics(
    store: &dyn ReplicationStore,
    group_id: GroupId,
    scheduled: &UpdateDependency,
    actual_read_versions: &VersionVector,
) {
    let error = wait_for_test_future(async {
        let mut transaction = store
            .begin_read_transaction()
            .await
            .expect("read transaction should open");
        let error = load_scheduled_pending_update(transaction.as_mut(), group_id, scheduled)
            .await
            .expect_err("changed causal metadata should fail exact lookup");
        transaction
            .release()
            .await
            .expect("read transaction should release");
        error
    });
    assert!(matches!(
        &error,
        InboundDeliveryError::MismatchedScheduledUpdate { .. }
    ));
    let message = error.to_string();
    assert!(message.contains(&scheduled.update_id.to_string()));
    assert!(message.contains(&format!("at {}", scheduled.read_versions)));
    assert!(message.contains(&format!("at {actual_read_versions}")));
    assert!(message.contains("applied locally: false"));
}

#[test]
fn pending_dependencies_load_once_before_causal_scheduling() {
    let alice = alice_member();
    let bob = bob_member();
    let member_count = NonZeroUsize::new(2).expect("two members are non-zero");
    let group_id = GroupId(Uuid::from_u128(50_301));
    let dataset_id = docs_dataset_id();
    let sqlite_store = sqlite_store(alice.clone());
    let store = FailingStore::new(sqlite_store.clone());
    let group = inactive_group_record(
        group_id,
        vec![alice.clone(), bob.clone()],
        docs_group_schema(),
    );
    let group_meta = LoadedGroupMeta::from_replication_group_record(&alice, group.clone())
        .expect("fixture group should load");
    let dependencies = wait_for_test_future(async {
        let mut transaction = store
            .begin_transaction()
            .await
            .expect("transaction should open");
        transaction
            .insert_replication_group(group)
            .await
            .expect("group should store");
        for version in 1..=2 {
            let read_versions =
                VersionVector::initial(member_count).with_version_at(1, version - 1);
            let update = dependency_page_update(
                group_id,
                dataset_id.clone(),
                bob.clone(),
                UpdateId {
                    node_index: 1,
                    version,
                },
                read_versions,
            );
            transaction
                .append_replication_update(update)
                .await
                .expect("producer update should store");
        }
        let later_dependency = VersionVector::initial(member_count).with_version_at(1, 2);
        let update = dependency_page_update(
            group_id,
            dataset_id,
            alice,
            UpdateId {
                node_index: 0,
                version: 1,
            },
            later_dependency,
        );
        transaction
            .append_replication_update(update)
            .await
            .expect("dependent update should store");
        let dependencies = load_update_dependencies(
            transaction.as_mut(),
            group_id,
            ReplicationUpdateFilter::PendingApply,
        )
        .await
        .expect("unlimited dependency page should load");
        transaction
            .commit()
            .await
            .expect("transaction should commit");
        dependencies
    });

    let requests = store.replication_update_load_requests();
    assert_eq!(
        requests.len(),
        1,
        "all dependencies should load in one call"
    );
    for request in requests {
        assert_eq!(request.group_id, group_id);
        assert_eq!(request.filter, ReplicationUpdateFilter::PendingApply);
        assert_eq!(request.limit, None);
    }
    let plan = PendingUpdateSet::from_updates(dependencies).plan_apply_chain(&group_meta);
    assert!(plan.already_applied.is_empty());
    assert!(plan.blocked_updates.is_empty());
    assert_eq!(plan.ready_chain.len(), 3);
    assert_eq!(plan.ready_chain[0].update_id.node_index, 1);
    assert_eq!(plan.ready_chain[1].update_id.version, 2);
    assert_eq!(
        plan.ready_chain[2].update_id,
        UpdateId {
            node_index: 0,
            version: 1,
        }
    );
    let actual_read_versions = VersionVector::initial(member_count);
    let scheduled = UpdateDependency {
        update_id: plan.ready_chain[0].update_id,
        read_versions: VersionVector::initial(member_count).with_version_at(1, 2),
    };
    assert_scheduled_mismatch_diagnostics(&store, group_id, &scheduled, &actual_read_versions);
}

#[test]
fn cancelled_update_id_read_clears_active_pause() {
    let sqlite_owner = sqlite_store(bob_member());
    let store = FailingStore::new(sqlite_owner.clone());
    let mut transaction =
        wait_for_test_reply(store.begin_read_transaction()).expect("read should start");
    let gate = store.gate_next_update_id_read();
    let query =
        ReplicationUpdatesQuery::new(GroupId(Uuid::from_u128(45)), ReplicationUpdateFilter::All);
    let mut cursor = PageCursor::new(query);
    let mut batch =
        crate::api::VecPageBatch::<UpdateId, (), OwnedPageBatchInput<UpdateId>, _>::unlimited_with(
            Ok::<_, flotsync_utils::BoxError>,
        );

    drop(transaction.load_replication_update_ids_into(&mut cursor, &mut batch));
    assert!(matches!(
        FailingStore::<SqliteReplicationStore>::lock_control(&store.control).update_id_read_pause,
        UpdateIdReadPause::Waiting(_)
    ));
    let mut scan = transaction.load_replication_update_ids_into(&mut cursor, &mut batch);
    let mut context = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
    assert!(scan.as_mut().poll(&mut context).is_pending());
    gate.wait_until_entered();
    drop(scan);
    wait_for_test_reply(transaction.release()).expect("read should release");
    let write = wait_for_test_reply(store.begin_transaction()).expect("write should start");
    wait_for_test_reply(write.commit()).expect("write should commit");
}

#[test]
fn injected_update_page_failure_clears_batch_and_invalidates_cursor() {
    let mut control_state = FailingStoreControlState::default();
    control_state
        .replication_update_load_failures
        .push_back(STORE_UNKNOWN);
    let control = Mutex::new(control_state);
    let query =
        ReplicationUpdatesQuery::new(GroupId(Uuid::from_u128(45)), ReplicationUpdateFilter::All);
    let mut cursor = PageCursor::new(query);
    let mut batch =
        crate::api::VecPageBatch::<usize, (), ReplicationUpdatePageInput, _>::unlimited_with(
            |_: crate::api::ReplicationUpdateView<'_>| Ok::<_, flotsync_utils::BoxError>(1),
        );
    PageBatch::set_metadata(&mut batch, ());

    let error = execute_injected_sqlite_update_page_failure(
        StoreTransactionId::new_random(),
        &mut cursor,
        &mut batch,
        &control,
    )
    .expect_err("injected update page should fail");
    assert!(matches!(error, PageError::Store { .. }));
    assert!(cursor.is_failed());
    assert!(batch.metadata().is_none());
    assert!(batch.values().is_empty());
}

mod changes;
mod delivery;
mod fixtures;
mod groups;
mod host;
mod setup;

use fixtures::*;

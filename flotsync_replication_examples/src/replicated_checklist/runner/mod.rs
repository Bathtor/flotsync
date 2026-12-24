use super::{
    CHECKLIST_DATASET_ID,
    CHECKLIST_SCHEMA,
    ChecklistCommand,
    ChecklistGroupCommand,
    ChecklistItem,
    ChecklistItemAssociation,
    ChecklistItemEdit,
    ChecklistItemId,
    ChecklistKeyCommand,
    ChecklistStatus,
    ChecklistWorkingSet,
    ChecklistWorkingSetError,
    EditCommand,
    ItemAssociationSelector,
    ItemSelector,
    ListedChecklistItem,
    TagCommand,
    checklist_dataset_id,
    checklist_help,
    config::{ChecklistAppConfig, ChecklistConfigError, checklist_application_id},
    parse_checklist_command,
    reconciliation::{ChecklistReconciliation, ChecklistReplacementPlan},
};
use clap::{Parser, Subcommand};
use flotsync_core::{GroupId, MemberIdentity, member::IdentifierParseError};
use flotsync_replication::{
    AcceptedCutRelation,
    ApiError,
    ApplicationSchemas,
    ApplicationSynchronisation,
    CreateGroupError,
    CreateGroupRequest,
    DataChangeLineage,
    DataChangeReadPosition,
    GroupDecisionError,
    GroupInvitation,
    GroupInvitationResponder,
    GroupSchema,
    ListenerError,
    LoadError,
    LoadSecurityError,
    LocalIdentityProvisioningStore,
    PreviousRowCreator,
    PreviousRowEvidence,
    ProvisionLocalIdentityError,
    PublicationFailure,
    PublishChangesRequest,
    PublishError,
    RejectionReason,
    ReplicationApi,
    ReplicationEvent,
    ReplicationEventListener,
    ReplicationRuntime,
    ReplicationRuntimeLoad,
    ReplicationSecuritySecrets,
    ReplicationStore,
    RowChange,
    RowFieldDifference,
    RowProviderError,
    SingleGroupSynchronisation,
    SqliteReplicationStore,
    SqliteReplicationStoreProvisioner,
    StoreError,
    StoreSecretKeyId,
    SummaryRequest,
    provision_local_identity,
    security::{
        AssessPublicKeyBundleRequest,
        KnownMemberKeysError,
        KnownMemberKeysReport,
        PublicKeyBundleAssessmentError,
        PublicKeyBundleAssessmentStorage,
        PublicKeyBundleFeedback,
        PublicKeyBundleFeedbackError,
        PublicKeyBundleReport,
        RecordPublicKeyBundleFeedbackRequest,
    },
};
use flotsync_security::{
    KeyFingerprint,
    PublicKeyBundle,
    STORE_SECRET_KEY_LENGTH,
    SecurityError,
    StoreSecretKey,
};
use futures_util::{FutureExt, future::join_all};
use itertools::Itertools;
use kompact::prelude::block_on;
use sha2::{Digest, Sha256};
use snafu::prelude::*;
use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    fs,
    future::Future,
    io::{self, BufRead, Write},
    num::NonZeroUsize,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc,
        LazyLock,
        mpsc::{self, Receiver, Sender, TryRecvError},
    },
    time::SystemTime,
};
use uuid::Uuid;

mod diagnostics;
mod groups;
mod keys;
mod repl;
mod setup;

/// Immutable dataset schema assigned to every group created by the checklist application.
static CHECKLIST_GROUP_SCHEMA: LazyLock<GroupSchema> = LazyLock::new(|| {
    GroupSchema::new(HashMap::from([(
        checklist_dataset_id(),
        (&*CHECKLIST_SCHEMA).into(),
    )]))
});
/// Process-static schemas the checklist runtime may reuse for matching group definitions.
static CHECKLIST_APPLICATION_SCHEMAS: LazyLock<ApplicationSchemas> = LazyLock::new(|| {
    ApplicationSchemas::try_from_lazy_entry(CHECKLIST_DATASET_ID, &CHECKLIST_SCHEMA)
        .expect("checklist application schemas should build")
});
// TODO(flotsync-lsi8): Remove this unsafe profile escape hatch once headless
// local store-secret backends are implemented.
const UNSAFE_STORE_SECRET_PROFILE_PREFIX: &str = "unsafe:";
const UNSAFE_STORE_SECRET_KEY_ID_DOMAIN: &[u8] =
    b"flotsync/examples/replicated-checklist/unsafe-store-secret-key-id/v1";
const UNSAFE_STORE_SECRET_KEY_DOMAIN: &[u8] =
    b"flotsync/examples/replicated-checklist/unsafe-store-secret-key/v1";

/// Command-line arguments for the replicated checklist example.
#[derive(Clone, Debug, Parser)]
#[command(name = "replicated-checklist")]
pub struct ReplicatedChecklistArgs {
    #[command(subcommand)]
    pub command: ReplicatedChecklistCommand,
}

/// Top-level replicated checklist commands.
#[derive(Clone, Debug, Subcommand)]
pub enum ReplicatedChecklistCommand {
    /// Run one configured checklist peer.
    Run {
        /// Path to the node-specific checklist TOML config.
        config: PathBuf,
    },
}

/// Run one configured replicated checklist REPL.
///
/// # Errors
///
/// See [`ReplicatedChecklistError`] for failure conditions.
#[allow(
    clippy::needless_pass_by_value,
    reason = "Example entry points consume parsed CLI argument structs."
)]
pub fn run(args: ReplicatedChecklistArgs) -> Result<(), ReplicatedChecklistError> {
    match args.command {
        ReplicatedChecklistCommand::Run { config } => block_on(repl::run_configured_peer(&config)),
    }
}

/// Errors from the replicated checklist binary.
#[derive(Debug, Snafu)]
#[snafu(module(repl_error))]
pub enum ReplicatedChecklistError {
    #[snafu(display("{source}"))]
    Config { source: ChecklistConfigError },
    #[snafu(display("Failed to load checklist local store secret: {source}"))]
    LocalStoreSecret { source: LoadSecurityError },
    #[snafu(display("Security operation failed while {action}: {source}"))]
    Security {
        action: &'static str,
        source: SecurityError,
    },
    #[snafu(display("Failed to provision local identity: {source}"))]
    ProvisionLocalIdentity { source: ProvisionLocalIdentityError },
    #[snafu(display("Failed to prepare checklist store directory {}: {source}", path.display()))]
    CreateStoreDirectory { path: PathBuf, source: io::Error },
    #[snafu(display("Failed to open checklist replication store: {source}"))]
    Store { source: StoreError },
    #[snafu(display("Failed to load replication runtime: {source}"))]
    LoadRuntime { source: LoadError },
    #[snafu(display("Replication returned a startup state unsupported by this checklist build."))]
    UnsupportedRuntimeLoadState,
    #[snafu(display("Replication API call failed: {source}"))]
    Replication { source: ApiError },
    /// The request could not confirm a complete group creation.
    #[snafu(display("{source}"))]
    GroupCreation { source: CreateGroupError },
    /// The response to a pending group invitation failed.
    #[snafu(display("Group invitation response failed: {source}"))]
    GroupDecision { source: GroupDecisionError },
    #[snafu(display("Replication API call failed: {source}"))]
    ReplicationAccess { source: ApiError<Infallible> },
    /// The runtime could not read known member keys.
    #[snafu(display("Could not read known member keys: {source}"))]
    KnownMemberKeys { source: KnownMemberKeysError },
    /// The runtime could not assess the requested bundle.
    #[snafu(display("Public key assessment failed: {source}"))]
    KeyAssessment {
        source: PublicKeyBundleAssessmentError,
    },
    /// The runtime did not confirm the requested key feedback.
    #[snafu(display("Could not confirm key feedback: {source}"))]
    KeyFeedback {
        source: PublicKeyBundleFeedbackError,
    },
    /// Publication left the checklist session unable to continue safely.
    #[snafu(display(
        "Publication for checklist group {group_id} requires recovery. Restart the checklist to reload the application view: {source}"
    ))]
    PublicationRecoveryRequired {
        /// Group targeted by the failed publication.
        group_id: GroupId,
        /// Outcome that requires recovery.
        source: PublishError,
    },
    #[snafu(display("Failed to load checklist startup rows from replication store: {source}"))]
    SynchronisationRows { source: RowProviderError },
    #[snafu(display("{source}"))]
    WorkingSet { source: ChecklistWorkingSetError },
    #[snafu(display("I/O failed while {action}: {source}"))]
    Io {
        action: &'static str,
        source: io::Error,
    },
    #[snafu(display("Checklist listener queue closed."))]
    ListenerQueueClosed,
    #[snafu(display("Input ended while {action}."))]
    EndOfInput { action: &'static str },
    #[snafu(display("No readable checklist group matches {selector:?}."))]
    UnknownGroup { selector: String },
    #[snafu(display(
        "Checklist group name {name:?} is ambiguous; matching group UUIDs: {candidate_ids:?}."
    ))]
    AmbiguousGroupName {
        name: String,
        candidate_ids: Vec<GroupId>,
    },
    #[snafu(display("Checklist group {group_id} is not writable and cannot become default."))]
    NonWritableDefaultGroup { group_id: GroupId },
    #[snafu(display("Checklist group {group_id} is not writable and cannot receive items."))]
    NonWritableTargetGroup { group_id: GroupId },
    #[snafu(display("Checklist item reference {selector:?} does not resolve to a visible row."))]
    UnknownItemReference { selector: ItemSelector },
    #[snafu(display(
        "Checklist item UUID {row_key} is ambiguous; use one of: {}.",
        candidates.join(", ")
    ))]
    AmbiguousItemReference {
        row_key: flotsync_replication::RowKey,
        candidates: Vec<String>,
    },
    #[snafu(display(
        "No default checklist group is selected. Use 'group default <name-or-uuid>' first."
    ))]
    NoDefaultGroup,
    #[snafu(display("Listener reported changes for unknown checklist group {group_id}."))]
    UnknownListenerGroup { group_id: GroupId },
    #[snafu(display("Member identity is invalid: {source}"))]
    InvalidMemberIdentity { source: IdentifierParseError },
    #[snafu(display("Member {member_id} occurs more than once in the proposed group."))]
    DuplicateGroupMember { member_id: MemberIdentity },
    #[snafu(display(
        "The local creator {member_id} is added automatically and must not be repeated."
    ))]
    RepeatedGroupCreator { member_id: MemberIdentity },
    #[snafu(display(
        "No pending group invitation exists at position {position}; {available} invitation(s) are pending."
    ))]
    UnknownGroupInvitation {
        position: NonZeroUsize,
        available: usize,
    },
    #[snafu(display(
        "Unexpected confirmation response {response:?}; enter y/yes to continue or n/no to cancel."
    ))]
    InvalidConfirmationResponse { response: String },
}

/// Parse one confirmation answer while rejecting unrecognised input.
fn parse_confirmation(answer: &str) -> Result<bool, ReplicatedChecklistError> {
    let answer = answer.trim();
    if answer.is_empty() || answer.eq_ignore_ascii_case("n") || answer.eq_ignore_ascii_case("no") {
        return Ok(false);
    }
    if answer.eq_ignore_ascii_case("y") || answer.eq_ignore_ascii_case("yes") {
        return Ok(true);
    }
    Err(ReplicatedChecklistError::InvalidConfirmationResponse {
        response: answer.to_owned(),
    })
}

/// Typed checklist interaction over an explicit input and output pair.
struct ChecklistDialog<'io> {
    /// Buffered source of checklist answers.
    input: &'io mut dyn BufRead,
    /// Destination for prompts shown before reading an answer.
    output: &'io mut dyn Write,
}

impl<'io> ChecklistDialog<'io> {
    /// Build one checklist dialog over the supplied input and output.
    fn new(input: &'io mut dyn BufRead, output: &'io mut dyn Write) -> Self {
        Self { input, output }
    }

    /// Prompt once and interpret a missing or negative answer as refusal.
    fn confirm(&mut self, prompt: &str) -> Result<bool, ReplicatedChecklistError> {
        let answer = self.read_line(&format!("{prompt} [y/N] "), "reading confirmation")?;
        parse_confirmation(&answer)
    }

    /// Prompt once and return the entered line without its line terminator.
    fn read_line(
        &mut self,
        prompt: &str,
        action: &'static str,
    ) -> Result<String, ReplicatedChecklistError> {
        write!(self.output, "{prompt}").context(repl_error::IoSnafu {
            action: "writing checklist prompt",
        })?;
        self.output.flush().context(repl_error::IoSnafu {
            action: "flushing checklist prompt",
        })?;
        let mut answer = String::new();
        let read = self
            .input
            .read_line(&mut answer)
            .context(repl_error::IoSnafu { action })?;
        ensure!(read != 0, repl_error::EndOfInputSnafu { action });
        Ok(answer.trim_end_matches(['\r', '\n']).to_owned())
    }

    /// Read one labelled option, retrying until the answer matches exactly.
    fn read_choice<T: Copy>(
        &mut self,
        prompt: &str,
        action: &'static str,
        choices: &[(&str, T)],
    ) -> Result<T, ReplicatedChecklistError> {
        loop {
            let answer = self.read_line(prompt, action)?;
            if let Some((_, selected)) = choices
                .iter()
                .find(|(label, _)| answer.trim().eq_ignore_ascii_case(label))
            {
                return Ok(*selected);
            }
            let labels = choices
                .iter()
                .map(|(label, _)| format!("`{label}`"))
                .join(", ");
            writeln!(self.output, "enter one of: {labels}").context(repl_error::IoSnafu {
                action: "writing checklist choice help",
            })?;
        }
    }

    /// Read one required member identity.
    fn read_member_identity(
        &mut self,
        prompt: &str,
    ) -> Result<MemberIdentity, ReplicatedChecklistError> {
        let raw = self.read_line(prompt, "reading member identity")?;
        raw.trim()
            .parse()
            .context(repl_error::InvalidMemberIdentitySnafu)
    }

    /// Read one optional member identity, interpreting a blank line as completion.
    fn read_optional_member_identity(
        &mut self,
        prompt: &str,
    ) -> Result<Option<MemberIdentity>, ReplicatedChecklistError> {
        let raw = self.read_line(prompt, "reading member identity")?;
        let raw = raw.trim();
        if raw.is_empty() {
            Ok(None)
        } else {
            let member = raw
                .parse()
                .context(repl_error::InvalidMemberIdentitySnafu)?;
            Ok(Some(member))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confirmation_distinguishes_yes_no_and_unexpected_answers() {
        assert!(parse_confirmation("y").expect("y should confirm"));
        assert!(parse_confirmation(" YES ").expect("yes should confirm"));
        assert!(!parse_confirmation("").expect("empty input should cancel"));
        assert!(!parse_confirmation("N").expect("n should cancel"));
        assert!(!parse_confirmation("no").expect("no should cancel"));

        let error = parse_confirmation("ABSOLUTE GASBEHVBEWVBWEKC")
            .expect_err("unexpected confirmation should fail");
        assert!(matches!(
            &error,
            ReplicatedChecklistError::InvalidConfirmationResponse { response }
                if response == "ABSOLUTE GASBEHVBEWVBWEKC"
        ));
        assert_eq!(
            error.to_string(),
            "Unexpected confirmation response \"ABSOLUTE GASBEHVBEWVBWEKC\"; enter y/yes to continue or n/no to cancel."
        );
    }
}

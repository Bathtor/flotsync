//! Shared classifications and stable diagnostic codes for replication errors.
//!
//! Code positions are permanent. Future dimensions append fixed-width segments.
//! Consumers matching a recorded code should tolerate unfamiliar trailing segments.

use std::{error::Error as StdError, fmt};

/// Classification for a store failure whose scope, class and resolution are unknown.
pub const STORE_UNKNOWN: ErrorClassification =
    ErrorClassification::UNKNOWN.with_operation(ErrorOperation::Store);

/// Define one typed classification dimension and its canonical stable-code registry.
///
/// The code literal appears only in the invocation. The generated enum documentation, variant
/// documentation, [`code`](ErrorScope::code)-style accessor, and assignment registry all use
/// that same literal.
macro_rules! define_error_dimension {
    (
        $(#[$enum_meta:meta])*
        pub enum $name:ident {
            $(
                $(#[$variant_meta:meta])*
                $variant:ident => $code:literal,
            )+
        }
    ) => {
        $(#[$enum_meta])*
        #[doc = concat!(
            "\n\n# Stable code assignments\n\n",
            "| Variant | Code |\n",
            "|---|---|\n",
            $(
                "| [`Self::", stringify!($variant), "`] | `", $code, "` |\n",
            )+
        )]
        #[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
        #[non_exhaustive]
        pub enum $name {
            $(
                $(#[$variant_meta])*
                #[doc = concat!("\n\nStable code segment: `", $code, "`.")]
                $variant,
            )+
        }

        impl $name {
            /// Every value assigned by this release, in declaration order.
            ///
            /// This registry supports programmatic enumeration, documentation, and validation.
            /// Its membership may grow in later compatible releases because the enum is
            /// non-exhaustive. Neither declaration order nor slice indices are stable protocol
            /// values; consumers must identify entries by their typed value or permanent
            /// [`Self::code`] segment and tolerate newly appended entries.
            pub const ALL: &'static [Self] = &[$(Self::$variant,)+];

            /// Return this value's permanent fixed-width code segment.
            #[must_use]
            pub const fn code(self) -> &'static str {
                match self {
                    $(Self::$variant => $code,)+
                }
            }
        }
    };
}

/// An error that can report the classification of the operation the caller invoked.
///
/// Use the classification to choose a recovery action and record its code alongside
/// the error. When there is no classification, or the resolution is unknown or unhandled,
/// preserve pending work and report the error without automatically retrying.
///
/// ```
/// use flotsync_replication::api::{ErrorClassificationSource, ErrorResolution};
///
/// fn record_failure(
///     error: &dyn ErrorClassificationSource,
///     record_code: impl FnOnce(String),
/// ) -> Option<ErrorResolution> {
///     let classification = error.error_classification()?;
///     record_code(classification.to_string());
///     Some(classification.resolution)
/// }
/// ```
pub trait ErrorClassificationSource: StdError + Send + Sync {
    /// Return `Some` with the classification exposed by this error, or `None`
    /// if this error carries no classification. A classification can have unknown dimensions.
    fn error_classification(&self) -> Option<ErrorClassification>;
}

/// Shared typed classification for replication failures.
///
/// Inspect the typed fields for recovery decisions and use [`Display`](fmt::Display)
/// for a stable diagnostic reference. The code is `SSCCCRROO`.
///
/// | Segment | Positions | Dimension | Encoding |
/// |---|---|---|---|
/// | `SS` | 1–2 | Scope ([`ErrorScope`]) | uppercase alphabetic |
/// | `CCC` | 3–5 | Class ([`ErrorClass`]) | decimal numeric |
/// | `RR` | 6–7 | Resolution ([`ErrorResolution`]) | uppercase alphabetic |
/// | `OO` | 8–9 | Operation ([`ErrorOperation`]) | uppercase alphabetic |
///
/// Top-level alphabetic and numeric values use the first position and pad with
/// `X` and `0` respectively. Unknown dimensions use `XX` or `000`. Each
/// dimension documents its canonical assignments.
///
/// For example, `TX100RXSX` describes a store operation (`SX`) whose transaction
/// (`TX`) encountered concurrent access (`100`) and can be retried (`RX`).
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
#[non_exhaustive]
pub struct ErrorClassification {
    /// Smallest state domain known to be affected.
    pub scope: ErrorScope,
    /// Nature of the failure.
    pub class: ErrorClass,
    /// Suggested way to address the failure.
    pub resolution: ErrorResolution,
    /// Operation the caller attempted.
    pub operation: ErrorOperation,
}

impl ErrorClassification {
    /// Conservative classification for a failure with no recognised dimensions.
    pub const UNKNOWN: Self = Self {
        scope: ErrorScope::Unknown,
        class: ErrorClass::Unknown,
        resolution: ErrorResolution::Unknown,
        operation: ErrorOperation::Unknown,
    };

    /// Return this classification with the affected scope set to `scope`.
    #[must_use]
    pub const fn with_scope(mut self, scope: ErrorScope) -> Self {
        self.scope = scope;
        self
    }

    /// Return this classification with the failure class set to `class`.
    #[must_use]
    pub const fn with_class(mut self, class: ErrorClass) -> Self {
        self.class = class;
        self
    }

    /// Return this classification with the suggested resolution set to `resolution`.
    #[must_use]
    pub const fn with_resolution(mut self, resolution: ErrorResolution) -> Self {
        self.resolution = resolution;
        self
    }

    /// Return this classification with the attempted operation set to `operation`.
    #[must_use]
    pub const fn with_operation(mut self, operation: ErrorOperation) -> Self {
        self.operation = operation;
        self
    }
}

impl Default for ErrorClassification {
    fn default() -> Self {
        Self::UNKNOWN
    }
}

impl fmt::Display for ErrorClassification {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.scope.code())?;
        formatter.write_str(self.class.code())?;
        formatter.write_str(self.resolution.code())?;
        formatter.write_str(self.operation.code())
    }
}

define_error_dimension! {
    /// Nature of the failure.
    pub enum ErrorClass {
        /// Concurrent access temporarily prevented the requested work.
        ///
        /// For example, SQLite may report a busy database while another transaction holds a lock.
        ConcurrentAccess => "100",
        /// A resource or service needed for the operation was unavailable.
        ///
        /// For example, `SQLx` may report that a connection pool is closed.
        Unavailable => "200",
        /// A finite execution resource was exhausted.
        ///
        /// For example, SQLite may report that the filesystem is full or memory is exhausted.
        ResourceExhaustion => "300",
        /// Data violated its required representation or invariants.
        ///
        /// For example, a member index may exceed the group's member count.
        InvalidData => "400",
        /// Authoritative state conflicts with the requested state transition or material.
        ///
        /// For example, a store may already be provisioned for a different local identity.
        ConflictingState => "500",
        /// Component or environmental configuration is unsuitable for the operation.
        ///
        /// For example, a required service address may be missing or invalid.
        Configuration => "600",
        /// The caller or implementation violated an operation's contract.
        ///
        /// For example, a caller may provide invalid input or an implementation
        /// may return a result that violates an API guarantee.
        Contract => "700",
        /// The request failed input validation. This is a subtype of [`Self::Contract`].
        InvalidRequest => "710",
        /// The operation required an effective change and the request produced none.
        /// This is a subtype of [`Self::Contract`].
        NoEffectiveChanges => "720",
        /// The failure does not have a recognised class.
        Unknown => "000",
    }
}

define_error_dimension! {
    /// Smallest state domain known to be affected by the failure.
    pub enum ErrorScope {
        /// One operation within the attempted work is affected.
        Operation => "OX",
        /// The containing transaction is affected as a whole.
        Transaction => "TX",
        /// One connection or its connection pool is affected.
        Connection => "CX",
        /// One identifiable logical record is affected, such as a stored record or application row.
        Record => "RX",
        /// The store as a whole is affected.
        Store => "SX",
        /// A facility outside the affected component is implicated, such as the filesystem or host.
        Environment => "EX",
        /// The replication runtime or its handle is affected.
        Runtime => "HX",
        /// The request as a whole is affected.
        Request => "QX",
        /// A replication group is affected.
        Group => "GX",
        /// A row field is affected.
        Field => "FX",
        /// The application's incremental view is affected.
        ApplicationView => "AX",
        /// The affected scope is not recognised.
        Unknown => "XX",
    }
}

define_error_dimension! {
    /// Suggested way to address the failure of the attempted operation.
    pub enum ErrorResolution {
        /// Retry after the relevant transient condition clears.
        ///
        /// For example, repeat a complete transaction after SQLite reports a busy database.
        Retry => "RX",
        /// Wait until the affected scope is known to accept work again.
        ///
        /// For example, an interrupted connection may become usable again after store quiescence.
        /// Consumers decide whether availability is detected through lifecycle signals, timed
        /// probes, or another policy appropriate to their context.
        WaitForResume => "WX",
        /// Replace the affected resource with a usable instance.
        ///
        /// For example, replace a closed or broken database connection.
        Recreate => "CX",
        /// Repair or remove invalid state deliberately.
        ///
        /// For example, replace or remove a corrupted stored record.
        Repair => "PX",
        /// Correct the affected component or environmental configuration.
        ///
        /// For example, correct a database URL or filesystem permissions.
        Reconfigure => "GX",
        /// Bring the affected state or requested changes into agreement with authoritative state.
        ///
        /// Depending on scope, this can mean checking which requested changes took effect
        /// or rebuilding a view from authoritative data.
        Reconcile => "VX",
        /// Fix a bug in the caller or implementation.
        ///
        /// For example, correct caller code that supplied invalid material or a backend query that
        /// violates its decoding contract.
        FixBug => "FX",
        /// Change invalid request input before submitting again.
        CorrectRequest => "QX",
        /// Check whether any of the requested changes still need to be applied.
        ReviewRequest => "AX",
        /// The safe action is unknown. Preserve pending work and report the failure.
        Unknown => "XX",
    }
}

define_error_dimension! {
    /// Identifies the operation the caller attempted.
    ///
    /// The first letter identifies the operation family. The second letter identifies
    /// a specific operation within that family or pads the code with `X`.
    /// Group management operations share the prefix `G`. The code `GX` is reserved
    /// for the family as a whole.
    pub enum ErrorOperation {
        /// Access the replication store.
        Store => "SX",
        /// Publish local changes.
        Publish => "PX",
        /// Prepare or advance startup application synchronisation.
        Synchronise => "YX",
        /// Read rows from a replication provider.
        ReadRows => "RX",
        /// Query a group member's observed version vector.
        RequestSummary => "QX",
        /// Create a new replication group.
        CreateGroup => "GC",
        /// Replace a replication group with updated membership.
        ChangeGroupMembership => "GM",
        /// Respond to a pending group invitation or migration proposal.
        RespondToGroupDecision => "GD",
        /// Read or update local public key state.
        ManagePublicKeys => "KX",
        /// The attempted operation is unspecified or unrecognised.
        Unknown => "XX",
    }
}

#[cfg(test)]
mod tests {
    //! Properties of the canonical classification registries and composed code.

    use super::*;
    use std::collections::HashSet;

    #[test]
    fn dimension_codes_are_unique_and_fixed_width() {
        assert_segments(
            ErrorScope::ALL.iter().map(|scope| scope.code()),
            2,
            u8::is_ascii_uppercase,
        );
        assert_segments(
            ErrorClass::ALL.iter().map(|class| class.code()),
            3,
            u8::is_ascii_digit,
        );
        assert_segments(
            ErrorResolution::ALL
                .iter()
                .map(|resolution| resolution.code()),
            2,
            u8::is_ascii_uppercase,
        );
        assert_segments(
            ErrorOperation::ALL.iter().map(|operation| operation.code()),
            2,
            u8::is_ascii_uppercase,
        );
    }

    #[test]
    fn classification_code_contains_all_segments_in_order() {
        let classification = ErrorClassification::UNKNOWN
            .with_scope(ErrorScope::Transaction)
            .with_class(ErrorClass::ConcurrentAccess)
            .with_resolution(ErrorResolution::Retry);
        for &operation in ErrorOperation::ALL {
            let code = classification.with_operation(operation).to_string();
            assert_eq!(
                code,
                [
                    classification.scope.code(),
                    classification.class.code(),
                    classification.resolution.code(),
                    operation.code(),
                ]
                .concat()
            );
        }
    }

    /// Check every assignment in one dimension against its encoding.
    fn assert_segments(
        codes: impl IntoIterator<Item = &'static str>,
        width: usize,
        valid_byte: fn(&u8) -> bool,
    ) {
        let mut assigned = HashSet::new();
        for code in codes {
            assert_eq!(code.len(), width);
            assert!(
                code.as_bytes().iter().all(valid_byte),
                "invalid segment {code}"
            );
            assert!(assigned.insert(code), "duplicate stable code '{code}'");
        }
    }
}

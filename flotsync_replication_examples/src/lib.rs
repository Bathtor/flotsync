//! Runnable examples built against the Flotsync replication abstraction.

pub mod replicated_checklist;

/// Dependencies exposed through the checklist's public errors.
pub mod deps {
    pub use flotsync_core;
    pub use flotsync_replication;
}

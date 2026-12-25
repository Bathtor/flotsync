pub mod errors;
mod ids;
pub mod member;
pub mod membership;
mod sorted_array_map;
pub mod uuid_encodings;
pub mod versions;

/// This module re-exports dependencies exposed by the core API.
pub mod deps {
    pub use base64;
}

pub use ids::{ApplicationId, GroupId, MemberIdentity, MemberIndex};
pub use sorted_array_map::{DuplicateKeyError, NaturalOrder, SortOrder, SortedArrayMap};

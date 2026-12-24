use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use enumset::{EnumSet, EnumSetType};
use flotsync_core::{
    ApplicationId,
    GroupId,
    MemberIdentity,
    MemberIndex,
    member::TrieMap,
    membership::{GroupMembers, GroupMembersError},
    versions::{UpdateId, VersionVector},
};
use flotsync_data_types::schema::{
    Schema,
    datamodel::{NullableBasicValue, RowStateSnapshot},
};
use flotsync_security::{
    KeyFingerprint,
    PublicKeyBundle,
    PublicMemberKeys,
    StoreSecretKey,
    load_local_store_secret,
    load_or_create_local_store_secret,
};
use flotsync_utils::BoxFuture;
use smallvec::{Array, SmallVec, smallvec};
use snafu::prelude::*;
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet, hash_map::Entry},
    fmt,
    num::NonZeroUsize,
    str::FromStr,
    sync::Arc,
};

pub mod error_classification;
mod errors;
mod ids;
mod paging;
pub mod providers;
mod publication;
mod row_paging;
pub mod security;
pub mod store_error;
mod update_paging;

pub use error_classification::*;
pub use errors::*;
pub use flotsync_data_types::{
    Decode,
    DecodeValueError,
    InMemoryFieldState,
    InMemoryStateRowBatch,
    InMemoryStateRowView,
    InMemoryValueData,
    InMemoryValueDataRowRef,
    RowOperations,
    RowStateRead,
    RowValueRead,
    RowValues,
    schema::datamodel::SchemaSource,
};
pub use flotsync_security::{LocalStoreSecretProfile, StoreSecretKeyId};
pub use ids::*;
pub use paging::*;
pub use publication::*;
pub use row_paging::*;
pub use update_paging::*;

/// Convenience macro to build a [`RowValuesPatch`] inline.
#[macro_export]
macro_rules! row_values {
    ($($field:expr => $value:expr),* $(,)?) => {{
        let mut fields: ::std::collections::HashMap<
            ::std::string::String,
            ::flotsync_data_types::schema::datamodel::NullableBasicValue,
        > = ::std::collections::HashMap::new();
        $(
            fields.insert(($field).to_string(), ($value).into());
        )*
        $crate::api::RowValuesPatch::new(fields)
    }};
}

mod application_schemas;
mod changes;
mod diagnostics;
mod group_state;
mod groups;
mod security_material;
mod snapshots;
mod store;
mod synchronisation;
#[cfg(test)]
mod tests;

pub use application_schemas::*;
pub use changes::*;
pub use diagnostics::*;
pub use group_state::*;
pub use groups::*;
pub(crate) use security_material::invalid_default_group_security_material;
pub use security_material::*;
pub use snapshots::*;
pub use store::*;
pub use store_error::*;
pub use synchronisation::*;

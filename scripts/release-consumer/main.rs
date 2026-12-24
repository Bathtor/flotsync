//! Exercises the public replication API from a standalone application.
use flotsync_replication::{
    LocalIdentityProvisioningStore,
    SqliteReplicationStoreProvisioner,
    deps::flotsync_messages::{buffa::Message, versions::SyncedVersionVector},
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let version = SyncedVersionVector {
        group_version: 42,
        ..Default::default()
    };
    let bytes = version.encode_to_vec();
    let decoded = SyncedVersionVector::decode_from_slice(&bytes)?;
    assert_eq!(decoded.group_version, version.group_version);

    let store = async_std::task::block_on(SqliteReplicationStoreProvisioner::in_memory())?;
    let identity = async_std::task::block_on(store.local_member_identity())?;
    assert!(identity.is_none());
    async_std::task::block_on(store.close())?;
    Ok(())
}

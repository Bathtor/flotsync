//! OS secret-manager backed local store-secret loading.

use super::{
    AccountTooLongSnafu,
    BuildEntrySnafu,
    GenerateKeySnafu,
    InitialiseStorageSnafu,
    InvalidRecordSnafu,
    LoadedLocalStoreSecret,
    LocalStoreSecretError,
    LocalStoreSecretProfile,
    LocalStoreSecretResult,
    WriteSnafu,
    ensure_portable_selector,
};
use crate::{STORE_SECRET_KEY_LENGTH, StoreSecretKey, StoreSecretKeyId};
use flotsync_core::ApplicationId;
use keyring_core::{Entry, Error as KeyringError};
use snafu::prelude::*;
use zeroize::Zeroizing;

/// Keyring service name that scopes all flotsync local store-secret entries.
const LOCAL_STORE_SECRET_SERVICE: &str = "flotsync.local-store-secret.v1";
/// Prefix used to make flotsync-owned account names recognisable in keyring tools.
const LOCAL_STORE_SECRET_ACCOUNT_PREFIX: &str = "flotsync";
/// Short marker that distinguishes this binary record from unrelated keyring bytes.
const LOCAL_STORE_SECRET_RECORD_MAGIC: &[u8] = b"fs-lss";
/// Binary record version for the current magic-prefixed local secret payload.
const LOCAL_STORE_SECRET_RECORD_VERSION: u8 = 1;
/// Length of the generated key id stored before the secret key bytes.
const LOCAL_STORE_SECRET_KEY_ID_LENGTH: usize = StoreSecretKeyId::BYTE_LENGTH;
/// Conservative account-name limit shared by the currently supported keyring backends.
const LOCAL_STORE_SECRET_ACCOUNT_MAX_BYTES: usize = 512;

impl LoadedLocalStoreSecret {
    /// Encode the keyring record format for this generated local secret.
    fn encode_record(&self) -> Zeroizing<Vec<u8>> {
        let mut record = Zeroizing::new(Vec::with_capacity(
            LOCAL_STORE_SECRET_RECORD_MAGIC.len()
                + 1
                + LOCAL_STORE_SECRET_KEY_ID_LENGTH
                + STORE_SECRET_KEY_LENGTH,
        ));
        record.extend_from_slice(LOCAL_STORE_SECRET_RECORD_MAGIC);
        record.push(LOCAL_STORE_SECRET_RECORD_VERSION);
        record.extend_from_slice(self.key_id.as_bytes());
        record.extend_from_slice(self.store_secret_key.as_bytes());
        record
    }

    /// Decode one keyring record into the runtime store-secret input.
    fn decode_record(
        application_id: &ApplicationId,
        profile: &LocalStoreSecretProfile,
        record: &[u8],
    ) -> LocalStoreSecretResult<Self> {
        let Some(remainder) = record.strip_prefix(LOCAL_STORE_SECRET_RECORD_MAGIC) else {
            return InvalidRecordSnafu {
                application_id: application_id.clone(),
                profile: profile.clone(),
                message: "record magic did not match".to_string(),
            }
            .fail();
        };
        let Some((&version, remainder)) = remainder.split_first() else {
            return InvalidRecordSnafu {
                application_id: application_id.clone(),
                profile: profile.clone(),
                message: "record ended before fixed fields".to_string(),
            }
            .fail();
        };
        ensure!(
            version == LOCAL_STORE_SECRET_RECORD_VERSION,
            InvalidRecordSnafu {
                application_id: application_id.clone(),
                profile: profile.clone(),
                message: format!(
                    "record version {version} is unsupported; expected {LOCAL_STORE_SECRET_RECORD_VERSION}"
                ),
            }
        );
        let expected_remainder = LOCAL_STORE_SECRET_KEY_ID_LENGTH + STORE_SECRET_KEY_LENGTH;
        ensure!(
            remainder.len() == expected_remainder,
            InvalidRecordSnafu {
                application_id: application_id.clone(),
                profile: profile.clone(),
                message: format!(
                    "record body was {} bytes; expected {expected_remainder}",
                    remainder.len()
                ),
            }
        );
        let (key_id, key) = remainder.split_at(LOCAL_STORE_SECRET_KEY_ID_LENGTH);
        let key_id = StoreSecretKeyId::from_bytes(
            key_id
                .try_into()
                .expect("validated local store-secret key id length"),
        );
        let store_secret_key = StoreSecretKey::try_from_slice(key).map_err(|source| {
            LocalStoreSecretError::InvalidRecord {
                application_id: application_id.clone(),
                profile: profile.clone(),
                message: source.to_string(),
            }
        })?;
        Ok(Self {
            key_id,
            store_secret_key,
        })
    }
}

/// Load an existing store secret for one application/profile slot.
///
/// # Errors
///
/// Returns [`LocalStoreSecretError::Missing`] if the slot has not been
/// initialised, or another [`LocalStoreSecretError`] when local secret storage
/// cannot be accessed or the stored record is malformed.
///
/// # Panics
///
/// On Android, this function panics if no default keyring store is installed
/// and the application or its framework has yet to initialise the Android
/// context via `ndk_context`.
pub fn load_local_store_secret(
    application_id: &ApplicationId,
    profile: &LocalStoreSecretProfile,
) -> LocalStoreSecretResult<LoadedLocalStoreSecret> {
    let entry = local_store_secret_entry(application_id, profile)?;
    let record = read_local_store_secret_record(&entry, application_id, profile)?;
    LoadedLocalStoreSecret::decode_record(application_id, profile, record.as_slice())
}

/// Load an existing store secret, or create it on first run.
///
/// Contract: first-run creation for one application/profile is expected to be
/// driven by one process at a time. Concurrent loads are fine once the slot has
/// been initialised, but concurrent creators may overwrite each other because
/// keyring does not provide a portable create-if-absent operation.
///
/// # Errors
///
/// Returns [`LocalStoreSecretError`] if local secret storage cannot be accessed,
/// key generation fails, or the stored/generated record cannot be read back.
///
/// # Panics
///
/// On Android, this function panics if no default keyring store is installed
/// and the application or its framework has yet to initialise the Android
/// context via `ndk_context`.
pub fn load_or_create_local_store_secret(
    application_id: &ApplicationId,
    profile: &LocalStoreSecretProfile,
) -> LocalStoreSecretResult<LoadedLocalStoreSecret> {
    match load_local_store_secret(application_id, profile) {
        Ok(secret) => Ok(secret),
        Err(LocalStoreSecretError::Missing { .. }) => {
            let entry = local_store_secret_entry(application_id, profile)?;
            let created = generate_local_store_secret()?;
            let record = created.encode_record();
            entry
                .set_secret(record.as_slice())
                .with_context(|_| WriteSnafu {
                    application_id: application_id.clone(),
                    profile: profile.clone(),
                })?;
            // Read the value back to increase the probability that we get a consistent value when
            // racing with another process trying to install the same profile.
            load_local_store_secret(application_id, profile)
        }
        Err(error) => Err(error),
    }
}

/// Build the keyring entry address for one application/profile slot.
fn local_store_secret_entry(
    application_id: &ApplicationId,
    profile: &LocalStoreSecretProfile,
) -> LocalStoreSecretResult<Entry> {
    ensure_default_local_secret_store()?;
    let account = local_store_secret_account(application_id, profile)?;
    Entry::new(LOCAL_STORE_SECRET_SERVICE, &account).with_context(|_| BuildEntrySnafu {
        application_id: application_id.clone(),
        profile: profile.clone(),
    })
}

/// Ensure callers get a usable keyring backend before entry construction.
fn ensure_default_local_secret_store() -> LocalStoreSecretResult<()> {
    if keyring_core::get_default_store().is_some() {
        return Ok(());
    }
    install_default_local_secret_store()
}

/*
 * We intentionally initialise the backing stores directly instead of depending on
 * the `keyring` convenience crate. Upstream treats that crate as sample/glue
 * code, and its dependency graph includes stores we do not use. Local
 * store-secret loading should either use a persistent backend we chose
 * explicitly or fail with an actionable setup error.
 */

/// Install the persistent OS-backed keyring store selected for this target.
#[cfg(target_os = "macos")]
fn install_default_local_secret_store() -> LocalStoreSecretResult<()> {
    let store =
        apple_native_keyring_store::keychain::Store::new().context(InitialiseStorageSnafu)?;
    keyring_core::set_default_store(store);
    Ok(())
}

/// Install the persistent OS-backed keyring store selected for this target.
#[cfg(target_os = "ios")]
fn install_default_local_secret_store() -> LocalStoreSecretResult<()> {
    let store =
        apple_native_keyring_store::protected::Store::new().context(InitialiseStorageSnafu)?;
    keyring_core::set_default_store(store);
    Ok(())
}

/// Install the persistent OS-backed keyring store selected for this target.
#[cfg(target_os = "android")]
fn install_default_local_secret_store() -> LocalStoreSecretResult<()> {
    let store = android_native_keyring_store::Store::new().context(InitialiseStorageSnafu)?;
    keyring_core::set_default_store(store);
    Ok(())
}

/// Install the persistent OS-backed keyring store selected for this target.
#[cfg(target_os = "windows")]
fn install_default_local_secret_store() -> LocalStoreSecretResult<()> {
    let store = windows_native_keyring_store::Store::new().context(InitialiseStorageSnafu)?;
    keyring_core::set_default_store(store);
    Ok(())
}

/// Install the persistent OS-backed keyring store selected for this target.
#[cfg(target_os = "linux")]
fn install_default_local_secret_store() -> LocalStoreSecretResult<()> {
    let store = dbus_secret_service_keyring_store::Store::new().context(InitialiseStorageSnafu)?;
    keyring_core::set_default_store(store);
    Ok(())
}

/// Fail fast on targets without a chosen persistent OS-backed store.
#[cfg(not(any(
    target_os = "android",
    target_os = "ios",
    target_os = "linux",
    target_os = "macos",
    target_os = "windows",
)))]
fn install_default_local_secret_store() -> LocalStoreSecretResult<()> {
    super::UnsupportedPersistentStoreSnafu {
        target_os: std::env::consts::OS,
    }
    .fail()
}

/// Read the opaque stored keyring bytes for one local secret entry.
fn read_local_store_secret_record(
    entry: &Entry,
    application_id: &ApplicationId,
    profile: &LocalStoreSecretProfile,
) -> LocalStoreSecretResult<Zeroizing<Vec<u8>>> {
    match entry.get_secret() {
        Ok(record) => Ok(Zeroizing::new(record)),
        Err(KeyringError::NoEntry) => Err(LocalStoreSecretError::Missing {
            application_id: application_id.clone(),
            profile: profile.clone(),
        }),
        Err(source) => Err(LocalStoreSecretError::Read {
            application_id: application_id.clone(),
            profile: profile.clone(),
            source,
        }),
    }
}

/// Generate a new store-secret key and matching persistent key id.
fn generate_local_store_secret() -> LocalStoreSecretResult<LoadedLocalStoreSecret> {
    let store_secret_key = StoreSecretKey::generate().context(GenerateKeySnafu)?;
    let key_id = StoreSecretKeyId::generate();
    Ok(LoadedLocalStoreSecret {
        key_id,
        store_secret_key,
    })
}

/// Derive the keyring account name from non-secret application/profile context.
fn local_store_secret_account(
    application_id: &ApplicationId,
    profile: &LocalStoreSecretProfile,
) -> LocalStoreSecretResult<String> {
    let application_id = application_id.to_string();
    ensure_portable_selector(&application_id).map_err(|message| {
        LocalStoreSecretError::ApplicationIdNotPortable {
            application_id: application_id.clone(),
            message,
        }
    })?;
    let separator = super::LOCAL_STORE_SECRET_ACCOUNT_SEPARATOR;
    let account = format!(
        "{LOCAL_STORE_SECRET_ACCOUNT_PREFIX}{separator}{application_id}{separator}{profile}"
    );
    ensure!(
        account.len() <= LOCAL_STORE_SECRET_ACCOUNT_MAX_BYTES,
        AccountTooLongSnafu {
            maximum: LOCAL_STORE_SECRET_ACCOUNT_MAX_BYTES,
            actual: account.len(),
        }
    );
    Ok(account)
}

/// Install the keyring sample store for tests before creating local entries.
///
/// Keyring's default store is process-global. Test code must agree on this
/// single sample store; installing a different store later is a test isolation
/// bug and this helper asserts rather than silently replacing it.
///
/// # Errors
///
/// This helper currently returns [`Ok`] after the one-time installation has
/// succeeded. The controlled sample-store configuration is expected to be
/// infallible for tests.
///
/// # Panics
///
/// Panics if the sample store cannot be installed or if another default store
/// replaced it after installation.
#[cfg(any(test, feature = "test-support"))]
pub fn install_local_store_secret_test_store() -> LocalStoreSecretResult<()> {
    use std::{collections::HashMap, sync::LazyLock};

    static INSTALL: LazyLock<()> = LazyLock::new(|| {
        let store = keyring_core::sample::Store::new_with_configuration(&HashMap::from([(
            "persist", "false",
        )]))
        .expect("local store-secret sample store should install for tests");
        keyring_core::set_default_store(store);
    });
    LazyLock::force(&INSTALL);
    let store = keyring_core::get_default_store()
        .expect("local store-secret sample store should be installed for tests");
    assert!(
        store.vendor().starts_with("Sample store,"),
        "local store-secret tests require the process-global sample keyring store"
    );
    Ok(())
}

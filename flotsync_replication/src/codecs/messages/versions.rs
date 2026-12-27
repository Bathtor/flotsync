//! Shared compact and self-describing version-vector protobuf codecs.

use super::{
    MemberCountContext,
    VersionVectorCodecError,
    common::version_vector_codec_error::{
        EmptyFullVectorSnafu,
        EncodeSnafu,
        InvalidMemberCountSnafu,
        InvalidOverridePositionSnafu,
        InvalidOverrideSnafu,
        MemberCountMismatchSnafu,
        MemberCountTooLargeSnafu,
        MissingVersionsBodySnafu,
        SingletonOverrideSnafu,
        VersionBoundTooLargeSnafu,
    },
};
use crate::MAX_VERSION_VALUE;
use flotsync_core::versions::{OverrideVersion, PureVersionVector, VersionVector};
use flotsync_messages::{
    buffa::{Message as _, MessageField},
    proto::{
        self,
        DecodeProto,
        DecodeProtoView,
        DecodeProtoViewWith,
        DecodeProtoWith,
        EncodeProto,
    },
    versions as versions_proto,
};
use snafu::prelude::*;
use std::{borrow::Cow, num::NonZeroUsize};

/// Encodes a version vector in the self-describing protobuf format used by the
/// SQLite replication store.
///
/// The bytes record the member count and preserve the vector's representation.
/// The caller must track which group and member order the vector describes.
///
/// The vector must have at least one member and its member count must fit in
/// a `u32`. Every version must be at most [`MAX_VERSION_VALUE`]. A `Full` vector
/// must have at least one entry. An `Override` vector must have a zero-based
/// position below the member count and an override version greater than the
/// group version. An override requires at least two members because
/// version-vector comparisons can panic on singleton overrides.
///
/// # Errors
///
/// Returns an error if the vector violates these requirements or its encoding
/// exceeds the protobuf message size limit.
pub fn encode_version_vector(
    version_vector: &VersionVector,
) -> Result<Vec<u8>, VersionVectorEncodingError> {
    validate_version_vector_for_encoding(version_vector)?;
    let proto = VersionVectorProtoCodec::from(version_vector).encode_proto();
    let bytes = proto.try_encode_to_vec().context(EncodeSnafu)?;
    Ok(bytes)
}

/// Decodes a version vector from the self-describing protobuf format used by
/// the SQLite replication store.
///
/// Decoding preserves the member count and the `Full`, `Override`, or `Synced`
/// representation. Re-encoding may produce different bytes. The caller must
/// supply the group and member order from its own context and check that the
/// decoded member count matches that context.
///
/// # Errors
///
/// Returns an error if the protobuf is malformed, the representation is missing,
/// a `Full` vector's entry count differs from the declared member count, or the
/// vector violates the requirements of [`encode_version_vector`].
pub fn decode_version_vector(bytes: &[u8]) -> Result<VersionVector, VersionVectorDecodingError> {
    let adapter = VersionVectorProtoCodec::decode_proto_from_slice(bytes)?;
    Ok(adapter.into_version_vector())
}

/// Reports that a version vector cannot be represented in the stored format.
#[derive(Debug, Snafu)]
pub struct VersionVectorEncodingError(VersionVectorCodecError);

/// Reports invalid protobuf bytes or an invalid vector in the stored format.
#[derive(Debug, Snafu)]
pub struct VersionVectorDecodingError(VersionVectorCodecError);

/// Trait-backed adapter for the context-dependent compact protobuf form.
///
/// Borrowed adapters encode without cloning the domain vector. Decoding always
/// creates an owned adapter and immediately exposes the domain value through
/// [`Self::into_version_vector`].
pub(crate) struct CompactVersionVectorProtoCodec<'a>(Cow<'a, VersionVector>);

impl<'a> From<&'a VersionVector> for CompactVersionVectorProtoCodec<'a> {
    fn from(version_vector: &'a VersionVector) -> Self {
        Self(Cow::Borrowed(version_vector))
    }
}

impl CompactVersionVectorProtoCodec<'_> {
    /// Consume a decoded adapter and return its domain vector.
    pub(crate) fn into_version_vector(self) -> VersionVector {
        self.0.into_owned()
    }
}

impl EncodeProto for CompactVersionVectorProtoCodec<'_> {
    type Proto = versions_proto::CompactVersionVector;

    fn encode_proto(&self) -> Self::Proto {
        encode_compact_version_vector(self.0.as_ref())
    }
}

impl proto::ProtoCodecWith<MemberCountContext> for CompactVersionVectorProtoCodec<'static> {
    type DecodeError = VersionVectorCodecError;

    fn from_proto_with(
        mut proto: Self::Proto,
        context: MemberCountContext,
    ) -> Result<Self, Self::DecodeError> {
        let Some(versions) = proto.versions.take() else {
            return MissingVersionsBodySnafu.fail();
        };
        let version_vector = decode_version_vector_body(versions, context.member_count())?;
        Ok(Self(Cow::Owned(version_vector)))
    }
}

impl DecodeProtoViewWith<MemberCountContext> for CompactVersionVectorProtoCodec<'static> {
    type Error = VersionVectorCodecError;
    type ProtoView<'a> = versions_proto::CompactVersionVectorView<'a>;

    fn decode_proto_view_with(
        proto: &Self::ProtoView<'_>,
        context: MemberCountContext,
    ) -> Result<Self, Self::Error> {
        let Some(versions) = proto.versions.as_ref() else {
            return MissingVersionsBodySnafu.fail();
        };
        let version_vector = decode_version_vector_view_body(versions, context.member_count())?;
        Ok(Self(Cow::Owned(version_vector)))
    }
}

/// Trait-backed adapter for the self-describing protobuf form.
pub(crate) struct VersionVectorProtoCodec<'a>(Cow<'a, VersionVector>);

impl<'a> From<&'a VersionVector> for VersionVectorProtoCodec<'a> {
    fn from(version_vector: &'a VersionVector) -> Self {
        Self(Cow::Borrowed(version_vector))
    }
}

impl VersionVectorProtoCodec<'_> {
    /// Consume a decoded adapter and return its domain vector.
    pub(crate) fn into_version_vector(self) -> VersionVector {
        self.0.into_owned()
    }
}

impl EncodeProto for VersionVectorProtoCodec<'_> {
    type Proto = versions_proto::VersionVector;

    fn encode_proto(&self) -> Self::Proto {
        versions_proto::VersionVector {
            num_members: u32::try_from(self.0.num_members().get())
                .expect("version-vector member count must fit into u32"),
            compact: MessageField::some(
                CompactVersionVectorProtoCodec::from(self.0.as_ref()).encode_proto(),
            ),
            ..versions_proto::VersionVector::default()
        }
    }
}

impl DecodeProto for VersionVectorProtoCodec<'static> {
    type Error = VersionVectorCodecError;
    type Proto = versions_proto::VersionVector;

    fn decode_proto(mut proto: Self::Proto) -> Result<Self, Self::Error> {
        let num_members = usize::try_from(proto.num_members)
            .expect("u32 version-vector member count must fit into usize");
        let Some(num_members) = NonZeroUsize::new(num_members) else {
            return InvalidMemberCountSnafu.fail();
        };
        let Some(compact) = proto.compact.take() else {
            return MissingVersionsBodySnafu.fail();
        };
        let compact = CompactVersionVectorProtoCodec::decode_proto_with(
            compact,
            MemberCountContext::new(num_members),
        )?;
        Ok(Self(Cow::Owned(compact.into_version_vector())))
    }
}

impl DecodeProtoView for VersionVectorProtoCodec<'static> {
    type Error = VersionVectorCodecError;
    type ProtoView<'a> = versions_proto::VersionVectorView<'a>;

    fn decode_proto_view(proto: &Self::ProtoView<'_>) -> Result<Self, Self::Error> {
        let num_members = usize::try_from(proto.num_members)
            .expect("u32 version-vector member count must fit into usize");
        let Some(num_members) = NonZeroUsize::new(num_members) else {
            return InvalidMemberCountSnafu.fail();
        };
        let Some(compact) = proto.compact.as_option() else {
            return MissingVersionsBodySnafu.fail();
        };
        let compact = CompactVersionVectorProtoCodec::decode_proto_view_with(
            compact,
            MemberCountContext::new(num_members),
        )?;
        Ok(Self(Cow::Owned(compact.into_version_vector())))
    }
}

/// Checks the count and representation invariants before using the infallible
/// encoding adapter.
fn validate_version_vector_for_encoding(
    version_vector: &VersionVector,
) -> Result<(), VersionVectorCodecError> {
    // Reading the domain count of a full vector can panic when its entries are empty.
    let num_members = match version_vector {
        VersionVector::Full(vector) => vector.0.len(),
        VersionVector::Override { num_members, .. } | VersionVector::Synced { num_members, .. } => {
            num_members.get()
        }
    };
    ensure!(
        u32::try_from(num_members).is_ok(),
        MemberCountTooLargeSnafu { num_members }
    );

    match version_vector {
        VersionVector::Full(vector) => validate_full_version_vector(&vector.0),
        VersionVector::Override {
            num_members,
            version,
        } => {
            // A position in range for the checked member count also fits in u32.
            validate_override_version(
                version.group_version(),
                version.override_position,
                version.override_version(),
                *num_members,
            )?;
            Ok(())
        }
        VersionVector::Synced { version, .. } => {
            ensure_version_vector_bound("synced.group_version", *version)
        }
    }
}

/// Encode the shared compact body used by both protobuf forms.
fn encode_compact_version_vector(
    version_vector: &VersionVector,
) -> versions_proto::CompactVersionVector {
    let versions = match version_vector {
        VersionVector::Full(vector) => versions_proto::compact_version_vector::Versions::Full(
            Box::new(versions_proto::FullVersionVector {
                entries: vector.0.to_vec(),
                ..versions_proto::FullVersionVector::default()
            }),
        ),
        VersionVector::Override { version, .. } => {
            versions_proto::compact_version_vector::Versions::Override(Box::new(
                versions_proto::OverrideVersionVector {
                    group_version: version.group_version(),
                    override_position: u32::try_from(version.override_position)
                        .expect("version-vector override position must fit into u32"),
                    override_version: version.override_version(),
                    ..versions_proto::OverrideVersionVector::default()
                },
            ))
        }
        VersionVector::Synced { version, .. } => {
            versions_proto::compact_version_vector::Versions::Synced(Box::new(
                versions_proto::SyncedVersionVector {
                    group_version: *version,
                    ..versions_proto::SyncedVersionVector::default()
                },
            ))
        }
    };
    versions_proto::CompactVersionVector {
        versions: Some(versions),
        ..versions_proto::CompactVersionVector::default()
    }
}

/// Decode one owned compact representation body.
fn decode_version_vector_body(
    versions: versions_proto::compact_version_vector::Versions,
    num_members: NonZeroUsize,
) -> Result<VersionVector, VersionVectorCodecError> {
    match versions {
        versions_proto::compact_version_vector::Versions::Full(full) => {
            decode_full_version_vector(full.entries, num_members)
        }
        versions_proto::compact_version_vector::Versions::Override(override_vector) => {
            decode_override_version_vector(
                override_vector.group_version,
                override_vector.override_position,
                override_vector.override_version,
                num_members,
            )
        }
        versions_proto::compact_version_vector::Versions::Synced(synced) => {
            decode_synced_version_vector(synced.group_version, num_members)
        }
    }
}

/// Decode one borrowed compact representation body.
fn decode_version_vector_view_body(
    versions: &versions_proto::compact_version_vector::VersionsView<'_>,
    num_members: NonZeroUsize,
) -> Result<VersionVector, VersionVectorCodecError> {
    match versions {
        versions_proto::compact_version_vector::VersionsView::Full(full) => {
            decode_full_version_vector(full.entries.to_vec(), num_members)
        }
        versions_proto::compact_version_vector::VersionsView::Override(override_vector) => {
            decode_override_version_vector(
                override_vector.group_version,
                override_vector.override_position,
                override_vector.override_version,
                num_members,
            )
        }
        versions_proto::compact_version_vector::VersionsView::Synced(synced) => {
            decode_synced_version_vector(synced.group_version, num_members)
        }
    }
}

/// Decode and validate the explicit full-vector representation.
fn decode_full_version_vector(
    entries: Vec<u64>,
    num_members: NonZeroUsize,
) -> Result<VersionVector, VersionVectorCodecError> {
    validate_full_version_vector(&entries)?;
    ensure!(
        entries.len() == num_members.get(),
        MemberCountMismatchSnafu {
            expected_members: num_members.get(),
            actual_members: entries.len(),
        }
    );
    Ok(VersionVector::Full(PureVersionVector::from(entries)))
}

/// Checks that a full vector has entries and that each is a supported version.
fn validate_full_version_vector(entries: &[u64]) -> Result<(), VersionVectorCodecError> {
    ensure!(!entries.is_empty(), EmptyFullVectorSnafu);
    for version in entries.iter().copied() {
        ensure_version_vector_bound("full.entries", version)?;
    }
    Ok(())
}

/// Decode and validate the single-member override representation.
fn decode_override_version_vector(
    group_version: u64,
    override_position: u32,
    override_version: u64,
    num_members: NonZeroUsize,
) -> Result<VersionVector, VersionVectorCodecError> {
    let override_position =
        usize::try_from(override_position).expect("u32 override position must fit into usize");
    let version = validate_override_version(
        group_version,
        override_position,
        override_version,
        num_members,
    )?;
    Ok(VersionVector::Override {
        num_members,
        version,
    })
}

/// Checks that an override applies to a multi-member vector and describes a
/// supported, strictly higher version at a valid position.
fn validate_override_version(
    group_version: u64,
    override_position: usize,
    override_version: u64,
    num_members: NonZeroUsize,
) -> Result<OverrideVersion, VersionVectorCodecError> {
    ensure!(num_members.get() > 1, SingletonOverrideSnafu);
    ensure_version_vector_bound("override.group_version", group_version)?;
    ensure_version_vector_bound("override.override_version", override_version)?;
    ensure!(
        override_position < num_members.get(),
        InvalidOverridePositionSnafu {
            num_members: num_members.get(),
            override_position,
        }
    );
    OverrideVersion::new_opt(group_version, override_position, override_version).context(
        InvalidOverrideSnafu {
            group_version,
            override_position,
            override_version,
        },
    )
}

/// Rejects versions reserved by the replication protocol.
fn ensure_version_vector_bound(
    field: &'static str,
    version: u64,
) -> Result<(), VersionVectorCodecError> {
    ensure!(
        version <= MAX_VERSION_VALUE,
        VersionBoundTooLargeSnafu { field, version }
    );
    Ok(())
}

/// Decode and validate the fully synchronised representation.
fn decode_synced_version_vector(
    group_version: u64,
    num_members: NonZeroUsize,
) -> Result<VersionVector, VersionVectorCodecError> {
    ensure_version_vector_bound("synced.group_version", group_version)?;
    Ok(VersionVector::Synced {
        num_members,
        version: group_version,
    })
}

#[cfg(test)]
mod tests {
    //! Checks the public byte format and the shared adapter invariants.

    use super::{
        CompactVersionVectorProtoCodec,
        MemberCountContext,
        VersionVectorCodecError,
        VersionVectorDecodingError,
        VersionVectorEncodingError,
        VersionVectorProtoCodec,
        versions_proto::{self, compact_version_vector::Versions},
    };
    use crate::{MAX_VERSION_VALUE, decode_version_vector, encode_version_vector};
    use flotsync_core::versions::{OverrideVersion, PureVersionVector, VersionVector};
    use flotsync_messages::{
        buffa::{Message as _, MessageField},
        proto::{DecodeProtoView, DecodeProtoViewWith, DecodeProtoWith, ProtoInputDecodeError},
    };
    use std::{mem::discriminant, num::NonZeroUsize};

    #[test]
    fn version_vector_bytes_preserve_each_representation() {
        let vectors = [
            VersionVector::Full(PureVersionVector::from([5])),
            VersionVector::Full(PureVersionVector::from([3, MAX_VERSION_VALUE, 5])),
            VersionVector::initial(NonZeroUsize::MIN),
            VersionVector::Synced {
                num_members: NonZeroUsize::new(4).expect("four members"),
                version: MAX_VERSION_VALUE,
            },
            VersionVector::Override {
                num_members: NonZeroUsize::new(3).expect("three members"),
                version: OverrideVersion::new(7, 1, MAX_VERSION_VALUE),
            },
        ];
        for expected in vectors {
            let bytes = encode_version_vector(&expected).expect("vector should encode");
            let decoded = decode_version_vector(&bytes).expect("vector should decode");
            assert_eq!(discriminant(&decoded), discriminant(&expected));
            assert_eq!(decoded, expected);
        }
    }

    #[test]
    fn version_vector_bytes_decode_the_stored_full_vector_format() {
        let bytes = [
            0x08, 0x02, // The member count is two.
            0x12, 0x06, // The compact body is six bytes.
            0x0a, 0x04, // The full representation is four bytes.
            0x0a, 0x02, 0x05, 0x09, // The packed entries are 5 and 9.
        ];
        let decoded = decode_version_vector(&bytes).expect("stored vector should decode");
        assert!(matches!(
            decoded,
            VersionVector::Full(entries) if entries == PureVersionVector::from([5, 9])
        ));
    }

    #[test]
    fn version_vector_bytes_handle_the_protobuf_member_count_limit() {
        let largest_protobuf_count = usize::try_from(u32::MAX).expect("u32 count fits");
        let largest_member_count =
            NonZeroUsize::new(largest_protobuf_count).expect("positive count");
        let vector = VersionVector::Override {
            num_members: largest_member_count,
            version: OverrideVersion::new(0, largest_protobuf_count - 1, 1),
        };
        let bytes = encode_version_vector(&vector).expect("largest count should encode");
        assert!(bytes.len() < 32, "the encoded vector should remain compact");
        let decoded = decode_version_vector(&bytes).expect("largest count should decode");
        assert_eq!(discriminant(&decoded), discriminant(&vector));
        assert_eq!(decoded, vector);
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn version_vector_bytes_reject_unrepresentable_member_count() {
        let num_members = NonZeroUsize::new(u32::MAX as usize + 1).expect("positive count");
        let vector = VersionVector::initial(num_members);

        assert!(matches!(
            encode_version_vector(&vector),
            Err(VersionVectorEncodingError(
                VersionVectorCodecError::MemberCountTooLarge {
                    num_members: count,
                    ..
                }
            )) if count == num_members.get()
        ));
    }

    #[test]
    fn version_vector_bytes_reject_invalid_in_memory_vectors() {
        let empty_full = VersionVector::Full(PureVersionVector(Box::default()));
        assert!(matches!(
            encoding_error(&empty_full),
            VersionVectorCodecError::EmptyFullVector
        ));

        let singleton_override = VersionVector::Override {
            num_members: NonZeroUsize::MIN,
            version: OverrideVersion::new(0, 0, 1),
        };
        assert!(matches!(
            encoding_error(&singleton_override),
            VersionVectorCodecError::SingletonOverride { .. }
        ));

        let two_members = NonZeroUsize::new(2).expect("two members");
        for position in [two_members.get(), usize::MAX] {
            let out_of_range_override = VersionVector::Override {
                num_members: two_members,
                version: OverrideVersion::new(0, position, 1),
            };
            assert!(matches!(
                encoding_error(&out_of_range_override),
                VersionVectorCodecError::InvalidOverridePosition {
                    num_members: 2,
                    override_position,
                } if override_position == position
            ));
        }

        let reserved_versions = [
            (
                VersionVector::Full(PureVersionVector::from([0, u64::MAX])),
                "full.entries",
            ),
            (
                VersionVector::Synced {
                    num_members: two_members,
                    version: u64::MAX,
                },
                "synced.group_version",
            ),
            (
                VersionVector::Override {
                    num_members: two_members,
                    version: OverrideVersion::new(0, 0, u64::MAX),
                },
                "override.override_version",
            ),
        ];
        for (vector, field) in reserved_versions {
            assert_reserved_version(&encoding_error(&vector), field);
        }
    }

    #[test]
    fn version_vector_bytes_reject_invalid_protobuf() {
        assert!(matches!(
            decode_version_vector(&[0x12, 0x01]),
            Err(VersionVectorDecodingError(
                VersionVectorCodecError::Decode { .. }
            ))
        ));
    }

    #[test]
    fn version_vector_bytes_reject_invalid_counts_and_missing_bodies() {
        let missing_compact = versions_proto::VersionVector {
            num_members: 1,
            ..versions_proto::VersionVector::default()
        };
        for proto in [missing_compact, stored_proto(1, None)] {
            assert!(matches!(
                decoding_error(&proto),
                VersionVectorCodecError::MissingVersionsBody
            ));
        }
        assert!(matches!(
            decoding_error(&stored_proto(0, Some(Versions::Synced(Box::default())))),
            VersionVectorCodecError::InvalidMemberCount
        ));
        assert!(matches!(
            decoding_error(&stored_proto(1, Some(Versions::Full(Box::default())))),
            VersionVectorCodecError::EmptyFullVector
        ));

        let full = versions_proto::FullVersionVector {
            entries: vec![1],
            ..versions_proto::FullVersionVector::default()
        };
        assert!(matches!(
            decoding_error(&stored_proto(2, Some(Versions::Full(Box::new(full))))),
            VersionVectorCodecError::MemberCountMismatch {
                expected_members: 2,
                actual_members: 1,
            }
        ));
    }

    #[test]
    fn version_vector_bytes_reject_invalid_override_positions_and_order() {
        let invalid_override = versions_proto::OverrideVersionVector {
            group_version: 3,
            override_version: 2,
            ..versions_proto::OverrideVersionVector::default()
        };
        assert!(matches!(
            decoding_error(&stored_override_proto(2, invalid_override)),
            VersionVectorCodecError::InvalidOverride {
                group_version: 3,
                override_position: 0,
                override_version: 2,
            }
        ));
        let out_of_range_override = versions_proto::OverrideVersionVector {
            override_position: 2,
            override_version: 4,
            ..versions_proto::OverrideVersionVector::default()
        };
        assert!(matches!(
            decoding_error(&stored_override_proto(2, out_of_range_override)),
            VersionVectorCodecError::InvalidOverridePosition {
                num_members: 2,
                override_position: 2,
            }
        ));
    }

    #[test]
    fn version_vector_bytes_reject_reserved_payload_versions() {
        let full = versions_proto::FullVersionVector {
            entries: vec![u64::MAX],
            ..versions_proto::FullVersionVector::default()
        };
        let synced = versions_proto::SyncedVersionVector {
            group_version: u64::MAX,
            ..versions_proto::SyncedVersionVector::default()
        };
        let reserved_override_base = versions_proto::OverrideVersionVector {
            group_version: u64::MAX,
            override_version: 4,
            ..versions_proto::OverrideVersionVector::default()
        };
        let reserved_override_version = versions_proto::OverrideVersionVector {
            override_version: u64::MAX,
            ..versions_proto::OverrideVersionVector::default()
        };
        let reserved_versions = [
            (
                stored_proto(1, Some(Versions::Full(Box::new(full)))),
                "full.entries",
            ),
            (
                stored_proto(1, Some(Versions::Synced(Box::new(synced)))),
                "synced.group_version",
            ),
            (
                stored_override_proto(2, reserved_override_base),
                "override.group_version",
            ),
            (
                stored_override_proto(2, reserved_override_version),
                "override.override_version",
            ),
        ];
        for (proto, field) in reserved_versions {
            assert_reserved_version(&decoding_error(&proto), field);
        }
    }

    #[test]
    fn version_vector_codecs_reject_singleton_overrides() {
        let override_version = versions_proto::OverrideVersionVector {
            override_version: 1,
            ..versions_proto::OverrideVersionVector::default()
        };
        let payload = stored_override_proto(1, override_version);
        let context = MemberCountContext::new(NonZeroUsize::MIN);
        let compact_payload = payload.compact.encode_to_vec();
        let stored_bytes = payload.encode_to_vec();

        assert!(matches!(
            CompactVersionVectorProtoCodec::decode_proto_with((*payload.compact).clone(), context),
            Err(VersionVectorCodecError::SingletonOverride { .. })
        ));
        assert!(matches!(
            CompactVersionVectorProtoCodec::try_decode_proto_view_from_slice_with(
                &compact_payload,
                context,
            ),
            Err(ProtoInputDecodeError::Convert {
                source: VersionVectorCodecError::SingletonOverride { .. },
            })
        ));
        assert!(matches!(
            VersionVectorProtoCodec::try_decode_proto_view_from_slice(&stored_bytes),
            Err(ProtoInputDecodeError::Convert {
                source: VersionVectorCodecError::SingletonOverride { .. },
            })
        ));
        assert!(matches!(
            decode_version_vector(&stored_bytes),
            Err(VersionVectorDecodingError(
                VersionVectorCodecError::SingletonOverride { .. }
            ))
        ));
    }

    /// Extracts the typed cause returned when encoding an invalid vector.
    fn encoding_error(vector: &VersionVector) -> VersionVectorCodecError {
        let VersionVectorEncodingError(error) =
            encode_version_vector(vector).expect_err("invalid vector should fail encoding");
        error
    }

    /// Extracts the typed cause returned when reading an invalid payload.
    fn decoding_error(proto: &versions_proto::VersionVector) -> VersionVectorCodecError {
        let VersionVectorDecodingError(error) = decode_version_vector(&proto.encode_to_vec())
            .expect_err("invalid vector should fail decoding");
        error
    }

    /// Checks that validation rejected the reserved version in the expected field.
    fn assert_reserved_version(error: &VersionVectorCodecError, field: &str) {
        assert!(
            matches!(
                error,
                VersionVectorCodecError::VersionBoundTooLarge {
                    field: actual_field,
                    version: u64::MAX,
                } if *actual_field == field
            ),
            "expected reserved version in {field}, got {error:?}"
        );
    }

    /// Builds a self-describing test payload with an override.
    fn stored_override_proto(
        num_members: u32,
        entry: versions_proto::OverrideVersionVector,
    ) -> versions_proto::VersionVector {
        stored_proto(num_members, Some(Versions::Override(Box::new(entry))))
    }

    /// Builds a self-describing test payload with the selected compact body.
    fn stored_proto(num_members: u32, versions: Option<Versions>) -> versions_proto::VersionVector {
        versions_proto::VersionVector {
            num_members,
            compact: MessageField::some(versions_proto::CompactVersionVector {
                versions,
                ..versions_proto::CompactVersionVector::default()
            }),
            ..versions_proto::VersionVector::default()
        }
    }
}

//! Consumer-side checks for the feature-gated opaque replication fixtures.

use flotsync_replication::{
    ApplicationReadToken,
    DataChangeLineage,
    GroupReadToken,
    MAX_VERSION_VALUE,
    MigrationId,
    deps::{flotsync_core::GroupId, uuid::Uuid},
    test_support::{data_change_read_position, group_read_token, publish_receipt},
};

#[test]
fn group_read_token_round_trips_initial_and_later_positions() {
    let group = GroupId(Uuid::from_u128(1));
    let initial = group_read_token(group, 0);
    let later = group_read_token(group, 128);
    let last = group_read_token(group, MAX_VERSION_VALUE);

    assert_ne!(initial, later);
    assert_ne!(later, last);
    for token in [initial, later, last] {
        assert_eq!(token.group_id(), group);
        let decoded = GroupReadToken::from_bytes(&token.to_bytes())
            .expect("fixture token should decode using the production codec");
        assert_eq!(decoded, token);
    }
}

#[test]
fn publish_receipt_pairs_the_update_with_its_applied_position() {
    let group = GroupId(Uuid::from_u128(2));
    for version in [1, 128, MAX_VERSION_VALUE] {
        let receipt = publish_receipt(group, version);

        assert_eq!(receipt.update_id.node_index, 0);
        assert_eq!(receipt.update_id.version, version);
        assert_eq!(receipt.read_token, group_read_token(group, version));
    }
}

#[test]
fn listener_positions_advance_then_replace_the_predecessor() {
    let predecessor = GroupId(Uuid::from_u128(3));
    let successor = GroupId(Uuid::from_u128(4));
    let migration_id = MigrationId {
        old_group_id: predecessor,
        new_group_id: successor,
    };
    let initial = data_change_read_position(
        DataChangeLineage::GroupIntroduced,
        group_read_token(predecessor, 0),
    );
    let update = data_change_read_position(
        DataChangeLineage::Update,
        group_read_token(predecessor, 128),
    );
    let lineage = DataChangeLineage::GroupReplacement { migration_id };
    let replacement = data_change_read_position(lineage, group_read_token(successor, 0));
    let mut applied = ApplicationReadToken::default();

    applied.apply_data_change(&initial);
    assert_eq!(
        applied.group_read_token(&predecessor).as_ref(),
        Some(initial.group_read_token())
    );

    applied.apply_data_change(&update);
    assert_eq!(
        applied.group_read_token(&predecessor).as_ref(),
        Some(update.group_read_token())
    );

    assert_eq!(replacement.lineage(), lineage);
    applied.apply_data_change(&replacement);
    assert!(applied.group_read_token(&predecessor).is_none());
    assert_eq!(
        applied.group_read_token(&successor).as_ref(),
        Some(replacement.group_read_token())
    );
}

use super::*;

#[test]
fn the_chain_is_linear_complete_and_ends_at_the_head() {
    let chain = chain();
    assert_eq!(chain.base, "4bc4d934e2bc");
    assert_eq!(chain.head, CORE_MIGRATION_HEAD);
    assert_eq!(chain.revisions.len(), 150);
    assert_eq!(chain.revisions.first().copied(), Some(chain.base));
    assert_eq!(
        chain
            .revisions
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        chain.revisions.len()
    );
    assert_eq!(chain.revisions.last().copied(), Some(chain.head));
    // The base has no segment (an upgrade never runs it).
    for revision in &chain.revisions[1..] {
        // Some revisions are deliberate no-ops (e.g. 937cbd173ca1, "we don't add this index
        // anymore"), so a segment may be empty but must be present.
        assert!(chain.segment(revision).is_some(), "{revision}");
    }
}

#[test]
fn no_segment_writes_the_version_row() {
    for revision in &chain().revisions[1..] {
        let segment = chain().segment(revision).unwrap();
        assert!(!segment.contains("alembic_version"), "{revision}");
    }
}

#[test]
fn every_hand_port_is_a_chain_revision() {
    for revision in hand::HAND_PORTED {
        assert!(chain().position(revision).is_some(), "{revision}");
        assert!(hand::hand_port(revision).is_some(), "{revision}");
    }
    let overridden = chain()
        .revisions
        .iter()
        .filter(|revision| hand::hand_port(revision).is_some())
        .count();
    assert_eq!(overridden, hand::HAND_PORTED.len());
}

#[test]
fn head_matches_the_stamp_asset() {
    let stamp = include_str!("../../assets/stamp.sql");
    assert!(stamp.contains(CORE_MIGRATION_HEAD));
    assert!(stamp.contains(FAB_MIGRATION_HEAD));
}

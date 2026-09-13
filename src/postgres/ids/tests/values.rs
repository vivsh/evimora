use crate::postgres::{EvidenceId, MemoryId};

/// Verifies generated durable identifiers are UUIDv7 values.
#[test]
fn durable_identifiers_use_uuid_v7() {
    assert_eq!(EvidenceId::new().as_uuid().get_version_num(), 7);
    assert_eq!(MemoryId::new().as_uuid().get_version_num(), 7);
}

use super::super::*;

/// Existing serialized requests retain ascending ID as their default; all sorts round-trip.
#[test]
fn sort_defaults_and_serialization() {
    let legacy: ListRequest<i64> =
        serde_json::from_str(r#"{"limit":50,"after":null,"include_stale":false}"#).unwrap();
    assert_eq!(legacy, ListRequest::new());
    for sort in [
        MemorySort::IdAsc,
        MemorySort::IdDesc,
        MemorySort::CreatedAtAsc,
        MemorySort::CreatedAtDesc,
    ] {
        let request = ListRequest::new().limit(2).sort(sort).after(9_i64);
        let json = serde_json::to_value(&request).unwrap();
        assert_eq!(
            serde_json::from_value::<ListRequest<i64>>(json).unwrap(),
            request
        );
        request.validate().unwrap();
    }
}

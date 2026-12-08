use super::*;

/// Ordinary queries retain a current validity anchor without admitting time-only candidates.
#[test]
fn ordinary_search_disables_temporal_ranking() {
    let now = DateTime::UNIX_EPOCH;
    let mut request = SearchRequest::new("Harbor train platform").expect("valid query");
    analyze_temporal_query(&mut request, now);
    assert_eq!(request.weights.temporal, 0.0);
    assert_eq!(request.timeline.valid_time, ValidTime::Current);
    assert_eq!(request.timeline.reference_time, Some(now));
}

/// Inferred dates and caller-supplied reference times retain temporal ranking.
#[test]
fn dated_search_preserves_temporal_ranking() {
    let now = DateTime::UNIX_EPOCH;
    let mut inferred = SearchRequest::new("What happened yesterday?").expect("valid query");
    analyze_temporal_query(&mut inferred, now);
    assert!(inferred.weights.temporal > 0.0);
    assert_eq!(
        inferred.timeline.valid_time,
        ValidTime::At(now - chrono::Duration::days(1))
    );

    let mut explicit = SearchRequest::new("Harbor train platform").expect("valid query");
    explicit.timeline.reference_time = Some(now);
    analyze_temporal_query(&mut explicit, now + chrono::Duration::days(1));
    assert!(explicit.weights.temporal > 0.0);
    assert_eq!(explicit.timeline.reference_time, Some(now));
}

/// A caller can request time-only ranking at the current validity clock.
#[test]
fn time_only_search_is_an_explicit_ranking_choice() {
    let now = DateTime::UNIX_EPOCH;
    let mut request = SearchRequest::new("events").expect("valid query");
    request.weights.lexical = 0.0;
    request.weights.vector = 0.0;
    request.weights.entity = 0.0;
    analyze_temporal_query(&mut request, now);
    assert!(request.weights.temporal > 0.0);
    assert_eq!(request.timeline.reference_time, Some(now));
}

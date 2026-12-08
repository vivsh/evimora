use super::*;

/// Each independently offered stream has its exact rate over the phase.
#[test]
fn offers_exact_integer_rates() {
    let phase = LoadPhase {
        name: "mixed".into(),
        seconds: 2,
        deadline_ms: None,
        searches_per_second: 3,
        ingestion_batches_per_second: 2,
        reconciliations_per_second: 0,
        invalidations_per_second: 1,
    };
    let start = Instant::now();
    let mut arrivals = Arrivals::new(start, &phase);
    let mut prior = start;
    let mut counts = [0; 4];
    while let Some(arrival) = arrivals.next() {
        assert!(arrival.at >= prior && arrival.at < start + Duration::from_secs(2));
        counts[arrival.stream] += 1;
        prior = arrival.at;
    }
    assert_eq!(counts, [6, 4, 0, 2]);
}

/// Long soak samples stay bounded while percentile estimates round upward.
#[test]
fn time_histogram_bounds_percentiles_and_capacity() {
    let mut histogram = Histogram::default();
    for value in [127, 128, 255, 256, 513, 59_999_999, u64::MAX] {
        histogram.record(value);
    }
    for _ in 0..20_000 {
        histogram.record(150_301);
    }
    assert_eq!(histogram.quantile(50), 150_527);
    assert_eq!(histogram.quantile(100), u64::MAX);
    assert!(histogram.counts.len() < 8_192);
}

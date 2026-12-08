//! Open-loop arrival scheduling and outcome accounting.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use tokio::task::JoinSet;
use tokio::time::{self, Instant};

use super::fixture::{self, Manager, Operation, SearchTimings, SeededScope};
use super::{LoadFixture, LoadPhase, LoadRun, configuration};
use crate::EvaluationError;
use crate::fixtures::CLAIMS_PER_SOURCE;

impl LoadPhase {
    pub(super) fn rates(&self) -> [u32; 4] {
        [
            self.searches_per_second,
            self.ingestion_batches_per_second,
            self.reconciliations_per_second,
            self.invalidations_per_second,
        ]
    }
}

/// Conservative nearest-rank percentiles rounded up to the containing bucket.
#[derive(Debug, Default, Serialize)]
pub struct LatencyPercentiles {
    /// Median microseconds.
    pub p50_us: u64,
    /// 95th-percentile microseconds.
    pub p95_us: u64,
    /// 99th-percentile microseconds.
    pub p99_us: u64,
}

/// Every offered operation contributes to exactly one outcome counter.
#[derive(Debug, Default, Serialize)]
pub struct OperationReport {
    /// Total scheduled arrivals, including queue and generator losses.
    pub offered: u64,
    /// Completed within the deadline.
    pub completed: u64,
    /// Deadline exceeded before or during execution.
    pub timed_out: u64,
    /// Benchmark in-flight capacity was reached.
    pub rejected: u64,
    /// Backend or provider returned an error.
    pub failed: u64,
    /// Correctness failures, included in failed.
    pub invariant_violations: u64,
    /// Concurrent writes invalidating reconciliation snapshots, included in failed.
    pub revision_conflicts: u64,
    /// Completed requests divided by the duration of the phase.
    pub completions_per_second: f64,
    /// Schedule-to-completion latency of successful operations.
    pub latency: LatencyPercentiles,
    /// Schedule-to-admission delay of all offered operations.
    pub admission_delay: LatencyPercentiles,
    /// Search preparation and store time for successful reads, excluding admission and assembly.
    pub manager_search: Option<LatencyPercentiles>,
    /// Context assembly time for successful reads.
    pub context_assembly: Option<LatencyPercentiles>,
}

/// Aggregate capacity and per-class tails for one offered phase.
#[derive(Debug, Default, Serialize)]
pub struct PhaseReport {
    /// Configured phase label.
    pub name: String,
    /// Configured period of arrivals.
    pub seconds: u64,
    /// Peak benchmark in-flight occupancy.
    pub peak_in_flight: usize,
    /// Peak occupancy sampled at arrivals in each scheduled second of the phase.
    pub peak_in_flight_by_second: Vec<usize>,
    /// Search summary covering all read classes.
    pub search: OperationReport,
    /// Per-operation counts and tails.
    pub operations: BTreeMap<&'static str, OperationReport>,
}

struct Arrival {
    at: Instant,
    stream: usize,
}

struct Arrivals {
    start: Instant,
    seconds: u64,
    rates: [u32; 4],
    emitted: [u64; 4],
}

impl Arrivals {
    fn new(start: Instant, phase: &LoadPhase) -> Self {
        Self {
            start,
            seconds: phase.seconds,
            rates: phase.rates(),
            emitted: [0; 4],
        }
    }

    /// Merges fixed-rate streams using their exact scheduled offsets.
    fn next(&mut self) -> Option<Arrival> {
        let (offset_ns, stream) = self
            .rates
            .iter()
            .enumerate()
            .filter(|&(stream, &rate)| self.emitted[stream] < self.seconds * u64::from(rate))
            .map(|(stream, &rate)| {
                (
                    self.emitted[stream] * 1_000_000_000 / u64::from(rate),
                    stream,
                )
            })
            .min()?;
        self.emitted[stream] += 1;
        Some(Arrival {
            at: self.start + Duration::from_nanos(offset_ns),
            stream,
        })
    }
}

#[derive(Clone, Copy)]
enum Outcome {
    Completed(u64, Option<SearchTimings>),
    Timeout,
    Rejected,
    Failed,
    InvariantViolation,
    RevisionConflict,
}

struct Sample {
    phase: usize,
    operation: Operation,
    hot_scope: bool,
    size: &'static str,
    admission_us: u64,
    outcome: Outcome,
}

#[derive(Default)]
struct Samples {
    report: OperationReport,
    latency: Histogram,
    admission: Histogram,
    manager_search: Histogram,
    context_assembly: Histogram,
}

impl Samples {
    /// Counts an arrival once and samples latency only for its applicable outcome.
    fn record(&mut self, sample: &Sample) {
        self.report.offered += 1;
        self.admission.record(sample.admission_us);
        match sample.outcome {
            Outcome::Completed(elapsed, timings) => {
                self.report.completed += 1;
                self.latency.record(elapsed);
                if let Some(timings) = timings {
                    self.manager_search.record(timings.manager_us);
                    self.context_assembly.record(timings.context_us);
                }
            }
            Outcome::Timeout => self.report.timed_out += 1,
            Outcome::Rejected => self.report.rejected += 1,
            Outcome::Failed => self.report.failed += 1,
            Outcome::InvariantViolation => {
                self.report.failed += 1;
                self.report.invariant_violations += 1;
            }
            Outcome::RevisionConflict => {
                self.report.failed += 1;
                self.report.revision_conflicts += 1;
            }
        }
    }

    fn finish(mut self, seconds: u64) -> OperationReport {
        self.report.completions_per_second = self.report.completed as f64 / seconds as f64;
        self.report.latency = self.latency.percentiles();
        self.report.admission_delay = self.admission.percentiles();
        self.report.manager_search =
            (self.manager_search.samples != 0).then(|| self.manager_search.percentiles());
        self.report.context_assembly =
            (self.context_assembly.samples != 0).then(|| self.context_assembly.percentiles());
        self.report
    }
}

#[derive(Default)]
struct PhaseSamples {
    peak_in_flight_by_second: Vec<usize>,
    search: Samples,
    operations: BTreeMap<&'static str, Samples>,
}

impl PhaseSamples {
    /// Preserves independent read totals and overlapping breakdowns by class and scope size.
    fn record(&mut self, sample: &Sample) {
        if sample.operation.is_search() {
            self.search.record(sample);
            self.operations
                .entry(if sample.hot_scope {
                    "hot_scope"
                } else {
                    "other_scope"
                })
                .or_default()
                .record(sample);
            self.operations
                .entry(sample.size)
                .or_default()
                .record(sample);
        }
        self.operations
            .entry(sample.operation.label())
            .or_default()
            .record(sample);
    }

    /// Normalizes completion rates against the scheduled duration of the offered phase.
    fn finish(self, phase: &LoadPhase) -> PhaseReport {
        PhaseReport {
            name: phase.name.clone(),
            seconds: phase.seconds,
            peak_in_flight: self
                .peak_in_flight_by_second
                .iter()
                .copied()
                .max()
                .unwrap_or(0),
            peak_in_flight_by_second: self.peak_in_flight_by_second,
            search: self.search.finish(phase.seconds),
            operations: self
                .operations
                .into_iter()
                .map(|(key, samples)| (key, samples.finish(phase.seconds)))
                .collect(),
        }
    }
}

struct Work {
    phase: usize,
    at: Instant,
    operation: Operation,
    scope: usize,
    sequence: u64,
    hot_scope: bool,
    size: &'static str,
}

impl Work {
    fn sample(&self, admission_us: u64, outcome: Outcome) -> Sample {
        Sample {
            phase: self.phase,
            operation: self.operation,
            hot_scope: self.hot_scope,
            size: self.size,
            admission_us,
            outcome,
        }
    }
}

struct Workload<'a> {
    scopes: &'a [SeededScope],
    seed: u64,
    hot_scope_percent: u8,
    ordinal: u64,
    invalidations: Box<dyn Iterator<Item = (usize, u64)> + Send + 'a>,
}

impl<'a> Workload<'a> {
    /// Distributes invalidations across scopes, visiting each planted source once.
    fn new(scopes: &'a [SeededScope], fixture: &LoadFixture) -> Self {
        let source_count =
            |scope: &SeededScope| u64::from(scope.claims - 2).div_ceil(CLAIMS_PER_SOURCE as u64);
        let max_chunks = scopes.iter().map(source_count).max().unwrap_or(0);
        let chunks = (0..max_chunks).flat_map(move |chunk| {
            scopes.iter().enumerate().filter_map(move |(index, scope)| {
                (chunk < source_count(scope)).then_some((index, chunk))
            })
        });
        Self {
            scopes,
            seed: fixture.seed,
            hot_scope_percent: fixture.hot_scope_percent,
            ordinal: 0,
            invalidations: Box::new(chunks),
        }
    }

    /// Assigns each arrival a deterministic scope and query class without waiting on results.
    fn assign(&mut self, phase: usize, arrival: Arrival) -> Result<Work, EvaluationError> {
        self.ordinal += 1;
        let sample = fixture::mix(self.seed.wrapping_add(self.ordinal));
        let hot_count = self.scopes.len().div_ceil(100);
        let hot = sample % 100 < u64::from(self.hot_scope_percent);
        let scope_hash = fixture::mix(sample);
        let base_scope = if self.hot_scope_percent == 0 {
            scope_hash as usize % self.scopes.len()
        } else if hot || hot_count == self.scopes.len() {
            scope_hash as usize % hot_count
        } else {
            hot_count + scope_hash as usize % (self.scopes.len() - hot_count)
        };
        let (operation, scope, sequence) = match arrival.stream {
            0 => {
                let operation = match fixture::mix(scope_hash) % 100 {
                    0..2 => Operation::Relations,
                    2..10 => Operation::Historical,
                    _ => Operation::Current,
                };
                (operation, base_scope, sample)
            }
            1 => (Operation::Ingest, base_scope, self.ordinal),
            2 => (Operation::Reconcile, base_scope, self.ordinal),
            _ => {
                let (scope, chunk) = self
                    .invalidations
                    .next()
                    .ok_or_else(|| configuration("ran out of distinct invalidation targets"))?;
                (Operation::Invalidate, scope, chunk)
            }
        };
        let size = match self.scopes[scope].claims {
            ..=1_000 => "small_scope",
            1_001..=10_000 => "medium_scope",
            _ => "large_scope",
        };
        Ok(Work {
            phase,
            at: arrival.at,
            operation,
            scope,
            sequence,
            hot_scope: scope < hot_count,
            size,
        })
    }
}

/// Drives fixed-rate phases on one clock and counts results according to their offered phase.
pub(super) async fn execute(
    manager: Arc<Manager>,
    scopes: Arc<[SeededScope]>,
    fixture: &LoadFixture,
    run: &LoadRun,
) -> Result<Vec<PhaseReport>, EvaluationError> {
    let mut workload = Workload::new(&scopes, fixture);
    let mut samples: Vec<PhaseSamples> =
        run.phases.iter().map(|_| PhaseSamples::default()).collect();
    let mut jobs = JoinSet::new();
    let mut start = Instant::now() + Duration::from_millis(100);
    for (phase_index, phase) in run.phases.iter().enumerate() {
        let deadline = Duration::from_millis(phase.deadline_ms.unwrap_or(run.request_deadline_ms));
        samples[phase_index]
            .peak_in_flight_by_second
            .resize(phase.seconds as usize, 0);
        let mut arrivals = Arrivals::new(start, phase);
        while let Some(arrival) = arrivals.next() {
            await_arrival(&mut jobs, &mut samples, arrival.at).await?;
            let work = workload.assign(phase_index, arrival)?;
            let second = work.at.duration_since(start).as_secs() as usize;
            let delay = micros(work.at.elapsed());
            if work.at.elapsed() >= deadline {
                samples[phase_index].record(&work.sample(delay, Outcome::Timeout));
            } else if jobs.len() >= run.max_in_flight {
                samples[phase_index].record(&work.sample(delay, Outcome::Rejected));
            } else {
                let manager = manager.clone();
                let scopes = scopes.clone();
                let explicit_recency = run.explicit_recency;
                jobs.spawn(async move {
                    let result = time::timeout_at(
                        work.at + deadline,
                        fixture::execute(
                            &manager,
                            &scopes[work.scope],
                            work.operation,
                            work.sequence,
                            explicit_recency,
                        ),
                    )
                    .await;
                    let elapsed = work.at.elapsed();
                    let outcome = match result {
                        Ok(Err(EvaluationError::LoadInvariant(_))) => Outcome::InvariantViolation,
                        Ok(Err(EvaluationError::Memory(evimora::MemoryManagerError::Store(
                            evimora::postgres::PostgresStoreError::ScopeRevisionChanged,
                        )))) => Outcome::RevisionConflict,
                        Ok(Err(_)) => Outcome::Failed,
                        Ok(Ok(timings)) if elapsed <= deadline => {
                            Outcome::Completed(micros(elapsed), timings)
                        }
                        _ => Outcome::Timeout,
                    };
                    work.sample(delay, outcome)
                });
            }
            let peak = &mut samples[phase_index].peak_in_flight_by_second[second];
            *peak = (*peak).max(jobs.len());
        }
        start += Duration::from_secs(phase.seconds);
    }
    while let Some(completed) = jobs.join_next().await {
        record_completion(&mut samples, completed)?;
    }
    Ok(samples
        .into_iter()
        .zip(&run.phases)
        .map(|(samples, phase)| samples.finish(phase))
        .collect())
}

/// Reaps completed tasks even while the next arrival is pending.
async fn await_arrival(
    jobs: &mut JoinSet<Sample>,
    samples: &mut [PhaseSamples],
    at: Instant,
) -> Result<(), EvaluationError> {
    while Instant::now() < at && !jobs.is_empty() {
        tokio::select! {
            Some(result) = jobs.join_next() => record_completion(samples, result)?,
            () = time::sleep_until(at) => break,
        }
    }
    time::sleep_until(at).await;
    while let Some(completed) = jobs.try_join_next() {
        record_completion(samples, completed)?;
    }
    Ok(())
}

fn record_completion(
    samples: &mut [PhaseSamples],
    completed: Result<Sample, tokio::task::JoinError>,
) -> Result<(), EvaluationError> {
    let completed = completed.map_err(|_| configuration("load task terminated unexpectedly"))?;
    samples[completed.phase].record(&completed);
    Ok(())
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros().try_into().unwrap_or(u64::MAX)
}

/// Holds a bounded number of buckets regardless of the number of requests in a soak run.
#[derive(Default)]
struct Histogram {
    counts: Vec<u64>,
    samples: u64,
}

impl Histogram {
    fn record(&mut self, micros: u64) {
        let shift = (63 - micros.max(1).leading_zeros()).saturating_sub(7);
        let bucket = shift as usize * 128 + (micros >> shift) as usize;
        if bucket >= self.counts.len() {
            self.counts.resize(bucket + 1, 0);
        }
        self.counts[bucket] += 1;
        self.samples += 1;
    }

    /// Resolves a quantile to the inclusive upper bound of its logarithmic bucket.
    fn quantile(&self, percent: u64) -> u64 {
        if self.samples == 0 {
            return 0;
        }
        let target = (self.samples * percent).div_ceil(100);
        let mut seen = 0;
        for (index, count) in self.counts.iter().enumerate() {
            seen += count;
            if seen >= target {
                let shift = (index / 128).saturating_sub(1);
                let mantissa = index - shift * 128;
                return ((mantissa as u64) << shift) | ((1 << shift) - 1);
            }
        }
        0
    }

    fn percentiles(&self) -> LatencyPercentiles {
        LatencyPercentiles {
            p50_us: self.quantile(50),
            p95_us: self.quantile(95),
            p99_us: self.quantile(99),
        }
    }
}

#[cfg(test)]
#[path = "tests/schedule.rs"]
mod tests;

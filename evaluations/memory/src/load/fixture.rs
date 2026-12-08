//! Repeatable scoped data and workload operations for the load scheduler.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Instant;

use chrono::{DateTime, Duration, Utc};
use evimora::context::{ContextAssembler, ContextOptions};
use evimora::postgres::{MemoryId, PostgresStore};
use evimora::{MemoryManager, SearchRequest};
use futures::{StreamExt, TryStreamExt, stream};

use super::LoadFixture;
use crate::EvaluationError;
use crate::fixtures::{CLAIMS_PER_SOURCE, evidence};

pub(super) type Manager = MemoryManager<PostgresStore>;

#[derive(Clone, Copy)]
pub(super) struct SearchTimings {
    pub(super) manager_us: u64,
    pub(super) context_us: u64,
}

/// Immutable information about one scope prepared by the fixture.
pub(super) struct SeededScope {
    keys: (String, String),
    reconciliation_id: MemoryId,
    pub(super) claims: u32,
}

/// Independent reads and writes exercising the normal Evimora entry points.
#[derive(Clone, Copy)]
pub(super) enum Operation {
    Current,
    Historical,
    Relations,
    Ingest,
    Reconcile,
    Invalidate,
}

impl Operation {
    pub(super) const fn label(self) -> &'static str {
        match self {
            Self::Current => "current",
            Self::Historical => "historical",
            Self::Relations => "relations",
            Self::Ingest => "ingest",
            Self::Reconcile => "reconcile",
            Self::Invalidate => "invalidate",
        }
    }

    pub(super) const fn is_search(self) -> bool {
        matches!(self, Self::Current | Self::Historical | Self::Relations)
    }
}

pub(super) fn invalidation_slots(fixture: &LoadFixture) -> u64 {
    fixture
        .scope_bands
        .iter()
        .map(|band| {
            u64::from(band.scopes)
                * u64::from(band.claims_per_scope - 2).div_ceil(CLAIMS_PER_SOURCE as u64)
        })
        .sum()
}

/// Publishes each scope independently using existing batch ingestion boundaries.
pub(super) async fn seed(
    manager: &Manager,
    fixture: &LoadFixture,
    concurrency: usize,
) -> Result<Arc<[SeededScope]>, EvaluationError> {
    let mut bands = fixture.scope_bands.clone();
    bands.sort_by_key(|band| std::cmp::Reverse(band.claims_per_scope));
    let scopes = bands
        .iter()
        .flat_map(|band| std::iter::repeat_n(band.claims_per_scope, band.scopes as usize));
    let mut seeded: Vec<(usize, SeededScope)> = stream::iter(scopes.enumerate())
        .map(|(index, count)| async move {
            let scope = seed_scope(manager, index, count, fixture.seed).await?;
            Ok::<_, EvaluationError>((index, scope))
        })
        .buffer_unordered(concurrency)
        .try_collect()
        .await?;
    seeded.sort_by_key(|(index, _)| *index);
    Ok(seeded
        .into_iter()
        .map(|(_, scope)| scope)
        .collect::<Vec<_>>()
        .into())
}

/// Creates unrelated facts, dated evidence, and a conflict pair at the requested cardinality.
async fn seed_scope(
    manager: &Manager,
    index: usize,
    claims: u32,
    seed: u64,
) -> Result<SeededScope, EvaluationError> {
    let keys = (format!("scope{index}"), "benchmark".to_owned());
    let scope = &keys.0;
    let observed = fixture_date();
    publish(
        manager,
        &keys,
        "conflict-left",
        &format!("Fixture conflict: {scope} meeting = Tuesday"),
        observed,
    )
    .await?;
    let right = publish(
        manager,
        &keys,
        "conflict-right",
        &format!("Fixture conflict: {scope} meeting = Thursday"),
        observed,
    )
    .await?;
    let reconciliation_id = right
        .first()
        .copied()
        .ok_or_else(|| super::configuration("fixture did not publish its conflict claim"))?;
    manager.reconcile(&keys, &[reconciliation_id]).await?;
    let content_claims = claims as usize - 2;
    for (chunk, start) in (0..content_claims).step_by(CLAIMS_PER_SOURCE).enumerate() {
        let mut content = String::new();
        for ordinal in start..(start + CLAIMS_PER_SOURCE).min(content_claims) {
            let value = mix(seed ^ (index as u64).rotate_left(23) ^ ordinal as u64);
            let topic = TOPICS[(value % TOPICS.len() as u64) as usize];
            let event = if value.is_multiple_of(5) {
                "Dated event "
            } else {
                ""
            };
            let _ = writeln!(
                content,
                "{event}{scope} {topic} fixture record {ordinal} with reference {value:016x}"
            );
        }
        let at = observed + Duration::days((chunk % 365) as i64);
        publish(manager, &keys, &format!("seed:{chunk}"), &content, at).await?;
    }
    Ok(SeededScope {
        keys,
        reconciliation_id,
        claims,
    })
}

const TOPICS: &[&str] = &[
    "harbor ferry itinerary",
    "preferred aisle seat",
    "garden daisy planting",
    "billing renewal",
    "science library opening",
    "workshop lamp repair",
    "sourdough recipe",
    "flight reservation",
    "festival acoustic concert",
    "laptop keyboard",
    "mountain weather",
    "dog agility class",
];

fn fixture_date() -> DateTime<Utc> {
    DateTime::UNIX_EPOCH + Duration::days(19_700)
}

/// Accepts one immutable source and publishes all of its fixture claims through the manager.
async fn publish(
    manager: &Manager,
    scope: &(String, String),
    key: &str,
    text: &str,
    observed: DateTime<Utc>,
) -> Result<Vec<MemoryId>, EvaluationError> {
    let source = manager
        .store()
        .accept(scope, evidence(key, text, observed)?)
        .await?;
    Ok(manager
        .ingest_many(std::slice::from_ref(&source))
        .await?
        .memory_ids)
}

/// Issues one operation and validates claim partitioning and complete conflict context for reads.
pub(super) async fn execute(
    manager: &Manager,
    scope: &SeededScope,
    operation: Operation,
    sequence: u64,
    explicit_recency: bool,
) -> Result<Option<SearchTimings>, EvaluationError> {
    match operation {
        Operation::Ingest => {
            let mut content = String::new();
            for offset in 0..8 {
                let _ = writeln!(
                    content,
                    "{} workshop update {sequence} part {offset}",
                    scope.keys.0
                );
            }
            publish(
                manager,
                &scope.keys,
                &format!("write:{sequence}"),
                &content,
                fixture_date(),
            )
            .await?;
        }
        Operation::Reconcile => {
            manager
                .reconcile(&scope.keys, &[scope.reconciliation_id])
                .await?
        }
        Operation::Invalidate => {
            manager
                .store()
                .mark_stale(&scope.keys, &format!("seed:{sequence}"))
                .await?;
        }
        _ => {
            return search(manager, scope, operation, sequence, explicit_recency)
                .await
                .map(Some);
        }
    }
    Ok(None)
}

/// Runs the actual application-facing search and assembler with a fixed context budget.
async fn search(
    manager: &Manager,
    scope: &SeededScope,
    operation: Operation,
    seed: u64,
    explicit_recency: bool,
) -> Result<SearchTimings, EvaluationError> {
    let topic = match operation {
        Operation::Relations => "meeting",
        _ => TOPICS[(seed % TOPICS.len() as u64) as usize],
    };
    let mut req = SearchRequest::new(format!("{} {topic}", scope.keys.0))?;
    match operation {
        Operation::Historical => req = req.as_of(fixture_date() + Duration::days(90)),
        Operation::Current | Operation::Relations if explicit_recency => {
            req.timeline.reference_time = Some(Utc::now());
        }
        _ => {}
    }
    let started = Instant::now();
    let results = manager.search_with(&scope.keys, req).await?;
    let manager_us = started.elapsed().as_micros().try_into().unwrap_or(u64::MAX);
    if results.iter().any(|hit| {
        !hit.memory
            .content
            .split_ascii_whitespace()
            .any(|word| word == scope.keys.0)
    }) {
        return Err(EvaluationError::LoadInvariant(
            "search returned a claim from another scope",
        ));
    }
    if matches!(operation, Operation::Relations)
        && results
            .iter()
            .filter(|hit| hit.memory.content.starts_with("Fixture conflict:"))
            .count()
            != 2
    {
        return Err(EvaluationError::LoadInvariant(
            "relation query did not retrieve its complete fixture conflict",
        ));
    }
    let started = Instant::now();
    let context = ContextAssembler::compact()
        .assemble(&results, ContextOptions::default())
        .map_err(|_| EvaluationError::LoadInvariant("retrieval produced invalid context input"))?;
    std::hint::black_box(context);
    let context_us = started.elapsed().as_micros().try_into().unwrap_or(u64::MAX);
    Ok(SearchTimings {
        manager_us,
        context_us,
    })
}

/// Stable integer mixing for synthetic samples, independent of platform hashing.
pub(super) fn mix(mut value: u64) -> u64 {
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

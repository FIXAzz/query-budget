use std::{
    fs,
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};

use serde::Serialize;
use tokio::{task::JoinSet, time::sleep};

use crate::{
    Budget, Snapshot,
    fixture::write_fixture,
    workload::{Fingerprint, GroupRuntime, LiveDisk, SHORT, SORT, SpillStats},
};

type Error = Box<dyn std::error::Error + Send + Sync>;
const MIB: usize = 1024 * 1024;
const GLOBAL: usize = 64 * MIB;
const BATCH: usize = 16 * MIB;
const INTERACTIVE: usize = 6 * MIB;
const BATCH_DISK: u64 = (512 * MIB) as u64;
const INTERACTIVE_DISK: u64 = (32 * MIB) as u64;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
pub enum Policy {
    Shared,
    Grouped,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub fixture_rows: usize,
    pub fixture_bytes: u64,
    pub identical_results: bool,
    pub trials: Vec<Trial>,
}

#[derive(Debug, Serialize)]
pub struct Trial {
    pub policy: Policy,
    pub sort: Observation,
    pub interactive: Observation,
    pub overlap_ms: f64,
    pub batch_bytes_when_interactive_started: usize,
    pub memory: Snapshot,
    pub batch_disk_after: LiveDisk,
    pub interactive_disk_after: LiveDisk,
}

#[derive(Debug, Serialize)]
pub struct Observation {
    pub result: Fingerprint,
    pub wall_ms: f64,
    pub spill: SpillStats,
}

pub async fn compare(rows: usize, trials: usize) -> Result<Report, Error> {
    if !(16_384..=1_000_000).contains(&rows) || !(1..=20).contains(&trials) {
        return Err("rows must be within 16384..=1000000 and trials within 1..=20".into());
    }
    let dir = tempfile::Builder::new().prefix("query-budget-").tempdir()?;
    let fixture = dir.path().join("events.parquet");
    write_fixture(&fixture, rows)?;
    let fixture_bytes = fs::metadata(&fixture)?.len();

    // Warm the fixture through the same SQL before either measured policy.
    run_trial(&fixture, dir.path(), Policy::Shared).await?;
    let mut observations = Vec::with_capacity(trials * 2);
    for pass in 0..trials {
        let order = if pass % 2 == 0 {
            [Policy::Shared, Policy::Grouped]
        } else {
            [Policy::Grouped, Policy::Shared]
        };
        for policy in order {
            observations.push(run_trial(&fixture, dir.path(), policy).await?);
        }
    }
    let reference = &observations[0];
    let identical_results = observations.iter().all(|trial| {
        trial.sort.result == reference.sort.result
            && trial.interactive.result == reference.interactive.result
            && trial.sort.result.rows == rows as u64
            && trial.interactive.result.rows == 8
    });

    Ok(Report {
        fixture_rows: rows,
        fixture_bytes,
        identical_results,
        trials: observations,
    })
}

async fn run_trial(fixture: &Path, scratch: &Path, policy: Policy) -> Result<Trial, Error> {
    let budget = Budget::new(GLOBAL)?;
    let (batch_limit, interactive_limit) = match policy {
        Policy::Shared => (GLOBAL, GLOBAL),
        Policy::Grouped => (BATCH, INTERACTIVE),
    };
    let batch_pool = budget.group("batch", batch_limit)?;
    let batch =
        Arc::new(GroupRuntime::new(batch_pool.clone(), fixture, scratch, BATCH_DISK).await?);
    let interactive = GroupRuntime::new(
        budget.group("interactive", interactive_limit)?,
        fixture,
        scratch,
        INTERACTIVE_DISK,
    )
    .await?;

    // JoinSet aborts the owned task on drop, including if the whole trial
    // future is cancelled before it can join the heavy query.
    let mut tasks = JoinSet::new();
    let batch_runner = batch.clone();
    let sort = tasks.spawn(async move { timed_query(&batch_runner, SORT).await });
    let deadline = Instant::now() + Duration::from_secs(3);
    while batch_pool.reserved() < MIB && !sort.is_finished() && Instant::now() < deadline {
        sleep(Duration::from_millis(1)).await;
    }
    let batch_bytes_when_interactive_started = batch_pool.reserved();
    let short_result = timed_query(&interactive, SHORT).await;
    let sort_result = tasks
        .join_next()
        .await
        .expect("one batch task in the set")??;
    let short_result = short_result?;

    let overlap_ms = milliseconds(
        sort_result
            .end
            .min(short_result.end)
            .saturating_duration_since(sort_result.start.max(short_result.start)),
    );
    let memory = budget.snapshot();
    let batch_disk_after = batch.disk();
    let interactive_disk_after = interactive.disk();
    if memory.global.reserved != 0
        || memory.global.consumers != 0
        || batch_disk_after.bytes != 0
        || batch_disk_after.files != 0
        || interactive_disk_after.bytes != 0
        || interactive_disk_after.files != 0
    {
        return Err("query execution left resources active".into());
    }

    Ok(Trial {
        policy,
        sort: sort_result.observation,
        interactive: short_result.observation,
        overlap_ms,
        batch_bytes_when_interactive_started,
        memory,
        batch_disk_after,
        interactive_disk_after,
    })
}

struct TimedQuery {
    start: Instant,
    end: Instant,
    observation: Observation,
}

async fn timed_query(runtime: &GroupRuntime, sql: &str) -> datafusion::common::Result<TimedQuery> {
    let start = Instant::now();
    let (result, spill) = runtime.query(sql).await?;
    let end = Instant::now();
    Ok(TimedQuery {
        start,
        end,
        observation: Observation {
            result,
            wall_ms: milliseconds(end - start),
            spill,
        },
    })
}

fn milliseconds(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1_000.
}

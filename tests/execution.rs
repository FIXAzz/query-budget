use std::{fs, time::Duration};

use query_budget::{
    Budget,
    fixture::write_fixture,
    workload::{GroupRuntime, SHORT, SORT},
};
use tempfile::tempdir;

const MIB: usize = 1024 * 1024;

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sorted_and_interactive_results_match_with_group_budgets() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("events.parquet");
    write_fixture(&path, 110_000).unwrap();

    let pooled = Budget::new(64 * MIB).unwrap();
    let baseline = GroupRuntime::new(
        pooled.group("baseline", 64 * MIB).unwrap(),
        &path,
        dir.path(),
        128 * MIB as u64,
    )
    .await
    .unwrap();
    let (reference_sort, _) = baseline.query(SORT).await.unwrap();
    let (reference_short, _) = baseline.query(SHORT).await.unwrap();

    let budget = Budget::new(64 * MIB).unwrap();
    let batch = GroupRuntime::new(
        budget.group("batch", 8 * MIB).unwrap(),
        &path,
        dir.path(),
        128 * MIB as u64,
    )
    .await
    .unwrap();
    let interactive = GroupRuntime::new(
        budget.group("interactive", 4 * MIB).unwrap(),
        &path,
        dir.path(),
        128 * MIB as u64,
    )
    .await
    .unwrap();

    let (sorted, short) = tokio::try_join!(batch.query(SORT), interactive.query(SHORT)).unwrap();
    assert_eq!(sorted.0, reference_sort);
    assert_eq!(sorted.0.rows, 110_000);
    assert_eq!(short.0, reference_short);
    assert_eq!(short.0.rows, 8);
    assert!(sorted.1.files_written > 0);
    assert!(sorted.1.bytes_written > 0);
    assert_eq!(short.1.files_written, 0);

    let snapshot = budget.snapshot();
    let batch_stats = &snapshot.groups["batch"];
    assert!(batch_stats.admitted_peak <= 8 * MIB);
    assert!(batch_stats.peak <= 8 * MIB || batch_stats.infallible_over_limit > 0);
    assert!(snapshot.global.admitted_peak <= 64 * MIB);
    assert!(snapshot.groups["batch"].denied > 0);
    assert_eq!(snapshot.global.reserved, 0);
    assert_eq!(batch.disk().bytes, 0);
    assert_eq!(batch.disk().files, 0);
    assert_eq!(interactive.disk().bytes, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn native_spill_denial_leaves_the_other_group_available() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("events.parquet");
    write_fixture(&path, 80_000).unwrap();
    let budget = Budget::new(64 * MIB).unwrap();
    let batch = GroupRuntime::new(
        budget.group("batch", 6 * MIB).unwrap(),
        &path,
        dir.path(),
        1024,
    )
    .await
    .unwrap();
    let interactive = GroupRuntime::new(
        budget.group("interactive", 4 * MIB).unwrap(),
        &path,
        dir.path(),
        8 * MIB as u64,
    )
    .await
    .unwrap();

    let (batch_result, short_result) = tokio::join!(batch.query(SORT), interactive.query(SHORT));
    let error = batch_result.unwrap_err().to_string().to_ascii_lowercase();
    assert!(
        error.contains("spill") && (error.contains("disk") || error.contains("directory")),
        "{error}"
    );
    assert_eq!(short_result.unwrap().0.rows, 8);
    assert_eq!(batch.disk().limit, 1024);
    assert_eq!(batch.disk().bytes, 0);
    assert_eq!(batch.disk().files, 0);
    assert_eq!(budget.snapshot().global.reserved, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn aborting_a_spilling_sort_returns_reservations_and_unlinks_spill_files() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("events.parquet");
    let spill_root = dir.path().join("spill");
    fs::create_dir(&spill_root).unwrap();
    write_fixture(&path, 180_000).unwrap();
    let budget = Budget::new(24 * MIB).unwrap();
    let pool = budget.group("batch", 6 * MIB).unwrap();
    let batch = std::sync::Arc::new(
        GroupRuntime::new(pool.clone(), &path, &spill_root, 128 * MIB as u64)
            .await
            .unwrap(),
    );

    let running = batch.clone();
    let task = tokio::spawn(async move { running.query(SORT).await });
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            assert!(
                !task.is_finished(),
                "sort finished before a live spill was observed"
            );
            if pool.reserved() > 0 && batch.disk().files > 0 && batch.disk().bytes > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();

    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if pool.reserved() == 0 && batch.disk().files == 0 && batch.disk().bytes == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    for directory in fs::read_dir(&spill_root).unwrap() {
        let directory = directory.unwrap();
        assert!(directory.file_type().unwrap().is_dir());
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(), 0);
    }
    assert_eq!(batch.query(SHORT).await.unwrap().0.rows, 8);
}

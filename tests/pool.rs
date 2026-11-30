use std::sync::{
    Arc, Barrier,
    atomic::{AtomicUsize, Ordering},
};

use datafusion::execution::memory_pool::MemoryConsumer;
use query_budget::Budget;

#[test]
fn groups_share_a_global_ceiling_and_have_independent_group_ceilings() {
    let budget = Budget::new(100).unwrap();
    let heavy = budget.group("heavy", 60).unwrap();
    let short = budget.group("short", 80).unwrap();
    let sort = MemoryConsumer::new("sort").register(&heavy);
    let aggregate = MemoryConsumer::new("aggregate").register(&short);

    sort.try_grow(60).unwrap();
    assert!(sort.try_grow(1).unwrap_err().to_string().contains("group"));
    aggregate.try_grow(40).unwrap();
    assert!(
        aggregate
            .try_grow(1)
            .unwrap_err()
            .to_string()
            .contains("global")
    );

    let snapshot = budget.snapshot();
    assert_eq!(snapshot.global.reserved, 100);
    assert_eq!(snapshot.global.denied, 1);
    assert_eq!(snapshot.groups["heavy"].denied, 1);
    assert_eq!(snapshot.groups["short"].reserved, 40);

    drop(sort);
    aggregate.try_grow(10).unwrap();
    assert_eq!(budget.snapshot().global.reserved, 50);
}

#[test]
fn dropping_split_reservations_reclaims_exactly_the_owned_bytes() {
    let budget = Budget::new(128).unwrap();
    let pool = budget.group("batch", 100).unwrap();
    let reservation = MemoryConsumer::new("split buffer").register(&pool);
    reservation.try_grow(60).unwrap();
    let split = reservation.split(20);
    drop(reservation);
    assert_eq!(budget.snapshot().groups["batch"].reserved, 20);
    assert_eq!(budget.snapshot().groups["batch"].consumers, 1);
    drop(split);
    let snapshot = budget.snapshot();
    assert_eq!(snapshot.global.reserved, 0);
    assert_eq!(snapshot.global.peak, 60);
    assert_eq!(snapshot.groups["batch"].consumers, 0);
}

#[test]
fn competing_groups_cannot_both_take_the_last_global_bytes() {
    let budget = Budget::new(128).unwrap();
    let pools = [
        budget.group("batch", 100).unwrap(),
        budget.group("interactive", 100).unwrap(),
    ];
    let attempts = Barrier::new(2);
    let release = Barrier::new(2);
    let winners = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for pool in pools {
            let attempts = &attempts;
            let release = &release;
            let winners = &winners;
            scope.spawn(move || {
                let reservation = MemoryConsumer::new("concurrent").register(&pool);
                attempts.wait();
                if reservation.try_grow(80).is_ok() {
                    winners.fetch_add(1, Ordering::Relaxed);
                }
                release.wait();
            });
        }
    });
    assert_eq!(winners.load(Ordering::Relaxed), 1);
    let snapshot = budget.snapshot();
    assert_eq!(snapshot.global.reserved, 0);
    assert_eq!(snapshot.global.peak, 80);
    assert_eq!(snapshot.global.denied, 1);
}

#[test]
fn infallible_growth_is_accounted_and_prevents_subsequent_admission() {
    let budget = Budget::new(100).unwrap();
    let pool = Arc::clone(&budget.group("batch", 70).unwrap());
    let reservation = MemoryConsumer::new("committed buffer").register(&pool);
    reservation.grow(101);
    let snapshot = budget.snapshot();
    assert_eq!(snapshot.global.reserved, 101);
    assert_eq!(snapshot.global.infallible_over_limit, 1);
    assert_eq!(snapshot.groups["batch"].infallible_over_limit, 1);
    assert!(reservation.try_grow(1).is_err());
    reservation.shrink(40);
    reservation.try_grow(1).unwrap();
    drop(reservation);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn duplicate_group_names_require_one_shared_handle() {
    let budget = Budget::new(100).unwrap();
    budget.group("batch", 50).unwrap();
    assert!(budget.group("batch", 50).is_err());
    assert!(budget.group("oversized", 101).is_err());
    assert!(Budget::new(0).is_err());
}

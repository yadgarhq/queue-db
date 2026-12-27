//! `DeliverNotices` under concurrency (stage QU4): a held delivery does not
//! block a settle's notice insert, and concurrent deliveries never return one
//! notice twice (D47's claim).

mod support;

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use support::queue::*;
use support::World;
use tokio::sync::Barrier;

/// Criterion 7: a delivery held after its locking read does not hold the gap
/// a settle's notice insert for the same `(user, project)` needs. This fails
/// under REPEATABLE READ, where the range read takes next-key locks.
#[tokio::test]
async fn a_held_delivery_does_not_block_a_settles_notice() {
    let w = Arc::new(World::fresh("queue_db_deliver_gap").await);
    put_notice(&w, U1, P1, Some(I1), 0, "n1").await;
    put_notice(&w, U1, P1, Some(I1), 0, "n2").await;
    enqueue(&w.db, request(U1, P1, "k3", 10, 1, b"s1"))
        .await
        .expect("enqueue");
    let c = claim(&w.db, 10, 60, 20).await.expect("claim");

    w.db.hooks()
        .hold_deliver_after_select_ms
        .store(3000, Ordering::SeqCst);
    let held = Arc::clone(&w);
    let delivery = tokio::spawn(async move { deliver(&held.db, U1, P1, I1, 5).await });
    let until = Instant::now() + Duration::from_secs(5);
    while !w.db.hooks().deliver_held.load(Ordering::SeqCst) {
        assert!(
            Instant::now() < until,
            "the delivery never reached its hold"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let started = Instant::now();
    let s = tokio::time::timeout(
        Duration::from_secs(1),
        settle(
            &w.db,
            &c.claim_id,
            vec![refused(&c.jobs[0].id, "FAILED_PRECONDITION", None)],
            20,
        ),
    )
    .await
    .expect("the settle committed within 1 s")
    .expect("settle");
    assert_eq!(s.notices, 1);
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(!delivery.is_finished(), "the delivery was still held");

    let got = delivery.await.expect("join").expect("deliver");
    assert_eq!(keys(&got), ["n1", "n2"]);
    assert_eq!(pending_keys(&w).await, ["k3"]);
}

/// Criterion 12: four connections behind a barrier, four instances,
/// `max` 5, 10 `PROJECT`-stage notices, 6 rounds: no notice twice, every
/// notice once, no `UNAVAILABLE` and no deadlock retry.
#[tokio::test]
async fn concurrent_deliveries_never_return_a_notice_twice() {
    let w = Arc::new(World::fresh("queue_db_deliver_race").await);
    for round in 0..6 {
        let mut want = HashSet::new();
        for i in 0..10 {
            let key = format!("r{round}-{i}");
            put_notice(&w, U1, P1, None, 0, &key).await;
            want.insert(key);
        }
        let barrier = Arc::new(Barrier::new(4));
        let racers: Vec<_> = ["a", "b", "c", "d"]
            .into_iter()
            .map(|instance| {
                let (w, barrier) = (Arc::clone(&w), Arc::clone(&barrier));
                tokio::spawn(async move {
                    barrier.wait().await;
                    deliver(&w.db, U1, P1, instance, 5).await
                })
            })
            .collect();
        let mut got = Vec::new();
        for r in racers {
            let notices = r
                .await
                .expect("join")
                .unwrap_or_else(|e| panic!("round {round}: {e:?}"));
            got.extend(keys(&notices));
        }
        let unique: HashSet<String> = got.iter().cloned().collect();
        assert_eq!(
            unique.len(),
            got.len(),
            "round {round}: a notice twice: {got:?}"
        );
        assert_eq!(unique, want, "round {round}: every notice once");
        assert_eq!(notices(&w).await, 0, "round {round}");
    }
    assert_eq!(w.db.hooks().deadlock_retries.load(Ordering::SeqCst), 0);
}

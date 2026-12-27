//! The notice insert and collapse (stage QU3, plan "The notice").

mod support;

use support::queue::*;
use support::World;

/// Enqueue `key` for `(user, project)`, claim it and settle it `REFUSED` with
/// `reason`.
async fn refuse(w: &World, user: &str, project: &str, key: &str, reason: &str) {
    enqueue(&w.db, request(user, project, key, 10, 1, b"s1"))
        .await
        .expect("enqueue");
    let c = claim(&w.db, 10, 60, 20).await.expect("claim");
    assert_eq!(c.jobs.len(), 1);
    let r = settle(
        &w.db,
        &c.claim_id,
        vec![refused(&c.jobs[0].id, reason, None)],
        20,
    )
    .await
    .expect("settle");
    assert_eq!(r.notices, 1);
}

/// Criterion 20: below the cap, every refusal is its own notice.
#[tokio::test]
async fn below_the_cap_each_refusal_is_its_own_notice() {
    let w = World::fresh_with(
        "queue_db_notice_below_cap",
        bounds_with(|b| b.notices_per_project_cap = 100),
    )
    .await;
    refuse(&w, U1, P1, "k1", "FAILED_PRECONDITION").await;
    refuse(&w, U1, P1, "k2", "FAILED_PRECONDITION").await;
    let n = notice_rows(&w).await;
    assert_eq!(n.len(), 2);
    assert_eq!(n[0].idem_key, "k1");
    assert_eq!(n[1].idem_key, "k2");
    assert!(n.iter().all(|n| n.collapsed_count == 1 && !n.overflow));
}

/// Criterion 21: at the cap a like refusal raises the newer notice's count,
/// and an unlike one goes to the overflow notice.
#[tokio::test]
async fn at_the_cap_like_refusals_collapse_and_others_overflow() {
    let w = World::fresh_with(
        "queue_db_notice_at_cap",
        bounds_with(|b| b.notices_per_project_cap = 2),
    )
    .await;
    refuse(&w, U1, P1, "k1", "FAILED_PRECONDITION").await;
    refuse(&w, U1, P1, "k2", "FAILED_PRECONDITION").await;
    refuse(&w, U1, P1, "k3", "FAILED_PRECONDITION").await;
    let n = notice_rows(&w).await;
    assert_eq!(n.len(), 2, "no row is inserted: {n:?}");
    assert_eq!(n[0].collapsed_count, 1);
    assert_eq!(n[1].collapsed_count, 2, "the newer notice took the third");
    assert_eq!(
        n[1].idem_key, "k2",
        "a collapsed notice keeps the first write's key"
    );

    refuse(&w, U1, P1, "k4", "NOT_FOUND").await;
    let n = notice_rows(&w).await;
    assert_eq!(n.len(), 3);
    let overflow: Vec<_> = n.iter().filter(|n| n.overflow).collect();
    assert_eq!(overflow.len(), 1);
    assert_eq!(overflow[0].collapsed_count, 1);
    assert_eq!(
        (overflow[0].user_id.as_str(), overflow[0].idem_key.as_str()),
        (U1, "k4")
    );

    refuse(&w, U1, P1, "k5", "ALREADY_EXISTS").await;
    let n = notice_rows(&w).await;
    assert_eq!(
        n.len(),
        3,
        "the overflow notice exists, so it takes the next one"
    );
    assert_eq!(
        n.iter()
            .find(|n| n.overflow)
            .expect("overflow")
            .collapsed_count,
        2
    );
}

/// Criterion 25: the overflow notice is per user.
#[tokio::test]
async fn the_overflow_notice_is_per_user() {
    let w = World::fresh_with(
        "queue_db_notice_overflow_user",
        bounds_with(|b| b.notices_per_project_cap = 2),
    )
    .await;
    refuse(&w, U1, P1, "k1", "FAILED_PRECONDITION").await;
    refuse(&w, U1, P1, "k2", "NOT_FOUND").await;
    let before = notice_rows(&w).await;
    refuse(&w, U2, P1, "k3", "FAILED_PRECONDITION").await;
    let after = notice_rows(&w).await;
    assert_eq!(after.len(), 3);
    assert_eq!(&after[..2], &before[..], "no notice of u1 changed");
    let n = &after[2];
    assert!(n.overflow, "{n:?}");
    assert_eq!(
        (n.user_id.as_str(), n.project_id.as_str(), n.collapsed_count),
        (U2, P1, 1)
    );
}

/// Criterion 26: a settle updates the notices it collapses into in ascending
/// `seq`, whatever order its outcomes came in.
#[tokio::test]
async fn a_settle_updates_its_notices_in_seq_order() {
    let w = World::fresh_with(
        "queue_db_notice_lock_order",
        bounds_with(|b| b.notices_per_project_cap = 2),
    )
    .await;
    refuse(&w, U1, P1, "n1", "FAILED_PRECONDITION").await;
    refuse(&w, U1, P1, "n2", "NOT_FOUND").await;
    let n = notice_rows(&w).await;
    let (n1, n2) = (n[0].seq, n[1].seq);
    assert!(n1 < n2);

    enqueue(&w.db, request(U1, P1, "to-n2", 10, 1, b"s1"))
        .await
        .expect("a");
    enqueue(&w.db, request(U1, P1, "to-n1", 10, 1, b"s1"))
        .await
        .expect("b");
    let c = claim(&w.db, 10, 60, 20).await.expect("claim");
    assert_eq!(c.jobs.len(), 2);
    let by_key = |k: &str| {
        c.jobs
            .iter()
            .find(|j| j.idempotency.as_ref().unwrap().key == k)
            .unwrap()
            .id
            .clone()
    };
    w.db.hooks()
        .record_notice_updates
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let r = settle(
        &w.db,
        &c.claim_id,
        vec![
            refused(&by_key("to-n2"), "NOT_FOUND", None),
            refused(&by_key("to-n1"), "FAILED_PRECONDITION", None),
        ],
        20,
    )
    .await
    .expect("settle");
    assert_eq!((r.settled, r.notices), (2, 2));
    assert_eq!(*w.db.hooks().notice_updates.lock().unwrap(), [n1, n2]);
    let n = notice_rows(&w).await;
    assert_eq!(n.len(), 2);
    assert!(n.iter().all(|n| n.collapsed_count == 2), "{n:?}");
}

/// A reap's `GAVE_UP` notices follow the same cap.
#[tokio::test]
async fn reaped_jobs_collapse_at_the_cap_too() {
    let w = World::fresh_with(
        "queue_db_notice_reap_cap",
        bounds_with(|b| b.notices_per_project_cap = 1),
    )
    .await;
    let ids = seed(&w, U1, P1, "g", 3).await;
    for id in &ids {
        make_suspect(&w, id, 3).await;
    }
    let c = claim(&w.db, 10, 60, 3).await.expect("reap");
    assert!(c.jobs.is_empty());
    let n = notice_rows(&w).await;
    assert_eq!(n.len(), 1, "{n:?}");
    assert_eq!(n[0].reason, "GAVE_UP");
    assert_eq!(n[0].idem_key, "g-0");
    assert_eq!(n[0].collapsed_count, 3);
}

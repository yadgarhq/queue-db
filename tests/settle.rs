//! `SettleWrites` (stage QU3 of `plans/the-queue-module.md`).

mod support;

use std::sync::atomic::Ordering;

use support::queue::*;
use support::World;
use tonic::Code;
use yadgar_queue_db::pb::yadgar::queue::v1::SettleKind;

/// Enqueue `k1` and claim it: `(job id, claim id)`.
async fn claimed(w: &World) -> (String, String) {
    let id = enqueue(&w.db, k1()).await.expect("enqueue");
    let c = claim(&w.db, 10, 60, 20).await.expect("claim");
    assert_eq!(c.jobs.len(), 1);
    (id, c.claim_id)
}

/// Criterion 16: `APPLIED` deletes and raises no notice.
#[tokio::test]
async fn applied_deletes_the_row_and_raises_no_notice() {
    let w = World::fresh("queue_db_settle_applied").await;
    let (id, claim_id) = claimed(&w).await;
    let r = settle(
        &w.db,
        &claim_id,
        vec![outcome(&id, SettleKind::Applied)],
        20,
    )
    .await
    .expect("settle");
    assert_eq!((r.settled, r.stale, r.notices), (1, 0, 0));
    assert_eq!(jobs(&w).await, 0);
    assert_eq!(notices(&w).await, 0);
}

/// Criterion 17: `REFUSED` deletes the row and inserts its notice, in one
/// transaction.
#[tokio::test]
async fn refused_deletes_the_row_and_inserts_its_notice() {
    let w = World::fresh("queue_db_settle_refused").await;
    let (id, claim_id) = claimed(&w).await;
    let r = settle(
        &w.db,
        &claim_id,
        vec![refused(&id, "FAILED_PRECONDITION", Some("yadgar:memory:x"))],
        20,
    )
    .await
    .expect("settle");
    assert_eq!((r.settled, r.stale, r.notices), (1, 0, 1));
    assert_eq!(jobs(&w).await, 0);
    let n = notice_rows(&w).await;
    assert_eq!(n.len(), 1);
    let n = &n[0];
    assert_eq!((n.user_id.as_str(), n.project_id.as_str()), (U1, P1));
    assert_eq!(n.reason, "FAILED_PRECONDITION");
    assert_eq!(n.detail, "d");
    assert_eq!(n.target_urn.as_deref(), Some("yadgar:memory:x"));
    assert_eq!(n.idem_key, K1);
    assert_eq!(n.summary, "create_memory: k1");
    assert_eq!(n.collapsed_count, 1);
    let (kind, target, origin, id_ok): (u8, u8, Option<String>, bool) = sqlx::query_as(
        "SELECT kind, target, origin_instance_id, id REGEXP '^yadgar:notice:[0-9a-f-]{36}$'
           FROM notice",
    )
    .fetch_one(&w.pool)
    .await
    .expect("notice");
    assert_eq!(
        (kind, target, origin.as_deref(), id_ok),
        (1, 1, Some("i1"), true)
    );
}

/// Criterion 17, the hook: a delete that fails leaves the row AND no notice.
#[tokio::test]
async fn a_failed_delete_rolls_the_notice_back_with_it() {
    let w = World::fresh("queue_db_settle_atomic").await;
    let (id, claim_id) = claimed(&w).await;
    w.db.hooks()
        .fail_refused_delete
        .store(true, Ordering::SeqCst);
    let err = settle(
        &w.db,
        &claim_id,
        vec![refused(&id, "FAILED_PRECONDITION", Some("yadgar:memory:x"))],
        20,
    )
    .await
    .expect_err("the hook fails the delete");
    assert_eq!(err.code(), Code::Internal, "{err:?}");
    assert_eq!(jobs(&w).await, 1, "the row stays");
    assert_eq!(notices(&w).await, 0, "and no notice exists");
}

/// Criterion 18: `RETRY` puts the row back, unclaimed, `retry_after_seconds`
/// ahead, with `last_error`.
#[tokio::test]
async fn retry_puts_the_row_back_with_a_backoff() {
    let w = World::fresh("queue_db_settle_retry").await;
    let (id, claim_id) = claimed(&w).await;
    let r = settle(&w.db, &claim_id, vec![retry(&id, 30)], 20)
        .await
        .expect("settle");
    assert_eq!((r.settled, r.stale, r.notices), (1, 0, 0));
    let (attempts, claim, last_error, _) = job(&w, &id).await.expect("the row stays");
    assert_eq!(attempts, 1);
    assert_eq!(claim, None);
    let last_error = last_error.expect("last_error is set");
    assert!(last_error.contains("UNAVAILABLE"), "{last_error}");
    let ahead = due_in(&w, &id).await;
    assert!(
        (29.0..=30.5).contains(&ahead),
        "next_attempt_at is 30 s ahead: {ahead}"
    );
    let claimed_until: Option<String> =
        sqlx::query_scalar("SELECT CAST(claimed_until AS CHAR) FROM write_job WHERE id = ?")
            .bind(&id)
            .fetch_one(&w.pool)
            .await
            .expect("row");
    assert_eq!(claimed_until, None);
}

/// Criterion 18: a `RETRY` at `max_attempts` is a `GAVE_UP` notice instead.
#[tokio::test]
async fn retry_at_max_attempts_gives_up() {
    let w = World::fresh("queue_db_settle_retry_gives_up").await;
    let id = enqueue(&w.db, k1()).await.expect("enqueue");
    let c = claim(&w.db, 10, 60, 3).await.expect("claim");
    set_attempts(&w, &id, 3).await;
    let r = settle(&w.db, &c.claim_id, vec![retry(&id, 30)], 3)
        .await
        .expect("settle");
    assert_eq!((r.settled, r.stale, r.notices), (1, 0, 1));
    assert_eq!(jobs(&w).await, 0);
    let n = notice_rows(&w).await;
    assert_eq!(n.len(), 1);
    assert_eq!(n[0].reason, "GAVE_UP");
    assert!(
        n[0].detail.contains("the owner is down"),
        "{:?}",
        n[0].detail
    );
}

/// Criterion 19: `DEFERRED` refunds the attempt and clears the claim.
#[tokio::test]
async fn deferred_refunds_the_attempt() {
    let w = World::fresh("queue_db_settle_deferred").await;
    let (id, claim_id) = claimed(&w).await;
    set_attempts(&w, &id, 2).await;
    let mut deferred = outcome(&id, SettleKind::Deferred);
    deferred.retry_after_seconds = 5;
    let r = settle(&w.db, &claim_id, vec![deferred], 20)
        .await
        .expect("settle");
    assert_eq!((r.settled, r.stale, r.notices), (1, 0, 0));
    let (attempts, claim, _, _) = job(&w, &id).await.expect("the row stays");
    assert_eq!(attempts, 1);
    assert_eq!(claim, None);
    let ahead = due_in(&w, &id).await;
    assert!((4.0..=5.5).contains(&ahead), "{ahead}");
}

/// An unknown job id is stale: no row holds it under this claim.
#[tokio::test]
async fn an_unknown_job_is_stale() {
    let w = World::fresh("queue_db_settle_unknown").await;
    let (_id, claim_id) = claimed(&w).await;
    let r = settle(
        &w.db,
        &claim_id,
        vec![outcome("yadgar:write-job:none", SettleKind::Applied)],
        20,
    )
    .await
    .expect("settle");
    assert_eq!((r.settled, r.stale, r.notices), (0, 1, 0));
    assert_eq!(jobs(&w).await, 1);
}

/// The settle's bounds: a claim id, 1..100 outcomes, `max_attempts` 1..50, a
/// known kind, a reason for `REFUSED` and `RETRY`, and `retry_after_seconds`
/// 1..3600 for `RETRY` and `DEFERRED`.
#[tokio::test]
async fn out_of_bounds_settles_are_invalid_argument() {
    let w = World::fresh("queue_db_settle_bounds").await;
    let (id, claim_id) = claimed(&w).await;
    let mut no_reason = refused(&id, "FAILED_PRECONDITION", None);
    no_reason.reason.clear();
    let mut long_reason = refused(&id, "FAILED_PRECONDITION", None);
    long_reason.reason = "R".repeat(33);
    let mut empty_urn = refused(&id, "FAILED_PRECONDITION", None);
    empty_urn.target_urn = Some(String::new());
    let cases = vec![
        (
            "no claim id",
            String::new(),
            vec![outcome(&id, SettleKind::Applied)],
            20,
        ),
        ("no outcome", claim_id.clone(), vec![], 20),
        (
            "101 outcomes",
            claim_id.clone(),
            vec![outcome(&id, SettleKind::Applied); 101],
            20,
        ),
        (
            "max_attempts 0",
            claim_id.clone(),
            vec![outcome(&id, SettleKind::Applied)],
            0,
        ),
        (
            "max_attempts 51",
            claim_id.clone(),
            vec![outcome(&id, SettleKind::Applied)],
            51,
        ),
        (
            "kind UNSPECIFIED",
            claim_id.clone(),
            vec![outcome(&id, SettleKind::Unspecified)],
            20,
        ),
        ("refused, no reason", claim_id.clone(), vec![no_reason], 20),
        (
            "refused, 33-byte reason",
            claim_id.clone(),
            vec![long_reason],
            20,
        ),
        ("refused, empty urn", claim_id.clone(), vec![empty_urn], 20),
        ("retry after 0", claim_id.clone(), vec![retry(&id, 0)], 20),
        (
            "retry after 3601",
            claim_id.clone(),
            vec![retry(&id, 3601)],
            20,
        ),
        (
            "deferred after 0",
            claim_id.clone(),
            vec![outcome(&id, SettleKind::Deferred)],
            20,
        ),
        (
            "no job id",
            claim_id.clone(),
            vec![outcome("", SettleKind::Applied)],
            20,
        ),
    ];
    for (name, c, outcomes, max) in cases {
        let err = settle(&w.db, &c, outcomes, max).await.expect_err(name);
        assert_eq!(err.code(), Code::InvalidArgument, "{name}: {err:?}");
    }
    assert_eq!(jobs(&w).await, 1);
    assert_eq!(notices(&w).await, 0);
}

/// A detail longer than 1,024 bytes is cut to 1,024 on a character boundary.
#[tokio::test]
async fn a_long_detail_is_capped_at_1024_bytes() {
    let w = World::fresh("queue_db_settle_detail_cap").await;
    let (id, claim_id) = claimed(&w).await;
    let mut o = refused(&id, "INVALID_ARGUMENT", None);
    o.detail = "é".repeat(700);
    settle(&w.db, &claim_id, vec![o], 20).await.expect("settle");
    let n = notice_rows(&w).await;
    assert!(
        n[0].detail.len() <= 1024 && n[0].detail.len() >= 1023,
        "{}",
        n[0].detail.len()
    );
}

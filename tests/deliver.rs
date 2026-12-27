//! `DeliverNotices` (stage QU4, plan "Delivery and acknowledgement"): a
//! notice is delivered at most once and deleted on delivery (ADR-1701 QQ4),
//! and the install is the notice instance (ADR-1703 QQ10).

mod support;

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use support::queue::*;
use support::World;
use tonic::Code;
use yadgar_dial::Deadline;
use yadgar_queue_db::pb::yadgar::queue::v1::{NoticeKind, NoticeStage};
use yadgar_queue_db::service::deliver;

const ORIGIN: i32 = NoticeStage::Origin as i32;
const PROJECT: i32 = NoticeStage::Project as i32;

/// The shipped `notices.originWindowSeconds`.
const WINDOW: u64 = 600;

/// Criterion 1: a notice from `i1`, created now, is in `ORIGIN` stage: `i2`
/// receives nothing, `i1` receives it, and the row is deleted.
#[tokio::test]
async fn an_origin_notice_goes_to_its_instance_only() {
    let w = World::fresh("queue_db_deliver_origin").await;
    put_notice(&w, U1, P1, Some(I1), 0, "k1").await;

    assert!(deliver(&w.db, U1, P1, I2, 5).await.expect("i2").is_empty());
    assert_eq!(notices(&w).await, 1, "the row stays for its origin");

    let got = deliver(&w.db, U1, P1, I1, 5).await.expect("i1");
    assert_eq!(keys(&got), ["k1"]);
    let n = &got[0];
    assert_eq!(n.stage, ORIGIN);
    assert_eq!(n.kind, NoticeKind::WriteFailed as i32);
    assert_eq!(n.user_id, U1);
    assert_eq!(n.project_id, P1);
    assert_eq!(n.origin_instance_id, I1);
    assert_eq!(n.reason, "FAILED_PRECONDITION");
    assert_eq!(n.detail, "d");
    assert_eq!(n.summary, "create_memory: k1");
    assert_eq!(n.target, MEMORY_CREATE);
    assert_eq!(n.collapsed_count, 1);
    assert!(n.id.starts_with("yadgar:notice:"), "{}", n.id);
    assert!(n.created_at.is_some());
    assert_eq!(notices(&w).await, 0, "delivery deleted the row");
}

/// Criterion 2: past `notices.originWindowSeconds` any instance receives it,
/// in `PROJECT` stage.
#[tokio::test]
async fn past_the_window_any_instance_receives_it() {
    let w = World::fresh("queue_db_deliver_window").await;
    put_notice(&w, U1, P1, Some(I1), WINDOW + 1, "k1").await;
    let got = deliver(&w.db, U1, P1, I2, 5).await.expect("i2");
    assert_eq!(keys(&got), ["k1"]);
    assert_eq!(got[0].stage, PROJECT);
    assert_eq!(notices(&w).await, 0);
}

/// Criterion 3: a notice with an empty origin is in `PROJECT` stage at once,
/// for any instance and for an empty `instance_id`.
#[tokio::test]
async fn an_empty_origin_is_project_stage_at_once() {
    let w = World::fresh("queue_db_deliver_empty_origin").await;
    put_notice(&w, U1, P1, None, 0, "k1").await;
    put_notice(&w, U1, P1, Some(""), 0, "k2").await;
    put_notice(&w, U1, P1, None, 0, "k3").await;

    let got = deliver(&w.db, U1, P1, I2, 1).await.expect("i2");
    assert_eq!(keys(&got), ["k1"]);
    assert_eq!(got[0].stage, PROJECT);
    assert_eq!(got[0].origin_instance_id, "");

    let got = deliver(&w.db, U1, P1, "", 1).await.expect("empty instance");
    assert_eq!(keys(&got), ["k2"]);
    assert_eq!(got[0].stage, PROJECT);

    let got = deliver(&w.db, U1, P1, I1, 5).await.expect("i1");
    assert_eq!(keys(&got), ["k3"]);
    assert_eq!(got[0].stage, PROJECT);
}

/// Criterion 4: an empty `instance_id` never receives an `ORIGIN` notice.
#[tokio::test]
async fn an_empty_instance_does_not_receive_an_origin_notice() {
    let w = World::fresh("queue_db_deliver_empty_instance").await;
    put_notice(&w, U1, P1, Some(I1), 0, "k1").await;
    assert!(deliver(&w.db, U1, P1, "", 5)
        .await
        .expect("empty")
        .is_empty());
    assert_eq!(pending_keys(&w).await, ["k1"], "the row stays");
}

/// Criterion 5: delivered at most once (D49 as amended).
#[tokio::test]
async fn a_delivered_notice_is_not_delivered_again() {
    let w = World::fresh("queue_db_deliver_once").await;
    put_notice(&w, U1, P1, Some(I1), 0, "k1").await;
    assert_eq!(
        keys(&deliver(&w.db, U1, P1, I1, 5).await.expect("1st")),
        ["k1"]
    );
    assert!(deliver(&w.db, U1, P1, I1, 5).await.expect("2nd").is_empty());
    assert_eq!(notices(&w).await, 0, "no row of it exists");
}

/// Criterion 8: notice N at the cap; a delivery deletes N and commits while a
/// `REFUSED` settle that collapses into N waits on N's lock. The settle's
/// `UPDATE` then changes no row, and the refusal becomes a notice of its own
/// with `collapsed_count` 1, under its own reason key (#1241 item 4).
#[tokio::test]
async fn a_collapse_never_lands_on_a_delivered_notice() {
    let w = Arc::new(
        World::fresh_with(
            "queue_db_deliver_collapse",
            bounds_with(|b| b.notices_per_project_cap = 1),
        )
        .await,
    );
    let n = refuse_one(&w, "k1", "FAILED_PRECONDITION").await;
    enqueue(&w.db, request(U1, P1, "k2", 10, 1, b"s1"))
        .await
        .expect("enqueue k2");
    let c = claim(&w.db, 10, 60, 20).await.expect("claim k2");

    w.db.hooks()
        .record_notice_updates
        .store(true, Ordering::SeqCst);
    w.db.hooks()
        .hold_deliver_after_select_ms
        .store(1000, Ordering::SeqCst);
    let held = Arc::clone(&w);
    let first = tokio::spawn(async move { deliver(&held.db, U1, P1, I1, 5).await });
    wait_held(&w).await;
    w.db.hooks()
        .hold_deliver_after_select_ms
        .store(0, Ordering::SeqCst);

    let s = settle(
        &w.db,
        &c.claim_id,
        vec![refused(&c.jobs[0].id, "FAILED_PRECONDITION", None)],
        20,
    )
    .await
    .expect("settle");
    assert_eq!(s.notices, 1);
    let first = first.await.expect("join").expect("deliver");
    assert_eq!(keys(&first), ["k1"], "the delivery took N");
    let updated = w.db.hooks().notice_updates.lock().expect("lock").clone();
    assert_eq!(
        updated,
        [n],
        "the settle collapsed into N, and found it gone"
    );

    let rows = notice_rows(&w).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].idem_key, "k2");
    assert_eq!(rows[0].collapsed_count, 1);
    assert!(!rows[0].overflow, "the fallback keeps the reason key");
    let got = deliver(&w.db, U1, P1, I1, 5).await.expect("next");
    assert_eq!(keys(&got), ["k2"]);
    assert_eq!(got[0].collapsed_count, 1);
}

/// #1241 item 4: when the collapse into an overflow notice finds it
/// delivered, the fallback notice takes the refusal's reason key, not the
/// overflow key.
#[tokio::test]
async fn an_overflow_collapse_on_a_delivered_notice_falls_back_to_the_reason_key() {
    let w = Arc::new(
        World::fresh_with(
            "queue_db_deliver_overflow_fallback",
            bounds_with(|b| b.notices_per_project_cap = 1),
        )
        .await,
    );
    refuse_one(&w, "k1", "FAILED_PRECONDITION").await;
    let o = refuse_one(&w, "k2", "NOT_FOUND").await;
    assert!(
        notice_rows(&w).await[1].overflow,
        "k2 made the overflow notice"
    );
    enqueue(&w.db, request(U1, P1, "k3", 10, 1, b"s1"))
        .await
        .expect("enqueue k3");
    let c = claim(&w.db, 10, 60, 20).await.expect("claim k3");

    w.db.hooks()
        .record_notice_updates
        .store(true, Ordering::SeqCst);
    w.db.hooks()
        .hold_deliver_after_select_ms
        .store(1000, Ordering::SeqCst);
    let held = Arc::clone(&w);
    let first = tokio::spawn(async move { deliver(&held.db, U1, P1, I1, 5).await });
    wait_held(&w).await;
    settle(
        &w.db,
        &c.claim_id,
        vec![refused(&c.jobs[0].id, "ALREADY_EXISTS", None)],
        20,
    )
    .await
    .expect("settle");
    assert_eq!(first.await.expect("join").expect("deliver").len(), 2);
    let updated = w.db.hooks().notice_updates.lock().expect("lock").clone();
    assert_eq!(
        updated,
        [o],
        "the settle collapsed into the overflow notice"
    );

    let key: Vec<u8> = sqlx::query_scalar("SELECT collapse_key FROM notice")
        .fetch_one(&w.pool)
        .await
        .expect("key");
    let want: Vec<u8> = sqlx::query_scalar("SELECT UNHEX(SHA2('1|1|ALREADY_EXISTS', 256))")
        .fetch_one(&w.pool)
        .await
        .expect("want");
    assert_eq!(key, want);
}

/// Criterion 9: a call returns only its own `(user, project)`.
#[tokio::test]
async fn a_call_returns_only_its_own_user_and_project() {
    let w = World::fresh("queue_db_deliver_scope").await;
    put_notice(&w, U1, P1, None, 0, "a").await;
    put_notice(&w, U1, P2, None, 0, "b").await;
    put_notice(&w, U2, P1, None, 0, "c").await;
    assert_eq!(
        keys(&deliver(&w.db, U1, P1, I1, 20).await.expect("u1 p1")),
        ["a"]
    );
    assert_eq!(pending_keys(&w).await, ["b", "c"]);
}

/// Criterion 10: `max` is 1..20; the oldest `max` by `seq` are returned.
#[tokio::test]
async fn max_bounds_the_answer_and_takes_the_oldest() {
    let w = World::fresh("queue_db_deliver_max").await;
    for max in [0, 21] {
        let e = deliver(&w.db, U1, P1, I1, max).await.expect_err("bad max");
        assert_eq!(e.code(), Code::InvalidArgument, "max {max}: {e:?}");
        assert!(e.message().contains("max"), "{e:?}");
    }
    let mut all = Vec::new();
    for i in 0..30 {
        let key = format!("k{i:02}");
        put_notice(&w, U1, P1, None, 0, &key).await;
        all.push(key);
    }
    let got = deliver(&w.db, U1, P1, I1, 5).await.expect("five");
    assert_eq!(keys(&got), all[..5]);
    assert_eq!(notices(&w).await, 25);
    assert_eq!(pending_keys(&w).await, all[5..]);
}

/// Added with criterion 10: a call with no `Scope`, or an empty user or
/// project, is `INVALID_ARGUMENT` and reaches no row.
#[tokio::test]
async fn a_missing_scope_is_invalid() {
    let w = World::fresh("queue_db_deliver_no_scope").await;
    put_notice(&w, U1, P1, None, 0, "k1").await;
    let mut no_scope = deliver_req(U1, P1, I1, 5);
    no_scope.scope = None;
    let reqs = [
        no_scope,
        deliver_req("", P1, I1, 5),
        deliver_req(U1, "", I1, 5),
    ];
    for req in reqs {
        let e = deliver::deliver(&w.db, Deadline::none(), req)
            .await
            .expect_err("no scope");
        assert_eq!(e.code(), Code::InvalidArgument, "{e:?}");
    }
    assert_eq!(notices(&w).await, 1);
    assert_eq!(w.db.hooks().transactions.load(Ordering::SeqCst), 0);
}

/// Criterion 11: no notices, no write transaction.
#[tokio::test]
async fn an_empty_inbox_opens_no_transaction() {
    let w = World::fresh("queue_db_deliver_empty").await;
    put_notice(&w, U2, P1, None, 0, "other").await;
    let before = w.db.hooks().transactions.load(Ordering::SeqCst);
    assert!(deliver(&w.db, U1, P1, I1, 5)
        .await
        .expect("empty")
        .is_empty());
    assert_eq!(w.db.hooks().transactions.load(Ordering::SeqCst), before);
    // The counter does count: a call that finds a row opens one.
    assert_eq!(deliver(&w.db, U2, P1, I1, 5).await.expect("u2").len(), 1);
    assert_eq!(w.db.hooks().transactions.load(Ordering::SeqCst), before + 1);
}

/// Criterion 13: a delivery whose deadline passes after its locking read
/// rolls back and deletes nothing (ADR-1019).
#[tokio::test]
async fn a_spent_deadline_rolls_the_delivery_back() {
    let w = World::fresh("queue_db_deliver_deadline").await;
    put_notice(&w, U1, P1, Some(I1), 0, "k1").await;
    put_notice(&w, U1, P1, None, 0, "k2").await;
    w.db.hooks()
        .hold_deliver_after_select_ms
        .store(200, Ordering::SeqCst);
    let started = Instant::now();
    let e = deliver::deliver(
        &w.db,
        Deadline::after(Duration::from_millis(100)),
        deliver_req(U1, P1, I1, 5),
    )
    .await
    .expect_err("deadline");
    assert!(
        started.elapsed() >= Duration::from_millis(200),
        "it was held"
    );
    assert_eq!(e.code(), Code::DeadlineExceeded, "{e:?}");
    assert_eq!(notices(&w).await, 2, "no delete committed");
    w.db.hooks()
        .hold_deliver_after_select_ms
        .store(0, Ordering::SeqCst);
    let got = deliver(&w.db, U1, P1, I1, 5).await.expect("next");
    assert_eq!(keys(&got), ["k1", "k2"]);
}

/// Enqueue `key` for `(u1, p1)` from `i1`, claim it and settle it `REFUSED`
/// with `reason`. Returns the `seq` of the newest notice afterwards.
async fn refuse_one(w: &World, key: &str, reason: &str) -> u64 {
    enqueue(&w.db, request(U1, P1, key, 10, 1, b"s1"))
        .await
        .expect("enqueue");
    let c = claim(&w.db, 10, 60, 20).await.expect("claim");
    settle(
        &w.db,
        &c.claim_id,
        vec![refused(&c.jobs[0].id, reason, None)],
        20,
    )
    .await
    .expect("settle");
    notice_rows(w).await.last().expect("a notice").seq
}

/// Wait until a delivery is held after its locking read.
async fn wait_held(w: &World) {
    let until = Instant::now() + Duration::from_secs(5);
    while !w.db.hooks().deliver_held.load(Ordering::SeqCst) {
        assert!(
            Instant::now() < until,
            "the delivery never reached its hold"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

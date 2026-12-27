//! `EnqueueWrite` and `ClaimWrites` (stage QU3 of `plans/the-queue-module.md`).
//!
//! Each test names the criterion it holds. The races are in
//! `tests/intake_concurrency.rs`; settle in `tests/settle.rs`.

mod support;

use std::time::Duration;

use support::queue::*;
use support::World;
use tonic::Code;
use yadgar_queue_db::pb::yadgar::queue::v1::SettleKind;

fn is_job_id(id: &str) -> bool {
    let Some(uuid) = id.strip_prefix("yadgar:write-job:") else {
        return false;
    };
    uuid.len() == 36
        && uuid
            .bytes()
            .all(|b| b == b'-' || b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Criterion 1: one row, `attempts` 0, ready now, and the answer carries its id.
#[tokio::test]
async fn an_enqueue_stores_one_ready_row_and_answers_its_id() {
    let w = World::fresh("queue_db_intake_one").await;
    let id = enqueue(&w.db, k1()).await.expect("enqueue");
    assert!(
        is_job_id(&id),
        "{id:?} matches ^yadgar:write-job:[0-9a-f-]{{36}}$"
    );
    assert_eq!(jobs(&w).await, 1);
    let (attempts, claim, _, _) = job(&w, &id).await.expect("the row");
    assert_eq!(attempts, 0);
    assert_eq!(claim, None);
    assert!(
        due_in(&w, &id).await <= 0.0,
        "next_attempt_at is at or before NOW(6)"
    );
    let (stored_bytes, stored_user, stored_project): (u32, String, String) =
        sqlx::query_as("SELECT payload_bytes, user_id, project_id FROM write_job WHERE id = ?")
            .bind(&id)
            .fetch_one(&w.pool)
            .await
            .expect("row");
    assert_eq!(
        (stored_bytes, stored_user.as_str(), stored_project.as_str()),
        (10, U1, P1)
    );
}

/// Criterion 2: the same request again is a D9 replay.
#[tokio::test]
async fn the_same_request_again_answers_the_same_id() {
    let w = World::fresh("queue_db_intake_replay").await;
    let first = enqueue(&w.db, k1()).await.expect("first");
    let second = enqueue(&w.db, k1()).await.expect("replay");
    assert_eq!(first, second);
    assert_eq!(jobs(&w).await, 1);
}

/// Criterion 3: the same key with a different fingerprint is refused, and the
/// stored row is unchanged.
#[tokio::test]
async fn the_same_key_with_another_fingerprint_is_invalid_argument() {
    let w = World::fresh("queue_db_intake_conflict").await;
    let id = enqueue(&w.db, k1()).await.expect("first");
    let before: (Vec<u8>, Vec<u8>, Vec<u8>) =
        sqlx::query_as("SELECT request_fingerprint, payload, seal FROM write_job WHERE id = ?")
            .bind(&id)
            .fetch_one(&w.pool)
            .await
            .expect("row");
    let err = enqueue(&w.db, request(U1, P1, K1, 12, 2, b"s9"))
        .await
        .expect_err("a different fingerprint under a used key");
    assert_eq!(err.code(), Code::InvalidArgument, "{err:?}");
    let after: (Vec<u8>, Vec<u8>, Vec<u8>) =
        sqlx::query_as("SELECT request_fingerprint, payload, seal FROM write_job WHERE id = ?")
            .bind(&id)
            .fetch_one(&w.pool)
            .await
            .expect("row");
    assert_eq!(before, after);
    assert_eq!(jobs(&w).await, 1);
}

/// Criterion 4: the key is scoped by project.
#[tokio::test]
async fn one_key_in_two_projects_is_two_jobs() {
    let w = World::fresh("queue_db_intake_projects").await;
    let a = enqueue(&w.db, request(U1, P1, K1, 10, 1, b"s1"))
        .await
        .expect("p1");
    let b = enqueue(&w.db, request(U1, P2, K1, 10, 1, b"s1"))
        .await
        .expect("p2");
    assert_ne!(a, b);
    assert_eq!(jobs(&w).await, 2);
}

/// Criterion 6: every out-of-bounds field is refused, and no row is written.
#[tokio::test]
async fn out_of_bounds_requests_are_invalid_argument_and_write_nothing() {
    let w = World::fresh("queue_db_intake_bounds").await;
    let cases: Vec<(&str, support::queue::EnqueueReq)> = vec![
        ("target UNSPECIFIED", Box::new(|r| r.target = 0)),
        ("target 5", Box::new(|r| r.target = 5)),
        (
            "empty key",
            Box::new(|r| r.idempotency.as_mut().unwrap().key.clear()),
        ),
        ("no idempotency", Box::new(|r| r.idempotency = None)),
        (
            "256-byte key",
            Box::new(|r| r.idempotency.as_mut().unwrap().key = "k".repeat(256)),
        ),
        (
            "31-byte fingerprint",
            Box::new(|r| r.request_fingerprint = vec![1; 31]),
        ),
        ("empty seal", Box::new(|r| r.seal.clear())),
        ("65-byte seal", Box::new(|r| r.seal = vec![7; 65])),
        ("empty payload", Box::new(|r| r.payload.clear())),
        (
            "4,194,305-byte payload",
            Box::new(|r| r.payload = vec![b'x'; 4_194_305]),
        ),
        (
            "empty project",
            Box::new(|r| r.scope.as_mut().unwrap().project_id.clear()),
        ),
        (
            "empty user",
            Box::new(|r| r.scope.as_mut().unwrap().user_id.clear()),
        ),
        ("no scope", Box::new(|r| r.scope = None)),
        ("empty summary", Box::new(|r| r.summary.clear())),
        (
            "513-byte summary",
            Box::new(|r| r.summary = "s".repeat(513)),
        ),
    ];
    for (name, change) in cases {
        let mut req = k1();
        change(&mut req);
        let err = enqueue(&w.db, req).await.expect_err(name);
        assert_eq!(err.code(), Code::InvalidArgument, "{name}: {err:?}");
    }
    assert_eq!(jobs(&w).await, 0);
}

/// The bounds' edges are accepted: a 255-byte key, a 64-byte seal and a
/// 4,194,304-byte payload.
#[tokio::test]
async fn the_edges_of_the_bounds_are_accepted() {
    let w = World::fresh("queue_db_intake_edges").await;
    let mut req = request(U1, P1, &"k".repeat(255), 4_194_304, 1, &[7; 64]);
    req.summary = "s".repeat(512);
    enqueue(&w.db, req)
        .await
        .expect("every field at its upper bound");
    assert_eq!(jobs(&w).await, 1);
}

/// Criterion 7: a 1 MiB wiki page and its other fields fit (ADR-1701).
#[tokio::test]
async fn a_wiki_create_of_1_100_000_bytes_is_stored() {
    let w = World::fresh("queue_db_intake_wiki").await;
    let mut req = request(U1, P1, K1, 1_100_000, 1, b"s1");
    req.target = WIKI_CREATE;
    let id = enqueue(&w.db, req).await.expect("enqueue");
    let (bytes, target): (u32, u8) =
        sqlx::query_as("SELECT payload_bytes, target FROM write_job WHERE id = ?")
            .bind(&id)
            .fetch_one(&w.pool)
            .await
            .expect("row");
    assert_eq!((bytes, target), (1_100_000, 2));
}

/// Criterion 8: the seal is stored, returned on claim, and not compared on a
/// replay.
#[tokio::test]
async fn the_seal_is_returned_on_claim_and_not_compared_on_replay() {
    let w = World::fresh("queue_db_intake_seal").await;
    let id = enqueue(&w.db, request(U1, P1, K1, 10, 1, b"s1"))
        .await
        .expect("s1");
    let again = enqueue(&w.db, request(U1, P1, K1, 10, 1, b"s2"))
        .await
        .expect("s2 replays");
    assert_eq!(id, again);
    assert_eq!(job(&w, &id).await.expect("row").3, b"s1");
    let c = claim(&w.db, 10, 60, 20).await.expect("claim");
    assert_eq!(c.jobs.len(), 1);
    assert_eq!(c.jobs[0].seal, b"s1");
}

/// Criterion 9: `intake.perProjectMaxJobs`, `intake.perProjectMaxBytes` and
/// `intake.maxJobs`, each named in the refusal.
#[tokio::test]
async fn a_project_at_its_job_bound_is_resource_exhausted() {
    let w = World::fresh_with(
        "queue_db_intake_project_jobs",
        bounds_with(|b| b.intake_per_project_max_jobs = 2),
    )
    .await;
    seed(&w, U1, P1, "a", 2).await;
    let err = enqueue(&w.db, request(U1, P1, "third", 10, 1, b"s1"))
        .await
        .expect_err("p1 is at its bound");
    assert_eq!(err.code(), Code::ResourceExhausted);
    assert!(err.message().contains("perProjectMaxJobs"), "{err:?}");
    enqueue(&w.db, request(U1, P2, "third", 10, 1, b"s1"))
        .await
        .expect("p2 has room");
}

#[tokio::test]
async fn a_project_at_its_byte_bound_is_resource_exhausted() {
    let w = World::fresh_with(
        "queue_db_intake_project_bytes",
        bounds_with(|b| b.intake_per_project_max_bytes = 20),
    )
    .await;
    seed(&w, U1, P1, "a", 2).await;
    let err = enqueue(&w.db, request(U1, P1, "third", 10, 1, b"s1"))
        .await
        .expect_err("p1 holds 20 bytes");
    assert_eq!(err.code(), Code::ResourceExhausted);
    assert!(err.message().contains("perProjectMaxBytes"), "{err:?}");
    enqueue(&w.db, request(U1, P2, "third", 10, 1, b"s1"))
        .await
        .expect("p2 has room");
}

#[tokio::test]
async fn the_table_at_its_job_bound_is_resource_exhausted() {
    let w = World::fresh_with(
        "queue_db_intake_max_jobs",
        bounds_with(|b| b.intake_max_jobs = 2),
    )
    .await;
    seed(&w, U1, P1, "a", 2).await;
    let err = enqueue(&w.db, request(U1, P2, "third", 10, 1, b"s1"))
        .await
        .expect_err("the table is at its bound");
    assert_eq!(err.code(), Code::ResourceExhausted);
    assert!(err.message().contains("maxJobs"), "{err:?}");
}

/// A replay at the bound still answers its stored id: the row exists, so the
/// replay adds nothing (D9).
#[tokio::test]
async fn a_replay_at_the_bound_answers_the_stored_id() {
    let w = World::fresh_with(
        "queue_db_intake_replay_at_bound",
        bounds_with(|b| b.intake_per_project_max_jobs = 1),
    )
    .await;
    let id = enqueue(&w.db, k1()).await.expect("first");
    assert_eq!(enqueue(&w.db, k1()).await.expect("replay"), id);
}

/// Criterion 10: the oldest three by `(next_attempt_at, seq)`, `attempts` 1,
/// `ready` 2; then the other two; then none.
#[tokio::test]
async fn a_claim_takes_the_oldest_ready_rows_in_order() {
    let w = World::fresh("queue_db_claim_order").await;
    let ids = seed(&w, U1, P1, "a", 5).await;
    let first = claim(&w.db, 3, 60, 20).await.expect("claim 1");
    let got: Vec<_> = first.jobs.iter().map(|j| j.id.clone()).collect();
    assert_eq!(got, ids[..3]);
    assert!(first.jobs.iter().all(|j| j.attempts == 1));
    assert_eq!(first.ready, 2);
    assert!(
        first.claim_id.starts_with("yadgar:write-claim:"),
        "{}",
        first.claim_id
    );
    let j = &first.jobs[0];
    assert_eq!(j.target, MEMORY_CREATE);
    assert_eq!(j.idempotency.as_ref().expect("key").key, "a-0");
    let scope = j.scope.as_ref().expect("scope");
    assert_eq!(
        (scope.user_id.as_str(), scope.project_id.as_str()),
        (U1, P1)
    );
    assert_eq!(
        (scope.instance_id.as_str(), scope.request_id.as_str()),
        ("i1", "r1")
    );
    assert_eq!(j.payload, vec![b'x'; 10]);
    assert!(j.enqueued_at.is_some());

    let second = claim(&w.db, 3, 60, 20).await.expect("claim 2");
    let got: Vec<_> = second.jobs.iter().map(|j| j.id.clone()).collect();
    assert_eq!(got, ids[3..]);
    assert_eq!(second.ready, 0);
    assert_ne!(first.claim_id, second.claim_id);

    let third = claim(&w.db, 3, 60, 20).await.expect("claim 3");
    assert!(third.jobs.is_empty());
}

/// Criterion 11: a row in backoff does not hold the ready row behind it.
#[tokio::test]
async fn a_row_in_backoff_is_skipped() {
    let w = World::fresh("queue_db_claim_no_head").await;
    let ids = seed(&w, U1, P1, "a", 2).await;
    sqlx::query("UPDATE write_job SET next_attempt_at = NOW(6) - INTERVAL 1 MINUTE WHERE id = ?")
        .bind(&ids[1])
        .execute(&w.pool)
        .await
        .expect("ready earlier");
    sqlx::query("UPDATE write_job SET next_attempt_at = NOW(6) + INTERVAL 1 HOUR WHERE id = ?")
        .bind(&ids[0])
        .execute(&w.pool)
        .await
        .expect("backoff");
    let c = claim(&w.db, 10, 60, 20).await.expect("claim");
    let got: Vec<_> = c.jobs.iter().map(|j| j.id.clone()).collect();
    assert_eq!(got, [ids[1].clone()]);
}

/// Criterion 12: a lapsed lease is claimed again under a new claim id, and the
/// old claim's settle is stale.
#[tokio::test]
async fn a_lapsed_lease_is_claimed_again_and_the_old_settle_is_stale() {
    let w = World::fresh("queue_db_claim_lease").await;
    let id = enqueue(&w.db, k1()).await.expect("enqueue");
    let first = claim(&w.db, 10, 1, 20).await.expect("claim 1");
    assert_eq!(first.jobs.len(), 1);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let second = claim(&w.db, 10, 60, 20).await.expect("claim 2");
    assert_eq!(second.jobs.len(), 1);
    assert_eq!(second.jobs[0].id, id);
    assert_eq!(second.jobs[0].attempts, 2);
    assert_ne!(second.claim_id, first.claim_id);

    let late = settle(
        &w.db,
        &first.claim_id,
        vec![outcome(&id, SettleKind::Applied)],
        20,
    )
    .await
    .expect("a stale settle is an answer, not an error");
    assert_eq!((late.settled, late.stale, late.notices), (0, 1, 0));
    let (attempts, claim_id, _, _) = job(&w, &id).await.expect("the row is untouched");
    assert_eq!(attempts, 2);
    assert_eq!(claim_id.as_deref(), Some(second.claim_id.as_str()));
}

/// Criterion 13: each suspect is claimed alone, the older first, and the
/// never-claimed rows only after them.
#[tokio::test]
async fn a_suspect_is_claimed_alone() {
    let w = World::fresh("queue_db_claim_suspect").await;
    let suspects = seed(&w, U1, P1, "s", 2).await;
    let fresh = seed(&w, U1, P1, "f", 3).await;
    let held = claim(&w.db, 2, 1, 20).await.expect("claim the two");
    assert_eq!(held.jobs.len(), 2);
    tokio::time::sleep(Duration::from_secs(2)).await;

    let one = claim(&w.db, 10, 60, 20).await.expect("1");
    let two = claim(&w.db, 10, 60, 20).await.expect("2");
    let three = claim(&w.db, 10, 60, 20).await.expect("3");
    let ids = |c: &yadgar_queue_db::pb::yadgar::queue::v1::ClaimWritesResponse| {
        c.jobs.iter().map(|j| j.id.clone()).collect::<Vec<_>>()
    };
    assert_eq!(ids(&one), [suspects[0].clone()]);
    assert_eq!(ids(&two), [suspects[1].clone()]);
    assert_eq!(ids(&three), fresh);
    assert_eq!(one.jobs[0].attempts, 2);
}

/// Criterion 15: a job past its attempts becomes a `GAVE_UP` notice and is
/// never returned.
#[tokio::test]
async fn a_poison_job_ends_as_a_gave_up_notice() {
    let w = World::fresh("queue_db_claim_poison").await;
    let id = enqueue(&w.db, k1()).await.expect("enqueue");
    make_suspect(&w, &id, 3).await;
    let c = claim(&w.db, 10, 60, 3).await.expect("claim");
    assert!(c.jobs.is_empty(), "{:?}", c.jobs);
    assert_eq!(jobs(&w).await, 0, "the row is gone");
    let n = notice_rows(&w).await;
    assert_eq!(n.len(), 1);
    assert_eq!(n[0].reason, "GAVE_UP");
    assert_eq!(
        (
            n[0].user_id.as_str(),
            n[0].project_id.as_str(),
            n[0].idem_key.as_str()
        ),
        (U1, P1, K1)
    );
    assert_eq!(n[0].summary, "create_memory: k1");
    assert!(!n[0].detail.is_empty());
}

/// A free row past its attempts that last failed with a `RETRY` carries its
/// `last_error` into the notice.
#[tokio::test]
async fn a_reaped_job_carries_its_last_error() {
    let w = World::fresh("queue_db_claim_reap_error").await;
    let id = enqueue(&w.db, k1()).await.expect("enqueue");
    let c = claim(&w.db, 10, 60, 20).await.expect("claim");
    settle(&w.db, &c.claim_id, vec![retry(&id, 1)], 20)
        .await
        .expect("retry");
    set_attempts(&w, &id, 3).await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let c = claim(&w.db, 10, 60, 3).await.expect("reap");
    assert!(c.jobs.is_empty());
    let n = notice_rows(&w).await;
    assert_eq!(n.len(), 1);
    assert_eq!(n[0].reason, "GAVE_UP");
    assert!(
        n[0].detail.contains("the owner is down"),
        "{:?}",
        n[0].detail
    );
}

/// The claim's bounds: `limit` 1..100, `lease_seconds` 1..300,
/// `max_attempts` 1..50.
#[tokio::test]
async fn out_of_bounds_claims_are_invalid_argument() {
    let w = World::fresh("queue_db_claim_bounds").await;
    for (limit, lease, max) in [
        (0, 60, 20),
        (101, 60, 20),
        (10, 0, 20),
        (10, 301, 20),
        (10, 60, 0),
        (10, 60, 51),
    ] {
        let err = claim(&w.db, limit, lease, max)
            .await
            .expect_err("out of bounds");
        assert_eq!(
            err.code(),
            Code::InvalidArgument,
            "({limit}, {lease}, {max})"
        );
    }
}

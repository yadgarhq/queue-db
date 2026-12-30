//! The races of stage QU3: concurrent enqueues of one key, concurrent claims
//! of suspects, of ready rows and of rows past their attempts, and an enqueue
//! while a claim holds its locks.
//!
//! **THE BARRIER AND THE ROUNDS ARE THE TEST** (task-db `tests/concurrency.rs`):
//! the racers start together, and six rounds keep one lucky interleaving from
//! carrying the assertion. The 1213 count is `Hooks::deadlock_retries`, which
//! `handlers::in_txn` raises on each retry (ADR-1616).

mod support;

use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sqlx::Connection;
use support::queue::*;
use support::World;
use tokio::sync::Barrier;
use yadgar_queue_db::pb::yadgar::queue::v1::ClaimWritesResponse;

const RACERS: usize = 4;
const ROUNDS: usize = 6;

/// Run `RACERS` claims behind one barrier and return each answer.
async fn race_claims(w: &Arc<World>, limit: u32, max: u32) -> Vec<ClaimWritesResponse> {
    let gate = Arc::new(Barrier::new(RACERS));
    let racers: Vec<_> = (0..RACERS)
        .map(|_| {
            let w = Arc::clone(w);
            let gate = Arc::clone(&gate);
            tokio::spawn(async move {
                gate.wait().await;
                claim(&w.db, limit, 60, max).await
            })
        })
        .collect();
    let mut answers = Vec::new();
    for r in racers {
        answers.push(
            r.await
                .expect("join")
                .unwrap_or_else(|e| panic!("a racing claim failed: {e:?}")),
        );
    }
    answers
}

/// Criterion 5: four enqueues of one key and one fingerprint all answer OK
/// with one id, and one row exists.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_enqueues_of_one_key_answer_one_id() {
    let w = Arc::new(World::fresh("queue_db_race_enqueue").await);
    for round in 0..ROUNDS {
        let project = format!("p-{round}");
        let gate = Arc::new(Barrier::new(RACERS));
        let racers: Vec<_> = (0..RACERS)
            .map(|_| {
                let w = Arc::clone(&w);
                let gate = Arc::clone(&gate);
                let project = project.clone();
                tokio::spawn(async move {
                    gate.wait().await;
                    enqueue(&w.db, request(U1, &project, K1, 10, 1, b"s1")).await
                })
            })
            .collect();
        let mut ids = HashSet::new();
        for r in racers {
            let id = r
                .await
                .expect("join")
                .unwrap_or_else(|e| panic!("round {round}: every enqueue answers OK: {e:?}"));
            ids.insert(id);
        }
        assert_eq!(ids.len(), 1, "round {round}: one id");
    }
    assert_eq!(jobs(&w).await, ROUNDS as i64, "one row per round");
}

/// ADR-1852's forced interleaving. The enqueue's bounds `COUNT` runs while
/// another connection holds an uncommitted insert of the same key; the
/// enqueue's `INSERT` waits on it; the other connection commits; the enqueue
/// gets 1062 and its replay read must see the committed row. At REPEATABLE
/// READ that read runs on the snapshot the `COUNT` opened, finds nothing, and
/// the call fails: the reason the intake runs at READ COMMITTED.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replay_behind_an_uncommitted_insert_sees_the_committed_row() {
    let w = Arc::new(World::fresh("queue_db_race_replay_snapshot").await);
    // The row the holder will insert, made by the real path and then removed,
    // so the holder inserts exactly what an enqueue writes.
    let id = enqueue(&w.db, k1()).await.expect("template");
    let mut holder = w.pool.acquire().await.expect("acquire");
    sqlx::query("CREATE TEMPORARY TABLE t AS SELECT * FROM write_job")
        .execute(&mut *holder)
        .await
        .expect("copy");
    sqlx::query("DELETE FROM write_job")
        .execute(&mut *holder)
        .await
        .expect("delete");
    let mut tx = holder.begin().await.expect("begin");
    sqlx::query("INSERT INTO write_job SELECT * FROM t")
        .execute(&mut *tx)
        .await
        .expect("held insert");

    let racer = {
        let w = Arc::clone(&w);
        tokio::spawn(async move { enqueue(&w.db, k1()).await })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!racer.is_finished(), "the enqueue waits on the held insert");
    tx.commit().await.expect("commit");
    let answer = racer
        .await
        .expect("join")
        .expect("the replay sees the committed row");
    assert_eq!(answer, id);
    assert_eq!(jobs(&w).await, 1);
}

/// Criterion 14: four claims race over four suspects; each takes exactly one,
/// none twice, and no claim deadlocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_claims_take_one_suspect_each() {
    let w = Arc::new(World::fresh("queue_db_race_suspects").await);
    for round in 0..ROUNDS {
        sqlx::query("DELETE FROM write_job")
            .execute(&w.pool)
            .await
            .expect("clear");
        let ids = seed(&w, U1, P1, &format!("r{round}"), 4).await;
        for id in &ids {
            make_suspect(&w, id, 1).await;
        }
        let answers = race_claims(&w, 10, 20).await;
        let mut seen = HashSet::new();
        for a in &answers {
            assert_eq!(a.jobs.len(), 1, "round {round}: a suspect is claimed alone");
            assert!(
                seen.insert(a.jobs[0].id.clone()),
                "round {round}: returned twice"
            );
        }
        assert_eq!(seen, ids.into_iter().collect(), "round {round}");
    }
    assert_eq!(w.db.hooks().deadlock_retries.load(Ordering::SeqCst), 0);
}

/// Criterion 22: four claims of ten over forty ready rows are disjoint and
/// take all forty.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_claims_are_disjoint_and_take_every_row() {
    let w = Arc::new(World::fresh("queue_db_race_ready").await);
    for round in 0..ROUNDS {
        sqlx::query("DELETE FROM write_job")
            .execute(&w.pool)
            .await
            .expect("clear");
        let ids = seed(&w, U1, P1, &format!("r{round}"), 40).await;
        let answers = race_claims(&w, 10, 20).await;
        let mut seen = HashSet::new();
        for a in &answers {
            for j in &a.jobs {
                assert!(
                    seen.insert(j.id.clone()),
                    "round {round}: {} claimed twice",
                    j.id
                );
            }
        }
        assert_eq!(
            seen,
            ids.into_iter().collect(),
            "round {round}: the union is all 40"
        );
    }
}

/// Criterion 23: the reap and the claim lock in one order. Five free rows
/// past their attempts, interleaved by `seq` among forty, each become exactly
/// one `GAVE_UP` notice; no claim returns one; no transaction deadlocks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_reaps_and_claims_do_not_deadlock() {
    let w = Arc::new(World::fresh("queue_db_race_reap").await);
    for round in 0..ROUNDS {
        sqlx::query("DELETE FROM write_job")
            .execute(&w.pool)
            .await
            .expect("clear");
        let project = format!("p-{round}");
        let ids = seed(&w, U1, &project, "r", 40).await;
        let poison: Vec<String> = [3, 11, 19, 27, 35]
            .iter()
            .map(|&i| ids[i].clone())
            .collect();
        for id in &poison {
            set_attempts(&w, id, 3).await;
        }
        let answers = race_claims(&w, 10, 3).await;
        for a in &answers {
            for j in &a.jobs {
                assert!(
                    !poison.contains(&j.id),
                    "round {round}: a claim returned a poison job"
                );
            }
        }
        let keys: Vec<(String, String)> = sqlx::query_as(
            "SELECT idem_key, reason FROM notice WHERE project_id = ? ORDER BY idem_key",
        )
        .bind(&project)
        .fetch_all(&w.pool)
        .await
        .expect("notices");
        let want: Vec<(String, String)> = {
            let mut k: Vec<_> = [3, 11, 19, 27, 35]
                .iter()
                .map(|i| (format!("r-{i}"), "GAVE_UP".to_string()))
                .collect();
            k.sort();
            k
        };
        assert_eq!(
            keys, want,
            "round {round}: one GAVE_UP notice per poison job"
        );
    }
    assert_eq!(w.db.hooks().deadlock_retries.load(Ordering::SeqCst), 0);
}

/// Criterion 24: a claim held open after its `UPDATE`, with more `limit` than
/// ready rows so its scan reaches the supremum, does not hold an enqueue of a
/// new key. Fails under REPEATABLE READ (the supremum gap lock).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_enqueue_commits_while_a_claim_holds_its_locks() {
    let w = Arc::new(World::fresh("queue_db_race_supremum").await);
    seed(&w, U1, P1, "a", 2).await;
    w.db.hooks()
        .hold_claim_after_update_ms
        .store(3000, Ordering::SeqCst);
    let holder = {
        let w = Arc::clone(&w);
        tokio::spawn(async move { claim(&w.db, 10, 60, 20).await })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!holder.is_finished(), "the claim is held open");
    let started = Instant::now();
    enqueue(&w.db, request(U1, P1, "new", 10, 1, b"s1"))
        .await
        .expect("enqueue");
    let took = started.elapsed();
    assert!(
        took < Duration::from_secs(1),
        "the enqueue waited {took:?} on the claim"
    );
    assert!(
        !holder.is_finished(),
        "the claim was still open when the enqueue committed"
    );
    let c = holder.await.expect("join").expect("claim");
    assert_eq!(c.jobs.len(), 2);
}

/// Raise `id`'s attempt count on `conn`: a row lock the 1205 and 1213 cases
/// hold and wait for.
async fn lock(
    conn: &mut sqlx::pool::PoolConnection<sqlx::MySql>,
    id: String,
) -> Result<sqlx::mysql::MySqlQueryResult, sqlx::Error> {
    sqlx::query("UPDATE write_job SET attempts = attempts + 1 WHERE id = ?")
        .bind(id)
        .execute(&mut **conn)
        .await
}

/// ADR-1616 against the engine's own errors: a real 1205 answers
/// `UNAVAILABLE` (no retry), and a real 1213 is classified as a deadlock,
/// which `in_txn` runs again and, once its budget is spent, answers
/// `UNAVAILABLE`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_engines_1205_and_1213_answer_unavailable() {
    use yadgar_queue_db::service::handlers::{deadlocked, status_of};
    let w = World::fresh("queue_db_race_engine_errors").await;
    let ids = seed(&w, U1, P1, "e", 2).await;

    // 1205: one connection holds a row; another waits one second for it.
    let mut a = w.pool.acquire().await.expect("a");
    let mut b = w.pool.acquire().await.expect("b");
    sqlx::query("BEGIN")
        .execute(&mut *a)
        .await
        .expect("begin a");
    lock(&mut a, ids[0].clone()).await.expect("a holds e-0");
    sqlx::query("SET SESSION innodb_lock_wait_timeout = 1")
        .execute(&mut *b)
        .await
        .expect("short wait");
    sqlx::query("BEGIN")
        .execute(&mut *b)
        .await
        .expect("begin b");
    let timeout = lock(&mut b, ids[0].clone()).await.expect_err("b times out");
    assert!(!deadlocked(&timeout), "{timeout:?}");
    assert_eq!(
        status_of(&timeout).code(),
        tonic::Code::Unavailable,
        "{timeout:?}"
    );
    sqlx::query("ROLLBACK")
        .execute(&mut *b)
        .await
        .expect("rollback b");
    sqlx::query("SET SESSION innodb_lock_wait_timeout = DEFAULT")
        .execute(&mut *b)
        .await
        .expect("reset");

    // 1213: a holds e-0, b holds e-1, then each asks for the other's row.
    sqlx::query("BEGIN")
        .execute(&mut *b)
        .await
        .expect("begin b");
    lock(&mut b, ids[1].clone()).await.expect("b holds e-1");
    let second = ids[1].clone();
    let a_waits = tokio::spawn(async move {
        let outcome = lock(&mut a, second).await.map(|_| ());
        (a, outcome)
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let b_outcome = lock(&mut b, ids[0].clone()).await.map(|_| ());
    let (mut a, a_outcome) = a_waits.await.expect("join");
    let e = match (a_outcome, b_outcome) {
        (Err(e), Ok(())) | (Ok(()), Err(e)) => e,
        other => panic!("expected exactly one side to deadlock, got {other:?}"),
    };
    assert!(deadlocked(&e), "the engine's 1213 is classified: {e:?}");
    assert_eq!(status_of(&e).code(), tonic::Code::Unavailable);
    for c in [&mut a, &mut b] {
        sqlx::query("ROLLBACK")
            .execute(&mut **c)
            .await
            .expect("rollback");
    }
}

/// A database error the engine did not raise: SQLSTATE 40001, the code
/// `deadlocked` reads beside MariaDB's 1213. It makes a body deadlock on every
/// attempt without a second connection, so the budget is counted exactly.
#[derive(Debug)]
struct Serialisation;

impl std::fmt::Display for Serialisation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("test deadlock (40001)")
    }
}
impl std::error::Error for Serialisation {}
impl sqlx::error::DatabaseError for Serialisation {
    fn message(&self) -> &str {
        "test deadlock (40001)"
    }
    fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
        Some("40001".into())
    }
    fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
        self
    }
    fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
        self
    }
    fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
        self
    }
    fn kind(&self) -> sqlx::error::ErrorKind {
        sqlx::error::ErrorKind::Other
    }
}

fn deadlock() -> yadgar_queue_db::service::handlers::Fail {
    yadgar_queue_db::service::handlers::Fail::Engine(sqlx::Error::Database(Box::new(Serialisation)))
}

/// ADR-1616 end to end (#1241): a body that deadlocks on every attempt runs
/// once and then `DEADLOCK_RETRIES` more times, the call answers
/// `UNAVAILABLE`, and `Hooks::deadlock_retries` counts exactly the retries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_txn_runs_a_deadlocked_body_three_more_times_then_answers_unavailable() {
    use yadgar_queue_db::service::handlers::{in_txn, DEADLOCK_RETRIES};
    let w = World::fresh("queue_db_retry_budget").await;
    let runs = std::sync::atomic::AtomicU32::new(0);
    let answer = in_txn(&w.db, yadgar_dial::Deadline::none(), |_conn| {
        runs.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Err::<(), _>(deadlock()) })
    })
    .await
    .expect_err("the budget is spent");
    assert_eq!(DEADLOCK_RETRIES, 3);
    assert_eq!(answer.code(), tonic::Code::Unavailable, "{answer:?}");
    assert_eq!(runs.load(Ordering::Relaxed), 1 + DEADLOCK_RETRIES);
    assert_eq!(
        w.db.hooks().deadlock_retries.load(Ordering::Relaxed),
        DEADLOCK_RETRIES
    );
    assert_eq!(
        w.db.hooks().transactions.load(Ordering::Relaxed),
        1 + DEADLOCK_RETRIES,
        "each attempt began its own transaction"
    );
}

/// The budget is per call: one deadlock, then success, answers OK after two
/// runs and one counted retry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_txn_answers_ok_when_a_retry_succeeds() {
    use yadgar_queue_db::service::handlers::in_txn;
    let w = World::fresh("queue_db_retry_then_ok").await;
    let runs = std::sync::atomic::AtomicU32::new(0);
    let value = in_txn(&w.db, yadgar_dial::Deadline::none(), |_conn| {
        let n = runs.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            if n == 0 {
                Err(deadlock())
            } else {
                Ok(7u32)
            }
        })
    })
    .await
    .expect("the second run commits");
    assert_eq!(value, 7);
    assert_eq!(runs.load(Ordering::Relaxed), 2);
    assert_eq!(w.db.hooks().deadlock_retries.load(Ordering::Relaxed), 1);
}

/// yaadgaar 1444: a real MariaDB 1020 (`ER_CHECKREAD`) is a deadlock for the
/// retry loop since `yadgar-store` v0.9.3 (ADR-1616). A trigger raises it with
/// `SIGNAL`, which reaches `classify` the way the engine's own 1020 does.
/// Before the move to `classify` the local map answered `INTERNAL` and the body
/// ran once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_1020_from_the_engine_runs_the_body_three_more_times_then_answers_unavailable() {
    use yadgar_queue_db::service::handlers::{deadlocked, in_txn, Fail, DEADLOCK_RETRIES};
    let w = World::fresh("queue_db_retry_1020").await;
    sqlx::query("CREATE TABLE t1020 (id INT PRIMARY KEY)")
        .execute(&w.pool)
        .await
        .expect("table");
    sqlx::query(
        "CREATE TRIGGER t1020_bi BEFORE INSERT ON t1020 FOR EACH ROW \
         SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = 1020, MESSAGE_TEXT = 'Record has changed'",
    )
    .execute(&w.pool)
    .await
    .expect("trigger");
    let runs = std::sync::atomic::AtomicU32::new(0);
    let answer = in_txn(&w.db, yadgar_dial::Deadline::none(), |conn| {
        runs.fetch_add(1, Ordering::Relaxed);
        Box::pin(async move {
            sqlx::query("INSERT INTO t1020 VALUES (1)")
                .execute(&mut *conn)
                .await
                .map(|_| ())
                .map_err(Fail::from)
        })
    })
    .await
    .expect_err("every attempt hits a snapshot conflict");
    assert_eq!(answer.code(), tonic::Code::Unavailable, "{answer:?}");
    assert_eq!(runs.load(Ordering::Relaxed), 1 + DEADLOCK_RETRIES);
    let e = sqlx::query("INSERT INTO t1020 VALUES (2)")
        .execute(&w.pool)
        .await
        .expect_err("the trigger signals");
    assert!(deadlocked(&e), "1020 is classified as a deadlock: {e:?}");
}

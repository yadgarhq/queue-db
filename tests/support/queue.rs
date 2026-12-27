//! Request builders and row reads shared by the QU3 tests.
//!
//! The tests call `service::intake` and `service::settle` directly, as the
//! handlers do after the caller gate: the gate reads a TLS name, and
//! `tests/rpcs.rs` proves the wiring through a real handshake.

use tonic::Status;
use yadgar_dial::Deadline;
use yadgar_queue_db::boot::Bounds;
use yadgar_queue_db::pb::yadgar::common::v1::{Idempotency, Scope};
use yadgar_queue_db::pb::yadgar::queue::v1::*;
use yadgar_queue_db::service::{deliver, intake, settle, QueueDb};

use super::{shipped_bounds, World};

pub const U1: &str = "u1";
pub const U2: &str = "u2";
pub const P1: &str = "p1";
pub const P2: &str = "p2";
pub const K1: &str = "k1";
pub const MEMORY_CREATE: i32 = WriteTarget::MemoryCreate as i32;
pub const WIKI_CREATE: i32 = WriteTarget::WikiCreate as i32;

/// A change to a request, for the table of refused requests.
pub type EnqueueReq = Box<dyn Fn(&mut EnqueueWriteRequest)>;

/// The shipped bounds with one changed.
pub fn bounds_with(f: impl FnOnce(&mut Bounds)) -> Bounds {
    let mut b = shipped_bounds();
    f(&mut b);
    b
}

/// An `EnqueueWrite` for `(user, project, key)` with a `len`-byte payload,
/// fingerprint byte `fp` and seal `seal`.
pub fn request(
    user: &str,
    project: &str,
    key: &str,
    len: usize,
    fp: u8,
    seal: &[u8],
) -> EnqueueWriteRequest {
    EnqueueWriteRequest {
        idempotency: Some(Idempotency { key: key.into() }),
        scope: Some(Scope {
            user_id: user.into(),
            project_id: project.into(),
            instance_id: "i1".into(),
            request_id: "r1".into(),
            ..Default::default()
        }),
        target: MEMORY_CREATE,
        payload: vec![b'x'; len],
        request_fingerprint: vec![fp; 32],
        summary: format!("create_memory: {key}"),
        seal: seal.to_vec(),
    }
}

/// The default request: `u1`, `p1`, `k1`, `MEMORY_CREATE`, 10 bytes.
pub fn k1() -> EnqueueWriteRequest {
    request(U1, P1, K1, 10, 1, b"s1")
}

pub async fn enqueue(db: &QueueDb, req: EnqueueWriteRequest) -> Result<String, Status> {
    intake::enqueue(db, Deadline::none(), req)
        .await
        .map(|r| r.job_id)
}

pub async fn claim(
    db: &QueueDb,
    limit: u32,
    lease: u32,
    max: u32,
) -> Result<ClaimWritesResponse, Status> {
    intake::claim(
        db,
        Deadline::none(),
        ClaimWritesRequest {
            limit,
            lease_seconds: lease,
            max_attempts: max,
        },
    )
    .await
}

pub async fn settle(
    db: &QueueDb,
    claim_id: &str,
    outcomes: Vec<WriteOutcome>,
    max: u32,
) -> Result<SettleWritesResponse, Status> {
    settle::settle(
        db,
        Deadline::none(),
        SettleWritesRequest {
            claim_id: claim_id.into(),
            outcomes,
            max_attempts: max,
        },
    )
    .await
}

pub fn outcome(job_id: &str, kind: SettleKind) -> WriteOutcome {
    WriteOutcome {
        job_id: job_id.into(),
        kind: kind as i32,
        ..Default::default()
    }
}

pub fn refused(job_id: &str, reason: &str, urn: Option<&str>) -> WriteOutcome {
    WriteOutcome {
        reason: reason.into(),
        detail: "d".into(),
        target_urn: urn.map(str::to_string),
        ..outcome(job_id, SettleKind::Refused)
    }
}

pub fn retry(job_id: &str, after: u32) -> WriteOutcome {
    WriteOutcome {
        reason: "UNAVAILABLE".into(),
        detail: "the owner is down".into(),
        retry_after_seconds: after,
        ..outcome(job_id, SettleKind::Retry)
    }
}

pub async fn count(w: &World, sql: &'static str) -> i64 {
    sqlx::query_scalar(sql)
        .fetch_one(&w.pool)
        .await
        .expect("count")
}

pub async fn jobs(w: &World) -> i64 {
    count(w, "SELECT COUNT(*) FROM write_job").await
}

pub async fn notices(w: &World) -> i64 {
    count(w, "SELECT COUNT(*) FROM notice").await
}

/// One `write_job` row, by id: `(attempts, claim_id, last_error, seal)`.
pub async fn job(w: &World, id: &str) -> Option<(u16, Option<String>, Option<String>, Vec<u8>)> {
    sqlx::query_as("SELECT attempts, claim_id, last_error, seal FROM write_job WHERE id = ?")
        .bind(id)
        .fetch_optional(&w.pool)
        .await
        .expect("job")
}

/// Seconds from now to the row's `next_attempt_at` (negative when ready).
pub async fn due_in(w: &World, id: &str) -> f64 {
    let micros: i64 = sqlx::query_scalar(
        "SELECT TIMESTAMPDIFF(MICROSECOND, NOW(6), next_attempt_at) FROM write_job WHERE id = ?",
    )
    .bind(id)
    .fetch_one(&w.pool)
    .await
    .expect("due");
    micros as f64 / 1e6
}

/// A notice row as the tests read it.
#[derive(Debug, Clone, PartialEq, sqlx::FromRow)]
pub struct NoticeRow {
    pub seq: u64,
    pub user_id: String,
    pub project_id: String,
    pub reason: String,
    pub detail: String,
    pub idem_key: String,
    pub summary: String,
    pub target_urn: Option<String>,
    pub collapsed_count: u32,
    pub overflow: bool,
}

pub async fn notice_rows(w: &World) -> Vec<NoticeRow> {
    sqlx::query_as(
        "SELECT seq, user_id, project_id, reason, detail, idem_key, summary, target_urn,
                collapsed_count, collapse_key = UNHEX(SHA2('overflow', 256)) AS overflow
           FROM notice ORDER BY seq",
    )
    .fetch_all(&w.pool)
    .await
    .expect("notices")
}

/// Make `id` a suspect: claimed under `old-claim` with a lease that lapsed.
pub async fn make_suspect(w: &World, id: &str, attempts: u16) {
    sqlx::query(
        "UPDATE write_job SET claim_id = 'yadgar:write-claim:old', attempts = ?,
                claimed_until = NOW(6) - INTERVAL 5 SECOND WHERE id = ?",
    )
    .bind(attempts)
    .bind(id)
    .execute(&w.pool)
    .await
    .expect("suspect");
}

/// Set `id`'s attempt count, leaving its lease free.
pub async fn set_attempts(w: &World, id: &str, attempts: u16) {
    sqlx::query("UPDATE write_job SET attempts = ? WHERE id = ?")
        .bind(attempts)
        .bind(id)
        .execute(&w.pool)
        .await
        .expect("attempts");
}

/// Enqueue `n` jobs under keys `{prefix}-0..n` for `(user, project)`, oldest
/// first, and return their ids in that order.
pub async fn seed(w: &World, user: &str, project: &str, prefix: &str, n: usize) -> Vec<String> {
    let mut ids = Vec::new();
    for i in 0..n {
        let key = format!("{prefix}-{i}");
        ids.push(
            enqueue(&w.db, request(user, project, &key, 10, 1, b"s1"))
                .await
                .unwrap_or_else(|e| panic!("seed {key}: {e}")),
        );
    }
    ids
}

/// Claim `ids` (all ready, all free) and settle each `REFUSED` with `reason`.
pub async fn refuse_all(w: &World, reason: &str) -> SettleWritesResponse {
    let c = claim(&w.db, 100, 60, 20).await.expect("claim");
    let outcomes = c
        .jobs
        .iter()
        .map(|j| refused(&j.id, reason, None))
        .collect();
    settle(&w.db, &c.claim_id, outcomes, 20)
        .await
        .expect("settle")
}

// ── QU4: delivery ──────────────────────────────────────────────────────────

pub const I1: &str = "i1";
pub const I2: &str = "i2";

/// A `DeliverNotices` for `(user, project, instance)` asking for `max`.
pub fn deliver_req(user: &str, project: &str, instance: &str, max: u32) -> DeliverNoticesRequest {
    DeliverNoticesRequest {
        scope: Some(Scope {
            user_id: user.into(),
            project_id: project.into(),
            instance_id: instance.into(),
            request_id: "r1".into(),
            ..Default::default()
        }),
        max,
    }
}

pub async fn deliver(
    db: &QueueDb,
    user: &str,
    project: &str,
    instance: &str,
    max: u32,
) -> Result<Vec<Notice>, Status> {
    deliver::deliver(
        db,
        Deadline::none(),
        deliver_req(user, project, instance, max),
    )
    .await
    .map(|r| r.notices)
}

/// Insert one notice row for `(user, project)` from `origin` (`None` is an
/// empty origin), `age` seconds old, under key `key`, as a settle writes it.
/// Returns its `seq`.
pub async fn put_notice(
    w: &World,
    user: &str,
    project: &str,
    origin: Option<&str>,
    age: u64,
    key: &str,
) -> u64 {
    sqlx::query(
        "INSERT INTO notice (id, kind, user_id, project_id, origin_instance_id, target, summary,
                             reason, detail, idem_key, target_urn, collapse_key,
                             collapsed_count, created_at)
         VALUES (CONCAT('yadgar:notice:', UUID_v7()), 1, ?, ?, ?, 1, ?, 'FAILED_PRECONDITION',
                 'd', ?, NULL, UNHEX(SHA2('1|1|FAILED_PRECONDITION', 256)), 1,
                 NOW(6) - INTERVAL ? SECOND)",
    )
    .bind(user)
    .bind(project)
    .bind(origin)
    .bind(format!("create_memory: {key}"))
    .bind(key)
    .bind(age)
    .execute(&w.pool)
    .await
    .expect("put notice")
    .last_insert_id()
}

/// The `idem_key` of each pending notice, in `seq` order.
pub async fn pending_keys(w: &World) -> Vec<String> {
    sqlx::query_scalar("SELECT idem_key FROM notice ORDER BY seq")
        .fetch_all(&w.pool)
        .await
        .expect("pending keys")
}

/// The `idempotency_key` of each delivered notice, in answer order.
pub fn keys(notices: &[Notice]) -> Vec<String> {
    notices.iter().map(|n| n.idempotency_key.clone()).collect()
}

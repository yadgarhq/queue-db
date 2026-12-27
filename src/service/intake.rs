//! `EnqueueWrite` and `ClaimWrites` (stage QU3; plan, "Behaviour
//! (`queue-db`)" and "No head of line").
//!
//! **`EnqueueWrite` CANNOT LOCK FIRST** (ADR-1852). Its intake bounds are a
//! plain `COUNT` and `SUM` before the `INSERT`, and on 1062 the stored row is
//! read with a plain `SELECT` (never `FOR UPDATE`, never `ON DUPLICATE KEY
//! UPDATE`: the audit review measured both). So it runs at READ COMMITTED.
//! The measured mechanism: on MariaDB 11.8 with `innodb_snapshot_isolation=ON`,
//! at REPEATABLE READ the `COUNT` opens the transaction's snapshot; a
//! concurrent enqueue of the same key commits; this `INSERT` waits on it and
//! gets 1062; and the replay `SELECT` reads the old snapshot, which does not
//! hold the row it collided with. At READ COMMITTED each statement reads the
//! newest committed version, so the replay finds the row. Measured on this
//! code with the isolation set to REPEATABLE READ: the replay read found no
//! row, twice, and the call answered `UNAVAILABLE` "the key's job settled
//! while this enqueue ran" in the forced interleaving below and in the
//! four-racer enqueue race.
//! `tests/intake_concurrency.rs`,
//! `a_replay_behind_an_uncommitted_insert_sees_the_committed_row`, forces that
//! interleaving. The bounds take no lock, so a burst can pass a bound by the
//! number of concurrent enqueues.
//!
//! **`ClaimWrites` IS UP TO THREE TRANSACTIONS**, each one forward pass over
//! the `(next_attempt_at, seq)` index, each committed before the next begins:
//! the reap, the suspect claim (a batch of one, ADR-1703 QQ12) and the batch
//! claim. Two passes in one transaction can cycle into 1213 (gotcha (1) of the
//! 2026-12-12 audits). Each statement names the index (`FORCE INDEX`), so a
//! small table cannot move a pass onto the primary key, where it would lock
//! rows in another order.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use prost::Message;
use sqlx::MySqlConnection;
use tonic::Status;
use yadgar_dial::Deadline;

use super::handlers::{duplicate, in_txn, outside_txn, Fail};
use super::notice::{self, Refusal, GAVE_UP};
use super::{Hooks, QueueDb};
use crate::boot::Bounds;
use crate::gauges;
use crate::pb::yadgar::common::v1::{Idempotency, Scope};
use crate::pb::yadgar::queue::v1::*;

/// The largest payload: the gRPC message bound memory already meets
/// (plan, "Schema").
pub const MAX_PAYLOAD_BYTES: usize = 4_194_304; // ADR-0569-EXCEPTION(CB): contract bound, the schema's CHECK.
/// The most rows one reap turns into notices (plan, `ClaimWrites`).
pub const REAP_LIMIT: u32 = 100; // ADR-0569-EXCEPTION(CB): contract bound, the plan states it.

/// The prefix of a claim id.
const CLAIM_PREFIX: &str = "yadgar:write-claim:";

fn invalid(what: impl Into<String>) -> Status {
    Status::invalid_argument(what.into())
}

/// A request that passed every bound, in the shape the row takes.
struct Job {
    target: u8,
    user_id: String,
    project_id: String,
    origin_instance_id: Option<String>,
    scope: Vec<u8>,
    idem_key: String,
    fingerprint: Vec<u8>,
    seal: Vec<u8>,
    summary: String,
    payload: Vec<u8>,
}

fn check(req: EnqueueWriteRequest) -> Result<Job, Status> {
    let target = match WriteTarget::try_from(req.target) {
        Ok(WriteTarget::Unspecified) | Err(_) => {
            return Err(invalid(format!(
                "target must be a known WriteTarget (1 to 4), not {}",
                req.target
            )))
        }
        Ok(t) => t as u8,
    };
    let idem_key = req.idempotency.map(|i| i.key).unwrap_or_default();
    if !(1..=255).contains(&idem_key.len()) {
        return Err(invalid(format!(
            "idempotency.key must be 1 to 255 bytes, not {}",
            idem_key.len()
        )));
    }
    if req.request_fingerprint.len() != 32 {
        return Err(invalid(format!(
            "request_fingerprint must be exactly 32 bytes, not {}",
            req.request_fingerprint.len()
        )));
    }
    if !(1..=64).contains(&req.seal.len()) {
        return Err(invalid(format!(
            "seal must be 1 to 64 bytes, not {}",
            req.seal.len()
        )));
    }
    if !(1..=MAX_PAYLOAD_BYTES).contains(&req.payload.len()) {
        return Err(invalid(format!(
            "payload must be 1 to {MAX_PAYLOAD_BYTES} bytes, not {}",
            req.payload.len()
        )));
    }
    if !(1..=512).contains(&req.summary.len()) {
        return Err(invalid(format!(
            "summary must be 1 to 512 bytes, not {}",
            req.summary.len()
        )));
    }
    let scope = req.scope.ok_or_else(|| invalid("scope is required"))?;
    if scope.user_id.is_empty() || scope.project_id.is_empty() {
        return Err(invalid("scope.user_id and scope.project_id are required"));
    }
    if scope.user_id.len() > 160 || scope.project_id.len() > 255 || scope.instance_id.len() > 160 {
        return Err(invalid(
            "scope.user_id and scope.instance_id are at most 160 bytes, scope.project_id at most 255",
        ));
    }
    Ok(Job {
        target,
        user_id: scope.user_id.clone(),
        project_id: scope.project_id.clone(),
        origin_instance_id: (!scope.instance_id.is_empty()).then(|| scope.instance_id.clone()),
        scope: scope.encode_to_vec(),
        idem_key,
        fingerprint: req.request_fingerprint,
        seal: req.seal,
        summary: req.summary,
        payload: req.payload,
    })
}

/// `EnqueueWrite`: validate, check the intake bounds, insert; on 1062 a
/// replay answers the stored id and a different fingerprint is refused (D9).
pub async fn enqueue(
    db: &QueueDb,
    deadline: Deadline,
    req: EnqueueWriteRequest,
) -> Result<EnqueueWriteResponse, Status> {
    // Owned by the body (an `Arc` each attempt clones): `in_txn` takes a body
    // for any connection lifetime, so the body borrows nothing else.
    let job = Arc::new(check(req)?);
    let bounds = db.bounds;
    let job_id = in_txn(db, deadline, |conn| {
        let job = Arc::clone(&job);
        Box::pin(async move { enqueue_once(conn, &job, bounds).await })
    })
    .await?;
    Ok(EnqueueWriteResponse { job_id })
}

async fn enqueue_once(conn: &mut MySqlConnection, job: &Job, b: Bounds) -> Result<String, Fail> {
    let (jobs, bytes): (i64, u64) = sqlx::query_as(
        "SELECT COUNT(*), CAST(COALESCE(SUM(payload_bytes), 0) AS UNSIGNED)
           FROM write_job WHERE project_id = ?",
    )
    .bind(&job.project_id)
    .fetch_one(&mut *conn)
    .await?;
    let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM write_job")
        .fetch_one(&mut *conn)
        .await?;
    let full = if jobs.max(0) as u64 >= b.intake_per_project_max_jobs {
        Some((
            "intake.perProjectMaxJobs",
            b.intake_per_project_max_jobs,
            "jobs",
        ))
    } else if bytes >= b.intake_per_project_max_bytes {
        Some((
            "intake.perProjectMaxBytes",
            b.intake_per_project_max_bytes,
            "payload bytes",
        ))
    } else if total.max(0) as u64 >= b.intake_max_jobs {
        Some(("intake.maxJobs", b.intake_max_jobs, "jobs in the table"))
    } else {
        None
    };
    if let Some((knob, bound, unit)) = full {
        // A replay at the bound still answers its stored id: it adds no row.
        if let Some(id) = replay(conn, job).await? {
            return Ok(id);
        }
        return Err(Status::resource_exhausted(format!(
            "the write queue is full: {knob} is {bound} {unit}, and the store is at it; retry later"
        ))
        .into());
    }
    // A key whose job settled between the 1062 and the read: insert again.
    for _ in 0..2 {
        let inserted = sqlx::query(
            "INSERT INTO write_job (id, target, user_id, project_id, origin_instance_id, scope,
                                    idem_key, request_fingerprint, seal, summary, payload,
                                    payload_bytes, attempts, next_attempt_at, enqueued_at)
             VALUES (CONCAT('yadgar:write-job:', UUID_v7()), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0,
                     NOW(6), NOW(6))",
        )
        .bind(job.target)
        .bind(&job.user_id)
        .bind(&job.project_id)
        .bind(&job.origin_instance_id)
        .bind(&job.scope)
        .bind(&job.idem_key)
        .bind(&job.fingerprint)
        .bind(&job.seal)
        .bind(&job.summary)
        .bind(&job.payload)
        .bind(job.payload.len() as u32)
        .execute(&mut *conn)
        .await;
        match inserted {
            Ok(done) => {
                let id: String = sqlx::query_scalar("SELECT id FROM write_job WHERE seq = ?")
                    .bind(done.last_insert_id())
                    .fetch_one(&mut *conn)
                    .await?;
                return Ok(id);
            }
            Err(e) if duplicate(&e) => {
                if let Some(id) = replay(conn, job).await? {
                    return Ok(id);
                }
            }
            Err(e) => return Err(e.into()),
        }
    }
    Err(Status::unavailable("the key's job settled while this enqueue ran; retry").into())
}

/// The stored job of `job`'s key: its id when the fingerprint matches (a
/// replay), `INVALID_ARGUMENT` when it differs, `None` when no row holds the
/// key. A plain read: at READ COMMITTED it sees the committed row the `INSERT`
/// collided with.
async fn replay(conn: &mut MySqlConnection, job: &Job) -> Result<Option<String>, Fail> {
    let stored: Option<(String, Vec<u8>)> = sqlx::query_as(
        "SELECT id, request_fingerprint FROM write_job
          WHERE target = ? AND project_id = ? AND user_id = ? AND idem_key = ?",
    )
    .bind(job.target)
    .bind(&job.project_id)
    .bind(&job.user_id)
    .bind(&job.idem_key)
    .fetch_optional(&mut *conn)
    .await?;
    match stored {
        None => Ok(None),
        Some((id, fp)) if fp == job.fingerprint => Ok(Some(id)),
        Some(_) => Err(invalid(
            "idempotency.key is already used by a pending write with a different request (D9)",
        )
        .into()),
    }
}

/// `ClaimWrites`: the reap, then a suspect alone, else a batch.
pub async fn claim(
    db: &QueueDb,
    deadline: Deadline,
    req: ClaimWritesRequest,
) -> Result<ClaimWritesResponse, Status> {
    if !(1..=100).contains(&req.limit) {
        return Err(invalid(format!(
            "limit must be 1 to 100, not {}",
            req.limit
        )));
    }
    if !(1..=300).contains(&req.lease_seconds) {
        return Err(invalid(format!(
            "lease_seconds must be 1 to 300, not {}",
            req.lease_seconds
        )));
    }
    if !(1..=50).contains(&req.max_attempts) {
        return Err(invalid(format!(
            "max_attempts must be 1 to 50, not {}",
            req.max_attempts
        )));
    }
    let cap = db.bounds.notices_per_project_cap;
    let max = req.max_attempts;
    let lease = req.lease_seconds;

    in_txn(db, deadline, |conn| {
        let hooks = Arc::clone(&db.hooks);
        Box::pin(async move { reap(conn, max, cap, &hooks).await })
    })
    .await?;

    let claim_id: String = outside_txn(db, deadline, |conn| {
        Box::pin(async move {
            let id: String = sqlx::query_scalar("SELECT CONCAT(?, UUID_v7())")
                .bind(CLAIM_PREFIX)
                .fetch_one(conn)
                .await?;
            Ok(id)
        })
    })
    .await?;
    let claim_id = Arc::new(claim_id);

    let suspect = in_txn(db, deadline, |conn| {
        let id = Arc::clone(&claim_id);
        Box::pin(async move {
            let done = sqlx::query(
                "UPDATE write_job FORCE INDEX (ix_write_job_ready)
                    SET claim_id = ?, claimed_until = NOW(6) + INTERVAL ? SECOND,
                        attempts = attempts + 1
                  WHERE next_attempt_at <= NOW(6)
                    AND claim_id IS NOT NULL AND claimed_until < NOW(6)
                    AND attempts < ?
                  ORDER BY next_attempt_at, seq
                  LIMIT 1",
            )
            .bind(id.as_str())
            .bind(lease)
            .bind(max)
            .execute(&mut *conn)
            .await?;
            Ok(done.rows_affected())
        })
    })
    .await?;

    if suspect == 0 {
        let limit = req.limit;
        in_txn(db, deadline, |conn| {
            let id = Arc::clone(&claim_id);
            let hooks = Arc::clone(&db.hooks);
            Box::pin(async move {
                sqlx::query(
                    "UPDATE write_job FORCE INDEX (ix_write_job_ready)
                        SET claim_id = ?, claimed_until = NOW(6) + INTERVAL ? SECOND,
                            attempts = attempts + 1
                      WHERE next_attempt_at <= NOW(6)
                        AND claim_id IS NULL
                        AND attempts < ?
                      ORDER BY next_attempt_at, seq
                      LIMIT ?",
                )
                .bind(id.as_str())
                .bind(lease)
                .bind(max)
                .bind(limit)
                .execute(&mut *conn)
                .await?;
                hold(conn, &hooks).await
            })
        })
        .await?;
    }

    outside_txn(db, deadline, |conn| {
        Box::pin(async move {
            let answer = claimed(&mut *conn, &claim_id, max).await?;
            gauges::record(conn).await; // QU4: the gauges, on each claim.
            Ok(answer)
        })
    })
    .await
}

/// The test hook of criterion 24: keep the batch claim open after its
/// `UPDATE`.
async fn hold(conn: &mut MySqlConnection, hooks: &Hooks) -> Result<(), Fail> {
    let ms = hooks.hold_claim_after_update_ms.load(Ordering::SeqCst);
    if ms > 0 {
        sqlx::query("DO SLEEP(?)")
            .bind(ms as f64 / 1000.0)
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// The reap: every ready row with a free lease at or past `max` attempts
/// becomes a `GAVE_UP` notice and is deleted, at most [`REAP_LIMIT`] rows.
///
/// A LOCKING READ FIRST, on the claim's index and in the claim's order, and
/// every row read before any notice is written or any row deleted, so the
/// reap holds no notice row while it waits on a job row.
async fn reap(conn: &mut MySqlConnection, max: u32, cap: u64, hooks: &Hooks) -> Result<(), Fail> {
    type Row = (
        u64,
        String,
        String,
        Option<String>,
        u8,
        String,
        String,
        Option<String>,
        u16,
    );
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT seq, user_id, project_id, origin_instance_id, target, summary, idem_key,
                last_error, attempts
           FROM write_job FORCE INDEX (ix_write_job_ready)
          WHERE next_attempt_at <= NOW(6)
            AND (claim_id IS NULL OR claimed_until < NOW(6))
            AND attempts >= ?
          ORDER BY next_attempt_at, seq
          LIMIT ?
          FOR UPDATE",
    )
    .bind(max)
    .bind(REAP_LIMIT)
    .fetch_all(&mut *conn)
    .await?;
    if rows.is_empty() {
        return Ok(());
    }
    let refusals: Vec<Refusal> = rows
        .iter()
        .map(|r| Refusal {
            user_id: r.1.clone(),
            project_id: r.2.clone(),
            origin_instance_id: r.3.clone(),
            target: r.4,
            summary: r.5.clone(),
            idem_key: r.6.clone(),
            reason: GAVE_UP.into(),
            detail: r.7.clone().unwrap_or_else(|| {
                format!(
                    "the write was claimed {} times and never settled; it stopped at max_attempts {max}",
                    r.8
                )
            }),
            target_urn: None,
        })
        .collect();
    notice::write(conn, cap, hooks, &refusals).await?;
    for r in &rows {
        sqlx::query("DELETE FROM write_job WHERE seq = ?")
            .bind(r.0)
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

/// The jobs `claim_id` holds, and the ready count and age after the claim.
async fn claimed(
    conn: &mut MySqlConnection,
    claim_id: &str,
    max: u32,
) -> Result<ClaimWritesResponse, Fail> {
    type Row = (String, u8, Vec<u8>, String, Vec<u8>, u16, i64, Vec<u8>);
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT id, target, scope, idem_key, payload, attempts,
                CAST(UNIX_TIMESTAMP(enqueued_at) * 1000000 AS SIGNED), seal
           FROM write_job WHERE claim_id = ?
          ORDER BY next_attempt_at, seq",
    )
    .bind(claim_id)
    .fetch_all(&mut *conn)
    .await?;
    let mut jobs = Vec::with_capacity(rows.len());
    for (id, target, scope, key, payload, attempts, micros, seal) in rows {
        let scope = Scope::decode(scope.as_slice()).map_err(|e| {
            tracing::error!(error = %e, job = %id, "queue-db stored a scope it cannot decode");
            Status::internal("storage error")
        })?;
        jobs.push(WriteJob {
            id,
            target: i32::from(target),
            scope: Some(scope),
            idempotency: Some(Idempotency { key }),
            payload,
            attempts: u32::from(attempts),
            enqueued_at: Some(prost_types::Timestamp {
                seconds: micros.div_euclid(1_000_000),
                nanos: (micros.rem_euclid(1_000_000) * 1000) as i32,
            }),
            seal,
        });
    }
    let (ready, age): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*), COALESCE(TIMESTAMPDIFF(SECOND, MIN(next_attempt_at), NOW(6)), 0)
           FROM write_job
          WHERE next_attempt_at <= NOW(6)
            AND (claim_id IS NULL OR claimed_until < NOW(6))
            AND attempts < ?",
    )
    .bind(max)
    .fetch_one(&mut *conn)
    .await?;
    Ok(ClaimWritesResponse {
        claim_id: claim_id.to_string(),
        jobs,
        ready: ready.max(0) as u64,
        oldest_ready_age_seconds: age.max(0) as u64,
    })
}

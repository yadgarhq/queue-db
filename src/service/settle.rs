//! `SettleWrites` (stage QU3; plan, "Behaviour (`queue-db`)").
//!
//! One transaction at READ COMMITTED, at most 100 outcomes. Each acts only on
//! a row still held by `claim_id`; a row whose lease lapsed and was claimed
//! again, or that is gone, is counted in `stale` and left alone.
//!
//! **THE ROW LOCK COMES FIRST** (ADR-1852). The first statement is a locking
//! read of the outcome's rows (`FOR UPDATE`, in `seq` order); the notice
//! reads and writes and the job writes follow it. So no plain read comes
//! before a locking statement, and a refusal's notice and its job's delete
//! commit together or not at all.

use std::collections::HashMap;
use std::sync::Arc;

use sqlx::{MySqlConnection, QueryBuilder};
use tonic::Status;
use yadgar_dial::Deadline;

use super::handlers::{in_txn, Fail};
use super::notice::{self, cap, Refusal, GAVE_UP};
use super::{Hooks, QueueDb};
use crate::pb::yadgar::queue::v1::*;

/// The most bytes `last_error` holds (the column's width).
pub const LAST_ERROR_BYTES: usize = 512; // ADR-0569-EXCEPTION(CB): the schema's column width, not a knob.

fn invalid(what: impl Into<String>) -> Status {
    Status::invalid_argument(what.into())
}

fn check(req: &SettleWritesRequest) -> Result<Vec<SettleKind>, Status> {
    if req.claim_id.is_empty() || req.claim_id.len() > 64 {
        return Err(invalid("claim_id is required, at most 64 bytes"));
    }
    if !(1..=100).contains(&req.outcomes.len()) {
        return Err(invalid(format!(
            "outcomes must hold 1 to 100 entries, not {}",
            req.outcomes.len()
        )));
    }
    if !(1..=50).contains(&req.max_attempts) {
        return Err(invalid(format!(
            "max_attempts must be 1 to 50, not {}",
            req.max_attempts
        )));
    }
    let mut kinds = Vec::with_capacity(req.outcomes.len());
    for (i, o) in req.outcomes.iter().enumerate() {
        if o.job_id.is_empty() || o.job_id.len() > 64 {
            return Err(invalid(format!(
                "outcomes[{i}].job_id is required, at most 64 bytes"
            )));
        }
        let kind = match SettleKind::try_from(o.kind) {
            Ok(SettleKind::Unspecified) | Err(_) => {
                return Err(invalid(format!(
                    "outcomes[{i}].kind must be APPLIED, REFUSED, RETRY or DEFERRED, not {}",
                    o.kind
                )))
            }
            Ok(k) => k,
        };
        if matches!(kind, SettleKind::Refused | SettleKind::Retry)
            && !(1..=32).contains(&o.reason.len())
        {
            return Err(invalid(format!(
                "outcomes[{i}].reason is the gRPC code name, 1 to 32 bytes"
            )));
        }
        if let Some(urn) = &o.target_urn {
            if urn.is_empty() || urn.len() > 255 {
                return Err(invalid(format!(
                    "outcomes[{i}].target_urn, when sent, is 1 to 255 bytes"
                )));
            }
        }
        if matches!(kind, SettleKind::Retry | SettleKind::Deferred)
            && !(1..=3600).contains(&o.retry_after_seconds)
        {
            return Err(invalid(format!(
                "outcomes[{i}].retry_after_seconds must be 1 to 3600, not {}",
                o.retry_after_seconds
            )));
        }
        kinds.push(kind);
    }
    Ok(kinds)
}

/// `SettleWrites`.
pub async fn settle(
    db: &QueueDb,
    deadline: Deadline,
    req: SettleWritesRequest,
) -> Result<SettleWritesResponse, Status> {
    let kinds = Arc::new(check(&req)?);
    let req = Arc::new(req);
    let cap = db.bounds.notices_per_project_cap;
    // Owned by the body (an `Arc` each attempt clones): `in_txn` takes a body
    // for any connection lifetime, so the body borrows nothing else.
    in_txn(db, deadline, |conn| {
        let (req, kinds, hooks) = (Arc::clone(&req), Arc::clone(&kinds), Arc::clone(&db.hooks));
        Box::pin(async move { settle_once(conn, &req, &kinds, cap, &hooks).await })
    })
    .await
}

/// A held job row: what a notice needs, and its attempt count.
struct Held {
    seq: u64,
    user_id: String,
    project_id: String,
    origin_instance_id: Option<String>,
    target: u8,
    summary: String,
    idem_key: String,
    attempts: u16,
}

/// What one outcome does to its row.
enum Act {
    Delete,
    Retry(String, u32),
    Defer(u32),
}

async fn settle_once(
    conn: &mut MySqlConnection,
    req: &SettleWritesRequest,
    kinds: &[SettleKind],
    per_project_cap: u64,
    hooks: &Hooks,
) -> Result<SettleWritesResponse, Fail> {
    let mut held = lock_held(conn, req).await?;
    let (mut acts, refusals, stale) = decide(req, kinds, &mut held);

    // The notices, then the rows, in `seq` order.
    let notices = notice::write(conn, per_project_cap, hooks, &refusals).await?;
    if !refusals.is_empty() && notice::fail_before_delete(hooks) {
        return Err(Status::internal("test hook: the delete failed").into());
    }
    acts.sort_by_key(|(seq, _)| *seq);
    for (seq, act) in &acts {
        apply(conn, *seq, act).await?;
    }
    Ok(SettleWritesResponse {
        settled: acts.len() as u32,
        stale,
        notices,
    })
}

/// The locking read, first: the rows this claim still holds, in `seq` order.
async fn lock_held(
    conn: &mut MySqlConnection,
    req: &SettleWritesRequest,
) -> Result<HashMap<String, Held>, Fail> {
    let mut q = QueryBuilder::new(
        "SELECT seq, id, user_id, project_id, origin_instance_id, target, summary, idem_key,
                attempts
           FROM write_job WHERE claim_id = ",
    );
    q.push_bind(&req.claim_id).push(" AND id IN (");
    let mut ids = q.separated(", ");
    for o in &req.outcomes {
        ids.push_bind(&o.job_id);
    }
    q.push(") ORDER BY seq FOR UPDATE");
    type Row = (
        u64,
        String,
        String,
        String,
        Option<String>,
        u8,
        String,
        String,
        u16,
    );
    let rows: Vec<Row> = q.build_query_as().fetch_all(&mut *conn).await?;
    Ok(rows
        .into_iter()
        .map(|r| {
            (
                r.1,
                Held {
                    seq: r.0,
                    user_id: r.2,
                    project_id: r.3,
                    origin_instance_id: r.4,
                    target: r.5,
                    summary: r.6,
                    idem_key: r.7,
                    attempts: r.8,
                },
            )
        })
        .collect())
}

/// Decide each outcome: what it does to its row, and the refusals to record.
/// An outcome whose row this claim does not hold, or a second outcome for one
/// row, is stale.
fn decide(
    req: &SettleWritesRequest,
    kinds: &[SettleKind],
    held: &mut HashMap<String, Held>,
) -> (Vec<(u64, Act)>, Vec<Refusal>, u32) {
    let mut stale = 0u32;
    let mut refusals = Vec::new();
    let mut acts = Vec::new();
    for (o, kind) in req.outcomes.iter().zip(kinds) {
        let Some(row) = held.remove(&o.job_id) else {
            stale += 1;
            continue;
        };
        let refuse = |reason: &str| Refusal {
            user_id: row.user_id.clone(),
            project_id: row.project_id.clone(),
            origin_instance_id: row.origin_instance_id.clone(),
            target: row.target,
            summary: row.summary.clone(),
            idem_key: row.idem_key.clone(),
            reason: reason.to_string(),
            detail: o.detail.clone(),
            target_urn: o.target_urn.clone(),
        };
        let act = match kind {
            SettleKind::Applied => Act::Delete,
            SettleKind::Refused => {
                refusals.push(refuse(&o.reason));
                Act::Delete
            }
            SettleKind::Retry if u32::from(row.attempts) >= req.max_attempts => {
                let mut gave_up = refuse(GAVE_UP);
                gave_up.detail = format!("{}: {}", o.reason, o.detail);
                gave_up.target_urn = None;
                refusals.push(gave_up);
                Act::Delete
            }
            SettleKind::Retry => Act::Retry(
                cap(&format!("{}: {}", o.reason, o.detail), LAST_ERROR_BYTES).to_string(),
                o.retry_after_seconds,
            ),
            SettleKind::Deferred => Act::Defer(o.retry_after_seconds),
            SettleKind::Unspecified => unreachable!("refused by check"),
        };
        acts.push((row.seq, act));
    }
    (acts, refusals, stale)
}

/// Write one outcome to its row.
async fn apply(conn: &mut MySqlConnection, seq: u64, act: &Act) -> Result<(), Fail> {
    match act {
        Act::Delete => {
            sqlx::query("DELETE FROM write_job WHERE seq = ?")
                .bind(seq)
                .execute(&mut *conn)
                .await?;
        }
        Act::Retry(last_error, after) => {
            sqlx::query(
                "UPDATE write_job
                    SET next_attempt_at = NOW(6) + INTERVAL ? SECOND,
                        claim_id = NULL, claimed_until = NULL, last_error = ?
                  WHERE seq = ?",
            )
            .bind(after)
            .bind(last_error)
            .bind(seq)
            .execute(&mut *conn)
            .await?;
        }
        Act::Defer(after) => {
            sqlx::query(
                "UPDATE write_job
                    SET attempts = IF(attempts > 0, attempts - 1, 0),
                        next_attempt_at = NOW(6) + INTERVAL ? SECOND,
                        claim_id = NULL, claimed_until = NULL
                  WHERE seq = ?",
            )
            .bind(after)
            .bind(seq)
            .execute(&mut *conn)
            .await?;
        }
    }
    Ok(())
}

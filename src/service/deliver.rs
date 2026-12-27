//! `DeliverNotices` (stage QU4; plan, "Delivery and acknowledgement").
//!
//! ADR-1701 QQ4: "the gateway acknowledges a notice when it attaches the
//! notice to a tool answer. A notice is delivered at most once." So delivery
//! DELETES the notices it returns, in the transaction that reads them. There
//! is no lease, no grace and no resend.
//!
//! 1. **The probe, outside any transaction.** A plain `SELECT 1 ... LIMIT 1`
//!    for the `(user, project)`. No row: the call answers empty and opens no
//!    transaction. Almost every call takes this path.
//! 2. **The locking read comes first** (ADR-1852, the lock-first arm). The
//!    transaction's first statement is a `FOR UPDATE` of at most `max` rows
//!    on `ix_notice_deliver` `(user_id, project_id, seq)`, in `seq` order,
//!    that are deliverable to `scope.instance_id`: every `PROJECT`-stage row,
//!    and the `ORIGIN`-stage rows whose origin is that non-empty instance.
//!    The stage and the predicate are computed in that one statement, on one
//!    `NOW(6)`.
//! 3. **The deadline, then the delete.** If the caller's deadline is spent,
//!    the call answers `DEADLINE_EXCEEDED` and the transaction rolls back, so
//!    the notices stay (ADR-1019). Otherwise it deletes the rows by `seq` and
//!    commits. The rows it read are the answer.
//!
//! **WHY READ COMMITTED** (ADR-1852, measured; `tests/deliver_concurrency.rs`
//! `a_held_delivery_does_not_block_a_settles_notice` forces it). Under
//! REPEATABLE READ the range read takes next-key locks, and the gap after the
//! last `(user, project)` entry is the gap a settle's notice INSERT for that
//! `(user, project)` needs, so a settle waits on every delivery. At READ
//! COMMITTED the read locks only the rows it returns. A second delivery that
//! reaches a row the first holds waits, and then skips the row the first
//! deleted, so two calls never receive one notice (D47's claim).
//!
//! **THE COUNTER COUNTS COMMITS.** `yadgar_queue_notices_delivered_total` rises
//! only after the transaction commits: a 1213 retry or a rollback delivers
//! nothing. The gateway's attach counter minus this one is the loss between
//! the store and the answer (plan, "What this does not hold").

use std::sync::atomic::Ordering;
use std::sync::Arc;

use sqlx::{MySqlConnection, QueryBuilder};
use tonic::Status;
use yadgar_dial::{Deadline, DEADLINE_MARGIN};

use super::handlers::{in_txn, outside_txn, Fail};
use super::{Hooks, QueueDb};
use crate::pb::yadgar::queue::v1::*;

/// The counter of notices delivered, committed. No label (plan, "Gauges").
pub const DELIVERED: &str = "yadgar_queue_notices_delivered_total";

/// The most notices one call returns (`DeliverNoticesRequest.max`, 1..20).
const MAX_PER_CALL: u32 = 20; // ADR-0569-EXCEPTION(CB): the proto's ruled bound, not a knob.

/// The request, checked: the addressee and the instance.
struct Ask {
    user_id: String,
    project_id: String,
    instance_id: String,
    max: u32,
}

fn check(req: DeliverNoticesRequest) -> Result<Ask, Status> {
    if !(1..=MAX_PER_CALL).contains(&req.max) {
        return Err(Status::invalid_argument(format!(
            "max must be 1 to {MAX_PER_CALL}, not {}",
            req.max
        )));
    }
    let scope = req.scope.unwrap_or_default();
    if scope.user_id.is_empty() || scope.project_id.is_empty() {
        return Err(Status::invalid_argument(
            "scope.user_id and scope.project_id are required: a notice is addressed to both",
        ));
    }
    Ok(Ask {
        user_id: scope.user_id,
        project_id: scope.project_id,
        instance_id: scope.instance_id,
        max: req.max,
    })
}

/// `DeliverNotices`.
pub async fn deliver(
    db: &QueueDb,
    deadline: Deadline,
    req: DeliverNoticesRequest,
) -> Result<DeliverNoticesResponse, Status> {
    let ask = Arc::new(check(req)?);
    let probe = Arc::clone(&ask);
    let any: Option<i32> = outside_txn(db, deadline, |conn| {
        Box::pin(async move {
            let row = sqlx::query_scalar(
                "SELECT 1 FROM notice WHERE user_id = ? AND project_id = ? LIMIT 1",
            )
            .bind(&probe.user_id)
            .bind(&probe.project_id)
            .fetch_optional(conn)
            .await?;
            Ok(row)
        })
    })
    .await?;
    if any.is_none() {
        return Ok(DeliverNoticesResponse::default());
    }
    let window = db.bounds.notices_origin_window_seconds;
    let notices = in_txn(db, deadline, |conn| {
        let (ask, hooks) = (Arc::clone(&ask), Arc::clone(&db.hooks));
        Box::pin(async move { take(conn, &ask, window, &hooks, deadline).await })
    })
    .await?;
    metrics::counter!(DELIVERED).increment(notices.len() as u64);
    Ok(DeliverNoticesResponse { notices })
}

/// One notice row, as the locking read returns it.
type Row = (
    u64,
    String,
    u8,
    Option<String>,
    u8,
    String,
    String,
    String,
    String,
    Option<String>,
    u32,
    i64,
    i64,
);

/// The transaction body: lock the deliverable rows, check the deadline,
/// delete them.
async fn take(
    conn: &mut MySqlConnection,
    ask: &Ask,
    window: u64,
    hooks: &Hooks,
    deadline: Deadline,
) -> Result<Vec<Notice>, Fail> {
    // The `ORIGIN` test is said twice, for the stage and for the predicate:
    // a non-empty origin, inside the window. One statement has one `NOW(6)`,
    // so the two agree.
    let rows: Vec<Row> = sqlx::query_as(
        "SELECT seq, id, kind, origin_instance_id, target, summary, reason, detail, idem_key,
                target_urn, collapsed_count,
                CAST(UNIX_TIMESTAMP(created_at) * 1000000 AS SIGNED),
                CAST(COALESCE(origin_instance_id, '') <> ''
                     AND created_at > NOW(6) - INTERVAL ? SECOND AS SIGNED)
           FROM notice FORCE INDEX (ix_notice_deliver)
          WHERE user_id = ? AND project_id = ?
            AND (NOT (COALESCE(origin_instance_id, '') <> ''
                      AND created_at > NOW(6) - INTERVAL ? SECOND)
                 OR (? <> '' AND origin_instance_id = ?))
          ORDER BY seq
          LIMIT ?
          FOR UPDATE",
    )
    .bind(window)
    .bind(&ask.user_id)
    .bind(&ask.project_id)
    .bind(window)
    .bind(&ask.instance_id)
    .bind(&ask.instance_id)
    .bind(ask.max)
    .fetch_all(&mut *conn)
    .await?;
    hold(conn, hooks).await?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    if deadline
        .remaining()
        .is_some_and(|left| left <= DEADLINE_MARGIN)
    {
        // Rolled back: the notices stay for the next call (ADR-1019).
        return Err(Status::deadline_exceeded(
            "the caller's deadline passed before the delivery committed; no notice was removed",
        )
        .into());
    }
    let mut delete = QueryBuilder::new("DELETE FROM notice WHERE seq IN (");
    let mut seqs = delete.separated(", ");
    for r in &rows {
        seqs.push_bind(r.0);
    }
    delete.push(")");
    delete.build().execute(&mut *conn).await?;
    Ok(rows.into_iter().map(|r| notice(ask, r)).collect())
}

fn notice(ask: &Ask, r: Row) -> Notice {
    let (_, id, kind, origin, target, summary, reason, detail, key, urn, count, micros, in_origin) =
        r;
    let stage = if in_origin != 0 {
        NoticeStage::Origin
    } else {
        NoticeStage::Project
    };
    Notice {
        id,
        kind: i32::from(kind),
        stage: stage as i32,
        user_id: ask.user_id.clone(),
        project_id: ask.project_id.clone(),
        origin_instance_id: origin.unwrap_or_default(),
        summary,
        target_urn: urn.unwrap_or_default(),
        created_at: Some(prost_types::Timestamp {
            seconds: micros.div_euclid(1_000_000),
            nanos: (micros.rem_euclid(1_000_000) * 1000) as i32,
        }),
        collapsed_count: count,
        reason,
        detail,
        idempotency_key: key,
        target: i32::from(target),
    }
}

/// The test hook of criteria 7, 8 and 13: keep the transaction open after
/// its locking read.
async fn hold(conn: &mut MySqlConnection, hooks: &Hooks) -> Result<(), Fail> {
    let ms = hooks.hold_deliver_after_select_ms.load(Ordering::SeqCst);
    if ms > 0 {
        hooks.deliver_held.store(true, Ordering::SeqCst);
        sqlx::query("DO SLEEP(?)")
            .bind(ms as f64 / 1000.0)
            .execute(&mut *conn)
            .await?;
    }
    Ok(())
}

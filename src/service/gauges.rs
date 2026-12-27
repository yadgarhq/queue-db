//! The queue-db gauges (plan, "Behaviour (`queue-db`)", "Gauges"; ruled into
//! stage QU4 by yaadgaar #1240).
//!
//! - [`JOBS_READY`]: job rows claimable or reapable now: due
//!   (`next_attempt_at <= NOW(6)`) with a free lease (no claim, or a lapsed
//!   one: the suspects).
//! - [`JOBS_TOTAL`]: every job row.
//! - [`OLDEST_READY_AGE`]: seconds since the oldest ready row fell due; 0
//!   when none is ready. `write`'s KEDA ScaledObject reads it (ADR-1702 QQ7).
//! - [`NOTICES_PENDING`]: every notice row, which is every undelivered
//!   notice (ADR-1701 QQ4 deletes on delivery).
//!
//! **UPDATED ON EACH CLAIM AND ON A [`PERIOD`] TIMER.** A claim records them on
//! the connection it already holds, after its last read. The timer runs in
//! every replica, so a replica that serves no claim still exports them.
//!
//! **NO LABEL, AND ONE SERIES PER REPLICA.** No series carries a user, a
//! project or any other label. Each replica exports its own reading of the one
//! shared store; the scaler takes the maximum (plan, "Gauges").
//!
//! **"READY" HAS NO `attempts` TERM**, unlike `ClaimWritesResponse.ready`. The
//! attempt bound is the claim's request (`write`'s `drain.maxAttempts`), and
//! the timer has no request. A due row past its attempts is work too: the next
//! claim's reap turns it into a `GAVE_UP` notice. So the gauge counts it, and
//! one definition serves both the claim and the timer.
//!
//! **A GAUGE NEVER FAILS A CALL** (D67). A read that fails is logged, and the
//! gauges keep their last value.

use std::time::Duration;

use sqlx::{MySqlConnection, MySqlPool};

/// The plan's timer: "updated on each claim and on a 15 s timer".
pub const PERIOD: Duration = Duration::from_secs(15); // ADR-0569-EXCEPTION(CB): the plan's ruled period (yaadgaar #1240), not a knob.

pub const JOBS_READY: &str = "yadgar_queue_jobs_ready";
pub const JOBS_TOTAL: &str = "yadgar_queue_jobs_total";
pub const OLDEST_READY_AGE: &str = "yadgar_queue_oldest_ready_age_seconds";
pub const NOTICES_PENDING: &str = "yadgar_queue_notices_pending";

/// Read the four values on `conn` and record them. One statement, so the four
/// are one reading.
pub async fn record(conn: &mut MySqlConnection) {
    let read: Result<(i64, i64, i64, i64), sqlx::Error> = sqlx::query_as(
        "SELECT COUNT(*),
                COALESCE(TIMESTAMPDIFF(MICROSECOND, MIN(next_attempt_at), NOW(6)), 0),
                (SELECT COUNT(*) FROM write_job),
                (SELECT COUNT(*) FROM notice)
           FROM write_job FORCE INDEX (ix_write_job_ready)
          WHERE next_attempt_at <= NOW(6)
            AND (claim_id IS NULL OR claimed_until < NOW(6))",
    )
    .fetch_one(&mut *conn)
    .await;
    match read {
        Ok((ready, age_micros, total, pending)) => {
            metrics::gauge!(JOBS_READY).set(ready.max(0) as f64);
            metrics::gauge!(OLDEST_READY_AGE).set(age_micros.max(0) as f64 / 1e6);
            metrics::gauge!(JOBS_TOTAL).set(total.max(0) as f64);
            metrics::gauge!(NOTICES_PENDING).set(pending.max(0) as f64);
        }
        Err(e) => tracing::warn!(error = %e, "queue-db could not read its gauges"),
    }
}

/// Record the gauges on a connection from `pool`.
pub async fn refresh(pool: &MySqlPool) {
    match pool.acquire().await {
        Ok(mut conn) => record(&mut conn).await,
        Err(e) => tracing::warn!(error = %e, "queue-db could not read its gauges"),
    }
}

/// The timer: [`refresh`] at once, then every `period`, until the task is
/// aborted. `main` passes [`PERIOD`].
pub fn spawn(pool: MySqlPool, period: Duration) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(period);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            refresh(&pool).await;
        }
    })
}

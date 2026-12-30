//! The generated `QueueDbService` trait, and the one transaction shape every
//! RPC body runs in.
//!
//! **EVERY TRANSACTION RUNS AT READ COMMITTED** (plan, "Why READ COMMITTED").
//! Under the engine's REPEATABLE READ the claim's scan takes next-key locks
//! and the supremum gap, so every concurrent `EnqueueWrite` waits on a claim.
//! And MariaDB 11.8 runs with `innodb_snapshot_isolation=ON`: at REPEATABLE
//! READ a plain read followed by a duplicate `INSERT` gives 1062 and then a
//! stale snapshot that cannot see the row it collided with, and a plain read
//! before a locking statement gives 1020 (ADR-1852). At READ COMMITTED each
//! statement reads the newest committed version, so neither happens.
//!
//! **1213 AND 1020 RUN THE WHOLE TRANSACTION AGAIN, AT MOST THREE TIMES; 1205 DOES
//! NOT** (ADR-1616, #776). The engine broke a deadlock by rolling this
//! transaction back, so running it again is safe. A lock wait timeout says
//! a row stayed held for `innodb_lock_wait_timeout`, and a second wait would
//! hold this caller's locks as long again. Both answer `UNAVAILABLE`, which
//! the caller retries. `Hooks::deadlock_retries` counts each retry.
//!
//! **THE POOL WAIT TAKES THE CALLER'S DEADLINE** (ADR-1019), and a `BEGIN`
//! dropped before its answer closes its connection: [`Held`], as in
//! `yadgarhq/tag-db` `src/txn.rs`, which measured why.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::Ordering;
use std::time::Duration;

use sqlx::pool::PoolConnection;
use sqlx::{MySql, MySqlConnection, MySqlPool, Transaction};
use tonic::{Request, Response, Status};
use yadgar_dial::{Deadline, DEADLINE_MARGIN};
use yadgar_lifecycle::serve_tls::caller_common_name;
use yadgar_store::sqlstate::{classify, Contention};
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::Call;
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use super::{
    admit, claim_envelope, deliver, envelope, intake, not_in_slice_1, settle, tel_scope, QueueDb,
    SERVICE,
};
use crate::pb::yadgar::queue::v1::queue_db_service_server::QueueDbService;
use crate::pb::yadgar::queue::v1::*;

/// How many times a deadlocked transaction runs again before the call answers
/// `UNAVAILABLE`.
pub const DEADLOCK_RETRIES: u32 = 3; // ADR-0569-EXCEPTION(CB): a ruled contract bound (ADR-1616), not a deployment knob.

/// Why a transaction body stopped: an answer for the caller, or an engine
/// error the retry loop classifies.
#[derive(Debug)]
pub enum Fail {
    Answer(Status),
    Engine(sqlx::Error),
}

impl From<Status> for Fail {
    fn from(s: Status) -> Self {
        Fail::Answer(s)
    }
}

impl From<sqlx::Error> for Fail {
    fn from(e: sqlx::Error) -> Self {
        Fail::Engine(e)
    }
}

/// A transaction body: one borrowed connection, inside `BEGIN`, to `COMMIT`.
pub type Body<'c, T> = Pin<Box<dyn Future<Output = Result<T, Fail>> + Send + 'c>>;

fn number(e: &sqlx::Error) -> Option<u16> {
    e.as_database_error()
        .and_then(|db| db.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .map(|e| e.number())
}

/// Whether `e` is a deadlock the engine broke by rolling this transaction
/// back (MariaDB 1213, SQLSTATE 40001), or a snapshot conflict (MariaDB 1020).
/// The numbers are `yadgar-store`'s shared `sqlstate::classify`; SQLSTATE
/// 40001 on its own stays a deadlock here.
pub fn deadlocked(e: &sqlx::Error) -> bool {
    classify(e) == Some(Contention::Deadlock)
        || e.as_database_error().and_then(|db| db.code()).as_deref() == Some("40001")
}

/// Whether `e` is a duplicate key (MariaDB 1062).
pub fn duplicate(e: &sqlx::Error) -> bool {
    number(e) == Some(1062)
}

/// The answer for an engine error the retry loop does not run again.
///
/// An engine error never reaches the caller verbatim: it carries table and
/// column names, and sometimes values. It is logged here.
pub fn status_of(e: &sqlx::Error) -> Status {
    let retryable = if matches!(e, sqlx::Error::PoolTimedOut) {
        Some("no connection was free in time — retry")
    } else if classify(e) == Some(Contention::LockTimeout) {
        Some("a row stayed locked past the lock wait timeout — retry")
    } else if deadlocked(e) {
        Some("the write could not be serialised under contention (the deadlock retries are spent) — retry")
    } else {
        None
    };
    match retryable {
        Some(why) => {
            tracing::warn!(error = %e, "queue-db answers UNAVAILABLE: {why}");
            Status::unavailable(why)
        }
        None => {
            tracing::error!(error = %e, "queue-db engine error");
            Status::internal("storage error")
        }
    }
}

/// One connection out of `pool`, waited for no longer than the caller can
/// still use it (ADR-1019).
async fn acquire(pool: &MySqlPool, deadline: Deadline) -> Result<Held, Status> {
    let ceiling = pool.options().get_acquire_timeout();
    let bound = deadline.bound(ceiling);
    let conn = if bound >= ceiling {
        pool.acquire().await.map_err(|e| status_of(&e))?
    } else if bound.is_zero() {
        return Err(spent(bound));
    } else {
        match tokio::time::timeout(bound, pool.acquire()).await {
            Ok(conn) => conn.map_err(|e| status_of(&e))?,
            Err(_) => return Err(spent(bound)),
        }
    };
    Ok(Held { conn, armed: false })
}

fn spent(waited: Duration) -> Status {
    tracing::warn!(
        waited_ms = waited.as_millis() as u64,
        "queue-db pool acquire outlived the caller's deadline"
    );
    Status::deadline_exceeded("the caller's deadline passed before a connection was free")
}

/// A pooled connection that is closed, not returned, if a `BEGIN` it started
/// never answered (`yadgarhq/tag-db` `src/txn.rs` measured the leak).
struct Held {
    conn: PoolConnection<MySql>,
    armed: bool,
}

impl Held {
    /// `BEGIN` at READ COMMITTED. `SET TRANSACTION` binds the next
    /// transaction only; every `queue-db` transaction runs at this level.
    async fn begin_read_committed(&mut self) -> Result<Transaction<'_, MySql>, sqlx::Error> {
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(&mut *self.conn)
            .await?;
        self.armed = true;
        let tx = sqlx::Acquire::begin(&mut self.conn).await?;
        self.armed = false;
        Ok(tx)
    }

    /// The connection, for a statement outside any transaction.
    fn conn(&mut self) -> &mut MySqlConnection {
        &mut self.conn
    }
}

impl Drop for Held {
    fn drop(&mut self) {
        if self.armed {
            tracing::warn!("queue-db closed a connection whose BEGIN never answered");
            self.conn.close_on_drop();
        }
    }
}

/// Run `body` in one READ COMMITTED transaction and commit it, running the
/// whole transaction again on 1213 at most [`DEADLOCK_RETRIES`] times.
///
/// A body that answers [`Fail::Answer`] is rolled back (the transaction is
/// dropped) and its status is the call's answer.
pub async fn in_txn<T, F>(db: &QueueDb, deadline: Deadline, mut body: F) -> Result<T, Status>
where
    F: for<'c> FnMut(&'c mut MySqlConnection) -> Body<'c, T>,
{
    let mut retries = 0;
    loop {
        let mut held = acquire(&db.pool, deadline).await?;
        db.hooks.transactions.fetch_add(1, Ordering::Relaxed);
        let failed = match held.begin_read_committed().await {
            Err(e) => e,
            Ok(mut tx) => match body(&mut tx).await {
                Ok(value) => match tx.commit().await {
                    Ok(()) => return Ok(value),
                    Err(e) => e,
                },
                Err(Fail::Answer(status)) => return Err(status),
                Err(Fail::Engine(e)) => e,
            },
        };
        let short = deadline
            .remaining()
            .is_some_and(|left| left <= DEADLINE_MARGIN);
        if deadlocked(&failed) && retries < DEADLOCK_RETRIES && !short {
            retries += 1;
            db.hooks.deadlock_retries.fetch_add(1, Ordering::Relaxed);
            tracing::info!(
                retries,
                "queue-db deadlocked; running the transaction again"
            );
            continue;
        }
        return Err(status_of(&failed));
    }
}

/// Run `body` on one pooled connection outside any transaction: plain reads
/// that follow a commit.
pub async fn outside_txn<T, F>(db: &QueueDb, deadline: Deadline, body: F) -> Result<T, Status>
where
    F: for<'c> FnOnce(&'c mut MySqlConnection) -> Body<'c, T>,
{
    let mut held = acquire(&db.pool, deadline).await?;
    match body(held.conn()).await {
        Ok(value) => Ok(value),
        Err(Fail::Answer(status)) => Err(status),
        Err(Fail::Engine(e)) => Err(status_of(&e)),
    }
}

#[tonic::async_trait]
impl QueueDbService for QueueDb {
    async fn claim_notices(
        &self,
        request: Request<ClaimNoticesRequest>,
    ) -> Result<Response<ClaimNoticesResponse>, Status> {
        let caller = caller_common_name(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "ClaimNotices", Kind::Write, tel_scope(&req.scope));
        call.run(
            async move {
                admit(caller.as_deref())?;
                not_in_slice_1("ClaimNotices")
            },
            envelope,
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn ack_notices(
        &self,
        request: Request<AckNoticesRequest>,
    ) -> Result<Response<AckNoticesResponse>, Status> {
        let caller = caller_common_name(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "AckNotices", Kind::Write, tel_scope(&req.scope));
        call.run(
            async move {
                admit(caller.as_deref())?;
                not_in_slice_1("AckNotices")
            },
            envelope,
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn publish_notice(
        &self,
        request: Request<PublishNoticeRequest>,
    ) -> Result<Response<PublishNoticeResponse>, Status> {
        let caller = caller_common_name(&request);
        let call = Call::start(SERVICE, "PublishNotice", Kind::Write, tel_scope(&None));
        call.run(
            async move {
                admit(caller.as_deref())?;
                not_in_slice_1("PublishNotice")
            },
            envelope,
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn enqueue_write(
        &self,
        request: Request<EnqueueWriteRequest>,
    ) -> Result<Response<EnqueueWriteResponse>, Status> {
        let caller = caller_common_name(&request);
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "EnqueueWrite", Kind::Write, tel_scope(&req.scope));
        call.run(
            async move {
                admit(caller.as_deref())?;
                intake::enqueue(self, deadline, req).await
            },
            envelope,
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn claim_writes(
        &self,
        request: Request<ClaimWritesRequest>,
    ) -> Result<Response<ClaimWritesResponse>, Status> {
        let caller = caller_common_name(&request);
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "ClaimWrites", Kind::Write, tel_scope(&None));
        call.run(
            async move {
                admit(caller.as_deref())?;
                intake::claim(self, deadline, req).await
            },
            claim_envelope,
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn settle_writes(
        &self,
        request: Request<SettleWritesRequest>,
    ) -> Result<Response<SettleWritesResponse>, Status> {
        let caller = caller_common_name(&request);
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(SERVICE, "SettleWrites", Kind::Write, tel_scope(&None));
        call.run(
            async move {
                admit(caller.as_deref())?;
                settle::settle(self, deadline, req).await
            },
            envelope,
            status_name,
        )
        .await
        .map(Response::new)
    }

    async fn deliver_notices(
        &self,
        request: Request<DeliverNoticesRequest>,
    ) -> Result<Response<DeliverNoticesResponse>, Status> {
        let caller = caller_common_name(&request);
        let deadline = Deadline::of(&request);
        let req = request.into_inner();
        let call = Call::start(
            SERVICE,
            "DeliverNotices",
            Kind::Write,
            tel_scope(&req.scope),
        );
        call.run(
            async move {
                admit(caller.as_deref())?;
                deliver::deliver(self, deadline, req).await
            },
            envelope,
            status_name,
        )
        .await
        .map(Response::new)
    }
}

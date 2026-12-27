//! `QueueDbService`: the RPC surface, its caller gate and its instrumentation.
//!
//! STAGE QU3 SERVES THE INTAKE (`plans/the-queue-module.md`): `EnqueueWrite`
//! and `ClaimWrites` in [`intake`], `SettleWrites` in [`settle`], and the
//! notice insert and collapse that a settle and a reap share in [`notice`].
//! [`handlers`] holds the generated trait's implementation and the one
//! transaction shape every RPC runs (READ COMMITTED, the ADR-1616 deadlock
//! budget, the ADR-1019 deadline). Stage QU4 serves `DeliverNotices` in
//! [`deliver`], and the four queue gauges in [`gauges`].
//! `ClaimNotices`, `AckNotices` and `PublishNotice` stay `UNIMPLEMENTED` in
//! slice 1 (ADR-1701: a notice is acknowledged on attach, and a settle is its
//! only producer).
//!
//! THE CALLER GATE RUNS FIRST, INSIDE THE CALL. "At `queue-db`, only `queue`"
//! (plan, "Who can write a job, and who can apply one"). mTLS says "one of
//! ours", not "which one": every module's leaf verifies against the same
//! authority, so the handler reads the common name off the verified leaf and
//! admits [`CALLER`] alone. A call with no name (cleartext, or a TLS client
//! that presented no leaf) is refused, fail closed, as ADR-0972 does for iam.
//! The refusal is observed like any other answer, and it comes before the
//! stage's body, so a refused call reaches no table.

use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64};
use std::sync::{Arc, Mutex};

use sqlx::MySqlPool;
use tonic::Status;
use yadgar_telemetry::estimator::Class;
use yadgar_telemetry::observe::Outcome;

use crate::boot::Bounds;
use crate::pb::yadgar::common::v1::Scope;

pub mod deliver;
pub mod gauges;
pub mod handlers;
pub mod intake;
pub mod notice;
pub mod settle;

/// This service's name, on every telemetry record and on the rotation watcher's
/// gauges. ONE spelling, because a dashboard selects on it.
pub const SERVICE: &str = "queue-db";

/// The ONE caller every RPC admits: `queue`'s client leaf, as `platform`
/// issues it (`commonName: <module>-caller`). Lower-case and exact: a leaf
/// spelled otherwise is not that leaf.
pub const CALLER: &str = "queue-caller";

pub struct QueueDb {
    pub(crate) pool: MySqlPool,
    pub(crate) bounds: Bounds,
    pub(crate) hooks: Arc<Hooks>,
}

impl QueueDb {
    pub fn new(pool: MySqlPool, bounds: Bounds) -> Self {
        Self {
            pool,
            bounds,
            hooks: Arc::default(),
        }
    }

    /// The pool every RPC runs its transactions on (D5).
    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }

    /// The intake and notice bounds read at boot.
    pub fn bounds(&self) -> &Bounds {
        &self.bounds
    }

    /// The test seams of QU3's and QU4's criteria. See [`Hooks`].
    pub fn hooks(&self) -> &Hooks {
        &self.hooks
    }
}

/// The seams QU3's and QU4's criteria name as "a test hook".
///
/// COMPILED INTO THE SHIPPED BINARY, NOT BEHIND A CARGO FEATURE. The shared CI
/// runs `cargo test --no-default-features` beside `--all-features` once a
/// crate declares a feature, and audits what each run executed; a feature
/// would add a second build of this crate for these fields. Nothing in `main`
/// sets a hook. In a deployment `deadlock_retries` and `transactions` are live
/// counters (one atomic add per 1213 retry, one per `BEGIN`), and every other
/// field only reads its default: false or 0. `notice_updates` records nothing
/// unless a test sets `record_notice_updates`, so it cannot grow in a running
/// service.
#[derive(Debug, Default)]
pub struct Hooks {
    /// How many times a transaction ran again after error 1213 (ADR-1616).
    /// The race criteria assert it stays 0: the lock order holds.
    pub deadlock_retries: AtomicU32,
    /// When set, a `REFUSED` settle fails after its notice write and before
    /// its delete, so the criterion sees that both roll back together.
    pub fail_refused_delete: AtomicBool,
    /// When above 0, the batch claim sleeps this many milliseconds inside its
    /// transaction, after its `UPDATE`, so the criterion can enqueue while the
    /// claim holds its locks.
    pub hold_claim_after_update_ms: AtomicU64,
    /// When set, each collapse records the `seq` it updated in
    /// `notice_updates`.
    pub record_notice_updates: AtomicBool,
    /// The `seq` of each notice a collapse updated, in the order updated,
    /// while `record_notice_updates` is set.
    pub notice_updates: Mutex<Vec<u64>>,
    /// How many transactions `in_txn` began. QU4 criterion 11: a delivery to
    /// an empty inbox opens none.
    pub transactions: AtomicU32,
    /// When above 0, `DeliverNotices` sleeps this many milliseconds inside
    /// its transaction, after its locking read and before its delete
    /// (QU4 criteria 7, 8 and 13).
    pub hold_deliver_after_select_ms: AtomicU64,
    /// Set when a delivery begins that hold, so a test starts its concurrent
    /// call only once the locks are held.
    pub deliver_held: AtomicBool,
}

/// Admit [`CALLER`] and refuse every other name, and no name at all.
pub fn admit(caller: Option<&str>) -> Result<(), Status> {
    if caller == Some(CALLER) {
        return Ok(());
    }
    Err(Status::permission_denied(format!(
        "queue-db is callable by `queue` only: the client certificate must name {CALLER:?}, \
         and this call carries {}. Every module's leaf verifies against the same authority, \
         so verification alone admits nobody here",
        caller.map_or_else(
            || "no client-certificate name".to_string(),
            |c| format!("{c:?}")
        )
    )))
}

/// Copy the scope fields a record needs, before the request is consumed.
///
/// Empty strings when the scope is absent: telemetry must never be the thing
/// that fails a request (D67).
pub(crate) fn tel_scope(scope: &Option<Scope>) -> yadgar_telemetry::observe::Scope {
    let field = |f: fn(&Scope) -> &String| scope.as_ref().map(f).cloned().unwrap_or_default();
    yadgar_telemetry::observe::Scope {
        request_id: field(|s| &s.request_id),
        instance_id: field(|s| &s.instance_id),
        user_id: field(|s| &s.user_id),
        project_id: field(|s| &s.project_id),
    }
}

/// What a handler records on success.
pub(crate) fn envelope<T: prost::Message + std::fmt::Debug>(response: &T) -> Outcome {
    Outcome {
        status: "OK",
        payload: format!("{response:?}"),
        encoded_bytes: Some(prost::Message::encoded_len(response) as u64),
        class: Class::Envelope,
        rows: 1,
        ..Default::default()
    }
}

/// The answer for a shipped notice RPC that no slice-1 stage serves.
pub fn not_in_slice_1<T>(rpc: &str) -> Result<T, Status> {
    Err(Status::unimplemented(format!(
        "{rpc} is not served in slice 1 (ADR-1701): a notice is acknowledged when the gateway \
         attaches it, DeliverNotices deletes it, and a settle is the only producer of a notice"
    )))
}

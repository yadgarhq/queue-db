//! `QueueDbService`: the RPC surface, its caller gate and its instrumentation.
//!
//! STAGE QU2: EVERY RPC ANSWERS `UNIMPLEMENTED` (`plans/the-queue-module.md`).
//! Each handler still starts a `Call` (D67), so the stub is observed like the
//! RPC that replaces it. QU3 serves `EnqueueWrite`, `ClaimWrites` and
//! `SettleWrites`; QU4 serves `DeliverNotices`. `ClaimNotices`, `AckNotices`
//! and `PublishNotice` stay `UNIMPLEMENTED` in slice 1 (ADR-1701: a notice is
//! acknowledged on attach, and a settle is its only producer).
//!
//! THE CALLER GATE RUNS FIRST, INSIDE THE CALL. "At `queue-db`, only `queue`"
//! (plan, "Who can write a job, and who can apply one"). mTLS says "one of
//! ours", not "which one": every module's leaf verifies against the same
//! authority, so the handler reads the common name off the verified leaf and
//! admits [`CALLER`] alone. A call with no name (cleartext, or a TLS client
//! that presented no leaf) is refused, fail closed, as ADR-0972 does for iam.
//! The refusal is observed like any other answer, and it comes before the
//! stage's body, so a refused call reaches no table.

use sqlx::MySqlPool;
use tonic::{Request, Response, Status};
use yadgar_lifecycle::serve_tls::caller_common_name;
use yadgar_telemetry::estimator::Class;
use yadgar_telemetry::grpc::status_name;
use yadgar_telemetry::observe::{Call, Outcome};
use yadgar_telemetry::pb::yadgar::telemetry::v1::Kind;

use crate::boot::Bounds;
use crate::pb::yadgar::common::v1::Scope;
use crate::pb::yadgar::queue::v1::queue_db_service_server::QueueDbService;
use crate::pb::yadgar::queue::v1::*;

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
}

impl QueueDb {
    pub fn new(pool: MySqlPool, bounds: Bounds) -> Self {
        Self { pool, bounds }
    }

    /// The pool every RPC runs its one transaction on (D5), from QU3 on.
    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }

    /// The intake and notice bounds read at boot, which QU3 enforces.
    pub fn bounds(&self) -> &Bounds {
        &self.bounds
    }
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
fn tel_scope(scope: &Option<Scope>) -> yadgar_telemetry::observe::Scope {
    let field = |f: fn(&Scope) -> &String| scope.as_ref().map(f).cloned().unwrap_or_default();
    yadgar_telemetry::observe::Scope {
        request_id: field(|s| &s.request_id),
        instance_id: field(|s| &s.instance_id),
        user_id: field(|s| &s.user_id),
        project_id: field(|s| &s.project_id),
    }
}

/// What a handler records on success. No stub succeeds; the RPCs that replace
/// them keep this shape.
fn envelope<T: prost::Message + std::fmt::Debug>(response: &T) -> Outcome {
    Outcome {
        status: "OK",
        payload: format!("{response:?}"),
        encoded_bytes: Some(prost::Message::encoded_len(response) as u64),
        class: Class::Envelope,
        rows: 1,
        ..Default::default()
    }
}

/// The stub's answer for an RPC a later stage serves: `UNIMPLEMENTED`, naming
/// the RPC and that stage.
pub fn not_yet<T>(rpc: &str, stage: &str) -> Result<T, Status> {
    Err(Status::unimplemented(format!(
        "{rpc} is not served yet: queue-db serves it from stage {stage}"
    )))
}

/// The answer for a shipped notice RPC that no slice-1 stage serves.
pub fn not_in_slice_1<T>(rpc: &str) -> Result<T, Status> {
    Err(Status::unimplemented(format!(
        "{rpc} is not served in slice 1 (ADR-1701): a notice is acknowledged when the gateway \
         attaches it, DeliverNotices deletes it, and a settle is the only producer of a notice"
    )))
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
        let req = request.into_inner();
        let call = Call::start(SERVICE, "EnqueueWrite", Kind::Write, tel_scope(&req.scope));
        call.run(
            async move {
                admit(caller.as_deref())?;
                not_yet("EnqueueWrite", "QU3")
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
        let call = Call::start(SERVICE, "ClaimWrites", Kind::Write, tel_scope(&None));
        call.run(
            async move {
                admit(caller.as_deref())?;
                not_yet("ClaimWrites", "QU3")
            },
            envelope,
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
        let call = Call::start(SERVICE, "SettleWrites", Kind::Write, tel_scope(&None));
        call.run(
            async move {
                admit(caller.as_deref())?;
                not_yet("SettleWrites", "QU3")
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
                not_yet("DeliverNotices", "QU4")
            },
            envelope,
            status_name,
        )
        .await
        .map(Response::new)
    }
}

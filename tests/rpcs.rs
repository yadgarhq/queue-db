//! What each RPC of `QueueDbService` answers to `queue`'s leaf. Through QU2
//! every RPC answered `UNIMPLEMENTED` (stage QU2, criterion 3). QU3 serves
//! `EnqueueWrite`, `ClaimWrites` and `SettleWrites`, and QU4 serves
//! `DeliverNotices`: each refuses an empty request as `INVALID_ARGUMENT`
//! before it takes a connection, which proves the handler is wired without an
//! engine. The three ADR-1701 RPCs stay `UNIMPLEMENTED` (QU4, criterion 14).
//!
//! The server under test is the generated `QueueDbServiceServer` around
//! `QueueDb`, the same pair `main` serves, through `boot::server` under
//! `clientAuth: required`. The client presents `queue-caller`, the one leaf
//! the caller gate admits, so each answer is the stub's and not the gate's.
//! The client names each method by its full gRPC path, so the test also holds
//! the paths to the vendored proto (`yadgar.queue.v1`, PROTO_VERSION).

mod mtls;
mod support;

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use mtls::{call, deliver_within, dial, every_rpc, serve_tls, serve_tls_with, Pki};
use support::queue::{deliver_req, keys, notices, put_notice, I1, P1, U1};
use support::World;
use tonic::Code;
use yadgar_queue_db::pb::yadgar::queue::v1::{ClaimNoticesRequest, ClaimNoticesResponse};
use yadgar_queue_db::service::CALLER;

/// What each RPC answers to an empty request, and what its message names: the
/// stage that serves it, ADR-1701, or (for a served RPC) the field it refuses.
fn expected(method: &str) -> (Code, &'static str) {
    match method {
        "EnqueueWrite" => (Code::InvalidArgument, "target"),
        "ClaimWrites" => (Code::InvalidArgument, "limit"),
        "SettleWrites" => (Code::InvalidArgument, "claim_id"),
        "DeliverNotices" => (Code::InvalidArgument, "max"),
        "ClaimNotices" | "AckNotices" | "PublishNotice" => (Code::Unimplemented, "ADR-1701"),
        other => panic!("{other} is not a QueueDbService RPC"),
    }
}

#[test]
fn the_admitted_caller_is_named_queue_caller() {
    assert_eq!(CALLER, "queue-caller");
}

#[tokio::test]
async fn each_rpc_answers_queue_as_its_stage_serves_it() {
    let pki = Pki::new();
    let (port, _files) = serve_tls("rpcs-admitted", &pki, "required").await;
    let ch = dial(port, &pki, Some(pki.client(CALLER))).await;
    let answers = every_rpc(&ch).await;
    assert_eq!(answers.len(), 7, "QueueDbService declares seven RPCs");
    for (method, (code, message)) in answers {
        let (want, why) = expected(method);
        assert_eq!(code, want, "{method}: {message}");
        assert!(
            message.contains(why),
            "{method}: the answer names {why}: {message}"
        );
        if want == Code::Unimplemented {
            assert!(message.contains(method), "{method}: {message}");
        }
    }
}

/// A method the proto does not declare is refused by the generated router,
/// also as `UNIMPLEMENTED`: the stubs above are the seven declared ones, and
/// the router knows no other.
#[tokio::test]
async fn an_undeclared_method_is_unimplemented_too() {
    let pki = Pki::new();
    let (port, _files) = serve_tls("rpcs-undeclared", &pki, "required").await;
    let ch = dial(port, &pki, Some(pki.client(CALLER))).await;
    let (code, _) =
        call::<_, ClaimNoticesResponse>(&ch, "Probe", ClaimNoticesRequest::default()).await;
    assert_eq!(code, Code::Unimplemented);
}

/// QU4 criterion 13 THROUGH THE HANDLER: a `DeliverNotices` sent over the
/// real server with a `grpc-timeout` of 100 ms, held 200 ms after its locking
/// read, commits no delete, and the next call receives the notices.
///
/// tonic's server cuts the call at the header's 100 ms (its `GrpcTimeout`
/// layer) and drops the handler mid-hold, so the transaction rolls back
/// whatever the handler's own deadline says. The next test is the one that
/// proves the handler reads the header.
#[tokio::test]
async fn a_100ms_grpc_timeout_rolls_the_delivery_back() {
    let w = World::fresh("queue_db_rpcs_deliver_deadline").await;
    put_notice(&w, U1, P1, Some(I1), 0, "k1").await;
    put_notice(&w, U1, P1, None, 0, "k2").await;
    let db = yadgar_queue_db::service::QueueDb::new(w.pool.clone(), support::shipped_bounds());
    db.hooks()
        .hold_deliver_after_select_ms
        .store(200, Ordering::SeqCst);
    let pki = Pki::new();
    let (port, _files) = serve_tls_with("rpcs-deliver-deadline", &pki, "required", db).await;
    let ch = dial(port, &pki, Some(pki.client(CALLER))).await;

    let started = Instant::now();
    let refused = deliver_within(
        &ch,
        deliver_req(U1, P1, I1, 5),
        Some(Duration::from_millis(100)),
    )
    .await
    .expect_err("the deadline passed");
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "the call was cut at its deadline, before the hold ended"
    );
    assert_ne!(refused.0, Code::Ok, "{refused:?}");
    // The dropped hold finishes on the engine before the rows unlock.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(notices(&w).await, 2, "no delete committed");
    let got = deliver_within(&ch, deliver_req(U1, P1, I1, 5), None)
        .await
        .expect("the next call");
    assert_eq!(keys(&got), ["k1", "k2"]);
}

/// The handler passes the caller's `grpc-timeout` to `DeliverNotices`
/// (`Deadline::of`). A 100 ms header and a 55 ms hold: the handler's own
/// check, which refuses inside `DEADLINE_MARGIN` (50 ms), answers before
/// tonic's 100 ms cut, with its own message, and no delete commits. With
/// `Deadline::none()` in the handler the delivery commits and answers OK.
/// The hold is the header minus 45 ms: the check fires once 50 ms have
/// passed, and the probe and the read have about 45 ms before tonic's cut.
#[tokio::test]
async fn the_handler_passes_the_grpc_timeout_to_the_delivery() {
    let w = World::fresh("queue_db_rpcs_deliver_header").await;
    put_notice(&w, U1, P1, Some(I1), 0, "k1").await;
    let db = yadgar_queue_db::service::QueueDb::new(w.pool.clone(), support::shipped_bounds());
    db.hooks()
        .hold_deliver_after_select_ms
        .store(55, Ordering::SeqCst);
    let pki = Pki::new();
    let (port, _files) = serve_tls_with("rpcs-deliver-header", &pki, "required", db).await;
    let ch = dial(port, &pki, Some(pki.client(CALLER))).await;

    let refused = deliver_within(
        &ch,
        deliver_req(U1, P1, I1, 5),
        Some(Duration::from_millis(100)),
    )
    .await
    .expect_err("the handler refused inside the margin");
    assert_eq!(refused.0, Code::DeadlineExceeded, "{refused:?}");
    assert!(
        refused.1.contains("no notice was removed"),
        "the handler's own answer, not tonic's cut: {refused:?}"
    );
    assert_eq!(notices(&w).await, 1, "no delete committed");
}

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

use mtls::{call, dial, every_rpc, serve_tls, Pki};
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

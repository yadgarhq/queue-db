//! Every RPC of `QueueDbService` answers `UNIMPLEMENTED` to `queue`'s leaf
//! (stage QU2, criterion 3). QU3 and QU4 replace the stubs one by one.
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

/// What each stub's message must name: the stage that serves it, or, for the
/// three shipped notice RPCs no slice-1 stage serves, ADR-1701.
fn names(method: &str) -> &'static str {
    match method {
        "EnqueueWrite" | "ClaimWrites" | "SettleWrites" => "stage QU3",
        "DeliverNotices" => "stage QU4",
        "ClaimNotices" | "AckNotices" | "PublishNotice" => "ADR-1701",
        other => panic!("{other} is not a QueueDbService RPC"),
    }
}

#[test]
fn the_admitted_caller_is_named_queue_caller() {
    assert_eq!(CALLER, "queue-caller");
}

#[tokio::test]
async fn all_seven_rpcs_answer_unimplemented_to_queue() {
    let pki = Pki::new();
    let (port, _files) = serve_tls("rpcs-admitted", &pki, "required").await;
    let ch = dial(port, &pki, Some(pki.client(CALLER))).await;
    let answers = every_rpc(&ch).await;
    assert_eq!(answers.len(), 7, "QueueDbService declares seven RPCs");
    for (method, (code, message)) in answers {
        assert_eq!(code, Code::Unimplemented, "{method}: {message}");
        let why = names(method);
        assert!(
            message.contains(method) && message.contains(why),
            "{method}: the refusal names the method and {why}: {message}"
        );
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

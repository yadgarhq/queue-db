//! Only `queue` reaches queue-db (stage QU2, criterion 7; plan "Who can write
//! a job, and who can apply one": "At `queue-db`, only `queue`").
//!
//! Every RPC reads the caller's common name off the client leaf the listener
//! verified, through `yadgar_lifecycle::serve_tls::caller_common_name`, and
//! answers `PERMISSION_DENIED` unless it is `queue-caller`. The gate runs
//! before anything else in the handler, and the service's pool points at a
//! port nothing listens on: a handler that reached the store would answer
//! from the pool, not `PERMISSION_DENIED`.
//!
//! Three shapes of "not `queue`" are refused:
//! - a verifying leaf with another name (`required`);
//! - a TLS connection that presents no leaf (`optional`);
//! - a cleartext connection, which carries no certificate at all.
//!   This is fail closed, as ADR-0972 does for iam.

mod mtls;

use mtls::{dial, every_rpc, serve_cleartext, serve_tls, Pki};
use tonic::Code;

fn assert_every_rpc_denied(who: &str, answers: Vec<(&'static str, (Code, String))>) {
    assert_eq!(answers.len(), 7, "QueueDbService declares seven RPCs");
    for (method, (code, message)) in answers {
        assert_eq!(code, Code::PermissionDenied, "{who} on {method}: {message}");
        assert!(
            message.contains("queue-caller"),
            "{who} on {method}: the refusal names the leaf it admits: {message}"
        );
    }
}

/// Every OTHER verifying leaf is refused, on every RPC, before the store.
/// `write-caller` and `gateway-caller` are the modules that call `queue`,
/// never this store.
#[tokio::test]
async fn every_other_verifying_leaf_is_refused_on_every_rpc() {
    let pki = Pki::new();
    let (port, _files) = serve_tls("gate-other-leaf", &pki, "required").await;
    for name in [
        "write-caller",
        "gateway-caller",
        "memory-caller",
        "wiki-caller",
        "queue",
        "Queue-caller",
    ] {
        let ch = dial(port, &pki, Some(pki.client(name))).await;
        let answers = every_rpc(&ch).await;
        for (method, (_, message)) in &answers {
            assert!(
                message.contains(&format!("{name:?}")),
                "{name} on {method}: the refusal names the leaf it got: {message}"
            );
        }
        assert_every_rpc_denied(name, answers);
    }
}

/// A TLS connection that presents no client leaf carries no name.
#[tokio::test]
async fn a_tls_connection_with_no_client_leaf_is_refused_on_every_rpc() {
    let pki = Pki::new();
    let (port, _files) = serve_tls("gate-no-leaf", &pki, "optional").await;
    let ch = dial(port, &pki, None).await;
    assert_every_rpc_denied("no leaf", every_rpc(&ch).await);
}

/// A cleartext connection carries no certificate, so no name: refused.
#[tokio::test]
async fn a_cleartext_connection_is_refused_on_every_rpc() {
    let ch = serve_cleartext().await;
    assert_every_rpc_denied("cleartext", every_rpc(&ch).await);
}

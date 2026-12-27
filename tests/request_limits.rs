//! #1262: the `QueueDbService` server decodes an `EnqueueWrite` or a
//! `SettleWrites` at the plan's payload bound.
//!
//! A valid `EnqueueWrite` carries a payload of 4,194,304 bytes plus its other
//! fields, so it is above tonic's 4 MiB decode default. A server left at that
//! default answers `OUT_OF_RANGE` before any handler runs, so a valid write at
//! the bound could never be enqueued.
//!
//! The server is the real one, through `boot::server` under `clientAuth:
//! required`, with the pool that never connects. A request that is decoded
//! reaches the handler, so its answer is anything but `OUT_OF_RANGE`.

mod mtls;

use mtls::{call, dial, serve_tls, Pki};
use tonic::Code;
use yadgar_queue_db::pb::yadgar::common::v1::{Idempotency, Scope};
use yadgar_queue_db::pb::yadgar::queue::v1::{
    EnqueueWriteRequest, EnqueueWriteResponse, SettleWritesRequest, SettleWritesResponse,
    WriteOutcome, WriteTarget,
};
use yadgar_queue_db::service::{CALLER, REQUEST_DECODE_LIMIT};

const PAYLOAD_BOUND: usize = 4_194_304;

/// An `EnqueueWrite` with every field set and a payload of `len` bytes.
fn enqueue(len: usize) -> EnqueueWriteRequest {
    EnqueueWriteRequest {
        idempotency: Some(Idempotency {
            key: "k".repeat(255),
        }),
        scope: Some(Scope {
            user_id: "u1".into(),
            project_id: "p1".into(),
            instance_id: "i1".into(),
            request_id: "r1".into(),
            ..Default::default()
        }),
        target: WriteTarget::MemoryCreate as i32,
        payload: vec![7; len],
        request_fingerprint: vec![9; 32],
        summary: "s".repeat(512),
        seal: vec![0xAB; 64],
    }
}

async fn channel(test: &str) -> (tonic::transport::Channel, [mtls::TempPem; 3]) {
    let pki = Pki::new();
    let (port, files) = serve_tls(test, &pki, "required").await;
    (dial(port, &pki, Some(pki.client(CALLER))).await, files)
}

#[test]
fn the_limit_is_the_payload_bound_plus_the_envelope() {
    assert_eq!(REQUEST_DECODE_LIMIT, 4_194_304 + 65_536);
}

#[tokio::test]
async fn an_enqueue_at_the_payload_bound_is_decoded() {
    let (ch, _files) = channel("limits-enqueue-bound").await;
    let req = enqueue(PAYLOAD_BOUND);
    assert!(prost::Message::encoded_len(&req) > PAYLOAD_BOUND, "premise");
    let (code, message) = call::<_, EnqueueWriteResponse>(&ch, "EnqueueWrite", req).await;
    assert_ne!(code, Code::OutOfRange, "decode refused it: {message}");
}

#[tokio::test]
async fn an_enqueue_above_the_limit_is_refused_as_too_large() {
    let (ch, _files) = channel("limits-enqueue-over").await;
    let (code, message) =
        call::<_, EnqueueWriteResponse>(&ch, "EnqueueWrite", enqueue(REQUEST_DECODE_LIMIT)).await;
    assert_eq!(code, Code::OutOfRange, "{message}");
}

/// A `SettleWrites` sized at the limit: it is decoded, then refused by the
/// handler for its own fields, so the answer is not `OUT_OF_RANGE`.
#[tokio::test]
async fn a_settle_at_the_limit_is_decoded() {
    let (ch, _files) = channel("limits-settle-bound").await;
    let req = SettleWritesRequest {
        claim_id: "c".repeat(PAYLOAD_BOUND + 1024),
        outcomes: vec![WriteOutcome::default()],
        max_attempts: 5,
    };
    assert!(prost::Message::encoded_len(&req) > PAYLOAD_BOUND, "premise");
    let (code, message) = call::<_, SettleWritesResponse>(&ch, "SettleWrites", req).await;
    assert_ne!(code, Code::OutOfRange, "decode refused it: {message}");
}

/// The `ClaimWrites` answer limit is the plan's batch maximum times one payload
/// at its bound plus its envelope: the same value as `queue`'s.
#[test]
fn the_claim_answer_limit_is_the_batch_maximum_times_one_payload_plus_slack() {
    assert_eq!(
        yadgar_queue_db::service::CLAIM_ANSWER_LIMIT,
        100 * (4_194_304 + 65_536) + 65_536
    );
}

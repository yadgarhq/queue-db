//! `intake::check`'s Scope demands, without an engine (ADR-1921, yaadgaar 1521).

use super::*;

fn request(scope: Scope) -> EnqueueWriteRequest {
    EnqueueWriteRequest {
        idempotency: Some(Idempotency { key: "k".into() }),
        scope: Some(scope),
        target: WriteTarget::MemoryCreate as i32,
        payload: vec![1],
        request_fingerprint: vec![0; 32],
        summary: "s".into(),
        seal: vec![1],
    }
}

fn scope() -> Scope {
    Scope {
        user_id: "yadgar:user:u".into(),
        project_id: "yadgar:project:p".into(),
        ..Default::default()
    }
}

/// EnqueueWrite runs the ADR-1921 Scope demands (`service::scope_demands`).
#[test]
fn enqueue_refuses_a_user_id_over_64_code_points() {
    assert!(check(request(scope())).is_ok());
    let status = check(request(Scope {
        user_id: "u".repeat(65),
        ..scope()
    }))
    .err()
    .expect("65 code points");
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(status.message().contains("scope.user_id"), "{status:?}");
}

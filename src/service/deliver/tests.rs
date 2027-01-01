//! `deliver::check`'s Scope demands, without an engine (ADR-1921, yaadgaar 1521).

use super::*;
use crate::pb::yadgar::common::v1::Scope;

fn request(scope: Scope) -> DeliverNoticesRequest {
    DeliverNoticesRequest {
        scope: Some(scope),
        max: 1,
    }
}

fn scope() -> Scope {
    Scope {
        user_id: "yadgar:user:u".into(),
        project_id: "yadgar:project:p".into(),
        ..Default::default()
    }
}

/// DeliverNotices runs the ADR-1921 Scope demands
/// (`service::scope_demands`), widths included.
#[test]
fn deliver_refuses_an_over_width_user_id_and_instance_id() {
    assert!(check(request(scope())).is_ok());
    for (field, s) in [
        (
            "scope.user_id",
            Scope {
                user_id: "u".repeat(65),
                ..scope()
            },
        ),
        (
            "scope.instance_id",
            Scope {
                instance_id: "i".repeat(161),
                ..scope()
            },
        ),
    ] {
        let status = check(request(s)).err().expect(field);
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{field}");
        assert!(status.message().contains(field), "{field}: {status:?}");
    }
}

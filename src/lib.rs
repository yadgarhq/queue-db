//! `queue-db` — the only writer of the queue store (D4).
//!
//! It holds no business rules. Its job is the boundary: one call is one
//! transaction (D5), identity and scope are enforced here, and the logic service
//! `queue` reaches this store only over gRPC — never by opening a
//! connection of its own.
//!
//! Stage QU2 of `plans/the-queue-module.md` built boot, TLS, the caller gate
//! and the schema. Every RPC answers `UNIMPLEMENTED`: QU3 serves
//! `EnqueueWrite`, `ClaimWrites` and `SettleWrites`; QU4 serves
//! `DeliverNotices`. `ClaimNotices`, `AckNotices` and `PublishNotice` stay
//! `UNIMPLEMENTED` in slice 1 (ADR-1701).

#![forbid(unsafe_code)]

pub mod boot;
pub mod rotate;
pub mod schema;
pub mod service;

/// Generated from the vendored contract (D16, D70).
///
/// The module tree MIRRORS the protobuf package path, and has to: generated
/// cross-package references are emitted as `super::super::common::v1::Meta`, so
/// a flattened tree fails to compile with an error that points at generated code
/// rather than at this file.
pub mod pb {
    pub mod yadgar {
        pub mod common {
            pub mod v1 {
                tonic::include_proto!("yadgar.common.v1");
            }
        }
        pub mod queue {
            pub mod v1 {
                tonic::include_proto!("yadgar.queue.v1");
            }
        }
    }
}

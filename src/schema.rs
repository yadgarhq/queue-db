//! This module's migrations. `yadgar-store` runs them; it never holds them (D7).
//!
//! Migrations are APPENDED, never edited. A store that has applied version 1
//! never applies it again, and `yadgar-store` refuses to boot when an applied
//! migration's bytes changed, so `tests/migrations_frozen.rs` pins each digest.
//!
//! One function each rather than one list of literals: a migration is an
//! independent, immutable unit, and a name puts its reasoning next to its SQL.
//!
//! EACH MIGRATION IS ONE `CREATE TABLE`, a plain string literal: the argocd E4
//! pin audit admits it without a human only as class A (ADR-1099), and a second
//! statement, a `format!` or a table option other than ENGINE, CHARSET, COLLATE
//! and COMMENT is red there. The keys and indexes are inside the `CREATE TABLE`,
//! so no `CREATE INDEX` migration is needed.
//!
//! EVERY TABLE IS `utf8mb4_nopad_bin` (#1107). Ids, keys and instance ids
//! compare byte for byte, with no case or accent folding and no trailing-space
//! padding. No column here is searched by a folded comparison, so the table
//! default carries it to every text column rather than one clause per column.
//!
//! NO `ROW_FORMAT=DYNAMIC` CLAUSE, although D56 names it: the E4 class A
//! grammar refuses the option. MariaDB's default row format is DYNAMIC, and
//! `tests/migration.rs` holds every table to it.
//!
//! NO `version`, NO `deleted_at`, NO IDEMPOTENCY TABLE
//! (`plans/the-queue-module.md`, "Schema"). Both tables are bookkeeping, not
//! entities. `write_job`'s unique key is the intake's claim: `SettleWrites` and
//! the reap delete the row, so the claim ends with the job. A notice is created
//! only by a settle.

use yadgar_store::migrate::{Migration, MigrationError, MigrationSet};

pub fn migrations() -> Result<MigrationSet, MigrationError> {
    MigrationSet::new(vec![create_write_job(), create_notice()])
}

/// One row per accepted asynchronous write (ADR-1701 QQ1, ADR-1704).
///
/// - `target` is `queue.v1.WriteTarget`: `MEMORY_CREATE` 1, `WIKI_CREATE` 2,
///   `GRAPH_INDEX` 3, `GRAPH_FORGET` 4 (ADR-1701 QQ3, ADR-1723 GQ4). The
///   `CHECK` refuses any other number, whoever writes the row.
/// - `seal` is the producer's MAC (ADR-1703 QQ13): opaque here, 1 to 64 bytes.
///   `VARBINARY(64)` takes an empty value, so the `CHECK` refuses it.
/// - `payload_bytes` equals `LENGTH(payload)` and is at most 4,194,304 bytes,
///   the gRPC message bound. A 1 MiB wiki page and its other fields fit
///   (ADR-1701).
/// - The unique key `(target, project_id, user_id, idem_key)` is the intake's
///   claim, with `memory-db`'s key scope: one key in two projects is two jobs.
/// - `(next_attempt_at, seq)` is the claim's and the reap's index (QU3). A
///   suspect, `claim_id IS NOT NULL AND claimed_until < NOW(6)`, is found on
///   it with the claim's other predicates.
/// - `(project_id)` serves the intake bounds' `COUNT` and `SUM`.
fn create_write_job() -> Migration {
    Migration {
        version: 1,
        name: "create_write_job".into(),
        sql: "CREATE TABLE write_job (
                  seq                 BIGINT UNSIGNED   NOT NULL AUTO_INCREMENT PRIMARY KEY,
                  id                  VARCHAR(64)       NOT NULL,
                  target              TINYINT UNSIGNED  NOT NULL,
                  user_id             VARCHAR(160)      NOT NULL,
                  project_id          VARCHAR(255)      NOT NULL,
                  origin_instance_id  VARCHAR(160)      NULL DEFAULT NULL,
                  scope               BLOB              NOT NULL,
                  idem_key            VARCHAR(255)      NOT NULL,
                  request_fingerprint BINARY(32)        NOT NULL,
                  seal                VARBINARY(64)     NOT NULL,
                  summary             VARCHAR(512)      NOT NULL,
                  payload             MEDIUMBLOB        NOT NULL,
                  payload_bytes       INT UNSIGNED      NOT NULL,
                  attempts            SMALLINT UNSIGNED NOT NULL DEFAULT 0,
                  next_attempt_at     DATETIME(6)       NOT NULL,
                  claim_id            VARCHAR(64)       NULL DEFAULT NULL,
                  claimed_until       DATETIME(6)       NULL DEFAULT NULL,
                  last_error          VARCHAR(512)      NULL DEFAULT NULL,
                  enqueued_at         DATETIME(6)       NOT NULL,
                  UNIQUE KEY uq_write_job_id (id),
                  UNIQUE KEY uq_write_job_claim (target, project_id, user_id, idem_key),
                  KEY ix_write_job_ready (next_attempt_at, seq),
                  KEY ix_write_job_project (project_id),
                  CONSTRAINT ck_write_job_target CHECK (target IN (1, 2, 3, 4)),
                  CONSTRAINT ck_write_job_seal CHECK (LENGTH(seal) BETWEEN 1 AND 64),
                  CONSTRAINT ck_write_job_payload
                      CHECK (payload_bytes = LENGTH(payload) AND payload_bytes <= 4194304)
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_nopad_bin"
            .into(),
    }
}

/// One row per pending notice (D47, ADR-1704).
///
/// - `kind` is `queue.v1.NoticeKind`. Only `WRITE_FAILED` (1) is stored:
///   throttle and budget notices stay in Valkey (D46), and an unregistered
///   project is told on the call (plan "Non-goals").
/// - NO DELIVERY, LEASE OR ACKNOWLEDGEMENT COLUMN (ADR-1701 QQ4). A notice is
///   acknowledged when the gateway attaches it, so `DeliverNotices` deletes the
///   row (QU4). There is no `delivered_to_instance`, `delivered_at` or
///   `lease_until`.
/// - The stage is computed, not stored: `ORIGIN` while `created_at` is inside
///   `notices.originWindowSeconds` and `origin_instance_id` is not empty, then
///   `PROJECT`.
/// - `collapse_key` is SHA-256 of `kind|target|reason`, or of `overflow`;
///   `collapsed_count` counts the refusals folded into the row at the cap.
/// - `(user_id, project_id, collapse_key, seq)` finds the notice a refusal
///   collapses into; `(user_id, project_id, seq)` is the delivery order;
///   `(project_id)` serves the cap's `COUNT`.
fn create_notice() -> Migration {
    Migration {
        version: 2,
        name: "create_notice".into(),
        sql: "CREATE TABLE notice (
                  seq                BIGINT UNSIGNED  NOT NULL AUTO_INCREMENT PRIMARY KEY,
                  id                 VARCHAR(64)      NOT NULL,
                  kind               TINYINT UNSIGNED NOT NULL,
                  user_id            VARCHAR(160)     NOT NULL,
                  project_id         VARCHAR(255)     NOT NULL,
                  origin_instance_id VARCHAR(160)     NULL DEFAULT NULL,
                  target             TINYINT UNSIGNED NOT NULL,
                  summary            VARCHAR(512)     NOT NULL,
                  reason             VARCHAR(32)      NOT NULL,
                  detail             VARCHAR(1024)    NOT NULL,
                  idem_key           VARCHAR(255)     NOT NULL,
                  target_urn         VARCHAR(255)     NULL DEFAULT NULL,
                  collapse_key       BINARY(32)       NOT NULL,
                  collapsed_count    INT UNSIGNED     NOT NULL DEFAULT 1,
                  created_at         DATETIME(6)      NOT NULL,
                  UNIQUE KEY uq_notice_id (id),
                  KEY ix_notice_collapse (user_id, project_id, collapse_key, seq),
                  KEY ix_notice_deliver (user_id, project_id, seq),
                  KEY ix_notice_project (project_id),
                  CONSTRAINT ck_notice_kind CHECK (kind IN (1)),
                  CONSTRAINT ck_notice_target_urn CHECK (target_urn IS NULL OR target_urn <> '')
              ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_nopad_bin"
            .into(),
    }
}

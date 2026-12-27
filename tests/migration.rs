//! The schema of stage QU2 (`plans/the-queue-module.md`, "Schema"):
//! migrations 1 and 2 and what the engine enforces itself (D82: a contract
//! binds where it is enforced).
//!
//! Every insert here goes straight to the table. QU2 has no RPC that writes a
//! row, and the point is what the ENGINE refuses, whoever the writer is.

mod support;

use sqlx::MySqlPool;
use support::World;

/// `4025` is `ER_CONSTRAINT_FAILED` (a `CHECK`). `1406` is `ER_DATA_TOO_LONG`:
/// under the strict `sql_mode` MariaDB ships with, a value wider than its
/// `VARCHAR` is refused. `1062` is `ER_DUP_ENTRY`.
const CHECK_FAILED: &str = "4025";
const DATA_TOO_LONG: &str = "1406";
const DUPLICATE: &str = "1062";

/// MariaDB's own error number, not the SQLSTATE: `CHECK` and duplicate-key
/// refusals share SQLSTATE `23000`, so only the number tells them apart.
fn code(err: &sqlx::Error) -> String {
    err.as_database_error()
        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .map(|e| e.number().to_string())
        .unwrap_or_else(|| panic!("not a MariaDB refusal: {err}"))
}

/// One column of `information_schema.COLUMNS`, every text field cast to
/// `CHAR` so sqlx decodes it the same way on every engine version.
#[derive(Debug)]
struct Column {
    column_type: String,
    nullable: String,
    extra: String,
    collation: Option<String>,
}

async fn column(pool: &MySqlPool, table: &str, name: &str) -> Column {
    let row: (String, String, String, Option<String>) = sqlx::query_as(
        "SELECT CAST(column_type AS CHAR), CAST(is_nullable AS CHAR), CAST(extra AS CHAR), \
         CAST(collation_name AS CHAR) FROM information_schema.columns \
         WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?",
    )
    .bind(table)
    .bind(name)
    .fetch_optional(pool)
    .await
    .expect("columns")
    .unwrap_or_else(|| panic!("{table}.{name} does not exist"));
    Column {
        column_type: row.0,
        nullable: row.1,
        extra: row.2,
        collation: row.3,
    }
}

/// The columns of index `index` on `table`, in key order, and whether it is
/// unique.
async fn index_columns(pool: &MySqlPool, table: &str, index: &str) -> (Vec<String>, bool) {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT CAST(column_name AS CHAR), CAST(non_unique AS SIGNED) \
         FROM information_schema.statistics \
         WHERE table_schema = DATABASE() AND table_name = ? AND index_name = ? \
         ORDER BY seq_in_index",
    )
    .bind(table)
    .bind(index)
    .fetch_all(pool)
    .await
    .expect("statistics");
    let unique = rows.first().is_some_and(|r| r.1 == 0);
    (rows.into_iter().map(|r| r.0).collect(), unique)
}

/// Every index on `table` as (name, columns in key order, unique).
async fn indexes(pool: &MySqlPool, table: &str) -> Vec<(String, Vec<String>, bool)> {
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT CAST(index_name AS CHAR) FROM information_schema.statistics \
         WHERE table_schema = DATABASE() AND table_name = ? ORDER BY 1",
    )
    .bind(table)
    .fetch_all(pool)
    .await
    .expect("index names");
    let mut out = Vec::new();
    for name in names {
        let (columns, unique) = index_columns(pool, table, &name).await;
        out.push((name, columns, unique));
    }
    // BYTE ORDER, sorted here: `information_schema` sorts names under its own
    // case-insensitive collation, which puts `PRIMARY` between `ix_` and `uq_`.
    out.sort();
    out
}

#[tokio::test]
async fn an_empty_database_boots_to_migration_2_with_the_two_tables() {
    let w = World::fresh("queue_db_migration_boot").await;
    assert_eq!(w.applied, 2, "migrations 1 and 2 apply, and no other");
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT CAST(table_name AS CHAR) FROM information_schema.tables \
         WHERE table_schema = DATABASE() AND table_name IN ('write_job', 'notice') \
         ORDER BY table_name",
    )
    .fetch_all(&w.pool)
    .await
    .expect("tables");
    assert_eq!(tables, ["notice", "write_job"]);
}

/// The column name, its `column_type`, and whether it may be NULL.
type Planned = (&'static str, &'static str, &'static str);

/// Every column of `table`, in ordinal order, as (name, type, nullable).
async fn columns(pool: &MySqlPool, table: &str) -> Vec<(String, String, String)> {
    sqlx::query_as(
        "SELECT CAST(column_name AS CHAR), CAST(column_type AS CHAR), CAST(is_nullable AS CHAR) \
         FROM information_schema.columns \
         WHERE table_schema = DATABASE() AND table_name = ? ORDER BY ordinal_position",
    )
    .bind(table)
    .fetch_all(pool)
    .await
    .expect("columns")
}

fn owned(planned: &[Planned]) -> Vec<(String, String, String)> {
    planned
        .iter()
        .map(|(n, t, null)| (n.to_string(), t.to_string(), null.to_string()))
        .collect()
}

/// `write_job` has exactly the columns of the Design, in order.
#[tokio::test]
async fn write_job_has_exactly_the_planned_columns() {
    let w = World::fresh("queue_db_migration_write_job_columns").await;
    let planned: [Planned; 19] = [
        ("seq", "bigint(20) unsigned", "NO"),
        ("id", "varchar(64)", "NO"),
        ("target", "tinyint(3) unsigned", "NO"),
        ("user_id", "varchar(160)", "NO"),
        ("project_id", "varchar(255)", "NO"),
        ("origin_instance_id", "varchar(160)", "YES"),
        ("scope", "blob", "NO"),
        ("idem_key", "varchar(255)", "NO"),
        ("request_fingerprint", "binary(32)", "NO"),
        ("seal", "varbinary(64)", "NO"),
        ("summary", "varchar(512)", "NO"),
        ("payload", "mediumblob", "NO"),
        ("payload_bytes", "int(10) unsigned", "NO"),
        ("attempts", "smallint(5) unsigned", "NO"),
        ("next_attempt_at", "datetime(6)", "NO"),
        ("claim_id", "varchar(64)", "YES"),
        ("claimed_until", "datetime(6)", "YES"),
        ("last_error", "varchar(512)", "YES"),
        ("enqueued_at", "datetime(6)", "NO"),
    ];
    assert_eq!(columns(&w.pool, "write_job").await, owned(&planned));
    let seq = column(&w.pool, "write_job", "seq").await;
    assert_eq!(seq.extra, "auto_increment", "{seq:?}");
    assert_eq!(
        (seq.column_type.as_str(), seq.nullable.as_str()),
        ("bigint(20) unsigned", "NO"),
        "{seq:?}"
    );
}

/// `notice` has exactly the columns of the Design, in order, and none of the
/// delivery columns ADR-1701 QQ4 removed.
#[tokio::test]
async fn notice_has_exactly_the_planned_columns_and_no_delivery_column() {
    let w = World::fresh("queue_db_migration_notice_columns").await;
    let planned: [Planned; 15] = [
        ("seq", "bigint(20) unsigned", "NO"),
        ("id", "varchar(64)", "NO"),
        ("kind", "tinyint(3) unsigned", "NO"),
        ("user_id", "varchar(160)", "NO"),
        ("project_id", "varchar(255)", "NO"),
        ("origin_instance_id", "varchar(160)", "YES"),
        ("target", "tinyint(3) unsigned", "NO"),
        ("summary", "varchar(512)", "NO"),
        ("reason", "varchar(32)", "NO"),
        ("detail", "varchar(1024)", "NO"),
        ("idem_key", "varchar(255)", "NO"),
        ("target_urn", "varchar(255)", "YES"),
        ("collapse_key", "binary(32)", "NO"),
        ("collapsed_count", "int(10) unsigned", "NO"),
        ("created_at", "datetime(6)", "NO"),
    ];
    let actual = columns(&w.pool, "notice").await;
    assert_eq!(actual, owned(&planned));
    for gone in ["delivered_to_instance", "delivered_at", "lease_until"] {
        assert!(
            actual.iter().all(|(name, _, _)| name != gone),
            "notice must not carry {gone} (ADR-1701 QQ4)"
        );
    }
}

/// The keys and indexes of the Design, and no other.
#[tokio::test]
async fn the_keys_and_indexes_are_the_planned_ones() {
    let w = World::fresh("queue_db_migration_indexes").await;
    let s = |v: &[&str]| v.iter().map(|c| c.to_string()).collect::<Vec<_>>();
    assert_eq!(
        indexes(&w.pool, "write_job").await,
        vec![
            ("PRIMARY".to_string(), s(&["seq"]), true),
            (
                "ix_write_job_project".to_string(),
                s(&["project_id"]),
                false
            ),
            (
                "ix_write_job_ready".to_string(),
                s(&["next_attempt_at", "seq"]),
                false
            ),
            (
                "uq_write_job_claim".to_string(),
                s(&["target", "project_id", "user_id", "idem_key"]),
                true
            ),
            ("uq_write_job_id".to_string(), s(&["id"]), true),
        ]
    );
    assert_eq!(
        indexes(&w.pool, "notice").await,
        vec![
            ("PRIMARY".to_string(), s(&["seq"]), true),
            (
                "ix_notice_collapse".to_string(),
                s(&["user_id", "project_id", "collapse_key", "seq"]),
                false
            ),
            (
                "ix_notice_deliver".to_string(),
                s(&["user_id", "project_id", "seq"]),
                false
            ),
            ("ix_notice_project".to_string(), s(&["project_id"]), false),
            ("uq_notice_id".to_string(), s(&["id"]), true),
        ]
    );
}

/// Insert one `write_job` row straight into the table.
async fn insert_job(
    pool: &MySqlPool,
    id: &str,
    target: i64,
    key: &str,
    seal: &[u8],
    payload: &[u8],
    payload_bytes: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO write_job (id, target, user_id, project_id, origin_instance_id, scope, \
         idem_key, request_fingerprint, seal, summary, payload, payload_bytes, \
         next_attempt_at, enqueued_at) \
         VALUES (?, ?, 'u1', 'p1', 'i1', x'00', ?, ?, ?, 's', ?, ?, NOW(6), NOW(6))",
    )
    .bind(id)
    .bind(target)
    .bind(key)
    .bind([0u8; 32].as_slice())
    .bind(seal)
    .bind(payload)
    .bind(payload_bytes)
    .execute(pool)
    .await
    .map(|_| ())
}

async fn count(pool: &MySqlPool, table: &str) -> i64 {
    // AUDIT: `table` is a literal at every call site in this file.
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
        .fetch_one(pool)
        .await
        .expect("count")
}

/// QU2 criterion 4: target 5 and an empty seal are refused; 1 to 4 are taken.
#[tokio::test]
async fn the_check_refuses_target_5_and_an_empty_seal_and_takes_targets_1_to_4() {
    let w = World::fresh("queue_db_migration_target_seal").await;
    let five = insert_job(&w.pool, "j5", 5, "k5", b"s1", b"p", 1)
        .await
        .expect_err("target 5 is refused");
    assert_eq!(code(&five), CHECK_FAILED, "{five}");
    let zero = insert_job(&w.pool, "j0", 0, "k0", b"s1", b"p", 1)
        .await
        .expect_err("target 0 (UNSPECIFIED) is refused");
    assert_eq!(code(&zero), CHECK_FAILED, "{zero}");
    let empty = insert_job(&w.pool, "je", 1, "ke", b"", b"p", 1)
        .await
        .expect_err("an empty seal is refused");
    assert_eq!(code(&empty), CHECK_FAILED, "{empty}");
    assert_eq!(count(&w.pool, "write_job").await, 0);

    for target in 1..=4 {
        insert_job(
            &w.pool,
            &format!("j{target}"),
            target,
            &format!("k{target}"),
            b"s1",
            b"p",
            1,
        )
        .await
        .unwrap_or_else(|e| panic!("target {target} is accepted: {e}"));
    }
    assert_eq!(count(&w.pool, "write_job").await, 4);
}

/// A 64-byte seal fits; 65 bytes is refused by the column itself.
#[tokio::test]
async fn the_seal_takes_64_bytes_and_refuses_65() {
    let w = World::fresh("queue_db_migration_seal_width").await;
    insert_job(&w.pool, "j1", 1, "k1", &[7u8; 64], b"p", 1)
        .await
        .expect("a 64-byte seal is accepted");
    let wide = insert_job(&w.pool, "j2", 1, "k2", &[7u8; 65], b"p", 1)
        .await
        .expect_err("a 65-byte seal is refused");
    assert_eq!(code(&wide), DATA_TOO_LONG, "{wide}");
}

/// `payload_bytes` must equal `LENGTH(payload)`.
#[tokio::test]
async fn the_check_refuses_a_payload_bytes_that_is_not_the_payload_length() {
    let w = World::fresh("queue_db_migration_payload_bytes").await;
    let wrong = insert_job(&w.pool, "j1", 1, "k1", b"s1", b"abc", 2)
        .await
        .expect_err("payload_bytes 2 for a 3-byte payload is refused");
    assert_eq!(code(&wrong), CHECK_FAILED, "{wrong}");
    insert_job(&w.pool, "j2", 1, "k2", b"s1", b"abc", 3)
        .await
        .expect("payload_bytes equal to the length is accepted");
}

/// The unique key is the intake's claim: a second row for one
/// `(target, project, user, key)` is a duplicate.
#[tokio::test]
async fn the_claim_key_refuses_a_second_row_for_one_target_project_user_and_key() {
    let w = World::fresh("queue_db_migration_claim_key").await;
    insert_job(&w.pool, "j1", 1, "k1", b"s1", b"p", 1)
        .await
        .expect("first");
    let dup = insert_job(&w.pool, "j2", 1, "k1", b"s1", b"p", 1)
        .await
        .expect_err("the same target, project, user and key");
    assert_eq!(code(&dup), DUPLICATE, "{dup}");
    insert_job(&w.pool, "j3", 2, "k1", b"s1", b"p", 1)
        .await
        .expect("another target is another job");
}

/// Insert one `notice` row straight into the table.
async fn insert_notice(
    pool: &MySqlPool,
    id: &str,
    kind: i64,
    target_urn: Option<&str>,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO notice (id, kind, user_id, project_id, origin_instance_id, target, \
         summary, reason, detail, idem_key, target_urn, collapse_key, created_at) \
         VALUES (?, ?, 'u1', 'p1', 'i1', 1, 's', 'FAILED_PRECONDITION', 'd', 'k1', ?, ?, \
         NOW(6))",
    )
    .bind(id)
    .bind(kind)
    .bind(target_urn)
    .bind([0u8; 32].as_slice())
    .execute(pool)
    .await
    .map(|_| ())
}

/// Only `WRITE_FAILED` (1) is stored, and an empty `target_urn` is refused.
#[tokio::test]
async fn the_notice_checks_refuse_another_kind_and_an_empty_target_urn() {
    let w = World::fresh("queue_db_migration_notice_checks").await;
    for kind in [0, 2, 3, 4] {
        let err = insert_notice(&w.pool, &format!("n{kind}"), kind, None)
            .await
            .expect_err("only kind 1 is stored");
        assert_eq!(code(&err), CHECK_FAILED, "kind {kind}: {err}");
    }
    let empty = insert_notice(&w.pool, "ne", 1, Some(""))
        .await
        .expect_err("an empty target_urn is refused");
    assert_eq!(code(&empty), CHECK_FAILED, "{empty}");
    insert_notice(&w.pool, "n1", 1, None).await.expect("no URN");
    insert_notice(&w.pool, "n2", 1, Some("yadgar:memory:x"))
        .await
        .expect("a URN");
    let collapsed: i64 =
        sqlx::query_scalar("SELECT CAST(collapsed_count AS SIGNED) FROM notice WHERE id = 'n1'")
            .fetch_one(&w.pool)
            .await
            .expect("row");
    assert_eq!(collapsed, 1, "collapsed_count defaults to 1");
}

#[tokio::test]
async fn every_key_and_id_column_is_utf8mb4_nopad_bin() {
    let w = World::fresh("queue_db_migration_collation").await;
    for (table, name) in [
        ("write_job", "id"),
        ("write_job", "user_id"),
        ("write_job", "project_id"),
        ("write_job", "origin_instance_id"),
        ("write_job", "idem_key"),
        ("write_job", "summary"),
        ("write_job", "claim_id"),
        ("write_job", "last_error"),
        ("notice", "id"),
        ("notice", "user_id"),
        ("notice", "project_id"),
        ("notice", "origin_instance_id"),
        ("notice", "summary"),
        ("notice", "reason"),
        ("notice", "detail"),
        ("notice", "idem_key"),
        ("notice", "target_urn"),
    ] {
        let c = column(&w.pool, table, name).await;
        assert_eq!(
            c.collation.as_deref(),
            Some("utf8mb4_nopad_bin"),
            "{table}.{name}"
        );
    }
}

#[tokio::test]
async fn every_table_is_row_format_dynamic() {
    let w = World::fresh("queue_db_migration_row_format").await;
    let formats: Vec<(String, String)> = sqlx::query_as(
        "SELECT CAST(table_name AS CHAR), CAST(row_format AS CHAR) FROM information_schema.tables \
         WHERE table_schema = DATABASE() AND table_name IN ('write_job', 'notice') \
         ORDER BY table_name",
    )
    .fetch_all(&w.pool)
    .await
    .expect("tables");
    assert_eq!(formats.len(), 2, "{formats:?}");
    for (table, format) in formats {
        assert_eq!(format, "Dynamic", "{table}");
    }
}

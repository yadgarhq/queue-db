//! Boot refuses a bad configuration by name (stage QU2, criteria 5 and 6).
//!
//! - `DB_HOST`, `DB_NAME` and `DB_USER` are read with `env_required_named`
//!   (`src/boot.rs`). An unset one stops the binary, and the refusal names the
//!   variable AND its chart key, so the operator knows which value to set.
//! - `database.acquireTimeoutSeconds` is 12 in `chart/values.yaml` and bounded
//!   1 to 13 in `chart/values.schema.json` (ADR-1006): the pool wait stays
//!   below the lowest request timeout a caller can set (14s).
//!
//! - `INTAKE_MAX_JOBS`, `INTAKE_PER_PROJECT_MAX_JOBS`,
//!   `INTAKE_PER_PROJECT_MAX_BYTES`, `NOTICES_PER_PROJECT_CAP` and
//!   `NOTICES_ORIGIN_WINDOW_SECONDS` are read with `env_required_named` too.
//!   An unset one stops the binary, naming the variable and its chart key.
//!   Each is a schema-`required` integer with `minimum` 1, and `values.yaml`
//!   carries the values of the plan's "Request bounds".
//!
//! No engine is needed: `pool_config` and `bounds` refuse before anything
//! connects.

use std::process::Command;

/// Run the real binary with exactly `vars` and return its stderr. A refusal
/// must exit non-zero.
fn refusal(vars: &[(&str, &str)]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_yadgar-queue-db"))
        .env_clear()
        .envs(vars.iter().copied())
        .output()
        .expect("the test rig could not start the binary");
    assert!(
        !out.status.success(),
        "a refused boot must exit non-zero: {:?}",
        out.status
    );
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// The environment a case sets: (variable, value) pairs.
type Env = &'static [(&'static str, &'static str)];

/// `pool_config` reads `DB_HOST`, `DB_PORT`, `DB_NAME`, `DB_USER` in that
/// order, so each case sets only the knobs read before the one it unsets.
const CASES: [(&str, &str, Env); 3] = [
    ("DB_HOST", "database.host", &[]),
    (
        "DB_NAME",
        "database.name",
        &[("DB_HOST", "engine.example.invalid"), ("DB_PORT", "3306")],
    ),
    (
        "DB_USER",
        "database.user",
        &[
            ("DB_HOST", "engine.example.invalid"),
            ("DB_PORT", "3306"),
            ("DB_NAME", "queue"),
        ],
    ),
];

#[test]
fn an_unset_database_identity_knob_names_the_variable_and_the_chart_key() {
    for (key, chart_key, set) in CASES {
        let stderr = refusal(set);
        let line = stderr
            .lines()
            .rfind(|l| l.starts_with("Error: "))
            .unwrap_or_else(|| panic!("{key}: no `Error: ` line on stderr: {stderr}"));
        assert!(
            line.contains(key),
            "{key}: the refusal must name it: {line}"
        );
        assert!(
            line.contains(&format!("Set the chart value {chart_key}.")),
            "{key}: the refusal must name the chart key {chart_key}: {line}"
        );
    }
}

/// The value under `database:` named `key` in `chart/values.yaml`.
fn values_database(key: &str) -> String {
    let text = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/chart/values.yaml"))
        .expect("chart/values.yaml");
    let mut in_database = false;
    for line in text.lines() {
        if !line.starts_with(' ') && !line.starts_with('#') && !line.is_empty() {
            in_database = line.trim_end() == "database:";
            continue;
        }
        if in_database {
            if let Some(rest) = line.strip_prefix(&format!("  {key}:")) {
                return rest.trim().to_string();
            }
        }
    }
    panic!("database.{key} is not in chart/values.yaml")
}

#[test]
fn acquire_timeout_is_12_in_the_values_and_bounded_1_to_13_in_the_schema() {
    assert_eq!(values_database("acquireTimeoutSeconds"), "12");

    let schema = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/chart/values.schema.json"
    ))
    .expect("chart/values.schema.json");
    let at = schema
        .find("\"acquireTimeoutSeconds\": {")
        .expect("the schema declares database.acquireTimeoutSeconds");
    let body = &schema[at..at + schema[at..].find('}').expect("closing brace")];
    assert!(body.contains("\"type\": \"integer\""), "{body}");
    assert!(body.contains("\"minimum\": 1,"), "{body}");
    assert!(body.contains("\"maximum\": 13,"), "{body}");
}

/// Every knob read before the intake and notice bounds, set to a value it
/// accepts: the pool, the migration lock, a cleartext listener and its five
/// limits. `configure` reads the bounds right after it builds the server.
const POOL: Env = &[
    ("DB_HOST", "engine.example.invalid"),
    ("DB_PORT", "3306"),
    ("DB_NAME", "queue"),
    ("DB_USER", "queue"),
    ("DB_MAX_CONNECTIONS", "4"),
    ("REPLICAS", "1"),
    ("DB_ENGINE_MAX_CONNECTIONS", "200"),
    ("DB_ENGINE_OPERATOR_RESERVE", "5"),
    ("DB_ACQUIRE_TIMEOUT_SECONDS", "5"),
    ("DB_IDLE_TIMEOUT_SECONDS", "60"),
    ("DB_MAX_LIFETIME_SECONDS", "60"),
    ("DB_SSL_MODE", "disabled"),
    ("DB_MIGRATION_LOCK_TIMEOUT_SECONDS", "60"),
    ("LISTEN_TLS_ENABLED", "0"),
    ("LISTEN_TLS_CLIENT_AUTH", "off"),
    ("LISTEN_MAX_CONCURRENT_STREAMS", "256"),
    ("LISTEN_KEEPALIVE_INTERVAL_SECS", "30"),
    ("LISTEN_KEEPALIVE_TIMEOUT_SECS", "10"),
    ("LISTEN_MAX_HEADER_LIST_BYTES", "16384"),
    ("LISTEN_MAX_CONNECTION_AGE_SECS", "1800"),
];

/// The five bounds: (variable, chart key, the value `values.yaml` carries).
const BOUNDS: [(&str, &str, &str); 5] = [
    ("INTAKE_MAX_JOBS", "intake.maxJobs", "100000"),
    (
        "INTAKE_PER_PROJECT_MAX_JOBS",
        "intake.perProjectMaxJobs",
        "1000",
    ),
    (
        "INTAKE_PER_PROJECT_MAX_BYTES",
        "intake.perProjectMaxBytes",
        "67108864",
    ),
    ("NOTICES_PER_PROJECT_CAP", "notices.perProjectCap", "100"),
    (
        "NOTICES_ORIGIN_WINDOW_SECONDS",
        "notices.originWindowSeconds",
        "600",
    ),
];

/// QU2 criterion 5: each bound, unset with every other knob set, stops the
/// binary, and the refusal names the variable and its chart key.
#[test]
fn an_unset_intake_or_notice_bound_names_the_variable_and_the_chart_key() {
    for (key, chart_key, _) in BOUNDS {
        let mut vars: Vec<(&str, &str)> = POOL.to_vec();
        vars.extend(
            BOUNDS
                .iter()
                .filter(|(other, _, _)| *other != key)
                .map(|(other, _, value)| (*other, *value)),
        );
        let stderr = refusal(&vars);
        let line = stderr
            .lines()
            .rfind(|l| l.starts_with("Error: "))
            .unwrap_or_else(|| panic!("{key}: no `Error: ` line on stderr: {stderr}"));
        assert!(
            line.contains(&format!("{key} is NOT SET")),
            "{key}: the refusal must name it: {line}"
        );
        assert!(
            line.contains(&format!("Set the chart value {chart_key}.")),
            "{key}: the refusal must name the chart key {chart_key}: {line}"
        );
    }
}

/// The value at `path` (`block.key`) in `chart/values.yaml`, read from the
/// two-level shape the five bounds use.
fn values_at(block: &str, key: &str) -> Option<String> {
    let text = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/chart/values.yaml"))
        .expect("chart/values.yaml");
    let mut inside = false;
    for line in text.lines() {
        if !line.starts_with(' ') && !line.starts_with('#') && !line.is_empty() {
            inside = line.trim_end() == format!("{block}:");
            continue;
        }
        if inside {
            if let Some(rest) = line.strip_prefix(&format!("  {key}:")) {
                return Some(rest.trim().to_string());
            }
        }
    }
    None
}

/// QU2 criterion 6: each bound is a schema-`required` integer with `minimum`
/// 1, `values.yaml` carries the plan's values, and no `notices.leaseSeconds`
/// knob exists (ADR-1701 QQ4).
#[test]
fn each_bound_is_a_required_integer_of_at_least_1_with_the_planned_value() {
    let schema: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/chart/values.schema.json"
        ))
        .expect("chart/values.schema.json"),
    )
    .expect("the schema is JSON");
    for (_, chart_key, value) in BOUNDS {
        let (block, key) = chart_key.split_once('.').expect("block.key");
        let node = &schema["properties"][block];
        assert_eq!(node["type"], "object", "{block}");
        assert_eq!(node["additionalProperties"], false, "{block} is closed");
        let required = node["required"].as_array().expect("required list");
        assert!(
            required.iter().any(|r| r == key),
            "{chart_key} is schema-required: {required:?}"
        );
        let leaf = &node["properties"][key];
        assert_eq!(leaf["type"], "integer", "{chart_key}");
        assert_eq!(leaf["minimum"], 1, "{chart_key}");
        assert_eq!(
            values_at(block, key).as_deref(),
            Some(value),
            "{chart_key} in chart/values.yaml"
        );
        let root = schema["required"].as_array().expect("root required");
        assert!(root.iter().any(|r| r == block), "{block} is root-required");
    }
    assert!(
        schema["properties"]["notices"]["properties"]
            .get("leaseSeconds")
            .is_none(),
        "notices.leaseSeconds is gone with the lease (ADR-1701 QQ4)"
    );
    assert_eq!(values_at("notices", "leaseSeconds"), None);
}

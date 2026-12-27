//! The chart renders the five intake and notice bounds the binary requires
//! (stage QU2, criteria 5 and 6; plan "Request bounds").
//!
//! The binary reads `INTAKE_MAX_JOBS`, `INTAKE_PER_PROJECT_MAX_JOBS`,
//! `INTAKE_PER_PROJECT_MAX_BYTES`, `NOTICES_PER_PROJECT_CAP` and
//! `NOTICES_ORIGIN_WINDOW_SECONDS` with no default, so the Deployment must
//! render each from its chart value, or every pod refuses to boot.
//!
//! These tests run the real `helm template` and read the RENDERED objects. A
//! missing `helm` fails them, naming helm (ADR-0650): they never skip.

use std::path::PathBuf;
use std::process::{Command, Output};

fn chart_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("chart")
}

/// `helm template` with the chart's own CI override and `sets`.
fn helm(sets: &[&str]) -> Output {
    let chart = chart_dir();
    let mut cmd = Command::new("helm");
    cmd.arg("template").arg("queue-db").arg(&chart);
    cmd.arg("-f").arg(chart.join("ci/values.yaml"));
    for s in sets {
        cmd.arg("--set").arg(s);
    }
    cmd.output()
        .unwrap_or_else(|e| panic!("helm must be on PATH for the chart tests (ADR-0650): {e}"))
}

fn render(sets: &[&str]) -> String {
    let out = helm(sets);
    assert!(
        out.status.success(),
        "render failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).expect("utf-8 render")
}

/// The value rendered for env var `name`: the `value:` line after its
/// `- name:` line.
fn env_value(render: &str, name: &str) -> Option<String> {
    let mut lines = render.lines().map(str::trim);
    while let Some(line) = lines.next() {
        if line == format!("- name: {name}") {
            return lines
                .next()
                .and_then(|v| v.strip_prefix("value: "))
                .map(|v| v.trim_matches('"').to_string());
        }
    }
    None
}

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

#[test]
fn the_deployment_renders_each_bound_from_its_chart_value() {
    let shipped = render(&[]);
    for (env, _, value) in BOUNDS {
        assert_eq!(
            env_value(&shipped, env).as_deref(),
            Some(value),
            "{env} renders the shipped value"
        );
    }
    let set: Vec<String> = BOUNDS
        .iter()
        .enumerate()
        .map(|(i, (_, key, _))| format!("{key}={}", 7 + i))
        .collect();
    let set: Vec<&str> = set.iter().map(String::as_str).collect();
    let changed = render(&set);
    for (i, (env, key, _)) in BOUNDS.iter().enumerate() {
        assert_eq!(
            env_value(&changed, env),
            Some((7 + i).to_string()),
            "{env} follows {key}"
        );
    }
}

/// The schema refuses 0 for each bound: `minimum` 1.
#[test]
fn the_schema_refuses_0_for_each_bound() {
    for (_, key, _) in BOUNDS {
        let out = helm(&[&format!("{key}=0")]);
        assert!(!out.status.success(), "{key}=0 must be refused");
        let stderr = String::from_utf8_lossy(&out.stderr);
        let leaf = key.split_once('.').expect("block.key").1;
        assert!(stderr.contains(leaf), "{key}=0: {stderr}");
    }
}

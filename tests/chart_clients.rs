//! Who may reach queue-db (stage QU2, criterion 8).
//!
//! `networkPolicy.clients` is exactly `[queue]` in `chart/values.yaml` and in
//! `chart/ci/values.yaml`: only the logic tier calls this store (ADR-0610,
//! ADR-0613). The module's NetworkPolicy is
//! ingress-only, admits its callers by that list, and renders no egress rule.
//!
//! These tests run the real `helm template` and read the RENDERED objects. A
//! missing `helm` fails them, naming helm (ADR-0650): they never skip.

use std::path::PathBuf;
use std::process::Command;

fn chart_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("chart")
}

/// `helm template` with the chart's own CI override and `sets`.
fn render(sets: &[&str]) -> String {
    let chart = chart_dir();
    let mut cmd = Command::new("helm");
    cmd.arg("template").arg("queue-db").arg(&chart);
    cmd.arg("-f").arg(chart.join("ci/values.yaml"));
    for s in sets {
        cmd.arg("--set").arg(s);
    }
    let out = cmd
        .output()
        .unwrap_or_else(|e| panic!("helm must be on PATH for the chart tests (ADR-0650): {e}"));
    assert!(
        out.status.success(),
        "render failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).expect("utf-8 render")
}

/// The rendered documents whose `kind:` line is `kind`.
fn docs<'a>(render: &'a str, kind: &str) -> Vec<&'a str> {
    let line = format!("\nkind: {kind}\n");
    render
        .split("\n---")
        .filter(|d| format!("\n{d}\n").contains(&line))
        .collect()
}

/// The non-comment lines of a document, trimmed.
fn lines(doc: &str) -> Vec<&str> {
    doc.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .collect()
}

/// The `clients:` lines of a values file, untrimmed, so the indent proves the
/// key sits directly under `networkPolicy:`.
fn clients_lines(file: &str) -> Vec<String> {
    let values = std::fs::read_to_string(chart_dir().join(file))
        .unwrap_or_else(|e| panic!("chart/{file}: {e}"));
    values
        .lines()
        .filter(|l| l.trim_start().starts_with("clients:"))
        .map(str::to_string)
        .collect()
}

#[test]
fn the_values_ship_queue_as_the_only_client() {
    assert_eq!(clients_lines("values.yaml"), ["  clients: [queue]"]);
}

/// The CI override names the same list, so every offline render and lint
/// (`chart_values_override.py` passes this file as `-f`) measures the
/// shipped admission rule, and a later edit to one file shows in the other.
#[test]
fn the_ci_values_name_queue_as_the_only_client() {
    assert_eq!(clients_lines("ci/values.yaml"), ["  clients: [queue]"]);
}

#[test]
fn the_ingress_policy_admits_queue_only_and_has_no_egress_rule() {
    let out = render(&["networkPolicy.enabled=true"]);
    let policies = docs(&out, "NetworkPolicy");
    assert_eq!(policies.len(), 1, "one policy: {policies:?}");
    let body = lines(policies[0]);

    let types_at = body
        .iter()
        .position(|l| *l == "policyTypes:")
        .expect("policyTypes");
    assert_eq!(body[types_at + 1], "- Ingress");
    assert_ne!(body.get(types_at + 2), Some(&"- Egress"));
    assert!(!body.iter().any(|l| l.starts_with("egress")), "{body:?}");

    let from_at = body.iter().position(|l| *l == "from:").expect("from");
    let callers: Vec<&&str> = body[from_at..]
        .iter()
        .filter(|l| l.starts_with("app:"))
        .collect();
    assert_eq!(callers, [&"app: queue"], "{body:?}");
    assert!(body.contains(&"port: 50051"), "{body:?}");
}

#[test]
fn no_rendered_object_is_an_egress_policy() {
    for sets in [&[][..], &["networkPolicy.enabled=true"][..]] {
        let out = render(sets);
        for policy in docs(&out, "NetworkPolicy") {
            assert!(
                !lines(policy).iter().any(|l| l.contains("Egress")),
                "{sets:?}: {policy}"
            );
        }
    }
}

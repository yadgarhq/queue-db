use super::*;

/// The chart's shipped values ("Request bounds"), as the env lookup sees them.
const SHIPPED: [(&str, &str); 5] = [
    ("INTAKE_MAX_JOBS", "100000"),
    ("INTAKE_PER_PROJECT_MAX_JOBS", "1000"),
    ("INTAKE_PER_PROJECT_MAX_BYTES", "67108864"),
    ("NOTICES_PER_PROJECT_CAP", "100"),
    ("NOTICES_ORIGIN_WINDOW_SECONDS", "600"),
];

fn env_with(over: &[(&'static str, Option<&'static str>)]) -> impl Fn(&str) -> Option<String> {
    let over = over.to_vec();
    move |key: &str| {
        if let Some((_, value)) = over.iter().find(|(k, _)| *k == key) {
            return value.map(str::to_string);
        }
        SHIPPED
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v.to_string())
    }
}

/// The values the chart ships come back as the numbers they name: proof the
/// value is USED, not a compiled-in default behind the read.
#[test]
fn the_shipped_values_are_read_verbatim() {
    let b = bounds(env_with(&[])).expect("the shipped values are in range");
    assert_eq!(
        b,
        Bounds {
            intake_max_jobs: 100_000,
            intake_per_project_max_jobs: 1_000,
            intake_per_project_max_bytes: 67_108_864,
            notices_per_project_cap: 100,
            notices_origin_window_seconds: 600,
        }
    );
    let other = bounds(env_with(&[("NOTICES_PER_PROJECT_CAP", Some("2"))])).unwrap();
    assert_eq!(other.notices_per_project_cap, 2);
}

/// Each knob, absent, refuses naming the variable and its chart key.
#[test]
fn an_absent_bound_names_the_variable_and_the_chart_key() {
    for (key, chart_key) in KNOBS {
        let err = bounds(env_with(&[(key, None)])).unwrap_err().to_string();
        assert!(err.contains(&format!("{key} is NOT SET")), "{key}: {err}");
        assert!(
            err.contains(&format!("Set the chart value {chart_key}.")),
            "{key}: {err}"
        );
    }
}

/// Empty is not absent (Helm renders a nulled value as `""`).
#[test]
fn an_empty_bound_refuses_with_its_own_sentence() {
    for (key, _) in KNOBS {
        let err = bounds(env_with(&[(key, Some(""))]))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains(&format!("{key} is set but EMPTY")),
            "{key}: {err}"
        );
    }
}

/// Not a whole number: refused, naming the variable, the chart key and the
/// value.
#[test]
fn an_unparsable_bound_names_the_variable_the_chart_key_and_the_value() {
    for (key, chart_key) in KNOBS {
        let err = bounds(env_with(&[(key, Some("ten"))]))
            .unwrap_err()
            .to_string();
        assert!(err.contains(key), "{key}: {err}");
        assert!(err.contains(chart_key), "{key}: {err}");
        assert!(err.contains("\"ten\""), "{key}: {err}");
    }
}

/// Zero is below the schema's `minimum` 1, and a bound of 0 would refuse
/// every write or every notice: refused at boot, naming the knob.
#[test]
fn a_bound_of_zero_is_refused_naming_the_variable_and_the_chart_key() {
    for (key, chart_key) in KNOBS {
        let err = bounds(env_with(&[(key, Some("0"))]))
            .unwrap_err()
            .to_string();
        assert!(err.contains(&format!("{key} is \"0\"")), "{key}: {err}");
        assert!(err.contains(chart_key), "{key}: {err}");
        assert!(err.contains("at least 1"), "{key}: {err}");
    }
}

/// The five knobs, in the order `bounds` reads them, and their chart keys.
#[test]
fn the_knobs_and_chart_keys_are_the_planned_ones() {
    assert_eq!(
        KNOBS,
        [
            ("INTAKE_MAX_JOBS", "intake.maxJobs"),
            ("INTAKE_PER_PROJECT_MAX_JOBS", "intake.perProjectMaxJobs"),
            ("INTAKE_PER_PROJECT_MAX_BYTES", "intake.perProjectMaxBytes"),
            ("NOTICES_PER_PROJECT_CAP", "notices.perProjectCap"),
            (
                "NOTICES_ORIGIN_WINDOW_SECONDS",
                "notices.originWindowSeconds"
            ),
        ]
    );
}

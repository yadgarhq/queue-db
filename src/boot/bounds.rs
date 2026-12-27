//! The intake and notice bounds (`plans/the-queue-module.md`, "Request
//! bounds"): five whole numbers, each read from the environment with no
//! compiled-in default (ADR-0569) and refused below 1.
//!
//! QU2 reads and holds them; QU3 enforces them. `EnqueueWrite` answers
//! `RESOURCE_EXHAUSTED` at `intake.maxJobs`, `intake.perProjectMaxJobs` or
//! `intake.perProjectMaxBytes`; a settle collapses refusals at
//! `notices.perProjectCap`; a notice stays in `ORIGIN` stage for
//! `notices.originWindowSeconds`.
//!
//! ZERO IS REFUSED HERE, NOT ONLY BY THE SCHEMA. A bound of 0 refuses every
//! write or collapses every notice, and the chart's `minimum: 1` binds only a
//! render through this chart. The binary is the one place every deployment
//! passes through.

use super::{env_parsed, BootError};

/// The five bounds, as `configure` reads them at boot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    pub intake_max_jobs: u64,
    pub intake_per_project_max_jobs: u64,
    pub intake_per_project_max_bytes: u64,
    pub notices_per_project_cap: u64,
    pub notices_origin_window_seconds: u64,
}

/// Each variable and its chart key, in the order [`bounds`] reads them.
pub const KNOBS: [(&str, &str); 5] = [
    ("INTAKE_MAX_JOBS", "intake.maxJobs"),
    ("INTAKE_PER_PROJECT_MAX_JOBS", "intake.perProjectMaxJobs"),
    ("INTAKE_PER_PROJECT_MAX_BYTES", "intake.perProjectMaxBytes"),
    ("NOTICES_PER_PROJECT_CAP", "notices.perProjectCap"),
    (
        "NOTICES_ORIGIN_WINDOW_SECONDS",
        "notices.originWindowSeconds",
    ),
];

/// One bound: required, a whole number, at least 1.
fn at_least_one(
    env: &impl Fn(&str) -> Option<String>,
    (key, chart_key): (&'static str, &'static str),
) -> Result<u64, BootError> {
    let value: u64 = env_parsed(env, key, chart_key)?;
    if value == 0 {
        return Err(BootError::BelowOne { key, chart_key });
    }
    Ok(value)
}

/// Read the five bounds through `env`, refusing rather than guessing.
///
/// The lookup is passed in, for the reason `pool_config` gives: a test states
/// a whole environment without mutating the process.
pub fn bounds(env: impl Fn(&str) -> Option<String>) -> Result<Bounds, BootError> {
    let [max_jobs, per_project_jobs, per_project_bytes, cap, window] = KNOBS;
    Ok(Bounds {
        intake_max_jobs: at_least_one(&env, max_jobs)?,
        intake_per_project_max_jobs: at_least_one(&env, per_project_jobs)?,
        intake_per_project_max_bytes: at_least_one(&env, per_project_bytes)?,
        notices_per_project_cap: at_least_one(&env, cap)?,
        notices_origin_window_seconds: at_least_one(&env, window)?,
    })
}

#[cfg(test)]
mod tests;

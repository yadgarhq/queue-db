//! The queue-db metrics (plan, "Behaviour (`queue-db`)", "Gauges"; the four
//! gauges were ruled into QU4 by yaadgaar #1240): the delivered counter of
//! QU4's criterion 6, and `yadgar_queue_jobs_ready`, `_jobs_total`,
//! `_oldest_ready_age_seconds` and `_notices_pending`, updated on each claim
//! and on a 15 s timer, with no label, exported by every replica.
//!
//! Each test installs its OWN recorder, the Prometheus exporter's, as the
//! thread's local recorder, and renders the text a scrape would read. A
//! `#[tokio::test]` runs on one thread, so every metric this test's calls
//! record (the timer task's too) lands in that recorder and no other test's.

mod support;

use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusRecorder};
use support::queue::*;
use support::World;
use yadgar_dial::Deadline;
use yadgar_queue_db::service::{deliver, gauges};

fn recorder() -> PrometheusRecorder {
    PrometheusBuilder::new().build_recorder()
}

/// The value of the unlabelled series `name` in `text`, if it is exported.
fn value(text: &str, name: &str) -> Option<f64> {
    text.lines()
        .find_map(|l| l.strip_prefix(name)?.strip_prefix(' '))
        .map(|v| v.trim().parse().expect("a number"))
}

/// No `yadgar_queue_*` series carries a label: not a user, not a project,
/// not anything.
fn assert_no_labels(text: &str) {
    for line in text.lines().filter(|l| l.starts_with("yadgar_queue_")) {
        assert!(!line.contains('{'), "a labelled queue series: {line}");
    }
}

/// Criterion 6: 3 deliverable notices delivered raise the counter by 3. A
/// delivery that rolls back counts nothing.
#[tokio::test]
async fn delivered_notices_raise_the_delivered_counter() {
    let rec = recorder();
    let handle = rec.handle();
    let _local = metrics::set_default_local_recorder(&rec);
    let w = World::fresh("queue_db_metrics_delivered").await;
    for k in ["k1", "k2", "k3"] {
        put_notice(&w, U1, P1, None, 0, k).await;
    }
    assert_eq!(
        deliver(&w.db, U1, P1, I1, 5).await.expect("deliver").len(),
        3
    );
    let text = handle.render();
    assert_eq!(value(&text, deliver::DELIVERED), Some(3.0), "{text}");

    put_notice(&w, U1, P1, None, 0, "k4").await;
    w.db.hooks()
        .hold_deliver_after_select_ms
        .store(200, Ordering::SeqCst);
    deliver::deliver(
        &w.db,
        Deadline::after(Duration::from_millis(100)),
        deliver_req(U1, P1, I1, 5),
    )
    .await
    .expect_err("rolled back");
    let text = handle.render();
    assert_eq!(value(&text, deliver::DELIVERED), Some(3.0), "{text}");
    assert_no_labels(&text);
}

/// Gauges G1 and G3: a claim updates all four gauges, with no label.
#[tokio::test]
async fn a_claim_updates_the_four_gauges() {
    let rec = recorder();
    let handle = rec.handle();
    let _local = metrics::set_default_local_recorder(&rec);
    let w = World::fresh("queue_db_metrics_claim").await;
    seed(&w, U1, P1, "j", 5).await;
    sqlx::query("UPDATE write_job SET next_attempt_at = NOW(6) - INTERVAL 30 SECOND")
        .execute(&w.pool)
        .await
        .expect("backdate");
    put_notice(&w, U1, P1, None, 0, "n1").await;
    put_notice(&w, U2, P2, None, 0, "n2").await;

    assert_eq!(claim(&w.db, 2, 60, 20).await.expect("claim").jobs.len(), 2);
    let text = handle.render();
    assert_eq!(value(&text, gauges::JOBS_TOTAL), Some(5.0), "{text}");
    assert_eq!(value(&text, gauges::JOBS_READY), Some(3.0), "{text}");
    assert_eq!(value(&text, gauges::NOTICES_PENDING), Some(2.0), "{text}");
    let age = value(&text, gauges::OLDEST_READY_AGE).expect("age");
    assert!((30.0..40.0).contains(&age), "oldest ready age {age}");
    assert_no_labels(&text);

    // The next claim takes the other 3: nothing is ready, the age is 0.
    assert_eq!(claim(&w.db, 10, 60, 20).await.expect("claim").jobs.len(), 3);
    let text = handle.render();
    assert_eq!(value(&text, gauges::JOBS_READY), Some(0.0), "{text}");
    assert_eq!(value(&text, gauges::OLDEST_READY_AGE), Some(0.0), "{text}");
    assert_eq!(value(&text, gauges::JOBS_TOTAL), Some(5.0), "{text}");
}

/// Gauges G2 and G4: the timer updates the gauges on a replica that serves no
/// claim at all, so every replica exports them.
#[tokio::test]
async fn the_timer_updates_the_gauges_with_no_claim() {
    let rec = recorder();
    let handle = rec.handle();
    let _local = metrics::set_default_local_recorder(&rec);
    let w = World::fresh("queue_db_metrics_timer").await;
    let timer = gauges::spawn(w.pool.clone(), Duration::from_millis(50));

    seed(&w, U1, P1, "j", 2).await;
    for k in ["n1", "n2", "n3"] {
        put_notice(&w, U1, P1, None, 0, k).await;
    }
    let until = Instant::now() + Duration::from_secs(3);
    loop {
        let text = handle.render();
        if value(&text, gauges::NOTICES_PENDING) == Some(3.0)
            && value(&text, gauges::JOBS_TOTAL) == Some(2.0)
        {
            assert_eq!(value(&text, gauges::JOBS_READY), Some(2.0), "{text}");
            assert!(value(&text, gauges::OLDEST_READY_AGE).is_some(), "{text}");
            assert_no_labels(&text);
            break;
        }
        assert!(Instant::now() < until, "the timer never updated:\n{text}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    timer.abort();
}

/// The timer's period is the plan's 15 s.
#[test]
fn the_timer_runs_every_15_seconds() {
    assert_eq!(gauges::PERIOD, Duration::from_secs(15));
}

/// The gauge names are the plan's, said once.
#[test]
fn the_gauges_carry_the_plans_names() {
    assert_eq!(gauges::JOBS_READY, "yadgar_queue_jobs_ready");
    assert_eq!(gauges::JOBS_TOTAL, "yadgar_queue_jobs_total");
    assert_eq!(
        gauges::OLDEST_READY_AGE,
        "yadgar_queue_oldest_ready_age_seconds"
    );
    assert_eq!(gauges::NOTICES_PENDING, "yadgar_queue_notices_pending");
    assert_eq!(deliver::DELIVERED, "yadgar_queue_notices_delivered_total");
}

//! The queue-db metrics (plan § QU4, criteria 6 and G1-G4; docs#293): the
//! delivered counter, and `yadgar_queue_jobs_ready`, `_jobs_total`,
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
use yadgar_queue_db::gauges;
use yadgar_queue_db::service::deliver;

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

/// G1 (and G3): given 3 ready jobs, 2 claimed jobs and 5 pending notices
/// after a claim, the four gauges exist and show those counts, with no label.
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
    for (u, p, k) in [
        (U1, P1, "n1"),
        (U2, P2, "n2"),
        (U1, P2, "n3"),
        (U2, P1, "n4"),
        (U1, P1, "n5"),
    ] {
        put_notice(&w, u, p, None, 0, k).await;
    }

    assert_eq!(claim(&w.db, 2, 60, 20).await.expect("claim").jobs.len(), 2);
    let text = handle.render();
    assert_eq!(value(&text, gauges::JOBS_TOTAL), Some(5.0), "{text}");
    assert_eq!(value(&text, gauges::JOBS_READY), Some(3.0), "{text}");
    assert_eq!(value(&text, gauges::NOTICES_PENDING), Some(5.0), "{text}");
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

/// G2: with no claim at all, the timer shows jobs and notices that arrive
/// meanwhile. The test runs the timer at 50 ms; `PERIOD` (below) is 15 s.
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

/// G4: two replicas on one database, each with its own recorder. Each exports
/// all four gauges; the counts are equal; the ages agree.
///
/// THE AGE TOLERANCE (ruled under ADR-1804, yaadgaar #1243): the two ages may
/// differ by at most the time between the two reads plus 1 s. The age has
/// microsecond resolution and runs with the clock, so two replicas that read
/// at different instants never export the same value; the time between the
/// reads is measured here, from before the first read to after the second.
#[tokio::test]
async fn two_replicas_export_the_same_gauges() {
    const NAME: &str = "queue_db_metrics_replicas";
    let w = World::fresh(NAME).await;
    seed(&w, U1, P1, "j", 4).await;
    sqlx::query("UPDATE write_job SET next_attempt_at = NOW(6) - INTERVAL 30 SECOND")
        .execute(&w.pool)
        .await
        .expect("backdate");
    for k in ["n1", "n2", "n3"] {
        put_notice(&w, U1, P1, None, 0, k).await;
    }
    let other = support::pool_for(NAME).await;
    let (a, b) = (recorder(), recorder());
    let (ha, hb) = (a.handle(), b.handle());

    let started = Instant::now();
    {
        let _local = metrics::set_default_local_recorder(&a);
        gauges::refresh(&w.pool).await;
    }
    {
        let _local = metrics::set_default_local_recorder(&b);
        gauges::refresh(&other).await;
    }
    let between = started.elapsed().as_secs_f64();

    let (ta, tb) = (ha.render(), hb.render());
    for name in [
        gauges::JOBS_READY,
        gauges::JOBS_TOTAL,
        gauges::OLDEST_READY_AGE,
        gauges::NOTICES_PENDING,
    ] {
        assert!(value(&ta, name).is_some(), "replica a lacks {name}:\n{ta}");
        assert!(value(&tb, name).is_some(), "replica b lacks {name}:\n{tb}");
    }
    for (name, want) in [
        (gauges::JOBS_READY, 4.0),
        (gauges::JOBS_TOTAL, 4.0),
        (gauges::NOTICES_PENDING, 3.0),
    ] {
        assert_eq!(value(&ta, name), Some(want), "replica a {name}");
        assert_eq!(value(&ta, name), value(&tb, name), "{name} differs");
    }
    let (age_a, age_b) = (
        value(&ta, gauges::OLDEST_READY_AGE).expect("age a"),
        value(&tb, gauges::OLDEST_READY_AGE).expect("age b"),
    );
    assert!(age_a >= 30.0, "age a {age_a}");
    assert!(
        (age_a - age_b).abs() <= between + 1.0,
        "ages {age_a} and {age_b} differ by more than {between} s between the reads plus 1 s (#1243)"
    );
    assert_no_labels(&ta);
    assert_no_labels(&tb);
}

/// G2: the timer's period is the plan's 15 s.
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

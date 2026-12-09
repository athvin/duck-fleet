//! Kubernetes only: a statement that names no `timeout_seconds` runs for its
//! session's default — the whole allowance on an isolated pod, 30 seconds on a
//! shared worker.
//!
//! The dbt adapter never names a timeout, and a model sized onto a pod of its own
//! was interrupted 30 seconds into its statement as though it shared a worker. The
//! statements here are sized by measuring the pod first: a fixed row count is too
//! quick on a fast runner to prove anything, and too slow on a slow one to finish.
use super::{Ctx, expect_status, require};
use anyhow::{Context, Result};
use duckfleet::client::{RemoteConnection, RemoteError};
use reqwest::Method;
use serde_json::json;
use std::time::{Duration, Instant};

/// The persistent tier's default, which an isolated statement must outlive.
const PERSISTENT_DEFAULT: Duration = Duration::from_secs(30);
/// What the gateway names for a pgwire statement on a shared worker.
const PGWIRE_PERSISTENT: Duration = Duration::from_secs(60);
/// Rows in the statement that measures the pod. A second or two on one core.
const PROBE_ROWS: u64 = 1_000_000_000;
const SIZE: &str = "-c duckfleet.cpu=1 -c duckfleet.memory=768Mi";

/// A CPU-bound statement whose runtime grows linearly with `rows`.
fn busy(rows: u64) -> String {
    format!("select sum(range % 7) from range({rows})")
}

/// The rows the pod scans in `target`, from one measured run of `rows`.
fn rows_for(rows: u64, took: Duration, target: Duration) -> u64 {
    let rate = rows as f64 / took.as_secs_f64().max(0.001);
    (rate * target.as_secs_f64()) as u64
}

/// One statement without `timeout_seconds`, as the dbt adapter sends it, with a
/// transport wait long enough to see whatever the server decides.
async fn untimed(
    connection: &RemoteConnection,
    sql: &str,
) -> (Duration, Result<Vec<u8>, RemoteError>) {
    let body = json!({"request_id": uuid::Uuid::new_v4(), "sql": sql});
    let started = Instant::now();
    let result = connection
        .client()
        .request(
            Method::POST,
            &format!("/v1/sessions/{}/queries", connection.session_id),
            Some(&body),
            Duration::from_secs(300),
        )
        .await;
    (started.elapsed(), result)
}

pub(super) async fn check(ctx: &Ctx) -> Result<()> {
    let mut isolated = ctx
        .open_named(
            "harness-execution-default",
            Some(json!({"cpu": 1, "memory": "768Mi"})),
        )
        .await?;
    require(
        isolated.placement["compute"] == json!("isolated"),
        format!("{}", isolated.placement),
    )?;
    let (took, probe) = untimed(&isolated, &busy(PROBE_ROWS)).await;
    probe.context("the statement measuring the pod failed")?;
    // Aimed well past the persistent default, and re-aimed from each run that
    // undershot, so a quick pod cannot pass by finishing inside 30 seconds.
    let target = Duration::from_secs(50);
    let mut rows = rows_for(PROBE_ROWS, took, target);
    let mut ran = None;
    for _ in 0..3 {
        let (elapsed, answered) = untimed(&isolated, &busy(rows)).await;
        answered.map_err(|error| {
            anyhow::anyhow!(
                "an isolated statement naming no timeout stopped after {:.1}s: {error}",
                elapsed.as_secs_f64()
            )
        })?;
        if elapsed > PERSISTENT_DEFAULT + Duration::from_secs(5) {
            ran = Some(elapsed);
            break;
        }
        rows = rows_for(rows, elapsed, target);
    }
    let ran = ran.context("no measured statement ran past 35 seconds, so nothing was proven")?;
    isolated.close().await?;
    println!(
        "PASS: an isolated statement naming no timeout ran {:.1}s, past the persistent default",
        ran.as_secs_f64()
    );

    // The same omission on a shared worker is still stopped at 30 seconds. Sized far
    // beyond the pod's measurement so a worker with more threads cannot finish it.
    let mut persistent = ctx.open().await?;
    let (elapsed, refused) = untimed(&persistent, &busy(rows.saturating_mul(16))).await;
    let refused = expect_status(refused, 400)?;
    require(
        refused.failure_kind.as_deref() == Some("timeout"),
        format!("{refused}"),
    )?;
    require(
        elapsed >= PERSISTENT_DEFAULT - Duration::from_secs(1)
            && elapsed < PERSISTENT_DEFAULT + Duration::from_secs(25),
        format!(
            "a persistent statement naming no timeout stopped after {:.1}s",
            elapsed.as_secs_f64()
        ),
    )?;
    persistent.close().await?;
    println!(
        "PASS: a persistent statement naming no timeout was still stopped at {:.1}s",
        elapsed.as_secs_f64()
    );

    // pgwire cannot name a timeout. On a pod of the connection's own it gets the
    // isolated default, past the 60 seconds the gateway names on a shared worker.
    let host = reqwest::Url::parse(&ctx.url)?
        .host_str()
        .context("gateway hostname")?
        .to_owned();
    let token = ctx.token.clone();
    let pgwire_target = Duration::from_secs(90);
    let rows = rows_for(rows, ran, pgwire_target);
    let elapsed = tokio::task::spawn_blocking(move || -> Result<Duration> {
        let mut pg = postgres::Config::new()
            .host(&host)
            .port(5432)
            .user("harness")
            .dbname("lake")
            .password(token)
            .options(SIZE)
            .connect_timeout(Duration::from_secs(5))
            .connect(postgres::NoTls)?;
        // The session, and its pod, open on the first statement; the timed one
        // must measure execution alone.
        pg.simple_query("select 1")?;
        let mut rows = rows;
        for _ in 0..2 {
            let started = Instant::now();
            pg.simple_query(&busy(rows)).map_err(|error| {
                anyhow::anyhow!(
                    "an isolated pgwire statement stopped after {:.1}s: {error}",
                    started.elapsed().as_secs_f64()
                )
            })?;
            let elapsed = started.elapsed();
            if elapsed > PGWIRE_PERSISTENT + Duration::from_secs(5) {
                return Ok(elapsed);
            }
            rows = rows_for(rows, elapsed, pgwire_target);
        }
        anyhow::bail!("no measured pgwire statement ran past 65 seconds, so nothing was proven")
    })
    .await??;
    println!(
        "PASS: an isolated pgwire statement ran {:.1}s, past the 60s a shared worker's gets",
        elapsed.as_secs_f64()
    );
    Ok(())
}

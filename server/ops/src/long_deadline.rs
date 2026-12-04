use crate::util;
use anyhow::{Context, Result, bail, ensure};
use arrow_array::{Array, Int64Array};
use reqwest::{Method, StatusCode};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::Write,
    path::PathBuf,
    process::{Command, Output},
    time::{Duration, Instant},
};

/// How long the long statement is sized to run. It has to exceed 60 seconds,
/// which is what the check exists to prove, and finish well inside its
/// 120-second allowance on a machine slower or busier than the one calibrated.
const LONG_TARGET_SECONDS: f64 = 90.0;

/// The shortest calibration run trusted to predict a long one. Shorter runs are
/// dominated by the gateway round trip and the worker's first-statement costs.
const CALIBRATION_SECONDS: f64 = 4.0;

fn logged(
    base: &[String],
    environment: &BTreeMap<String, String>,
    arguments: &[String],
    log: &PathBuf,
    check: bool,
) -> Result<Output> {
    let output = Command::new(&base[0])
        .args(&base[1..])
        .args(arguments)
        .envs(environment)
        .current_dir(util::root())
        .output()?;
    let mut log = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log)?;
    log.write_all(&output.stdout)?;
    log.write_all(&output.stderr)?;
    if check && !output.status.success() {
        bail!("command failed: {}", arguments.join(" "));
    }
    Ok(output)
}

struct Cleanup {
    base: Vec<String>,
    environment: BTreeMap<String, String>,
    log: PathBuf,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        let _ = logged(
            &self.base,
            &self.environment,
            &["down".into(), "--volumes".into(), "--remove-orphans".into()],
            &self.log,
            false,
        );
    }
}

async fn request(
    client: &reqwest::Client,
    url: &str,
    token: &str,
    method: Method,
    path: &str,
    payload: Option<Value>,
) -> Result<(StatusCode, Vec<u8>)> {
    let mut request = client
        .request(method, format!("{url}{path}"))
        .header("Authorization", format!("Bearer {token}"));
    if let Some(payload) = payload {
        request = request.json(&payload);
    }
    let response = request.send().await?;
    let status = response.status();
    let body = response.bytes().await?.to_vec();
    Ok((status, body))
}

async fn query(
    client: &reqwest::Client,
    url: &str,
    token: &str,
    session: &str,
    sql: &str,
    seconds: u64,
) -> Result<(String, StatusCode, Vec<u8>)> {
    let id = uuid::Uuid::new_v4().to_string();
    let (status, body) = request(
        client,
        url,
        token,
        Method::POST,
        &format!("/v1/sessions/{session}/queries"),
        Some(json!({"request_id":id,"sql":sql,"timeout_seconds":seconds})),
    )
    .await?;
    Ok((id, status, body))
}

/// Work that stays inside what a worker exposes to SQL. Workers refuse every
/// file and URL outside the lake and private import staging
/// (`engine_file_access`), so the check cannot wait on a slow external source
/// any more; it waits on the engine instead. `calibrate` sizes `rows` on the
/// same worker, and the count is known in advance: every third value from zero.
fn work(rows: u64) -> String {
    format!("SELECT count(*) AS n FROM range({rows}) t(i) WHERE i % 3 = 0")
}

fn expected(rows: u64) -> i64 {
    rows.div_ceil(3) as i64
}

/// Reads the single BIGINT a `work` statement returns.
fn count(body: Vec<u8>) -> Result<i64> {
    let mut reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(body), None)?;
    let batch = reader.next().context("empty Arrow result")??;
    let values = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .context("result is not BIGINT")?;
    ensure!(batch.num_rows() == 1, "expected one row");
    ensure!(
        reader.next().is_none(),
        "multiple Arrow batches were unexpected"
    );
    Ok(values.value(0))
}

/// Measures this worker's rate for `work`, through the gateway, so the long
/// statement can be sized in rows rather than guessed.
async fn calibrate(client: &reqwest::Client, url: &str, token: &str, session: &str) -> Result<f64> {
    let mut rows: u64 = 10_000_000;
    loop {
        let started = Instant::now();
        let (_, status, body) = query(client, url, token, session, &work(rows), 60).await?;
        let elapsed = started.elapsed().as_secs_f64();
        ensure!(
            status.is_success(),
            "calibration statement failed: {}",
            String::from_utf8_lossy(&body)
        );
        ensure!(count(body)? == expected(rows), "wrong calibration result");
        if elapsed >= CALIBRATION_SECONDS {
            return Ok(rows as f64 / elapsed);
        }
        ensure!(
            rows < 1 << 44,
            "calibration never reached {CALIBRATION_SECONDS} seconds"
        );
        rows *= if elapsed < CALIBRATION_SECONDS / 8.0 {
            8
        } else {
            2
        };
    }
}

pub async fn run(args: Vec<String>) -> Result<()> {
    let mut args = args;
    let image = util::option(&mut args, "--image").context("--image is required")?;
    let output = util::option(&mut args, "--output").context("--output is required")?;
    util::reject_extra(&args, 0)?;
    let output = std::path::PathBuf::from(output);
    if let Some(parent) = output.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let output = if output.is_absolute() {
        output
    } else {
        util::root().join(output)
    };
    let log = output.with_extension("log");
    let project = format!(
        "duckfleet-deadline-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..10]
    );
    let token = util::random_hex(32)?;
    let mut environment: BTreeMap<String, String> = std::env::vars().collect();
    environment.extend([
        ("DUCKFLEET_PORT".into(), "0".into()),
        ("DUCKFLEET_TOKEN".into(), token.clone()),
        (
            "DUCKFLEET_POSTGRES_ADMIN_PASSWORD".into(),
            util::random_hex(32)?,
        ),
        ("DUCKFLEET_INTERNAL_TOKEN".into(), util::random_hex(32)?),
    ]);
    let scratch = tempfile::tempdir()?;
    let override_path = scratch.path().join("compose.json");
    util::write_json(
        &override_path,
        &json!({"services":ComposeServices::new(image)}),
    )?;
    let base = vec![
        "docker".into(),
        "compose".into(),
        "-p".into(),
        project,
        "-f".into(),
        util::root()
            .join("compose.yaml")
            .to_string_lossy()
            .into_owned(),
        "-f".into(),
        override_path.to_string_lossy().into_owned(),
    ];
    let cleanup = Cleanup {
        base: base.clone(),
        environment: environment.clone(),
        log: log.clone(),
    };
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(160))
        .build()?;
    let result = async {
        logged(&base, &environment, &["up".into(), "-d".into(), "--wait".into(), "server".into()], &log, true)?;
        let endpoint = logged(&base, &environment, &["port".into(), "server".into(), "8080".into()], &log, true)?;
        let url = format!("http://{}", util::stdout_text(&endpoint).trim());
        let (status, body) = request(&client, &url, &token, Method::POST, "/v1/sessions", Some(json!({}))).await?;
        ensure!(status.is_success(), "session open failed");
        let opened: Value = serde_json::from_slice(&body)?;
        let session = util::text(opened.get("session_id")).to_owned();
        let (_, status, _) = query(&client, &url, &token, &session, "SELECT 1", 601).await?;
        ensure!(status == StatusCode::BAD_REQUEST, "601-second statement was accepted");
        let rate = calibrate(&client, &url, &token, &session).await?;
        let long_rows = (rate * LONG_TARGET_SECONDS) as u64;
        let started = Instant::now();
        let (_, status, body) = query(&client, &url, &token, &session, &work(long_rows), 120).await?;
        let elapsed = started.elapsed().as_secs_f64();
        ensure!(status.is_success(), "long statement failed: {}", String::from_utf8_lossy(&body));
        ensure!(elapsed > 60.0 && elapsed < 150.0, "unexpected statement time: {elapsed}");
        let n = count(body)?;
        ensure!(n == expected(long_rows), "wrong Arrow result: {n}");

        let short_rows = (rate * 30.0) as u64;
        let short_started = Instant::now();
        let (last_request_id, status, body) = query(&client, &url, &token, &session, &work(short_rows), 1).await?;
        ensure!(!status.is_success(), "short deadline unexpectedly succeeded");
        let refusal: Value = serde_json::from_slice(&body)?;
        ensure!(matches!(refusal["failure_kind"].as_str(), Some("timeout" | "unavailable")), "unexpected short failure: {refusal}");
        let until = Instant::now() + Duration::from_secs(90);
        let outcome = loop {
            let (_, body) = request(&client, &url, &token, Method::GET, &format!("/v1/requests/{last_request_id}"), None).await?;
            let outcome: Value = serde_json::from_slice(&body)?;
            if outcome["status"] == "timed_out" { break outcome; }
            ensure!(Instant::now() < until, "short query did not settle: {outcome}");
            tokio::time::sleep(Duration::from_secs(1)).await;
        };
        let short_elapsed = short_started.elapsed().as_secs_f64();
        let (status, _) = request(&client, &url, &token, Method::DELETE, &format!("/v1/sessions/{session}"), None).await?;
        ensure!(status.is_success(), "session close failed");
        let report = json!({
            "elapsed_seconds":elapsed,
            "statement_deadline_seconds":120,
            "target_seconds":LONG_TARGET_SECONDS,
            "calibrated_rows_per_second":rate,
            "long_statement_rows":long_rows,
            "rows":[{"n":n}],
            "out_of_range_601_refused":true,
            "short_deadline_refused":true,
            "short_initial_failure":refusal["failure_kind"],
            "short_final_status":outcome["status"],
            "short_deadline_elapsed_seconds":short_elapsed,
            "scope":"actual DuckDB statement through gateway; single-threaded in-engine work sized from a calibration run",
        });
        util::write_json(&output, &report)?;
        println!("{}", serde_json::to_string_pretty(&report)?);
        Ok(())
    }
    .await;
    drop(cleanup);
    result
}

#[derive(serde::Serialize)]
struct ComposeServices {
    #[serde(rename = "platform-migrate")]
    migrate: Image,
    #[serde(rename = "worker-small")]
    worker: Image,
    server: Image,
}

impl ComposeServices {
    fn new(image: String) -> Self {
        Self {
            migrate: Image::new(&image),
            worker: Image::new(&image),
            server: Image::new(&image),
        }
    }
}

#[derive(serde::Serialize)]
struct Image {
    image: String,
    pull_policy: &'static str,
}

impl Image {
    fn new(image: &str) -> Self {
        Self {
            image: image.into(),
            pull_policy: "never",
        }
    }
}

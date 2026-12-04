//! Statements that keep a worker busy for a chosen time without leaving what a
//! worker exposes to SQL. Workers refuse every file and URL outside the lake and
//! private import staging (`engine_file_access`), so a check that needs a long
//! statement cannot wait on a slow external source; it waits on the engine.
use anyhow::{Context, Result, ensure};
use arrow_array::{Array, Int64Array};
use reqwest::{Method, StatusCode};
use serde_json::json;
use std::time::Instant;

/// The shortest calibration run trusted to predict a long one. Shorter runs are
/// dominated by the gateway round trip and the worker's first-statement costs.
const CALIBRATION_SECONDS: f64 = 4.0;

/// A statement whose cost grows with `rows` and whose answer is known in
/// advance: every third value from zero. `calibrate` sizes `rows` on the same
/// worker.
pub fn work(rows: u64) -> String {
    format!("SELECT count(*) AS n FROM range({rows}) t(i) WHERE i % 3 = 0")
}

pub fn expected(rows: u64) -> i64 {
    rows.div_ceil(3) as i64
}

/// Reads the single BIGINT a `work` statement returns.
pub fn count(body: Vec<u8>) -> Result<i64> {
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

/// Submits `sql` to `session` with an explicit allowance and returns the raw
/// response, refusal or not.
pub async fn submit(
    client: &reqwest::Client,
    url: &str,
    token: &str,
    session: &str,
    request_id: &str,
    sql: &str,
    seconds: u64,
) -> Result<(StatusCode, Vec<u8>)> {
    let response = client
        .request(Method::POST, format!("{url}/v1/sessions/{session}/queries"))
        .header("Authorization", format!("Bearer {token}"))
        .json(&json!({"request_id":request_id,"sql":sql,"timeout_seconds":seconds}))
        .send()
        .await?;
    let status = response.status();
    Ok((status, response.bytes().await?.to_vec()))
}

/// Measures this worker's rate for `work`, through the gateway, so a long
/// statement can be sized in rows rather than guessed.
pub async fn calibrate(
    client: &reqwest::Client,
    url: &str,
    token: &str,
    session: &str,
) -> Result<f64> {
    let mut rows: u64 = 10_000_000;
    loop {
        let id = uuid::Uuid::new_v4().to_string();
        let started = Instant::now();
        let (status, body) = submit(client, url, token, session, &id, &work(rows), 60).await?;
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

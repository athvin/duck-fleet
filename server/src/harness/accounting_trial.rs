//! Repeat the sixteen-model fan-out from issues 243–245 in a private fixture schema.
mod dbt_wait;
use super::{ARTIFACTS, Client, Ctx, dbt, expect_status, request_json, sql};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, SecondsFormat, Utc};
use reqwest::Method;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::time::{Duration, Instant};

const MODEL_COUNT: usize = 16;
const SOURCE: &str = "SELECT i AS event_id,
    (hash(i)%200+200)%200+1 AS customer_id,
    timestamp '2026-01-01'+to_seconds(i%28512000) AS event_at,
    round(((hash(i*7)%50000+50000)%50000)/100.0,2)::decimal(18,2) AS amount,
    CASE (hash(i*13)%4+4)%4 WHEN 0 THEN 'web' WHEN 1 THEN 'mobile' WHEN 2 THEN 'store' ELSE 'partner' END AS channel
    FROM range(30000000) t(i)";

const POD_HISTORY: &str = "SELECT model_id, pod_name, requested_at, started_at, ready_at, ended_at,
    requested_cpu, requested_memory_bytes, requested_disk_bytes, session_id, state,
    instance_type, node_newly_added FROM duckfleet_system.compute_history
    WHERE requested_at >= $1 AND requested_at < $2 AND invocation_id=$3
    AND started_at IS NOT NULL ORDER BY model_id";
const STATEMENT_TIMES: &str = "SELECT model_id, session_id, COUNT(*) AS statements,
           MAX(session_capacity_wait_ms) AS capacity_ms, MAX(session_pod_startup_ms) AS startup_ms,
           MAX(session_pod_ready_wait_ms) AS pod_wait_ms, SUM(engine_elapsed_ms) AS engine_ms,
           SUM(lifecycle_ms) AS lifecycle_ms,
           session_node_newly_added, MIN(accepted_at) AS first_statement_at, MAX(finished_at) AS last_statement_at
         FROM duckfleet_system.query_history
         WHERE accepted_at >= $1 AND accepted_at < $2 AND invocation_id=$3
           AND selected_mode='isolated'
         GROUP BY model_id, session_id, session_node_newly_added ORDER BY model_id";

const MODEL_VERDICTS: &str =
    "SELECT model_id, dbt_status, statement_count, session_pod_ready_wait_ms
    FROM duckfleet_system.model_runs WHERE started_at >= $1 AND started_at < $2 AND invocation_id=$3
    ORDER BY model_id";
const STATEMENT_KINDS: &str = "SELECT model_id, statement_type, is_housekeeping, COUNT(*) AS statements
    FROM duckfleet_system.query_history WHERE accepted_at >= $1 AND accepted_at < $2 AND invocation_id=$3
    AND selected_mode='isolated' GROUP BY model_id, statement_type, is_housekeeping ORDER BY model_id, statement_type";
const NON_ISOLATED_STATEMENTS: &str = "SELECT request_id, session_id, model_id, worker_id,
    selected_mode, statement_type, is_housekeeping, accepted_at, finished_at
    FROM duckfleet_system.query_history WHERE accepted_at >= $1 AND accepted_at < $2
    AND invocation_id=$3 AND (selected_mode <> 'isolated' OR selected_mode IS NULL)
    ORDER BY accepted_at, request_id";
const WORKLOAD_USAGE: &str = "SELECT meter_name, unit, COUNT(*) AS events, SUM(quantity) AS quantity_total,
    SUM(amount_micro_usd) AS amount_total FROM duckfleet_system.usage WHERE observed_at >= $1 AND observed_at < $2
    AND tags ->> 'fan_trial' = $3 AND tags ->> 'suite' = 'fan-accounting' GROUP BY meter_name, unit ORDER BY meter_name, unit";
const REFUSAL_HISTORY: &str =
    "SELECT state, failure_kind, requested_cpu, started_at, ready_at, ended_at, session_id
    FROM duckfleet_system.compute_history WHERE requested_at >= $1 AND requested_at < $2
    AND tags ->> 'fan_trial' = $3 AND tags ->> 'control' = 'above-ceiling'";
const REFUSAL_USAGE: &str = "SELECT meter_name, COUNT(*) AS events FROM duckfleet_system.usage
    WHERE observed_at >= $1 AND observed_at < $2
    AND tags ->> 'fan_trial' = $3 AND tags ->> 'control' = 'above-ceiling' GROUP BY meter_name";

pub(super) async fn run(ctx: &Ctx) -> Result<()> {
    let schema = format!("fan_trial_{}", uuid::Uuid::new_v4().simple());
    let project = std::path::PathBuf::from("/tmp").join(&schema);
    std::fs::create_dir_all(project.join("models"))?;
    let mut setup = ctx
        .open_named(
            "fan accounting fixture",
            Some(json!({"cpu":3,"memory":"4Gi","disk":"2Gi"})),
        )
        .await?;
    sql(&setup, &format!("CREATE SCHEMA {schema}")).await?;
    let trial = async {
        sql(
            &setup,
            &format!("CREATE TABLE {schema}.raw_events AS {SOURCE}"),
        )
        .await?;
        setup.close().await?;
        models(ctx, &schema, &project).await
    }
    .await;
    let mut cleanup = ctx.open_named("fan accounting cleanup", None).await?;
    sql(&cleanup, &format!("DROP SCHEMA {schema} CASCADE")).await?;
    cleanup.close().await?;
    trial
}

async fn models(ctx: &Ctx, schema: &str, project: &Path) -> Result<()> {
    std::fs::write(
        project.join("dbt_project.yml"),
        format!(
            "name: duckfleet_probe\nversion: '0.1.0'\nconfig-version: 2\nprofile: duckfleet\nquery-comment: null\nmodels:\n  duckfleet_probe:\n    +materialized: table\n    +meta:\n      platform:\n        cpu: 3\n        memory: 4Gi\n        disk: 2Gi\n        tags: {{suite: fan-accounting, fan_trial: {schema}}}\n"
        ),
    )?;
    let profiles = std::fs::read_to_string("profiles.yml")
        .context("reading the mounted dbt fixture profile")?
        .replace("schema: analytics", &format!("schema: {schema}"));
    std::fs::write(project.join("profiles.yml"), profiles)?;
    std::fs::write(
        project.join("models/sources.yml"),
        format!(
            "version: 2\nsources:\n  - name: demo\n    schema: {schema}\n    tables: [{{name: raw_events}}]\n"
        ),
    )?;
    let mut result_tables = Vec::new();
    for shard in 1..=MODEL_COUNT {
        let name = format!("fan_{shard:02}");
        let query = format!(
            "SELECT channel, count(*) AS orders, sum(amount) AS revenue, {shard} AS shard FROM {{{{ source('demo','raw_events') }}}} WHERE event_id%16={} GROUP BY ALL",
            shard - 1
        );
        std::fs::write(project.join("models").join(format!("{name}.sql")), query)?;
        result_tables.push(format!("SELECT * FROM {schema}.{name}"));
    }
    let dir = project.to_str().context("fixture path")?;
    let from = Utc::now() - chrono::Duration::minutes(1);
    let begin = Instant::now();
    dbt(
        ctx,
        "fan-accounting",
        &[
            "build",
            "--project-dir",
            dir,
            "--profiles-dir",
            dir,
            "--threads",
            "16",
            "--otel-file-name",
            "fan-timing.jsonl",
        ],
        0,
    )?;
    let caller_ms = begin.elapsed().as_millis() as u64;
    let results: Value = serde_json::from_slice(&std::fs::read(format!(
        "{ARTIFACTS}/fan-accounting/target/run_results.json"
    ))?)?;
    let inv = results["metadata"]["invocation_id"]
        .as_str()
        .context("dbt invocation")?;
    let entries = results["results"].as_array().context("dbt results")?;
    let trace = std::fs::File::open(format!("{ARTIFACTS}/fan-accounting/logs/fan-timing.jsonl"))
        .context("opening dbt telemetry for the private fan-out")?;
    let waits = dbt_wait::read(std::io::BufReader::new(trace), inv)?;
    ensure!(
        entries.len() == MODEL_COUNT && entries.iter().all(|r| r["status"] == "success"),
        "the fan-out did not build all sixteen models"
    );
    let mut verifier = ctx.open_named("fan accounting results", None).await?;
    let check = format!(
        "WITH actual AS ({}), expected AS (SELECT channel,count(*) AS orders,sum(amount) AS revenue,event_id%16+1 AS shard FROM {schema}.raw_events GROUP BY ALL), difference AS ((SELECT * FROM actual EXCEPT ALL SELECT * FROM expected) UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM actual)) SELECT count(*) FROM difference",
        result_tables.join(" UNION ALL ")
    );
    let rows = sql(&verifier, &check).await?;
    verifier.close().await?;
    ensure!(
        rows == vec![vec![Some("0".into())]],
        "fan-out output mismatch"
    );
    let client = ctx.client()?;
    let bounds = json!([
        from.to_rfc3339_opts(SecondsFormat::Micros, true),
        (Utc::now() + chrono::Duration::hours(1)).to_rfc3339_opts(SecondsFormat::Micros, true),
        inv
    ]);
    let query = |statement: &'static str| system_rows(&client, statement, &bounds);
    let mut tag_bounds = bounds.clone();
    tag_bounds[2] = json!(schema);
    let deadline = Instant::now() + Duration::from_secs(150);
    let (history, usage) = loop {
        let history = query(POD_HISTORY).await?;
        let usage=query("SELECT model_id,worker_id,quantity,unit,resource_units,amount_micro_usd,rate_micro_usd_per_unit_hour,rate_card_version FROM duckfleet_system.usage WHERE observed_at >= $1 AND observed_at < $2 AND invocation_id=$3 AND meter_name='isolated_reserved' ORDER BY model_id").await?;
        if history.len() == MODEL_COUNT
            && usage.len() == MODEL_COUNT
            && history.iter().all(|r| !r[5].is_null())
        {
            break (history, usage);
        }
        ensure!(
            Instant::now() < deadline,
            "after cleanup expected 16 pods and reservations, saw {} and {}",
            history.len(),
            usage.len()
        );
        tokio::time::sleep(Duration::from_secs(2)).await;
    };
    // An admission refusal can have a terminal compute-history row without
    // ever starting a pod. Retain its reason separately from the physical starts.
    let unstarted = query(
        "SELECT state, failure_kind, COUNT(*) FROM duckfleet_system.compute_history
         WHERE requested_at >= $1 AND requested_at < $2 AND invocation_id=$3
           AND started_at IS NULL GROUP BY state, failure_kind ORDER BY state, failure_kind",
    )
    .await?;
    // dbt can open additional connections for discovery. Key the comparison by
    // the metered session so those statements cannot inflate a model's time.
    let statement_rows = query(STATEMENT_TIMES).await?;
    let mut statement_times = BTreeMap::new();
    for row in &statement_rows {
        let session = row[1].as_str().context("isolated statement session")?;
        ensure!(
            statement_times.insert(session, row).is_none(),
            "pod observations changed within session {session}"
        );
    }
    let timings: BTreeMap<_, _> = entries
        .iter()
        .filter_map(|e| Some((e["unique_id"].as_str()?, e)))
        .collect();
    let verdict_rows = query(MODEL_VERDICTS).await?;
    let mut verdicts = BTreeMap::new();
    for row in &verdict_rows {
        ensure!(
            verdicts
                .insert(row[0].as_str().context("verdict model")?, row)
                .is_none(),
            "multiple model runs for one fan-out node"
        );
    }
    let mut kinds = BTreeMap::<String, Vec<Value>>::new();
    for row in query(STATEMENT_KINDS).await? {
        kinds.entry(row[0].as_str().context("statement class model")?.to_owned()).or_default().push(json!({"statement_type": row[1], "is_housekeeping": row[2], "statements": integer(&row[3])?}));
    }
    let control = match std::env::var("DUCKFLEET_FAN_NODE_MAX_CPU") {
        Ok(text) => {
            let ceiling: u16 = text.parse().context("fan-out node CPU ceiling")?;
            Some(above_ceiling_control(&client, schema, ceiling, &tag_bounds).await?)
        }
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => return Err(error.into()),
    };
    let mut workload = Vec::new();
    for row in system_rows(&client, WORKLOAD_USAGE, &tag_bounds).await? {
        workload.push(json!({"meter":row[0],"unit":row[1],"events":integer(&row[2])?,"quantity":integer(&row[3])?,"amount_micro_usd":integer(&row[4])?}));
    }
    ensure!(
        workload.iter().any(|r| r["meter"] == "compute")
            && workload
                .iter()
                .any(|r| r["meter"] == "isolated_reserved" && r["events"] == MODEL_COUNT),
        "the workload tag did not capture both meters and all reservations: {workload:?}"
    );
    let mut pods = BTreeSet::new();
    let mut sessions = BTreeSet::new();
    let mut evidence = Vec::new();
    let timestamp = |cell: &Value| -> Result<DateTime<chrono::FixedOffset>> {
        Ok(DateTime::parse_from_rfc3339(
            cell.as_str().context("missing lifecycle timestamp")?,
        )?)
    };
    for (row, meter) in history.iter().zip(&usage) {
        let model = row[0].as_str().context("model id")?;
        ensure!(
            row[0] == meter[0]
                && row[1] == meter[1]
                && pods.insert(row[1].as_str().context("pod")?)
                && sessions.insert(row[9].as_str().context("session")?),
            "duplicate or misattributed meter for {model}"
        );
        ensure!(
            row[6] == "3"
                && row[7] == "4294967296"
                && row[8] == "2147483648"
                && row[10] == "terminated",
            "incorrect shape or terminal state for {model}"
        );
        let reserved = (timestamp(&row[5])? - timestamp(&row[3])?).num_milliseconds();
        let quantity = meter[2]
            .as_str()
            .context("reserved millisecond quantity")?
            .parse::<i64>()?;
        let wait = (timestamp(&row[4])? - timestamp(&row[2])?).num_milliseconds();
        ensure!(
            wait >= 0
                && reserved > 0
                && (quantity - reserved).abs() <= 1000
                && meter[3] == "millisecond"
                && meter[4] == "3",
            "incorrect reservation for {model}"
        );
        let rate = meter[6]
            .as_str()
            .context("reservation rate")?
            .parse::<u128>()?;
        let amount = meter[5]
            .as_str()
            .context("reservation charge")?
            .parse::<u128>()?;
        let expected = (u128::try_from(quantity)? * 3 * rate).div_ceil(3_600_000);
        ensure!(
            amount == expected,
            "reservation charge differs from the rate card for {model}"
        );
        let result = timings.get(model).context("no matching dbt node result")?;
        let wall = result["execution_time"]
            .as_f64()
            .context("dbt execution time")?;
        let statements = statement_times
            .remove(row[9].as_str().context("metered session")?)
            .with_context(|| format!("no statement history for {model}"))?;
        let count = integer(&statements[2])?;
        let capacity = integer(&statements[3])?;
        let startup = integer(&statements[4])?;
        let pod_wait = integer(&statements[5])?;
        let engine = integer(&statements[6])?;
        let lifecycle = integer(&statements[7])?;
        ensure!(
            statements[0] == row[0]
                && count > 0
                && statements[8] == row[12]
                && (pod_wait - wait).abs() <= 1
                && (capacity + startup - pod_wait).abs() <= 1,
            "statement and pod observations disagree for {model}"
        );
        let wall_ms = (wall * 1000.0).round() as i64;
        let timing = result["timing"]
            .as_array()
            .and_then(|items| items.iter().find(|item| item["name"] == "execute"))
            .context("dbt execute timing")?;
        let begin = timestamp(&timing["started_at"])?;
        let end = timestamp(&timing["completed_at"])?;
        let request = timestamp(&row[2])?;
        let pool_wait = waits
            .get(model)
            .context("fan-out model missing from dbt telemetry")?
            .report(
                begin.timestamp_nanos_opt().context("dbt execution start")?,
                end.timestamp_nanos_opt().context("dbt execution end")?,
                request
                    .timestamp_nanos_opt()
                    .context("gateway request timestamp")?,
            )?;
        let ready = timestamp(&row[4])?;
        let first = timestamp(&statements[9])?;
        let last = timestamp(&statements[10])?;
        let envelope = (end - begin).num_milliseconds();
        let timeline = json!({
            "dbt_started_at":timing["started_at"], "dbt_completed_at":timing["completed_at"],
            "first_statement_at":statements[9], "last_statement_at":statements[10],
            "dbt_wall_ms":envelope, "dbt_excluded_idle_ms":envelope-wall_ms,
            "dbt_start_to_pod_request_ms":(request-begin).num_milliseconds(),
            "dbt_thread_pool_wait":pool_wait,
            "pod_ready_to_first_statement_ms":(first-ready).num_milliseconds(),
            "between_statements_ms":(last-first).num_milliseconds()-lifecycle,
            "last_statement_to_dbt_end_ms":(end-last).num_milliseconds()
        });
        let verdict = verdicts.remove(model).context("missing model run")?;
        let classes = kinds.remove(model).context("missing statement classes")?;
        ensure!(
            verdict[1] == result["status"]
                && integer(&verdict[2])? == count
                && (integer(&verdict[3])? - pod_wait).abs() <= 1,
            "model view differs from dbt result or session history for {model}: {verdict}"
        );
        ensure!(
            classes
                .iter()
                .filter_map(|v| v["statements"].as_i64())
                .sum::<i64>()
                == count,
            "incomplete statement classes for {model}"
        );
        evidence.push(json!({
            "model":model, "dbt_status":verdict[1], "statement_kinds":classes, "timeline":timeline, "pod":row[1], "session":row[9], "requested_at":row[2],
            "scheduled_at":row[3], "ready_at":row[4], "ended_at":row[5],
            "request_to_ready_ms":wait, "caller_model_seconds":wall,
            "history_reserved_ms":reserved, "meter_reserved_ms":quantity,
            "delta_ms":quantity-reserved, "amount_micro_usd":meter[5],
            "rate_micro_usd_per_unit_hour":meter[6], "rate_card_version":meter[7],
            "statements":count, "history_capacity_wait_ms":capacity, "history_startup_ms":startup,
            "history_pod_wait_ms":pod_wait, "history_node_newly_added":row[12], "instance_type":row[11],
            "history_engine_ms":engine, "history_lifecycle_ms":lifecycle,
            "residual_after_engine_ms":wall_ms-pod_wait-engine,
            "residual_after_lifecycle_ms":wall_ms-pod_wait-lifecycle
        }));
    }
    // A metadata session may serve several models. Keep its timeline once at
    // invocation scope so overlaps can be checked without charging every model.
    let non_isolated: Vec<_> = query(NON_ISOLATED_STATEMENTS)
        .await?
        .iter()
        .map(|row| {
            json!({
                "request_id":row[0], "session_id":row[1], "model_id":row[2],
                "worker_id":row[3], "selected_mode":row[4], "statement_type":row[5],
                "is_housekeeping":row[6], "accepted_at":row[7], "finished_at":row[8],
            })
        })
        .collect();
    println!(
        "FAN_ACCOUNTING {}",
        json!({"invocation_id":inv,"models":evidence,"non_isolated_statements":non_isolated,
            "usage_by_workload_tag":{"suite":"fan-accounting","fan_trial":schema,"meters":workload},"refusal_control":control,"unstarted_attempts_by_state_and_reason":unstarted,"result_mismatches":0,"caller_ms":caller_ms})
    );
    Ok(())
}

fn integer(value: &Value) -> Result<i64> {
    Ok(value
        .as_str()
        .context("expected a system SQL integer")?
        .parse()?)
}

async fn system_rows(client: &Client, statement: &str, parameters: &Value) -> Result<Vec<Value>> {
    let value = request_json(
        client,
        Method::POST,
        "/v1/system/query",
        Some(&json!({"sql":statement,"parameters":parameters})),
    )
    .await?;
    value["rows"]
        .as_array()
        .cloned()
        .context("system query rows")
}

async fn above_ceiling_control(
    client: &Client,
    trial: &str,
    ceiling: u16,
    bounds: &Value,
) -> Result<Value> {
    ensure!(
        ceiling > 0,
        "the refusal control needs a configured node ceiling"
    );
    let cpu = ceiling
        .checked_add(1)
        .context("no representable CPU request above the ceiling")?;
    let payload = json!({"compute":{"cpu":cpu,"memory":"1Gi","disk":"2Gi"},
        "context":{"connection_name":"fan accounting refusal control"},
        "tags":{"suite":"fan-accounting","fan_trial":trial,"control":"above-ceiling"}});
    let error = expect_status(
        request_json(client, Method::POST, "/v1/sessions", Some(&payload)).await,
        503,
    )?;
    ensure!(
        error.failure_kind.as_deref() == Some("not_placeable") && error.retry_safe,
        "unexpected refusal for a request above the node ceiling: {error}"
    );
    let history = system_rows(client, REFUSAL_HISTORY, bounds).await?;
    let [row] = history.as_slice() else {
        anyhow::bail!(
            "expected one above-ceiling request, found {}",
            history.len()
        )
    };
    ensure!(
        row[0] == "failed"
            && row[1] == "not_placeable"
            && integer(&row[2])? == i64::from(cpu)
            && row[3].is_null()
            && row[4].is_null()
            && !row[5].is_null()
            && row[6].is_null(),
        "expected a terminal refusal before any pod was scheduled: {row}"
    );
    let usage = system_rows(client, REFUSAL_USAGE, bounds).await?;
    ensure!(
        usage.is_empty(),
        "a refused request accrued usage: {usage:?}"
    );
    Ok(
        json!({"requested_cpu":cpu,"node_cpu_ceiling":ceiling,"state":row[0],"failure_kind":row[1],
        "scheduled_at":row[3],"ready_at":row[4],"ended_at":row[5],"session_id":row[6],"meters":usage}),
    )
}

#[cfg(test)]
mod tests {
    use super::{
        MODEL_VERDICTS, NON_ISOLATED_STATEMENTS, POD_HISTORY, REFUSAL_HISTORY, REFUSAL_USAGE,
        STATEMENT_KINDS, STATEMENT_TIMES, WORKLOAD_USAGE,
    };
    use serde_json::json;

    #[test]
    fn statement_times_compiles_with_the_invocation_bounds() {
        let parameters = [
            json!("2026-11-29T10:00:00Z"),
            json!("2026-11-29T11:00:00Z"),
            json!("64af8948-a6ec-4560-a610-289a3b5bd87b"),
        ];
        for sql in [
            POD_HISTORY,
            STATEMENT_TIMES,
            MODEL_VERDICTS,
            STATEMENT_KINDS,
            NON_ISOLATED_STATEMENTS,
            WORKLOAD_USAGE,
            REFUSAL_HISTORY,
            REFUSAL_USAGE,
        ] {
            crate::system_sql::compile(sql, &parameters, None)
                .unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        }
    }
}

//! Matched catalog lookups and real dbt commands on a disposable Compose lake.
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, ensure};
use reqwest::Method;
use serde_json::{Value, json};
use tokio::process::Command;
use uuid::Uuid;

use super::{Ctx, request_json, rows_eq, sql};
use duckfleet::client::RemoteConnection;

const LIST: &str = "SELECT table_name, table_type FROM information_schema.tables WHERE table_catalog = 'lake' AND table_schema = 'target'";
const TYPE: &str = "SELECT table_type FROM information_schema.tables WHERE table_catalog = 'lake' AND table_schema = 'target' AND table_name = 'Fixed Table' LIMIT 1";
const FUNCTIONS: &str = "
    SELECT table_name, 'BASE TABLE' AS table_type FROM duckdb_tables()
    WHERE database_name='lake' AND schema_name='target'
    UNION ALL
    SELECT view_name, 'VIEW' AS table_type FROM duckdb_views()
    WHERE database_name='lake' AND schema_name='target'";
const CONSTANT: &str = "SELECT 42 AS v";

async fn output(command: &mut Command) -> Result<String> {
    let result = command.output().await?;
    ensure!(
        result.status.success(),
        "command exited {}: {}",
        result.status,
        String::from_utf8_lossy(&result.stderr)
    );
    Ok(String::from_utf8(result.stdout)?.trim().to_owned())
}

struct Fixture {
    project: String,
    principal: String,
    ctx: Ctx,
    dbt: PathBuf,
    files: PathBuf,
}

impl Fixture {
    async fn pg(&self, statement: &str) -> Result<String> {
        output(Command::new("docker").args([
            "exec",
            &format!("{}-postgres-1", self.project),
            "psql",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "duckfleet",
            "-d",
            "platform",
            "-c",
            statement,
        ]))
        .await
    }

    async fn open(&self) -> Result<RemoteConnection> {
        self.ctx
            .open_named("discovery_benchmark", Some(json!({"pool":"small"})))
            .await
    }

    async fn restart(&self) -> Result<()> {
        let worker = format!("{}-worker-small-1", self.project);
        output(Command::new("docker").args(["restart", &worker])).await?;
        let deadline = Instant::now() + Duration::from_secs(90);
        loop {
            if output(Command::new("docker").args([
                "inspect",
                "--format",
                "{{.State.Health.Status}}",
                &worker,
            ]))
            .await?
                == "healthy"
            {
                return Ok(());
            }
            ensure!(Instant::now() < deadline, "worker health deadline exceeded");
            tokio::time::sleep(Duration::from_millis(400)).await;
        }
    }

    async fn counters(&self) -> Result<(i64, f64)> {
        let row = self
            .pg(
                "SELECT coalesce(sum(calls),0), coalesce(sum(total_exec_time),0)
             FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname='lake')",
            )
            .await?;
        let (calls, time) = row.split_once('|').context("pg_stat_statements counters")?;
        Ok((calls.parse()?, time.parse()?))
    }

    async fn backends(&self) -> Result<u64> {
        Ok(self
            .pg("SELECT numbackends FROM pg_stat_database WHERE datname='lake'")
            .await?
            .parse()?)
    }

    async fn measure<T>(&self, operation: impl Future<Output = Result<T>>) -> Result<(Value, T)> {
        let before = self.counters().await?;
        let mut peak = self.backends().await?;
        let (done, mut finished) = tokio::sync::oneshot::channel();
        let timed = async {
            let start = Instant::now();
            let result = operation.await;
            let elapsed = start.elapsed().as_secs_f64() * 1000.0;
            let _ = done.send(());
            result.map(|value| (elapsed, value))
        };
        let sampler = async {
            loop {
                tokio::select! {
                    _ = &mut finished => break,
                    _ = tokio::time::sleep(Duration::from_millis(200)) => {
                        peak = peak.max(self.backends().await?);
                    }
                }
            }
            Ok(())
        };
        let ((wall_ms, value), ()) = tokio::try_join!(timed, sampler)?;
        let after = self.counters().await?;
        Ok((
            json!({"wall_ms":wall_ms,"postgres_calls":after.0-before.0,"postgres_exec_ms":after.1-before.1,"max_lake_connections":peak}),
            value,
        ))
    }

    async fn dbt_command(&self, stage: &str) -> Result<()> {
        let result = Command::new(&self.dbt)
            .arg("--profiles-dir")
            .arg(&self.files)
            .arg(stage)
            .current_dir(&self.files)
            .env("DUCKFLEET_URL", &self.ctx.url)
            .env("DUCKFLEET_TOKEN", &self.ctx.token)
            .env("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
            .output()
            .await?;
        if !result.status.success() {
            let detail = format!(
                "{}{}",
                String::from_utf8_lossy(&result.stdout),
                String::from_utf8_lossy(&result.stderr)
            );
            anyhow::bail!(
                "dbt {stage} exited {}: {}",
                result.status,
                detail.replace(&self.ctx.token, "[redacted]")
            );
        }
        Ok(())
    }

    async fn dbt_sample(&self, stage: &str) -> Result<Value> {
        let start = self.pg("SELECT clock_timestamp()::text").await?;
        let (mut data, ()) = self.measure(self.dbt_command(stage)).await?;
        let principal = &self.principal;
        let counts = self.pg(&format!("SELECT
                    count(*) FILTER (WHERE sql ILIKE '%table_name, table_type FROM information_schema.tables%'),
                    count(*) FILTER (WHERE sql ILIKE '%SELECT table_type FROM information_schema.tables%'),
                    coalesce(sum(elapsed_ms),0)
                FROM query_history WHERE principal='{principal}' AND accepted_at>='{start}'::timestamptz")).await?;
        let values = counts
            .split('|')
            .map(str::parse::<i64>)
            .collect::<Result<Vec<_>, _>>()?;
        ensure!(values.len() == 3, "missing dbt history counters");
        data["list_calls"] = json!(values[0]);
        data["type_calls"] = json!(values[1]);
        data["statement_elapsed_ms"] = json!(values[2]);
        let reserved = self.pg(&format!("SELECT coalesce(sum(extract(epoch FROM (coalesce(closed_at,clock_timestamp())-opened_at))*1000),0)
                FROM session_events WHERE principal='{principal}' AND opened_at>='{start}'::timestamptz")).await?;
        data["reserved_session_ms"] = json!(reserved.parse::<f64>()?);
        if stage == "build" {
            let mut conn = self.open().await?;
            ensure!(
                rows_eq(
                    &sql(&conn, "SELECT v FROM dbt_probe.constant").await?,
                    &[&["42"]]
                ),
                "dbt build result"
            );
            conn.close().await?;
        }
        Ok(data)
    }

    async fn direct(
        &self,
        statement: &str,
        stage: &str,
        rep: usize,
        snapshots: usize,
    ) -> Result<Vec<Value>> {
        self.restart().await?;
        let mut conn = self.open().await?;
        let mut pair = Vec::new();
        for temperature in ["cold", "warm"] {
            let (mut data, mut rows) = self.measure(sql(&conn, statement)).await?;
            rows.sort();
            let expected: &[&[&str]] = match stage {
                "constant" => &[&["42"]],
                "type" => &[&["BASE TABLE"]],
                _ => &[&["Fixed Table", "BASE TABLE"], &["Quoted View", "VIEW"]],
            };
            ensure!(
                rows_eq(&rows, expected),
                "unexpected {stage} rows: {rows:?}"
            );
            set_cell(&mut data, stage, temperature, rep, snapshots);
            pair.push(data);
        }
        conn.close().await?;
        Ok(pair)
    }
}

fn set_cell(data: &mut Value, stage: &str, temperature: &str, rep: usize, snapshots: usize) {
    data["stage"] = json!(stage);
    data["temperature"] = json!(temperature);
    data["repetition"] = json!(rep);
    data["snapshots"] = json!(snapshots);
}

async fn commit(conn: &RemoteConnection, times: &mut Vec<f64>) -> Result<()> {
    let start = Instant::now();
    sql(conn, "COMMIT").await?;
    times.push(start.elapsed().as_secs_f64() * 1000.);
    Ok(())
}

async fn initialize(f: &Fixture, unrelated: usize, commits: &mut Vec<f64>) -> Result<String> {
    f.pg("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
        .await?;
    let mut conn = f.open().await?;
    for stmt in [
        "CREATE SCHEMA target",
        "CREATE SCHEMA noise",
        "CREATE SCHEMA empty_schema",
        r#"CREATE TABLE target."Fixed Table"(v INTEGER)"#,
        r#"CREATE VIEW target."Quoted View" AS SELECT 42 AS v"#,
        r#"ALTER TABLE target."Fixed Table" RENAME TO "Renamed Table""#,
    ] {
        sql(&conn, stmt).await?;
    }
    let mut renamed = sql(&conn, LIST).await?;
    renamed.sort();
    ensure!(
        rows_eq(
            &renamed,
            &[&["Quoted View", "VIEW"], &["Renamed Table", "BASE TABLE"]]
        ),
        "rename listing {renamed:?}"
    );
    sql(
        &conn,
        r#"ALTER TABLE target."Renamed Table" RENAME TO "Fixed Table""#,
    )
    .await?;
    sql(&conn, r#"CREATE TABLE target."Drop Me" AS SELECT 1 AS v"#).await?;
    ensure!(sql(&conn, LIST).await?.len() == 3, "new table invisible");
    sql(&conn, r#"DROP TABLE target."Drop Me""#).await?;
    ensure!(
        sql(&conn, &LIST.replace("'target'", "'empty_schema'"))
            .await?
            .is_empty(),
        "empty schema contains relations"
    );
    sql(&conn, "CREATE TABLE noise.ticks(n INTEGER)").await?;
    sql(&conn, "BEGIN").await?;
    for n in 0..unrelated {
        let stmt = if n % 2 == 0 {
            format!("CREATE TABLE noise.t_{n}(v INTEGER)")
        } else {
            format!("CREATE VIEW noise.v_{n} AS SELECT 1 AS v")
        };
        sql(&conn, &stmt).await?;
    }
    sql(&conn, "INSERT INTO noise.ticks VALUES (0)").await?;
    commit(&conn, commits).await?;
    let version = cell(&conn, "SELECT version()").await?;
    conn.close().await?;
    Ok(version)
}

async fn cell(conn: &RemoteConnection, stmt: &str) -> Result<String> {
    sql(conn, stmt)
        .await?
        .first()
        .and_then(|r| r.first())
        .and_then(Option::clone)
        .context("expected one non-null result")
}

fn save(path: &Path, data: &Value) -> Result<()> {
    std::fs::write(path, serde_json::to_vec_pretty(data)?)?;
    Ok(())
}

pub(super) async fn run(admin: &Ctx) -> Result<()> {
    let project = std::env::var("COMPOSE_PROJECT_NAME")?;
    ensure!(
        project.starts_with("dfcatalog") && project.bytes().all(|b| b.is_ascii_alphanumeric()),
        "expected disposable dfcatalog Compose project"
    );
    ensure!(
        reqwest::Url::parse(&admin.url)?.host_str() == Some("127.0.0.1"),
        "fixture must use loopback"
    );
    let unrelated = std::env::var("UNRELATED")?.parse::<usize>()?;
    ensure!(
        matches!(unrelated, 0 | 256),
        "expected 0 or 256 unrelated relations"
    );
    let out = PathBuf::from(std::env::var("CATALOG_ARTIFACTS")?);
    std::fs::create_dir_all(&out)?;
    let dbt = PathBuf::from(std::env::var("DBT_BIN")?).canonicalize()?;
    let version = output(Command::new(&dbt).arg("--version")).await?;
    ensure!(
        version.starts_with("dbt-oss 2."),
        "unexpected dbt version {version}"
    );
    let files = PathBuf::from(std::env::var("CATALOG_DBT_PROJECT")?).canonicalize()?;
    let principal = format!("discovery-{}", Uuid::new_v4().simple());
    let client = admin.client()?;
    let credential = request_json(
        &client,
        Method::POST,
        "/v1/credentials",
        Some(&json!({"principal":principal,"expires_seconds":14400})),
    )
    .await?;
    let policy = json!({
        "roles": ["analyst"],
        "permissions": [],
        "disabled": false,
        "compute": [{
            "mode": "persistent", "pool": "small", "cpu": 1,
            "memory_bytes": 1 << 30, "disk_bytes": 2u64 << 30
        }]
    });
    request_json(
        &client,
        Method::PUT,
        &format!("/v1/principals/{principal}/policy"),
        Some(&policy),
    )
    .await?;
    let ctx = Ctx {
        url: admin.url.clone(),
        token: credential["token"]
            .as_str()
            .context("issued token")?
            .to_owned(),
    };
    let f = Fixture {
        project,
        ctx,
        principal,
        dbt,
        files,
    };
    let mut commits = Vec::new();
    let engine = initialize(&f, unrelated, &mut commits).await?;
    let mut samples = Vec::new();
    let mut counts = json!({});
    let baseline = out.join(format!("baseline-{unrelated}.json"));
    for snapshots in [0, 64] {
        let mut conn = f.open().await?;
        for n in 0..snapshots {
            sql(&conn, "BEGIN").await?;
            sql(
                &conn,
                &format!("INSERT INTO noise.ticks VALUES ({})", n + 1),
            )
            .await?;
            commit(&conn, &mut commits).await?;
        }
        counts[snapshots.to_string()] = json!(
            cell(&conn, "SELECT count(*) FROM ducklake_snapshots('lake')")
                .await?
                .parse::<u64>()?
        );
        conn.close().await?;
        for rep in 0..10 {
            for (stage, stmt) in [("list", LIST), ("type", TYPE)] {
                samples.extend(f.direct(stmt, stage, rep, snapshots).await?);
            }
        }
        for stage in ["compile", "build"] {
            for rep in 0..5 {
                f.restart().await?;
                for temperature in ["cold", "warm"] {
                    let mut data = f.dbt_sample(stage).await?;
                    set_cell(&mut data, stage, temperature, rep, snapshots);
                    samples.push(data);
                }
            }
        }
        save(
            &baseline,
            &json!({"engine":engine,"dbt":version,"unrelated_relations":unrelated,"commit_ms":commits,"total_snapshots_at_measurement":counts,"samples":samples}),
        )?;
        eprintln!("Measured {unrelated} unrelated relations with {snapshots} additional snapshots");
    }
    let methods = [
        ("information_schema", LIST),
        ("duckdb_functions", FUNCTIONS),
        ("constant", CONSTANT),
    ];
    let mut comparisons = Vec::new();
    for rep in 0..10 {
        for pos in 0..methods.len() {
            let (stage, stmt) = methods[(rep + pos) % methods.len()];
            comparisons.extend(f.direct(stmt, stage, rep, 64).await?);
        }
        save(
            &out.join(format!("candidate-{unrelated}.json")),
            &json!(comparisons),
        )?;
    }
    Ok(())
}

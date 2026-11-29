//! Exercise audit schema creation, stored test rows and attribution over the real gateway.
use super::{ARTIFACTS, Ctx, dbt, request_json, rows_eq, sql};
use anyhow::{Context, Result, ensure};
use reqwest::Method;
use serde_json::Value;
use std::{fs, path::Path};

pub(super) async fn check(ctx: &Ctx) -> Result<()> {
    let schema = format!("audit_trial_{}", uuid::Uuid::new_v4().simple());
    let root = std::path::PathBuf::from("/tmp").join(&schema);
    fs::create_dir_all(root.join("models"))?;
    fs::create_dir_all(root.join("tests"))?;
    fs::write(
        root.join("dbt_project.yml"),
        "name: store_trial\nversion: '1.0'\nconfig-version: 2\nprofile: duckfleet\nquery-comment: null\n",
    )?;
    fs::write(
        root.join("profiles.yml"),
        fs::read_to_string("profiles.yml")?
            .replace("schema: analytics", &format!("schema: {schema}")),
    )?;
    fs::write(
        root.join("models/source_rows.sql"),
        "select * from (values (1), (2)) sample(i)",
    )?;
    fs::write(
        root.join("tests/by_config.sql"),
        "{{ config(store_failures=true, meta={'platform':{'cpu':1,'memory':'1Gi','disk':'2Gi'}}) }} select i from {{ ref('source_rows') }} where i=2",
    )?;
    fs::write(
        root.join("tests/by_flag.sql"),
        "select i from {{ ref('source_rows') }} where i=1",
    )?;
    fs::write(
        root.join("tests/warn_only.sql"),
        "{{ config(severity='warn') }} select i from {{ ref('source_rows') }} where i=2",
    )?;
    let mut connection = ctx.open().await?;
    let outcome = async {
        for (stage, all) in [("stored-new-schema", false), ("stored-existing-schema", true)] {
            let directory = root.to_str().context("stored failure project path")?;
            let mut args = vec!["build", "--project-dir", directory, "--profiles-dir", directory, "--threads", "4"];
            if all { args.push("--store-failures"); }
            dbt(ctx, stage, &args, 1)?;
            let data: Value = serde_json::from_slice(&fs::read(Path::new(ARTIFACTS).join(stage).join("target/run_results.json"))?)?;
            let results = data["results"].as_array().context("stored test results")?;
            ensure!(results.len() == 4, "expected one model and three tests");
            let invocation = data["metadata"]["invocation_id"].as_str().context("stored test invocation")?;
            for (node, status) in [("model.store_trial.source_rows","success"),("test.store_trial.by_config","fail"),("test.store_trial.by_flag","fail"),("test.store_trial.warn_only","warn")] {
                ensure!(results.iter().any(|r|r["unique_id"]==node && r["status"]==status), "unexpected dbt result for {node}");
            }
            let until: chrono::DateTime<chrono::Utc> = std::time::SystemTime::now().into();
            let since = until - chrono::Duration::hours(1);
            let params = [
                serde_json::json!(since.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
                serde_json::json!(until.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)),
                serde_json::json!(invocation),
            ];
            let observed = connection.client().system_sql("SELECT model_id,dbt_status,dbt_failures,status FROM model_runs
                WHERE started_at >= $1 AND started_at < $2 AND invocation_id=$3 ORDER BY model_id", &params,None).await?;
            let reported = observed["rows"].as_array().context("reported dbt node verdicts")?;
            for expected in results {
                let node=expected["unique_id"].as_str().context("dbt node ID")?;
                let matches: Vec<_> = reported.iter().filter(|r|r[0]==node).collect();
                let count=expected["failures"].as_i64().map(|n|n.to_string());
                ensure!(matches.len()==1 && matches[0][1]==expected["status"] && matches[0][2].as_str()==count.as_deref()
                    && matches[0][3]=="succeeded", "reported dbt verdict differs from the artifact for {node}: {matches:?}");
            }
            let output = super::api_workflow::cli(ctx, &[
                "history", "--invocation-id", invocation, "--dbt-status", "fail,warn", "--format", "json"
            ], 0)?;
            let filtered: Value = serde_json::from_slice(&output.stdout)?;
            let verdicts = filtered["rows"].as_array().context("CLI dbt history rows")?;
            ensure!(verdicts.len() == 3 && verdicts.iter().all(|row|
                matches!(row[3].as_str(), Some("warn" | "fail")) && row[4].as_str() == Some("1")),
                "history CLI should show exactly the warning and two failing tests: {verdicts:?}");
            let audit = format!("{schema}_dbt_test__audit");
            let stored = sql(&connection, &format!("select i from {audit}.by_config")).await?;
            ensure!(rows_eq(&stored, &[&["2"]]), "incorrect stored row for the configured test");
            if all {
                let stored = sql(&connection, &format!("select i from {audit}.by_flag")).await?;
                ensure!(rows_eq(&stored, &[&["1"]]), "incorrect stored row for the CLI flag");
            } else {
                let absent = sql(&connection, &format!("select count(*) from information_schema.tables where table_schema='{audit}' and table_name='by_flag'")).await?;
                ensure!(rows_eq(&absent, &[&["0"]]), "an unconfigured test stored failures without the flag");
            }
            for (node, mode) in [("by_config", "isolated"), ("by_flag", "persistent")] {
                let page = request_json(connection.client(), Method::GET,
                    &format!("/v1/queries?invocation_id={invocation}&model_id=test.store_trial.{node}&limit=100"), None).await?;
                let queries=page["queries"].as_array().context("stored test history")?;
                ensure!(!queries.is_empty() && queries.iter().all(|r|r["selected_mode"]==mode),
                    "incorrect placement for {node}");
            }
        }
        Ok::<(), anyhow::Error>(())
    }.await;
    for target in [format!("{schema}_dbt_test__audit"), schema] {
        sql(
            &connection,
            &format!("DROP SCHEMA IF EXISTS {target} CASCADE"),
        )
        .await?;
    }
    connection.close().await?;
    outcome?;
    println!(
        "PASS: configured and CLI-stored failures contain the expected rows on isolated and persistent workers"
    );
    Ok(())
}

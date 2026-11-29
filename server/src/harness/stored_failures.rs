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
    let mut connection = ctx.open().await?;
    let outcome = async {
        for (stage, all) in [("stored-new-schema", false), ("stored-existing-schema", true)] {
            let directory = root.to_str().context("stored failure project path")?;
            let mut args = vec!["build", "--project-dir", directory, "--profiles-dir", directory, "--threads", "4"];
            if all { args.push("--store-failures"); }
            dbt(ctx, stage, &args, 1)?;
            let data: Value = serde_json::from_slice(&fs::read(Path::new(ARTIFACTS).join(stage).join("target/run_results.json"))?)?;
            let results = data["results"].as_array().context("stored test results")?;
            ensure!(results.len() == 3, "expected one model and two tests");
            let invocation = data["metadata"]["invocation_id"].as_str().context("stored test invocation")?;
            for (node, status) in [("model.store_trial.source_rows","success"),("test.store_trial.by_config","fail"),("test.store_trial.by_flag","fail")] {
                ensure!(results.iter().any(|r|r["unique_id"]==node && r["status"]==status), "unexpected dbt result for {node}");
            }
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

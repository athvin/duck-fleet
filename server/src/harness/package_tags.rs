use super::{Ctx, request_json};
use anyhow::{Context, Result, ensure};
use reqwest::Method;
use serde_json::Value;
use std::collections::BTreeSet;
use std::path::PathBuf;
use uuid::Uuid;

pub(super) async fn check(ctx: &Ctx) -> Result<()> {
    let target = std::env::var_os("DBT_TARGET_PATH").unwrap_or_else(|| "target".into());
    let results: Value = serde_json::from_slice(&std::fs::read(
        PathBuf::from(target).join("run_results.json"),
    )?)?;
    let invocation = Uuid::parse_str(
        results["metadata"]["invocation_id"]
            .as_str()
            .context("dbt invocation ID")?,
    )?;
    let expected = results["results"]
        .as_array()
        .context("dbt results")?
        .iter()
        .map(|result| result["unique_id"].as_str().context("built dbt node"))
        .collect::<Result<BTreeSet<_>>>()?;
    for prefix in ["model.", "seed.", "test."] {
        ensure!(
            expected.iter().any(|id| id.starts_with(prefix)),
            "package build has no {prefix} node"
        );
    }
    let isolated = std::env::var("DUCKFLEET_COMPAT_ISOLATED").as_deref() != Ok("false");
    let mut sized_tests = BTreeSet::new();
    let client = ctx.client()?;
    let path = format!("/v1/queries?invocation_id={invocation}&limit=100");
    let mut page = path.clone();
    let mut seen = BTreeSet::new();
    loop {
        let records = request_json(&client, Method::GET, &page, None).await?;
        for row in records["queries"].as_array().context("query history")? {
            let model = row["model_id"].as_str().context("missing dbt node ID")?;
            // Profile-level catalog discovery has no project node.
            if model == "dbt" {
                continue;
            }
            ensure!(
                expected.contains(model),
                "unexpected dbt node {model} in this build"
            );
            ensure!(
                row["tags"]["suite"] == "package-compat",
                "missing project tag on {model} query {}",
                row["query_id"]
            );
            if model.starts_with("test.") {
                let name = model.split('.').nth(2).context("test name")?;
                let sized = matches!(name, "sized_order_amounts" | "sized_unique_order_keys");
                if sized {
                    sized_tests.insert(name.to_owned());
                }
                if sized && isolated {
                    ensure!(
                        row["selected_mode"] == "isolated"
                            && row["selected_cpu"] == 1
                            && row["selected_memory_bytes"] == (1_i64 << 30)
                            && row["selected_disk_bytes"] == (2_i64 << 30)
                            && row["worker_id"]
                                .as_str()
                                .is_some_and(|id| id.starts_with("duckfleet-session-")),
                        "test {name} did not run on its requested isolated pod: {}",
                        row["query_id"]
                    );
                } else {
                    ensure!(
                        row["selected_mode"] == "persistent",
                        "unexpected test placement for {name}: {}",
                        row["query_id"]
                    );
                }
            }
            seen.insert(model.to_owned());
        }
        let Some(cursor) = records["next_before"].as_i64() else {
            break;
        };
        page = format!("{path}&before={cursor}");
    }
    ensure!(
        sized_tests.len() == 2,
        "missing singular or generic sized test"
    );
    for id in expected {
        ensure!(seen.contains(id), "no statements recorded for {id}");
    }
    println!(
        "PASS: project tags reached every statement for {} package nodes and all test placements matched (isolation enabled: {isolated})",
        seen.len()
    );
    Ok(())
}

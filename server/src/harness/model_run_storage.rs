//! A run is complete across a time-window boundary and isolated by owner.
use super::*;

pub(super) fn check(
    admin: &mut Client,
    gateway: &mut Client,
    schema: &str,
    alice: &authz::MetadataAccess,
    bob: &authz::MetadataAccess,
) -> Result<()> {
    let context = json!({"dbt":{"node_id":"model.demo.measure","invocation_id":"same-invocation"},
                         "model_run_id":"same-run-id"})
    .to_string();
    for (who, key, at, status, elapsed) in [
        (
            alice,
            "alice-first",
            "2020-08-01T23:59:59Z",
            "failed",
            3_i64,
        ),
        (alice, "alice-last", "2020-08-02T00:00:01Z", "succeeded", 5),
        (bob, "bob-only", "2020-08-01T23:59:58Z", "succeeded", 11),
    ] {
        admin.execute("INSERT INTO query_history(query_id,session_id,sql,context,status,principal,
            namespace_id,owner_principal_id,accepted_at,finished_at,elapsed_ms,failure_kind,bytes_read,
            rows_inserted,profile_cpu_seconds,peak_buffer_memory_bytes,placement)
            VALUES($1,$1,'select 1',$2,$3,$4,$5,$6,$7::text::timestamptz,$7::text::timestamptz,
            $8,CASE WHEN $3='failed' THEN 'sql_error' END,7,0,0.25,20,$9)",
            &[&key,&context,&status,&who.actor.principal,&who.actor.namespace_id,
              &who.actor.principal_id,&at,&elapsed,&if key=="bob-only" {
                  r#"{"engine_memory_limit_bytes":"unavailable"}"#
              } else {r#"{"engine_memory_limit_bytes":536870912}"#}])?;
    }
    let report = |who: &authz::MetadataAccess, from: &str, until: &str| -> Result<_> {
        let sql = "SELECT owner_principal_name,model_id,statement_count,engine_elapsed_ms,status,
            failure_kind,bytes_read,rows_inserted,profile_cpu_seconds,peak_buffer_memory_bytes,
            session_pod_ready_wait_ms,engine_memory_limit_bytes FROM model_runs WHERE started_at >= $1 AND started_at < $2
            ORDER BY owner_principal_name";
        let system_sql::Statement::Select(plan) =
            api(system_sql::compile(sql, &[json!(from), json!(until)], None))?
        else {
            anyhow::bail!("expected model runs select")
        };
        api(system_sql::render(
            &plan,
            who,
            &api(StorageSchema::validated(schema))?,
        ))
    };
    let since = "2020-08-01T00:00:00Z";
    let midnight = "2020-08-02T00:00:00Z";
    let read = report(alice, since, midnight)?;
    for probe in &read.probes {
        let count = gateway.query_one(probe.query.sql(), &probe.query.params())?;
        anyhow::ensure!(count.get::<_, i64>("eligible_rows") == 3);
    }
    let rows = gateway.query(read.query.sql(), &read.query.params())?;
    anyhow::ensure!(rows.len() == 2);
    let first = &rows[0];
    anyhow::ensure!(
        first.get::<_, &str>(1) == "model.demo.measure"
            && first.get::<_, i64>(2) == 2
            && first.get::<_, i64>(3) == 8
            && first.get::<_, &str>(4) == "failed"
            && first.get::<_, &str>(5) == "sql_error"
            && first.get::<_, i64>(6) == 14
            && first.get::<_, i64>(7) == 0
            && first.get::<_, f64>(8) == 0.5
            && first.get::<_, i64>(9) == 20
            && first.get::<_, Option<i64>>(10).is_none()
            && first.get::<_, i64>(11) == 536870912,
        "wrong metrics or clipped node execution"
    );
    anyhow::ensure!(
        rows[1].get::<_, Option<String>>(1).is_none(),
        "another owner's node label leaked"
    );
    let own = report(bob, since, midnight)?;
    let row = gateway.query_one(own.query.sql(), &own.query.params())?;
    anyhow::ensure!(
        row.get::<_, &str>(1) == "model.demo.measure"
            && row.get::<_, i64>(2) == 1
            && row.get::<_, i64>(3) == 11
            && row.get::<_, Option<i64>>(11).is_none(),
        "client-provided matching IDs combined different owners"
    );
    let next = report(alice, midnight, "2020-08-03T00:00:00Z")?;
    anyhow::ensure!(
        gateway
            .query(next.query.sql(), &next.query.params())?
            .is_empty(),
        "a run crossing midnight was counted in two windows"
    );
    println!(
        "PASS: model runs summarize retained statements across midnight and mask other owners' labels"
    );
    Ok(())
}

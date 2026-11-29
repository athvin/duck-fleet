//! A run is complete across a time-window boundary and isolated by owner.
use super::*;

pub(super) fn check(
    admin: &mut Client,
    gateway: &mut Client,
    schema: &str,
    alice_identity: &Identity,
    bob_identity: &Identity,
) -> Result<()> {
    let alice = &access(gateway, alice_identity)?;
    let bob = &access(gateway, bob_identity)?;
    let invocation = Uuid::new_v4();
    let run_id = Uuid::new_v4();
    let context = json!({"dbt":{"node_id":"model.demo.measure","invocation_id":invocation}, "model_run_id":run_id}).to_string();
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
            session_pod_ready_wait_ms,engine_memory_limit_bytes,dbt_status,dbt_failures FROM model_runs WHERE started_at >= $1 AND started_at < $2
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
            && first.get::<_, i64>(11) == 536870912
            && first.get::<_, &str>(12) == "unknown"
            && first.get::<_, Option<i64>>(13).is_none(),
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
    let verdict = |status: &str, failures: i64| -> Result<crate::dbt_results::Report> {
        Ok(serde_json::from_value(
            json!({"invocation_id":invocation,"results":[
                {"model_id":"model.demo.measure","model_run_id":run_id,"status":status,"failures":failures}
            ]}),
        )?)
    };
    for _ in 0..2 {
        anyhow::ensure!(api(verdict("warn", 1)?.store(gateway, alice_identity))? == 1);
    }
    anyhow::ensure!(verdict("pass", 0)?.store(gateway, alice_identity).is_err());
    let visible = gateway.query(read.query.sql(), &read.query.params())?;
    anyhow::ensure!(
        visible[0].get::<_, &str>(12) == "warn"
            && visible[0].get::<_, i64>(13) == 1
            && visible[1].get::<_, Option<String>>(12).is_none(),
        "unexpected verdict or cross-owner disclosure"
    );
    let neighbor = gateway.query_one(own.query.sql(), &own.query.params())?;
    anyhow::ensure!(
        neighbor.get::<_, &str>(12) == "unknown",
        "a neighbor's matching run ID inherited the verdict"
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

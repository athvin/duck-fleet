//! Real PostgreSQL migration, capture, shared projection, and auth-adapter checks.
use crate::{
    ApiError,
    authz::{self, Action, PermissionGrant, PolicyUpdate, Role, Scope, TrustedOperation},
    compute::{ComputeRequest, Mode, Placement, Resources},
    credentials::{self, ActorKind, Identity},
    db_roles::{self, RoleNames},
    history,
    metadata::{self, ColumnId, ColumnUses, Relation, SourceBounds, StorageSchema},
    platform, pricing,
    query::{Protocol, QueryRequest, WorkerLimits},
    queue::{self, SessionRegistration, WorkerEpoch},
    requests, system_sql, usage,
};
use anyhow::{Context, Result};
use postgres::{Client, Config, NoTls, Row};
use serde_json::json;
use std::{
    collections::BTreeSet,
    time::{Duration, SystemTime},
};
use uuid::Uuid;
#[path = "group_storage.rs"]
mod group_storage;
#[path = "model_run_storage.rs"]
mod model_run_storage;
#[path = "system_admission.rs"]
mod system_admission;
#[path = "system_auth.rs"]
mod system_auth;
fn api<T>(result: Result<T, ApiError>) -> Result<T> {
    result.map_err(|e| anyhow::anyhow!("{}: {}", e.0.kind, e.1))
}
fn config(dsn: &str, schema: &str) -> Result<Config> {
    let mut c: Config = dsn.parse()?;
    c.connect_timeout(Duration::from_secs(3));
    c.options(&format!(
        "-c search_path={schema} -c statement_timeout=10000"
    ));
    Ok(c)
}
fn rate() -> pricing::RateCard {
    pricing::RateCard {
        version: "system-storage".into(),
        reserved_micro_usd_per_unit_hour: 125_000,
        compute_micro_usd_per_unit_hour: 100_000,
    }
}
fn identity(client: &mut Client, name: &str) -> Result<(Identity, String)> {
    let issued = credentials::issue(client, name, None)?;
    Ok((
        Identity {
            principal: name.into(),
            credential_id: Some(issued.credential_id),
            expires_at: None,
            kind: ActorKind::Named,
        },
        credentials::digest(&issued.token),
    ))
}
fn policy(
    client: &mut Client,
    who: &Identity,
    roles: Vec<Role>,
    permissions: Vec<PermissionGrant>,
    disabled: bool,
) -> Result<()> {
    api(authz::set_policy(
        client,
        &Identity::bootstrap(),
        &who.principal,
        &PolicyUpdate {
            roles,
            permissions,
            disabled,
            compute: vec![authz::ComputeGrant {
                job_limits: None,
                pool: Some("small".into()),
                mode: Mode::Persistent,
                cpu: 1,
                memory_bytes: 1 << 30,
                disk_bytes: 2 << 30,
            }],
        },
    ))?;
    Ok(())
}
fn access(client: &mut Client, identity: &Identity) -> Result<authz::MetadataAccess> {
    let mut tx = client.transaction()?;
    let access = api(authz::resolve_in(&mut tx, identity))?;
    tx.commit()?;
    Ok(access.metadata())
}
fn source(
    client: &mut Client,
    schema: &str,
    access: &authz::MetadataAccess,
    relation: Relation,
    ids: &[String],
    columns: &[ColumnId],
) -> Result<Vec<Row>> {
    let uses = ColumnUses {
        projected: columns.iter().copied().collect(),
        evaluated: BTreeSet::new(),
    };
    let source = api(metadata::source_plan(
        access,
        relation,
        &SourceBounds::RequestIds(ids.to_vec()),
        &uses,
        &api(StorageSchema::validated(schema))?,
    ))?;
    let probe = source.cap_probe(100);
    let cap = client.query_one(probe.sql(), &probe.params())?;
    anyhow::ensure!(
        cap.get::<_, i64>("eligible_rows") <= 100
            && cap.get::<_, i64>("selected_payload_bytes") <= 8 * 1024 * 1024,
        "source probe exceeded fixture bounds"
    );
    let mut bindings = metadata::Bindings::new();
    let cte = source.cte_sql(0, &mut bindings);
    let query = metadata::BoundSql::new(
        format!("WITH {cte} SELECT * FROM s0 ORDER BY request_id"),
        bindings,
    );
    Ok(client.query(query.sql(), &query.params())?)
}
fn session(
    client: &mut Client,
    epoch: &WorkerEpoch,
    actor: &Identity,
    protocol: Protocol,
) -> Result<SessionRegistration> {
    let original: ComputeRequest = serde_json::from_value(json!({"pool":"small"}))?;
    let placement = Placement {
        mode: Mode::Persistent,
        pool: Some("small".into()),
        resources: Resources::default(),
        authority: crate::compute::Authority::Writer,
    };
    let mut dimensions = api(metadata::capture_session(
        &original,
        &placement,
        "v1.5.4",
        Some("fixture-revision"),
    ))?;
    dimensions
        .tags
        .insert("team".into(), actor.principal.clone());
    let s = SessionRegistration {
        session_id: Uuid::new_v4(),
        epoch: epoch.clone(),
        principal: actor.principal.clone(),
        authority: actor.clone(),
        context: json!({"requested_compute":{"pool":"small"},"dbt":{"node_id":format!("model.{}",actor.principal),"invocation_id":"invocation-secret"}}),
        compute: json!({"mode":"persistent","pool":"small","cpu":1,"memory_bytes":1073741824_u64,"disk_bytes":2147483648_u64}),
        placement: json!({"worker_id":epoch.worker_id}),
        scope: "persistent:small".into(),
        protocol,
        open_span_id: Uuid::new_v4(),
        operation: TrustedOperation::Sql,
    };
    api(queue::register_session_captured(client, &s, &dimensions))?;
    Ok(s)
}
fn submit(
    client: &mut Client,
    s: &SessionRegistration,
    actor: &Identity,
    sql: &str,
) -> Result<Uuid> {
    let id = Uuid::new_v4();
    let q = QueryRequest {
        software: match s.protocol {
            Protocol::Pgwire => crate::statement_software::StatementSoftware::pgwire(Some("psql")),
            _ => {
                let mut headers = axum::http::HeaderMap::new();
                headers.insert("user-agent", "duckfleet/0.6.0".parse()?);
                crate::statement_software::StatementSoftware::http(&headers)
            }
        },
        request_id: id,
        retry_of: None,
        sql: sql.into(),
        parameters: vec![],
        context: json!({}),
        timeout_seconds: 30,
        queue_timeout_seconds: 120,
    };
    anyhow::ensure!(
        matches!(
            api(queue::submit(
                client,
                &s.epoch,
                s.session_id,
                q,
                actor,
                s.protocol
            ))?,
            queue::SubmitResult::Accepted { .. }
        ),
        "fixture query was not accepted"
    );
    Ok(id)
}
fn complete(
    client: &mut Client,
    s: &SessionRegistration,
    actor: &Identity,
    sql: &str,
    writes: Option<duckdb::WriteCounts>,
) -> Result<Uuid> {
    let id = submit(client, s, actor, sql)?;
    let selected =
        api(queue::select_next(client, &s.epoch))?.context("fixture selection missing")?;
    let prepared = api(queue::reserve(client, selected, &rate()))?;
    anyhow::ensure!(
        matches!(
            api(queue::grant(client, prepared))?,
            queue::GrantResult::Granted(_)
        ),
        "fixture grant refused"
    );
    let mut tx = client.transaction()?;
    anyhow::ensure!(
        queue::finish_in(
            &mut tx,
            &queue::Finish {
                request_id: id,
                epoch: &s.epoch,
                status: "succeeded",
                failure: None,
                outcome: requests::Outcome::StatementResult,
                elapsed_ms: 500,
                result_rows: Some(1),
                error: None,
                engine_started_at: Some(SystemTime::now()),
                profile: Some("{\"query_name\":\"secret-profile\",\"latency\":0.5}"),
                profile_status: "captured",
                writes,
                metrics: &json!({"latency":0.5,"cpu_time":0.25,"rows_returned":1,"total_bytes_read":64}),
                source: "worker"
            }
        )?,
        "terminal was not persisted"
    );
    tx.commit()?;
    Ok(id)
}
fn compute_history_checks(
    admin: &mut Client,
    gateway: &mut Client,
    schema: &str,
    alice: &authz::MetadataAccess,
    bob: &authz::MetadataAccess,
    session: &SessionRegistration,
    query: Uuid,
) -> Result<()> {
    use crate::compute_history as compute;
    let span = Uuid::new_v4().to_string();
    let refused = Uuid::new_v4().to_string();
    let pod = format!("duckfleet-session-{span}");
    let size = Resources::parse("3", "2Gi", "4Gi").map_err(anyhow::Error::msg)?;
    let context = json!({"dbt":{"node_id":"model.example.orders","invocation_id":"build"}});
    let tags = [("team".into(), "finance".into())].into();
    api(compute::begin(
        gateway,
        &pod,
        &span,
        &alice.actor,
        size,
        &context,
        &tags,
    ))?;
    let mut tx = gateway.transaction()?;
    api(compute::provisioning(&mut tx, &pod, &rate()))?;
    tx.commit()?;
    let times = gateway.query_one("SELECT (now()-interval '15 seconds')::text,(now()-interval '12 seconds')::text,(now()-interval '4 seconds')::text", &[])?;
    let observed = compute::Observation {
        created: times.get(0),
        started: times.get(1),
        ready: times.get(2),
        node: Some("node-a".into()),
        instance_type: Some("example".into()),
        node_created: Some("2020-01-01T00:00:00Z".into()),
    };
    api(compute::observe(gateway, &pod, &observed))?;
    api(compute::outcome(
        gateway,
        &span,
        Some(&session.session_id.to_string()),
        None,
    ))?;
    api(compute::confirmed_absent(gateway, &pod, None))?;
    api(compute::confirmed_absent(
        gateway,
        &pod,
        Some("gateway_restarted"),
    ))?;
    api(compute::begin(
        gateway,
        &format!("duckfleet-session-{refused}"),
        &refused,
        &bob.actor,
        size,
        &context,
        &Default::default(),
    ))?;
    api(compute::outcome(
        gateway,
        &refused,
        None,
        Some(("capacity", "quota exceeded")),
    ))?;
    let event = gateway.query_one(
        "SELECT u.quantity,u.resource_units,u.amount_micro_usd,h.reservation_rate_micro_usd,
          u.started_at=h.started_at AND u.ended_at=h.ended_at,
          FLOOR(EXTRACT(EPOCH FROM (h.ended_at-h.started_at))*1000)::bigint
        FROM usage_events u JOIN compute_history h ON h.open_span_id=u.execution_id
        WHERE h.pod_name=$1 AND u.meter_name='isolated_reserved'",
        &[&pod],
    )?;
    let millis: i64 = event.get(0);
    let units: i64 = event.get(1);
    let amount: i64 = event.get(2);
    let price: i64 = event.get(3);
    anyhow::ensure!(
        millis == event.get::<_, i64>(5)
            && millis > 0
            && units == 3
            && event.get::<_, bool>(4)
            && amount == pricing::charge_at(price, units, millis as u64),
        "reserved meter differs from the pod lifetime"
    );
    let mut tx = gateway.transaction()?;
    let usage = api(usage::events_in(
        &mut tx,
        alice,
        usage::Filter {
            execution_id: Some(span.clone()),
            ..Default::default()
        },
    ))?;
    tx.commit()?;
    let billed = &usage["events"][0];
    let expected_amount = amount.to_string();
    anyhow::ensure!(
        usage["events"]
            .as_array()
            .is_some_and(|events| events.len() == 1)
            && billed["tags"]["team"] == "finance"
            && billed["invocation_id"] == "build"
            && billed["model_id"] == "model.example.orders"
            && billed["owner_principal_id"] == json!(alice.actor.principal_id)
            && billed["source"] == "gateway"
            && usage["page_summary"]["total_micro_usd"] == expected_amount
            && usage["page_summary"]["by_meter_micro_usd"]["compute"] == "0"
            && usage["page_summary"]["by_meter_micro_usd"]["isolated_reserved"] == expected_amount,
        "pod usage lost attribution or was settled twice"
    );
    anyhow::ensure!(
        gateway
            .query_one(
                "SELECT count(*) FROM usage_events WHERE execution_id=$1",
                &[&refused]
            )?
            .get::<_, i64>(0)
            == 0,
        "quota refusal was charged reserved time"
    );
    // A failed open can leave no session or statement. Cleanup may win the race
    // with delivery of a scheduling observation. Settle once both are known.
    let empty = Uuid::new_v4().to_string();
    let empty_pod = format!("duckfleet-session-{empty}");
    api(compute::begin(
        gateway,
        &empty_pod,
        &empty,
        &alice.actor,
        size,
        &context,
        &tags,
    ))?;
    let mut tx = gateway.transaction()?;
    api(compute::provisioning(&mut tx, &empty_pod, &rate()))?;
    tx.commit()?;
    api(compute::outcome(
        gateway,
        &empty,
        None,
        Some(("timeout", "worker failed before first statement")),
    ))?;
    api(compute::confirmed_absent(gateway, &empty_pod, None))?;
    api(compute::observe(gateway, &empty_pod, &observed))?;
    api(compute::observe(gateway, &empty_pod, &observed))?;
    let empty_event = gateway.query_one("SELECT quantity FROM usage_events WHERE execution_id=$1 AND meter_name='isolated_reserved'", &[&empty])?;
    anyhow::ensure!(
        empty_event.get::<_, i64>(0) > 0,
        "failed open with no statements lost reserved time"
    );
    let ids = vec![span.clone(), refused.clone()];
    let columns = metadata::relation_def(Relation::Compute)
        .columns
        .iter()
        .map(|c| c.id)
        .collect::<Vec<_>>();
    let all = source(gateway, schema, alice, Relation::Compute, &ids, &columns)?;
    anyhow::ensure!(all.len() == 2);
    let placed = all
        .iter()
        .find(|r| r.get::<_, &str>("request_id") == span)
        .context("placed pod missing")?;
    anyhow::ensure!(
        placed.get::<_, &str>("state") == "terminated"
            && placed.get::<_, Option<&str>>("failure_kind").is_none()
            && placed.get::<_, Option<&str>>("instance_type") == Some("example")
            && placed.get::<_, Option<bool>>("node_newly_added") == Some(false)
            && placed.get::<_, Option<&str>>("tags") == Some(r#"{"team":"finance"}"#)
            && placed.get::<_, Option<&str>>("model_id") == Some("model.example.orders")
            && placed.get::<_, Option<SystemTime>>("ready_at").is_some()
    );
    let own = source(gateway, schema, bob, Relation::Compute, &ids, &columns)?;
    anyhow::ensure!(
        own.len() == 1
            && own[0].get::<_, &str>("state") == "failed"
            && own[0].get::<_, Option<&str>>("failure_reason") == Some("quota exceeded")
            && own[0].get::<_, Option<SystemTime>>("ready_at").is_none()
            && own[0].get::<_, Option<SystemTime>>("ended_at").is_some()
    );
    let statement = api(system_sql::compile("SELECT c.pod_name,h.request_id FROM compute_history c
        JOIN query_history h ON h.session_id=c.session_id AND h.request_id=$2 WHERE c.request_id=$1",
        &[json!(span),json!(query.to_string())],None))?;
    let system_sql::Statement::Select(plan) = statement else {
        anyhow::bail!("expected history join")
    };
    let rendered = api(system_sql::render(
        &plan,
        alice,
        &api(StorageSchema::validated(schema))?,
    ))?;
    let joined = gateway.query_one(rendered.query.sql(), &rendered.query.params())?;
    anyhow::ensure!(
        joined.get::<_, &str>(0) == pod && joined.get::<_, &str>(1) == query.to_string()
    );
    admin.execute(
        "UPDATE compute_history SET requested_at=started_at-interval '3 seconds' WHERE pod_name=$1",
        &[&pod],
    )?;
    let insert_statement = |admin: &mut Client,
                            scope: &str,
                            owner: &authz::Actor,
                            span: &str|
     -> Result<String> {
        let id = Uuid::new_v4().to_string();
        admin.execute("INSERT INTO query_history(query_id,session_id,sql,context,status,principal,namespace_id,owner_principal_id,worker_id,open_span_id,pool_scope,accepted_at)
            VALUES ($1,$2,'SELECT 1','{}','succeeded',$3,$4,$5,$6,$7,$8,clock_timestamp())",
            &[&id,&session.session_id.to_string(),&owner.principal,&owner.namespace_id,&owner.principal_id,&pod,&span,&scope])?;
        Ok(id)
    };
    let regular = insert_statement(admin, "isolated", &alice.actor, &span)?;
    let metrics = [
        ColumnId::RequestId,
        ColumnId::SessionCapacityWaitMs,
        ColumnId::SessionPodStartupMs,
        ColumnId::SessionPodReadyWaitMs,
        ColumnId::SessionNodeNewlyAdded,
    ];
    let found = source(
        gateway,
        schema,
        alice,
        Relation::History,
        std::slice::from_ref(&regular),
        &metrics,
    )?;
    anyhow::ensure!(
        found.len() == 1
            && found[0].get::<_, i64>("session_capacity_wait_ms") == 3000
            && found[0].get::<_, i64>("session_pod_startup_ms") == 8000
            && found[0].get::<_, i64>("session_pod_ready_wait_ms") == 11000
            && !found[0].get::<_, bool>("session_node_newly_added")
    );
    let mut tx = gateway.transaction()?;
    let detail = api(history::detail_in(
        &mut tx,
        alice,
        Uuid::parse_str(&regular)?,
    ))?;
    tx.commit()?;
    anyhow::ensure!(
        detail["session_pod_ready_wait_ms"] == 11000 && detail["session_node_newly_added"] == false
    );
    for omitted in [
        insert_statement(admin, "persistent:small", &alice.actor, &span)?,
        insert_statement(admin, "isolated", &bob.actor, &span)?,
    ] {
        let rows = source(
            gateway,
            schema,
            alice,
            Relation::History,
            &[omitted],
            &metrics,
        )?;
        anyhow::ensure!(
            rows.len() == 1
                && rows[0]
                    .get::<_, Option<i64>>("session_pod_ready_wait_ms")
                    .is_none(),
            "persistent or mismatched ownership disclosed an isolated wait"
        );
    }
    println!(
        "PASS: isolated pod lifecycle capture, pre-admission refusal, scoped history and session join"
    );
    Ok(())
}

fn resource_bounds(
    admin: &mut Client,
    gateway: &mut Client,
    schema: &str,
    alice: &authz::MetadataAccess,
    bootstrap: &authz::MetadataAccess,
    alice_id: Uuid,
    bob_id: Uuid,
) -> Result<()> {
    let storage = api(StorageSchema::validated(schema))?;
    let probe_for = |access: &authz::MetadataAccess,
                     bounds: SourceBounds,
                     columns: &[ColumnId],
                     limit: u32|
     -> Result<metadata::BoundSql> {
        Ok(api(metadata::source_plan(
            access,
            Relation::History,
            &bounds,
            &ColumnUses {
                projected: columns.iter().copied().collect(),
                evaluated: BTreeSet::new(),
            },
            &storage,
        ))?
        .cap_probe(limit))
    };
    // Foreign raw payloads are not charged against an operator's materialization
    // budget: they are SQL NULL in both the probe and the materialized source.
    let masked = probe_for(
        alice,
        SourceBounds::RequestIds(vec![bob_id.to_string()]),
        &[
            ColumnId::SqlText,
            ColumnId::ProfileJson,
            ColumnId::ApplicationContext,
        ],
        100,
    )?;
    let masked = gateway.query_one(masked.sql(), &masked.params())?;
    anyhow::ensure!(
        masked.get::<_, i64>("eligible_rows") == 1
            && masked.get::<_, i64>("selected_payload_bytes") == 0,
        "masked SQL/profile bytes entered a visible source budget"
    );

    // Repeating one legal payload must fail its preflight certificate. Do not
    // execute plan.query here: passing the probes is the only path to that SQL.
    let saved = admin.query_one(
        "SELECT sql,profile FROM query_history WHERE query_id=$1",
        &[&alice_id.to_string()],
    )?;
    let original_sql: String = saved.get(0);
    let original_profile: Option<String> = saved.get(1);
    let large_sql = format!("SELECT 1 /*{}*/", "x".repeat(250 * 1024));
    let large_profile =
        json!({"query_name":"private", "padding":"x".repeat(1000 * 1024)}).to_string();
    admin.execute(
        "UPDATE query_history SET sql=$2,profile=$3 WHERE query_id=$1",
        &[&alice_id.to_string(), &large_sql, &large_profile],
    )?;
    for column in ["sql_text", "profile_json"] {
        let outputs = (0..32)
            .map(|i| format!("{column} AS repeated_{i}"))
            .collect::<Vec<_>>()
            .join(",");
        let statement = api(system_sql::compile(
            &format!("SELECT {outputs} FROM query_history WHERE request_id=$1"),
            &[json!(alice_id.to_string())],
            None,
        ))?;
        let system_sql::Statement::Select(plan) = statement else {
            anyhow::bail!("repeated-payload SELECT parsed as discovery")
        };
        let executable = api(system_sql::render(&plan, bootstrap, &storage))?;
        let probe = &executable.probes[0];
        let row = gateway.query_one(probe.query.sql(), &probe.query.params())?;
        anyhow::ensure!(
            row.get::<_, i64>("eligible_rows") == 1
                && row.get::<_, i64>("selected_payload_bytes") > probe.payload_limit as i64,
            "repeated {column} escaped its pre-materialization byte certificate"
        );
    }
    admin.execute(
        "UPDATE query_history SET sql=$2,profile=$3 WHERE query_id=$1",
        &[&alice_id.to_string(), &original_sql, &original_profile],
    )?;

    // More than eight MiB of individually legal profiles also fails before
    // materialization, even though the eligible-row count is below 100.
    let mut profile_ids = Vec::new();
    for i in 0..9 {
        let id = format!("system-profile-{i}");
        admin.execute(
            "INSERT INTO query_history(query_id,session_id,sql,context,status,principal,namespace_id,owner_principal_id,profile,accepted_at) VALUES($1,'fixture','SELECT 1','{}','succeeded','system-alice',$2,$3,$4,'2022-01-01T00:00:00Z')",
            &[&id,&alice.actor.namespace_id,&alice.actor.principal_id,&large_profile],
        )?;
        profile_ids.push(id);
    }
    let profiles = probe_for(
        bootstrap,
        SourceBounds::RequestIds(profile_ids),
        &[ColumnId::ProfileJson],
        100,
    )?;
    let profiles = gateway.query_one(profiles.sql(), &profiles.params())?;
    anyhow::ensure!(
        profiles.get::<_, i64>("eligible_rows") == 9
            && profiles.get::<_, i64>("selected_payload_bytes") > 8 * 1024 * 1024,
        "visible profile bytes were not counted"
    );

    // Representative history cardinality: a broad bounded request stops at
    // cap+1, while a seven-row window can use a time index without examining
    // the 120,010 unrelated records. No planner flags force this outcome.
    // Fill in bounded batches so slow local disks do not consume a query's
    // ten-second fixture deadline while loading the 120k unrelated rows.
    for start in (1..=120010_i32).step_by(5000) {
        let end = (start + 4999).min(120010);
        admin.execute(
        "INSERT INTO query_history(query_id,session_id,sql,context,status,principal,namespace_id,owner_principal_id,accepted_at) SELECT 'system-window-'||n,'fixture','SELECT 1','{}','succeeded','system-alice',$1,$2,CASE WHEN n<=60010 THEN '2020-01-01T00:00:00Z'::timestamptz ELSE '2019-01-01T00:00:00Z'::timestamptz END FROM generate_series($3::INT,$4::INT) n",
        &[&alice.actor.namespace_id,&alice.actor.principal_id,&start,&end],
    )?;
    }
    admin.execute(
        "INSERT INTO query_history(query_id,session_id,sql,context,status,principal,namespace_id,owner_principal_id,accepted_at) SELECT 'system-narrow-'||n,'fixture','SELECT 1','{}','succeeded','system-alice',$1,$2,'2021-01-01T00:00:00Z'::timestamptz FROM generate_series(1,7) n",
        &[&alice.actor.namespace_id,&alice.actor.principal_id],
    )?;
    admin.batch_execute("ANALYZE query_history; ANALYZE requests; ANALYZE authz_legacy_owners")?;
    let range = |epoch| SourceBounds::TimeRange {
        from: SystemTime::UNIX_EPOCH + Duration::from_secs(epoch),
        until: SystemTime::UNIX_EPOCH + Duration::from_secs(epoch + 86400),
    };
    let broad = probe_for(bootstrap, range(1_577_836_800), &[], 50_000)?;
    let broad = gateway.query_one(broad.sql(), &broad.params())?;
    anyhow::ensure!(
        broad.get::<_, i64>("eligible_rows") == 50_001,
        "large source was silently truncated instead of signaling cap+1"
    );
    let narrow = probe_for(alice, range(1_609_459_200), &[ColumnId::RequestId], 50_000)?;
    let count = gateway.query_one(narrow.sql(), &narrow.params())?;
    anyhow::ensure!(count.get::<_, i64>("eligible_rows") == 7, "window widened");
    let explain = gateway
        .query(
            &format!("EXPLAIN (ANALYZE, BUFFERS) {}", narrow.sql()),
            &narrow.params(),
        )?
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n");
    anyhow::ensure!(
        (explain.contains("history_system_window")
            || explain.contains("history_system_own_window")
            || explain.contains("query_history_expired"))
            && !explain.contains("Seq Scan on query_history"),
        "bounded history window did not use a time index:\n{explain}"
    );
    println!(
        "PASS: system source cap+1, masked/visible bytes, repeated-output preflight, and indexed seven-row window over 120k rows\n{explain}"
    );
    Ok(())
}
struct FixtureAuth {
    cases: Vec<Identity>,
    digests: Vec<String>,
}
fn fixtures(admin: &mut Client, dsn: &str, schema: &str) -> Result<FixtureAuth> {
    let seed = platform::Seed {
        prepaid_micro_usd: 10_000_000,
        max_job_micro_usd: 1_000_000,
    };
    platform::migrate(admin, &seed)?;
    super::platform::remove_system_fixture_schema(admin)?;
    let legacy = Uuid::new_v4().to_string();
    let hash = "b".repeat(64);
    admin.execute("INSERT INTO requests(request_id,principal,logical_request_id,fingerprint_version,payload_hash,state,status,outcome,worker_id,accepted_at) VALUES($1,'direct',$1,3,$2,'terminal','succeeded','statement_result','legacy','1965-01-02T03:04:05Z')",&[&legacy,&hash])?;
    admin.execute("INSERT INTO query_history(query_id,session_id,sql,context,status,worker_id,placement,principal,accepted_at) VALUES($1,'legacy','old-secret','{}','succeeded','legacy','{\"engine_started_at\":\"not-a-timestamp\"}','direct','1965-01-02T03:04:05Z')",&[&legacy])?;
    let retained_id = Uuid::new_v4().to_string();
    let retained_profile = json!({"query":{"total_time":2.5,"total_rows_scanned":30000200},
        "system":{"peak_buffer_memory":366890417,"peak_temp_dir_size":232000000,"total_bytes_spilled":151257088}});
    admin.execute("INSERT INTO query_history(query_id,session_id,sql,context,status,principal,profile_status,profile,result_rows)
        VALUES ($1,'legacy','SELECT 1','{}','succeeded','direct','captured',$2,1)", &[&retained_id,&retained_profile.to_string()])?;
    let undersized = Uuid::new_v4().to_string();
    let message = "Out of Memory Error: failed to offload data block of size 96.0 KiB (511.9 MiB/512.0 MiB used).\nThis limit was set by the 'max_temp_directory_size' setting.";
    admin.execute("INSERT INTO query_history(query_id,session_id,sql,context,status,principal,error,failure_kind,accepted_at) VALUES ($1,'legacy','private query','{}','failed','direct',$2,'sql_error','1965-01-03T23:59:00Z')",&[&undersized,&message])?;
    let budget: String = admin
        .query_one("SELECT to_jsonb(b)::text FROM budget b", &[])?
        .get(0);
    anyhow::ensure!(
        platform::migrate(admin, &seed)?.applied,
        "schema 3 upgrade did not apply"
    );
    anyhow::ensure!(
        !platform::migrate(admin, &seed)?.applied,
        "current schema migration rewrote state"
    );
    anyhow::ensure!(
        admin
            .query_one("SELECT to_jsonb(b)::text FROM budget b", &[])?
            .get::<_, String>(0)
            == budget,
        "upgrade repriced budget"
    );
    let failure = admin.query_one(
        "SELECT engine_error_class,failure_kind,error FROM query_history WHERE query_id=$1",
        &[&undersized],
    )?;
    anyhow::ensure!(
        failure.get::<_, &str>(0) == "out_of_memory"
            && failure.get::<_, &str>(1) == "out_of_temp_disk"
            && failure.get::<_, &str>(2) == message,
        "retained spill limit must preserve support detail and classify the resource"
    );
    let retained=admin.query_one("SELECT profile_latency_seconds,profile_rows_returned,profile_rows_scanned,peak_buffer_memory_bytes,peak_temp_dir_bytes,bytes_spilled
        FROM query_history WHERE query_id=$1",&[&retained_id])?;
    anyhow::ensure!(
        retained.get::<_, f64>(0) == 2.5
            && retained.get::<_, i64>(1) == 1
            && retained.get::<_, i64>(2) == 30000200
            && retained.get::<_, i64>(3) == 366890417
            && retained.get::<_, i64>(4) == 232000000
            && retained.get::<_, i64>(5) == 151257088,
        "retained 2.x profile projection changed during upgrade"
    );
    let old = admin.query_one(
        "SELECT payload_hash,query_fingerprint,engine_version FROM requests WHERE request_id=$1",
        &[&legacy],
    )?;
    anyhow::ensure!(
        old.get::<_, String>(0) == hash
            && old.get::<_, Option<String>>(1).is_none()
            && old.get::<_, Option<String>>(2).is_none(),
        "upgrade changed identity or invented legacy dimensions"
    );
    let worker_dsn = std::env::var("DUCKFLEET_WORKER_TEST_DSN")
        .context("--system-storage requires worker test DSN")?;
    let gateway_dsn = std::env::var("DUCKFLEET_GATEWAY_TEST_DSN")
        .context("--system-storage requires gateway test DSN")?;
    let maintainer_dsn = std::env::var("DUCKFLEET_MAINTAINER_TEST_DSN")
        .context("--system-storage requires maintainer test DSN")?;
    let mut worker = config(&worker_dsn, schema)?.connect(NoTls)?;
    let mut gateway = config(&gateway_dsn, schema)?.connect(NoTls)?;
    let mut maintainer = config(&maintainer_dsn, schema)?.connect(NoTls)?;
    let roles = RoleNames {
        worker: worker.query_one("SELECT current_user", &[])?.get(0),
        gateway: gateway.query_one("SELECT current_user", &[])?.get(0),
        maintainer: maintainer.query_one("SELECT current_user", &[])?.get(0),
    };
    let mut tx = admin.transaction()?;
    db_roles::grant_runtime(&mut tx, &roles)?;
    tx.commit()?;
    let (alice, alice_digest) = identity(admin, "system-alice")?;
    let (bob, bob_digest) = identity(admin, "system-bob")?;
    let (direct, direct_digest) = identity(admin, "direct")?;
    for actor in [&alice, &bob, &direct] {
        policy(admin, actor, vec![Role::Analyst], vec![], false)?;
    }
    let epoch = WorkerEpoch {
        worker_id: "system-fixture".into(),
        boot_id: Uuid::new_v4(),
    };
    anyhow::ensure!(
        queue::register_worker(
            &mut worker,
            &epoch,
            "persistent:small",
            WorkerLimits {
                max_queued_queries: 64,
                max_queued_bytes: 16 * 1024 * 1024
            }
        )?,
        "worker policy missing"
    );
    let alice_session = session(&mut worker, &epoch, &alice, Protocol::Http)?;
    let bob_session = session(&mut worker, &epoch, &bob, Protocol::Pgwire)?;
    let alice_id = complete(
        &mut worker,
        &alice_session,
        &alice,
        "SELECT 'system-alice'",
        None,
    )?;
    let bob_id = complete(&mut worker, &bob_session, &bob, "SELECT 'system-bob'", None)?;
    policy(
        admin,
        &alice,
        vec![Role::Analyst],
        vec![
            PermissionGrant {
                action: Action::HistoryRead,
                scope: Scope::All,
            },
            PermissionGrant {
                action: Action::UsageRead,
                scope: Scope::All,
            },
        ],
        false,
    )?;
    let alice_access = access(&mut gateway, &alice)?;
    let bootstrap = access(&mut gateway, &Identity::bootstrap())?;
    let direct_access = access(&mut gateway, &direct)?;
    let bob_access = access(&mut gateway, &bob)?;
    let mut tx = gateway.transaction()?;
    let sizing = crate::sizing_diagnostic::Session {
        size: crate::compute::Resources::parse("1", "1Gi", "1Gi").map_err(anyhow::Error::msg)?,
        persistent: false,
        dbt: true,
        grouped: false,
        protocol: crate::query::Protocol::Http,
        ceiling: crate::isolated::Ceiling::default(),
    };
    let admin_access = api(authz::resolve_in(&mut tx, &Identity::bootstrap()))?;
    let viewer = api(authz::resolve_in(&mut tx, &alice))?;
    let response = sizing
        .message(
            crate::failure::OUT_OF_TEMP_DISK,
            message,
            &admin_access,
            "{}",
        )
        .context("missing temp disk guidance")?;
    anyhow::ensure!(
        response.contains("1 CPU, 1Gi memory, 1Gi disk")
            && response.contains("511.9 MiB used of 512.0 MiB")
            && response.contains("meta.platform.disk to 2Gi")
            && response.lines().count() <= 6
            && !response.contains("max_temp_directory_size"),
        "undersized dbt model received incorrect guidance"
    );
    let response = sizing
        .message(crate::failure::OUT_OF_TEMP_DISK, message, &viewer, "{}")
        .context("missing grant guidance")?;
    anyhow::ensure!(response.contains("No isolated compute grant") && !response.contains("to 2Gi"));
    let foreign_failure = api(history::detail_in(
        &mut tx,
        &alice_access,
        Uuid::parse_str(&undersized)?,
    ))?;
    tx.commit()?;
    anyhow::ensure!(
        foreign_failure["engine_error_class"] == "out_of_memory"
            && foreign_failure["failure_kind"] == "out_of_temp_disk"
            && foreign_failure["error"].is_null()
            && foreign_failure["sql"].is_null(),
        "a history reader must see the failure category while the raw engine text is masked"
    );
    let day_sql = "SELECT date_trunc('day',accepted_at) AS day, failure_kind, count(*) AS failures FROM duckfleet_system.query_history WHERE accepted_at >= $1 AND accepted_at < $2 AND failure_kind IS NOT NULL GROUP BY date_trunc('day',accepted_at),failure_kind ORDER BY day,failure_kind";
    let system_sql::Statement::Select(plan) = api(system_sql::compile(
        day_sql,
        &[json!("1965-01-03T00:00:00Z"), json!("1965-01-04T00:00:00Z")],
        None,
    ))?
    else {
        anyhow::bail!("expected daily failure report");
    };
    let day = api(system_sql::render(
        &plan,
        &bootstrap,
        &api(StorageSchema::validated(schema))?,
    ))?;
    let reported = gateway.query_one(day.query.sql(), &day.query.params())?;
    anyhow::ensure!(
        reported.get::<_, &str>(1) == "out_of_temp_disk" && reported.get::<_, i64>(2) == 1
    );

    let engine_spend: i64 = admin
        .query_one("SELECT spent_micro_usd FROM budget", &[])?
        .get(0);
    model_run_storage::check(admin, &mut gateway, schema, &alice_access, &bob_access)?;
    group_storage::check(&mut gateway, &alice_access.actor, &bob_access.actor)?;
    compute_history_checks(
        admin,
        &mut gateway,
        schema,
        &alice_access,
        &bob_access,
        &alice_session,
        alice_id,
    )?;
    let mut reconciliation = admin.transaction()?;
    crate::metering::reconcile(&mut reconciliation)?;
    anyhow::ensure!(
        reconciliation
            .query_one("SELECT spent_micro_usd FROM budget", &[])?
            .get::<_, i64>(0)
            == engine_spend,
        "reserved-time reporting changed prepaid engine spend"
    );
    reconciliation.commit()?;
    let ids = vec![alice_id.to_string(), bob_id.to_string()];
    let columns = [
        ColumnId::RequestId,
        ColumnId::StatementType,
        ColumnId::IsHousekeeping,
        ColumnId::SqlText,
        ColumnId::ProfileJson,
        ColumnId::QueryFingerprint,
        ColumnId::QueryFingerprintVersion,
        ColumnId::SelectedCpu,
        ColumnId::RequestedCpu,
        ColumnId::EngineVersion,
        ColumnId::AcceptedAt,
        ColumnId::ProfileRowsReturned,
    ];
    let rows = source(
        &mut gateway,
        schema,
        &alice_access,
        Relation::History,
        &ids,
        &columns,
    )?;
    anyhow::ensure!(rows.len() == 2, "all-history lost visible rows");
    for row in &rows {
        let own = row.get::<_, String>("request_id") == alice_id.to_string();
        anyhow::ensure!(
            row.get::<_, String>("statement_type") == "select"
                && !row.get::<_, bool>("is_housekeeping"),
            "metadata-only viewer lost statement classification"
        );
        anyhow::ensure!(
            row.get::<_, Option<String>>("sql_text").is_some() == own
                && row.get::<_, Option<String>>("profile_json").is_some() == own
                && row.get::<_, Option<String>>("query_fingerprint").is_some() == own,
            "mixed SQL/profile masking differs from ownership"
        );
        anyhow::ensure!(
            row.get::<_, Option<i64>>("selected_cpu") == Some(1)
                && row.get::<_, Option<i64>>("requested_cpu").is_none()
                && row.get::<_, Option<i64>>("profile_rows_returned") == Some(1),
            "typed dimensions/metrics incorrect"
        );
        let _: SystemTime = row.get("accepted_at");
    }
    let uses = ColumnUses {
        projected: BTreeSet::new(),
        evaluated: [ColumnId::QueryFingerprint].into_iter().collect(),
    };
    let error = metadata::source_plan(
        &alice_access,
        Relation::History,
        &SourceBounds::RequestIds(ids.clone()),
        &uses,
        &api(StorageSchema::validated(schema))?,
    )
    .unwrap_err();
    anyhow::ensure!(
        error.0 == crate::failure::FORBIDDEN,
        "hidden aggregate/filter was permitted"
    );
    let mut tx = gateway.transaction()?;
    let http = api(history::detail_in(&mut tx, &alice_access, alice_id))?;
    tx.commit()?;
    anyhow::ensure!(
        http["statement_type"] == "select"
            && http["is_housekeeping"] == false
            && http["selected_cpu"] == 1
            && http["requested_cpu"].is_null()
            && http["query_fingerprint"].is_string(),
        "HTTP capture differs from system source"
    );
    let mut tx = gateway.transaction()?;
    let tagged = api(history::list_in(
        &mut tx,
        &alice_access,
        history::Filter {
            tag_key: Some("team".into()),
            tag_value: Some("system-bob".into()),
            ..Default::default()
        },
    ))?;
    anyhow::ensure!(
        tagged["queries"]
            .as_array()
            .is_some_and(|rows| rows.len() == 1
                && rows[0]["query_id"] == bob_id.to_string()
                && rows[0]["tags"]["team"] == "system-bob"),
        "tagged history list mismatch"
    );
    let hidden = api(history::detail_in(&mut tx, &alice_access, bob_id))?;
    tx.commit()?;
    anyhow::ensure!(
        hidden["sql"].is_null()
            && hidden["query_fingerprint"].is_null()
            && hidden["profile"].is_null(),
        "HTTP projection disclosed foreign diagnostics"
    );
    let visible = source(
        &mut gateway,
        schema,
        &bootstrap,
        Relation::History,
        std::slice::from_ref(&legacy),
        &[
            ColumnId::AcceptedAt,
            ColumnId::EngineStartedAt,
            ColumnId::EngineVersion,
            ColumnId::QueryFingerprint,
        ],
    )?;
    anyhow::ensure!(
        visible[0].get::<_, SystemTime>("accepted_at") < SystemTime::UNIX_EPOCH
            && visible[0]
                .get::<_, Option<SystemTime>>("engine_started_at")
                .is_none()
            && visible[0]
                .get::<_, Option<String>>("engine_version")
                .is_none(),
        "legacy timestamp/dimensions fabricated"
    );
    anyhow::ensure!(
        source(
            &mut gateway,
            schema,
            &direct_access,
            Relation::History,
            std::slice::from_ref(&legacy),
            &[ColumnId::RequestId]
        )?
        .is_empty(),
        "new named direct claimed unknown legacy owner"
    );
    // Every public descriptor must match a real PostgreSQL column/type, including empty nullable fields.
    for relation in [Relation::History, Relation::Attempts, Relation::Usage] {
        let cols: Vec<_> = metadata::relation_def(relation)
            .columns
            .iter()
            .map(|c| c.id)
            .collect();
        let rows = source(&mut gateway, schema, &bootstrap, relation, &ids, &cols)?;
        anyhow::ensure!(!rows.is_empty(), "manifest fixture relation empty");
        for def in metadata::relation_def(relation).columns {
            let actual = rows[0]
                .columns()
                .iter()
                .find(|c| c.name() == def.name)
                .context("manifest column missing")?
                .type_();
            let expected = match def.ty {
                metadata::SystemType::Bool => postgres::types::Type::BOOL,
                metadata::SystemType::Int64 => postgres::types::Type::INT8,
                metadata::SystemType::Float64 => postgres::types::Type::FLOAT8,
                metadata::SystemType::TimestampUtc => postgres::types::Type::TIMESTAMPTZ,
                _ => postgres::types::Type::TEXT,
            };
            anyhow::ensure!(
                *actual == expected,
                "manifest type mismatch for {}",
                def.name
            );
        }
    }
    for relation in ["query_history", "usage"] {
        let sql = format!(
            "SELECT tags ->> $1 AS team, COUNT(*) AS n FROM {relation} WHERE request_id IN ($2,$3) AND tags ->> $1 = $4 GROUP BY tags ->> $1"
        );
        let statement = api(system_sql::compile(
            &sql,
            &[
                json!("team"),
                json!(alice_id.to_string()),
                json!(bob_id.to_string()),
                json!("system-bob"),
            ],
            None,
        ))?;
        let system_sql::Statement::Select(plan) = statement else {
            anyhow::bail!("expected grouped tag query");
        };
        let rendered = api(system_sql::render(
            &plan,
            &bootstrap,
            &api(StorageSchema::validated(schema))?,
        ))?;
        let row = gateway.query_one(rendered.query.sql(), &rendered.query.params())?;
        anyhow::ensure!(
            row.get::<_, &str>(0) == "system-bob" && row.get::<_, i64>(1) == 1,
            "tag grouping on {relation} failed"
        );
    }
    resource_bounds(
        admin,
        &mut gateway,
        schema,
        &alice_access,
        &bootstrap,
        alice_id,
        bob_id,
    )?;
    let mut tx = gateway.transaction()?;
    let events = api(usage::events_in(
        &mut tx,
        &alice_access,
        usage::Filter {
            tag_key: Some("team".into()),
            tag_value: Some("system-alice".into()),
            execution_id: Some(alice_id.to_string()),
            ..Default::default()
        },
    ))?;
    tx.commit()?;
    anyhow::ensure!(
        events["events"][0]["tags"]["team"] == "system-alice"
            && events["events"][0]["selected_pool"] == "small"
            && events["events"][0]["model_id"] == "model.system-alice"
            && events["events"][0]["rate_micro_usd_per_unit_hour"] == 100_000,
        "usage snapshot missing"
    );
    admin.execute(
        "DELETE FROM query_history WHERE query_id=$1",
        &[&alice_id.to_string()],
    )?;
    let retained = source(
        &mut gateway,
        schema,
        &alice_access,
        Relation::Attempts,
        &[alice_id.to_string()],
        &[ColumnId::QueryFingerprint, ColumnId::SelectedPool],
    )?;
    anyhow::ensure!(
        retained[0]
            .get::<_, Option<String>>("query_fingerprint")
            .is_some(),
        "history pruning removed retained fingerprint"
    );
    let saved = source(
        &mut gateway,
        schema,
        &alice_access,
        Relation::Usage,
        &[alice_id.to_string()],
        &[
            ColumnId::ModelId,
            ColumnId::OwnerPrincipalName,
            ColumnId::RateMicroUsdPerUnitHour,
        ],
    )?;
    anyhow::ensure!(
        saved[0]
            .get::<_, Option<String>>("owner_principal_name")
            .as_deref()
            == Some("system-alice"),
        "history pruning removed usage attribution"
    );
    let commit_id = complete(&mut worker, &bob_session, &bob, "COMMIT", None)?.to_string();
    let mut tx = gateway.transaction()?;
    for (kind, hide, expected) in [
        (Some("transaction_control"), false, Some(commit_id.as_str())),
        (Some("transaction_control"), true, None),
        (None, true, Some(bob_id.to_string().as_str())),
    ] {
        let page = api(history::list_in(
            &mut tx,
            &alice_access,
            history::Filter {
                statement_type: kind.map(str::to_owned),
                hide_housekeeping: hide,
                tag_key: Some("team".into()),
                tag_value: Some("system-bob".into()),
                ..Default::default()
            },
        ))?;
        let rows = page["queries"].as_array().context("missing history rows")?;
        anyhow::ensure!(
            rows.len() == usize::from(expected.is_some())
                && rows.first().and_then(|row| row["query_id"].as_str()) == expected
                && rows
                    .iter()
                    .all(|row| row["sql"].is_null() && row["is_housekeeping"] == kind.is_some()),
            "statement filters did not preserve classification and foreign SQL masking"
        );
    }
    tx.commit()?;
    let written = complete(
        &mut worker,
        &bob_session,
        &bob,
        "CREATE TABLE private_target AS SELECT * FROM range(30000000)",
        Some(duckdb::WriteCounts {
            inserted: 30_000_000,
            updated: 0,
            deleted: 0,
        }),
    )?;
    let projected = source(
        &mut gateway,
        schema,
        &alice_access,
        Relation::History,
        &[written.to_string()],
        &[
            ColumnId::ResultRows,
            ColumnId::RowsInserted,
            ColumnId::RowsUpdated,
            ColumnId::RowsDeleted,
            ColumnId::SqlText,
        ],
    )?;
    let row = &projected[0];
    anyhow::ensure!(
        row.get::<_, i64>("result_rows") == 1
            && row.get::<_, i64>("rows_inserted") == 30_000_000
            && row.get::<_, i64>("rows_updated") == 0
            && row.get::<_, i64>("rows_deleted") == 0
            && row.get::<_, Option<String>>("sql_text").is_none(),
        "foreign row counts or SQL masking differed"
    );
    let mut tx = gateway.transaction()?;
    let detail = api(history::detail_in(&mut tx, &alice_access, written))?;
    anyhow::ensure!(
        detail["result_rows"] == 1
            && detail["rows_inserted"] == 30_000_000
            && detail["rows_updated"] == 0
            && detail["rows_deleted"] == 0
            && detail["sql"].is_null()
            && http["rows_inserted"].is_null(),
        "query detail write counts differ"
    );
    tx.commit()?;
    let (client, version) = if bob_session.protocol == Protocol::Pgwire {
        ("psql", "unknown")
    } else {
        ("duckfleet", "0.6.0")
    };
    let fields = source(
        &mut gateway,
        schema,
        &alice_access,
        Relation::History,
        &[written.to_string()],
        &[
            ColumnId::ClientName,
            ColumnId::ClientVersion,
            ColumnId::GatewayVersion,
        ],
    )?;
    let mut tx = gateway.transaction()?;
    let page = api(history::list_in(
        &mut tx,
        &alice_access,
        history::Filter {
            client: Some(client.into()),
            ..Default::default()
        },
    ))?;
    tx.commit()?;
    let queried = page["queries"]
        .as_array()
        .context("missing client filter results")?;
    anyhow::ensure!(
        fields[0].get::<_, String>("client_name") == client
            && fields[0].get::<_, String>("client_version") == version
            && fields[0]
                .get::<_, String>("gateway_version")
                .starts_with(env!("CARGO_PKG_VERSION"))
            && queried.iter().all(|r| r["client_name"] == client)
            && queried.iter().any(|r| r["query_id"] == written.to_string()
                && r["client_version"] == version
                && r["sql"].is_null()),
        "client filter or SQL masking differed"
    );
    let pending = submit(&mut worker, &alice_session, &alice, "SELECT 'system-alice'")?;
    let selected = api(queue::select_next(&mut worker, &epoch))?.context("recovery selection")?;
    api(queue::reserve(&mut worker, selected, &rate()))?;
    admin.execute(
        "DELETE FROM query_history WHERE query_id=$1",
        &[&pending.to_string()],
    )?;
    // Legacy recovery is allowed to settle from the retained reservation alone.
    let mut tx = admin.transaction()?;
    crate::metering::recover(&mut tx, &epoch.worker_id, &rate())?;
    tx.commit()?;
    let recovered = source(
        &mut gateway,
        schema,
        &alice_access,
        Relation::Usage,
        &[pending.to_string()],
        &[ColumnId::ModelId, ColumnId::RateMicroUsdPerUnitHour],
    )?;
    anyhow::ensure!(
        recovered[0].get::<_, Option<String>>("model_id").as_deref() == Some("model.system-alice")
            && recovered[0].get::<_, Option<i64>>("rate_micro_usd_per_unit_hour") == Some(100_000),
        "recovery lost saved dimensions/rate"
    );
    let (disabled, disabled_digest) = identity(admin, "system-disabled")?;
    policy(admin, &disabled, vec![Role::Viewer], vec![], true)?;
    let (revoked, revoked_digest) = identity(admin, "system-revoked")?;
    admin.execute(
        "UPDATE credentials SET revoked_at=clock_timestamp() WHERE credential_id=$1",
        &[&revoked.credential_id],
    )?;
    let (expired, expired_digest) = identity(admin, "system-expired")?;
    admin.execute("UPDATE credentials SET expires_at=clock_timestamp()-interval '1 second' WHERE credential_id=$1",&[&expired.credential_id])?;
    let mut spoofed = alice.clone();
    spoofed.principal = bob.principal.clone();
    let _ = dsn;
    Ok(FixtureAuth {
        cases: vec![
            Identity::bootstrap(),
            alice,
            bob,
            direct,
            disabled,
            revoked,
            expired,
            spoofed,
        ],
        digests: vec![
            alice_digest,
            bob_digest,
            direct_digest,
            disabled_digest,
            revoked_digest,
            expired_digest,
            "0".repeat(64),
        ],
    })
}
pub(super) async fn checks() -> Result<()> {
    let dsn = std::env::var("DUCKFLEET_PLATFORM_TEST_DSN")
        .context("--system-storage requires DUCKFLEET_PLATFORM_TEST_DSN")?;
    let schema = format!("df_system_{}", Uuid::new_v4().simple());
    let setup_dsn = dsn.clone();
    let setup_schema = schema.clone();
    let setup = tokio::task::spawn_blocking(move || -> Result<FixtureAuth> {
        let mut db = config(&setup_dsn, &setup_schema)?.connect(NoTls)?;
        db.batch_execute(&format!("CREATE SCHEMA {setup_schema}"))?;
        fixtures(&mut db, &setup_dsn, &setup_schema)
    })
    .await
    .context("system storage fixture thread")?;
    let result = match setup {
        Ok(auth) => {
            async {
                system_auth::parity(&dsn, &schema, &auth.cases, &auth.digests).await?;
                let identity = auth
                    .cases
                    .iter()
                    .find(|identity| identity.principal == "system-alice")
                    .context("system admission fixture identity missing")?;
                system_admission::canceled_callers(&dsn, &schema, identity).await
            }
            .await
        }
        Err(e) => Err(e),
    };
    let cleanup = tokio::task::spawn_blocking(move || -> Result<()> {
        let mut db = config(&dsn, &schema)?.connect(NoTls)?;
        db.batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))?;
        Ok(())
    })
    .await
    .context("system fixture cleanup")?;
    result?;
    cleanup?;
    println!(
        "PASS: system schema 3 upgrade, typed capture, scoped shared projections, legacy timestamps, retained usage, and async authorization parity"
    );
    Ok(())
}

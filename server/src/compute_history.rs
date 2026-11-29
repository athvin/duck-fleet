//! One durable observation per isolated pod request, including unsuccessful opens.
//! The worker lifecycle can end before Kubernetes relinquishes the pod. Only a
//! gateway that has confirmed absence may end an admitted reservation here.
use crate::{ApiError, authz::Actor, compute::Resources};
use postgres::{Client, GenericClient, Transaction};
use serde_json::Value;

fn db_error(error: postgres::Error) -> ApiError {
    tracing::warn!(%error, "recording isolated compute history failed");
    ApiError::internal()
}

pub(crate) fn migrate(tx: &mut Transaction<'_>) -> anyhow::Result<()> {
    tx.batch_execute("CREATE TABLE compute_history (
        pod_name TEXT PRIMARY KEY, open_span_id TEXT NOT NULL UNIQUE, session_id TEXT,
        namespace_id TEXT NOT NULL, owner_principal_id TEXT, principal TEXT NOT NULL,
        model_id TEXT, invocation_id TEXT, tags TEXT,
        requested_cpu BIGINT NOT NULL, requested_memory_bytes BIGINT NOT NULL,
        requested_disk_bytes BIGINT NOT NULL, requested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
        pod_created_at TIMESTAMPTZ, started_at TIMESTAMPTZ, ready_at TIMESTAMPTZ, ended_at TIMESTAMPTZ,
        node_name TEXT, instance_type TEXT, node_created_at TIMESTAMPTZ,
        gateway_pod TEXT,gateway_uid TEXT,gateway_epoch TEXT,
        observation_source TEXT NOT NULL DEFAULT 'kubernetes',
        state TEXT NOT NULL DEFAULT 'requested', failure_kind TEXT, failure_reason TEXT
    );
    CREATE INDEX compute_history_pending ON compute_history(gateway_uid,gateway_epoch) WHERE ended_at IS NULL AND gateway_uid IS NOT NULL;
    CREATE INDEX compute_history_window ON compute_history(namespace_id,requested_at);
    CREATE INDEX compute_history_owner_window ON compute_history(namespace_id,owner_principal_id,requested_at);
    CREATE INDEX compute_history_retention ON compute_history(ended_at) WHERE ended_at IS NOT NULL;")?;
    // Retained opens predate Kubernetes condition capture. Preserve their observed
    // worker timestamps and ownership without inferring pod or host allocation.
    tx.batch_execute("WITH dimensions AS (
        SELECT session_id,worker_id,owner_principal_id,namespace_id,
            CASE WHEN min(model_id)=max(model_id) THEN min(model_id) END AS model_id,
            CASE WHEN min(invocation_id)=max(invocation_id) THEN min(invocation_id) END AS invocation_id
        FROM requests WHERE selected_mode='isolated' AND session_id IS NOT NULL
        GROUP BY session_id,worker_id,owner_principal_id,namespace_id)
    INSERT INTO compute_history(pod_name,open_span_id,session_id,namespace_id,owner_principal_id,principal,
        model_id,invocation_id,requested_cpu,requested_memory_bytes,requested_disk_bytes,requested_at,
        ready_at,ended_at,state,failure_kind,failure_reason,observation_source)
    SELECT l.lifecycle_id,e.open_span_id,e.session_id,n.id,l.principal_id,e.principal,
        d.model_id,d.invocation_id,l.cpu,l.memory_bytes,l.disk_bytes,COALESCE(e.provisioning_started_at,l.requested_at),
        l.ready_at,l.terminated_at,CASE WHEN e.error IS NOT NULL OR NULLIF(l.failure_kind,'job_pod_retired') IS NOT NULL THEN 'failed' ELSE l.state END,
        COALESCE(e.error,NULLIF(l.failure_kind,'job_pod_retired')),e.error,'worker_lifecycle'
    FROM compute_lifecycles l CROSS JOIN platform_namespace n
    LEFT JOIN job_bindings b ON b.pod_name=l.lifecycle_id
    JOIN session_events e ON e.open_span_id=COALESCE(b.open_span_id,substr(l.lifecycle_id,length('duckfleet-session-')+1))
    LEFT JOIN dimensions d ON d.session_id=e.session_id AND d.worker_id=l.lifecycle_id AND d.namespace_id=n.id
        AND d.owner_principal_id IS NOT DISTINCT FROM l.principal_id
    WHERE n.singleton AND l.pool='isolated' AND starts_with(l.lifecycle_id,'duckfleet-session-')
        AND e.scope='isolated' AND (e.worker_id IS NULL OR e.worker_id=l.lifecycle_id)
        AND (l.principal_id IS NULL OR EXISTS(SELECT 1 FROM principals p WHERE p.namespace_id=n.id
        AND p.principal_id=l.principal_id AND p.name=e.principal));")?;
    Ok(())
}

pub(crate) fn begin(
    db: &mut impl GenericClient,
    pod: &str,
    span: &str,
    actor: &Actor,
    resources: Resources,
    context: &Value,
    tags: &std::collections::BTreeMap<String, String>,
) -> Result<(), ApiError> {
    let label = |name: &str| {
        context["dbt"][name]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 512)
    };
    let tags = serde_json::to_string(tags).map_err(|_| ApiError::internal())?;
    db.execute("INSERT INTO compute_history(pod_name,open_span_id,namespace_id,owner_principal_id,principal,
        requested_cpu,requested_memory_bytes,requested_disk_bytes,model_id,invocation_id,tags)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT(pod_name) DO NOTHING",
        &[&pod,&span,&actor.namespace_id,&actor.principal_id,&actor.principal,&i64::from(resources.cpu),
          &(resources.memory_bytes as i64),&(resources.disk_bytes as i64),&label("node_id"),&label("invocation_id"),&tags])
        .map_err(db_error)?;
    Ok(())
}

pub(crate) fn pending_sessions(
    db: &mut Client,
    current_epoch: &str,
) -> Result<Vec<(String, String, String)>, ApiError> {
    let rows = db
        .query(
            "SELECT pod_name,gateway_pod,gateway_uid FROM compute_history
        WHERE ended_at IS NULL AND gateway_uid IS NOT NULL AND gateway_epoch<>$1",
            &[&current_epoch],
        )
        .map_err(db_error)?;
    Ok(rows
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect())
}

pub(crate) fn provisioning(tx: &mut Transaction<'_>, pod: &str) -> Result<(), ApiError> {
    tx.execute(
        "UPDATE compute_history SET state='provisioning' WHERE pod_name=$1 AND state='requested'",
        &[&pod],
    )
    .map_err(db_error)?;
    Ok(())
}

#[derive(Default, Clone, Debug, PartialEq, Eq)]
pub(crate) struct Observation {
    pub created: Option<String>,
    pub started: Option<String>,
    pub ready: Option<String>,
    pub node: Option<String>,
    pub instance_type: Option<String>,
    pub node_created: Option<String>,
}

pub(crate) fn observe(db: &mut Client, pod: &str, event: &Observation) -> Result<(), ApiError> {
    db.execute(
        "UPDATE compute_history SET
        pod_created_at=COALESCE(pod_created_at,$2::text::timestamptz),
        started_at=COALESCE(started_at,$3::text::timestamptz),
        ready_at=COALESCE(ready_at,$4::text::timestamptz),
        node_name=COALESCE(node_name,$5),instance_type=COALESCE(instance_type,$6),
        node_created_at=COALESCE(node_created_at,$7::text::timestamptz),
        state=CASE WHEN $4::text IS NOT NULL AND ended_at IS NULL THEN 'ready' ELSE state END
        WHERE pod_name=$1",
        &[
            &pod,
            &event.created,
            &event.started,
            &event.ready,
            &event.node,
            &event.instance_type,
            &event.node_created,
        ],
    )
    .map_err(db_error)?;
    Ok(())
}

pub(crate) fn outcome(
    db: &mut impl GenericClient,
    span: &str,
    session: Option<&str>,
    failure: Option<(&str, &str)>,
) -> Result<(), ApiError> {
    let (kind, reason) = failure.unzip();
    db.execute("UPDATE compute_history SET session_id=COALESCE(session_id,$2),
        failure_kind=CASE WHEN $2 IS NOT NULL AND ended_at IS NULL THEN NULL ELSE COALESCE($3,failure_kind) END,
        failure_reason=CASE WHEN $2 IS NOT NULL AND ended_at IS NULL THEN NULL ELSE COALESCE($4,failure_reason) END,
        ended_at=CASE WHEN state='requested' AND $3 IS NOT NULL THEN clock_timestamp() ELSE ended_at END,
        state=CASE WHEN $3 IS NOT NULL AND (state='requested' OR ended_at IS NOT NULL) THEN 'failed' ELSE state END
        WHERE open_span_id=$1",
        &[&span,&session,&kind,&reason]).map_err(db_error)?;
    Ok(())
}

pub(crate) fn confirmed_absent(
    db: &mut impl GenericClient,
    pod: &str,
    kind: Option<&str>,
) -> Result<(), ApiError> {
    db.execute(
        "UPDATE compute_history SET ended_at=clock_timestamp(),
        failure_kind=COALESCE(failure_kind,$2),
        state=CASE WHEN COALESCE(failure_kind,$2) IS NULL THEN 'terminated' ELSE 'failed' END
        WHERE pod_name=$1 AND ended_at IS NULL",
        &[&pod, &kind],
    )
    .map_err(db_error)?;
    Ok(())
}

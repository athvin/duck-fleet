//! Durable group generations and exclusive member admission. PostgreSQL arbitrates
//! requests arriving at different gateway replicas.
use crate::{ApiError, authz::Actor, compute::Placement, failure};
use postgres::{Client, GenericClient, Transaction};
use serde_json::Value;
use uuid::Uuid;

pub(crate) fn migrate(tx: &mut Transaction<'_>) -> anyhow::Result<()> {
    tx.batch_execute("CREATE TABLE compute_groups (
        generation TEXT PRIMARY KEY, namespace_id TEXT NOT NULL, principal_key TEXT NOT NULL,
        invocation_id TEXT NOT NULL, group_name TEXT NOT NULL, placement JSONB NOT NULL,
        expires_at TIMESTAMPTZ NOT NULL, idle_until TIMESTAMPTZ,
        fenced_at TIMESTAMPTZ, pod_name TEXT, pod_uid TEXT, create_until TIMESTAMPTZ, active_span TEXT, active_session TEXT
    );
    CREATE UNIQUE INDEX compute_groups_live ON compute_groups(namespace_id,principal_key,invocation_id,group_name) WHERE fenced_at IS NULL;
    CREATE INDEX compute_groups_pod ON compute_groups(pod_name) WHERE pod_name IS NOT NULL;
    CREATE INDEX compute_groups_expiry ON compute_groups(expires_at) WHERE fenced_at IS NULL;
    CREATE TABLE compute_group_members (
        open_span_id TEXT PRIMARY KEY, generation TEXT NOT NULL REFERENCES compute_groups(generation) ON DELETE CASCADE,
        model_id TEXT NOT NULL, tags TEXT NOT NULL, session_id TEXT UNIQUE, opened_at TIMESTAMPTZ, closed_at TIMESTAMPTZ
    );
    CREATE INDEX compute_group_members_generation ON compute_group_members(generation);
    ALTER TABLE compute_history ADD COLUMN group_name TEXT, ADD COLUMN group_generation TEXT;")?;
    Ok(())
}

fn unavailable() -> ApiError {
    ApiError::new(
        failure::UNKNOWN_SESSION,
        "compute group lease is absent or expired",
    )
}

fn db_error(error: postgres::Error) -> ApiError {
    tracing::warn!(%error, "updating isolated compute group failed");
    ApiError::internal()
}

fn owner(actor: &Actor) -> String {
    match &actor.principal_id {
        Some(id) => format!("principal:{id}"),
        None => format!("{}:{}", actor.kind.name(), actor.principal),
    }
}

pub(crate) fn valid_name(name: &str) -> bool {
    (1..=63).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

pub(crate) fn declare(
    db: &mut Client,
    actor: &Actor,
    invocation: Uuid,
    group: &str,
    placement: &Placement,
) -> Result<String, ApiError> {
    if !valid_name(group) {
        return Err(ApiError::bad(
            "group must be 1–63 ASCII letters, digits, underscores or hyphens",
        ));
    }
    let owner = owner(actor);
    let invocation = invocation.to_string();
    let placement = serde_json::to_value(placement).map_err(|_| ApiError::internal())?;
    let mut tx = db.transaction().map_err(db_error)?;
    // Bound the number of live leases even when many different group names race.
    let lock_key = format!("compute-groups:{}:{owner}", actor.namespace_id);
    tx.query_one(
        "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
        &[&lock_key],
    )
    .map_err(db_error)?;
    tx.execute("UPDATE compute_groups SET fenced_at=clock_timestamp() WHERE namespace_id=$1 AND principal_key=$2 AND fenced_at IS NULL AND LEAST(expires_at,idle_until)<=clock_timestamp()", &[&actor.namespace_id,&owner]).map_err(db_error)?;
    let existing = tx.query_opt("SELECT generation, placement::text FROM compute_groups WHERE namespace_id=$1 AND principal_key=$2 AND invocation_id=$3 AND group_name=$4 AND fenced_at IS NULL FOR UPDATE", &[&actor.namespace_id,&owner,&invocation,&group]).map_err(db_error)?;
    let generation = if let Some(row) = existing {
        let saved: String = row.get(1);
        if serde_json::from_str::<Value>(&saved).ok().as_ref() != Some(&placement) {
            return Err(ApiError::bad(
                "the declared group size or authority differs from the live group",
            ));
        }
        row.get(0)
    } else {
        let live: i64 = tx.query_one("SELECT count(*) FROM compute_groups WHERE namespace_id=$1 AND principal_key=$2 AND fenced_at IS NULL", &[&actor.namespace_id,&owner]).map_err(db_error)?.get(0);
        if live >= 64 {
            return Err(ApiError::new(
                failure::CAPACITY,
                "principal has 64 live compute groups",
            ));
        }
        let generation = Uuid::new_v4().to_string();
        tx.execute("INSERT INTO compute_groups(generation,namespace_id,principal_key,invocation_id,group_name,placement,expires_at) VALUES($1,$2,$3,$4,$5,$6::text::jsonb,clock_timestamp()+interval '60 seconds')", &[&generation,&actor.namespace_id,&owner,&invocation,&group,&placement.to_string()]).map_err(db_error)?;
        generation
    };
    tx.commit().map_err(db_error)?;
    Ok(generation)
}

pub(crate) fn placement(
    db: &mut Transaction<'_>,
    actor: &Actor,
    generation: Uuid,
) -> Result<Value, ApiError> {
    let row=db.query_opt("SELECT placement::text FROM compute_groups WHERE generation=$1 AND namespace_id=$2 AND principal_key=$3 AND fenced_at IS NULL FOR UPDATE",&[&generation.to_string(),&actor.namespace_id,&owner(actor)]).map_err(db_error)?.ok_or_else(unavailable)?;
    serde_json::from_str(row.get(0)).map_err(|_| ApiError::internal())
}

pub(crate) fn update_lease(
    db: &mut impl GenericClient,
    actor: &Actor,
    generation: Uuid,
    release: bool,
) -> Result<(), ApiError> {
    let sql = if release {
        "UPDATE compute_groups SET fenced_at=COALESCE(fenced_at,clock_timestamp()) WHERE generation=$1 AND namespace_id=$2 AND principal_key=$3"
    } else {
        "UPDATE compute_groups SET expires_at=clock_timestamp()+interval '60 seconds' WHERE generation=$1 AND namespace_id=$2 AND principal_key=$3 AND fenced_at IS NULL AND LEAST(expires_at,idle_until)>clock_timestamp()"
    };
    if db
        .execute(
            sql,
            &[&generation.to_string(), &actor.namespace_id, &owner(actor)],
        )
        .map_err(db_error)?
        == 0
    {
        return Err(unavailable());
    }
    Ok(())
}

pub(crate) enum Admission {
    Busy,
    Start(String),
    Reuse { pod: String, uid: String },
}

#[derive(Clone)]
pub(crate) struct Member {
    pub generation: Uuid,
    pub invocation: Uuid,
    pub group: String,
    pub model: String,
}

impl Member {
    pub fn from_context(context: &Value) -> Result<Option<Self>, ApiError> {
        let dbt = &context["dbt"];
        let Some(group) = dbt.get("compute_group") else {
            return Ok(None);
        };
        let generation = group["generation"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| ApiError::bad("group generation must be a UUID"))?;
        let invocation = dbt["invocation_id"]
            .as_str()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| ApiError::bad("group invocation_id must be a UUID"))?;
        let name = group["name"]
            .as_str()
            .filter(|s| valid_name(s))
            .ok_or_else(|| ApiError::bad("invalid compute group name"))?;
        let model = dbt["node_id"]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 512)
            .ok_or_else(|| {
                ApiError::bad("group members require a dbt node_id of at most 512 bytes")
            })?;
        Ok(Some(Self {
            generation,
            invocation,
            group: name.to_owned(),
            model: model.to_owned(),
        }))
    }
}

pub(crate) fn admit(
    tx: &mut Transaction<'_>,
    actor: &Actor,
    member: &Member,
    placement: &Placement,
    span: Uuid,
    tags: &str,
) -> Result<Admission, ApiError> {
    let generation = member.generation.to_string();
    let placement = serde_json::to_string(placement).map_err(|_| ApiError::internal())?;
    let row = tx.query_opt("SELECT pod_name,active_span,placement=$6::text::jsonb,pod_uid FROM compute_groups WHERE generation=$1 AND namespace_id=$2 AND principal_key=$3 AND invocation_id=$4 AND group_name=$5 AND fenced_at IS NULL AND LEAST(expires_at,idle_until)>clock_timestamp() FOR UPDATE",
        &[&generation,&actor.namespace_id,&owner(actor),&member.invocation.to_string(),&member.group,&placement]).map_err(db_error)?.ok_or_else(unavailable)?;
    if !row.get::<_, bool>(2) {
        return Err(ApiError::bad(
            "member placement differs from the group's declared size or authority",
        ));
    }
    if row.get::<_, Option<&str>>(1).is_some() {
        return Ok(Admission::Busy);
    }
    // Even a fenced generation can still be stopping an in-flight statement.
    // Do not issue another allocation until Kubernetes confirms its absence.
    if tx.query_one("SELECT EXISTS(SELECT 1 FROM compute_groups g JOIN compute_history h ON h.pod_name=g.pod_name WHERE g.namespace_id=$1 AND g.principal_key=$2 AND g.invocation_id=$3 AND g.group_name=$4 AND g.generation<>$5 AND h.ended_at IS NULL)",
        &[&actor.namespace_id,&owner(actor),&member.invocation.to_string(),&member.group,&generation]).map_err(db_error)?.get(0) {
        return Ok(Admission::Busy);
    }
    let old: Option<String> = row.get(0);
    let pod = old
        .clone()
        .unwrap_or_else(|| format!("{}{span}", crate::isolated::PREFIX));
    tx.execute("UPDATE compute_groups SET active_span=$2,active_session=NULL,pod_name=$3,idle_until=NULL WHERE generation=$1", &[&generation,&span.to_string(),&pod]).map_err(db_error)?;
    tx.execute("INSERT INTO compute_group_members(open_span_id,generation,model_id,tags) VALUES($1,$2,$3,$4)", &[&span.to_string(),&generation,&member.model,&tags]).map_err(db_error)?;
    Ok(if old.is_none() {
        Admission::Start(pod)
    } else {
        Admission::Reuse {
            pod,
            uid: row.get::<_, Option<String>>(3).ok_or_else(unavailable)?,
        }
    })
}

/// A CREATE can lose its acknowledgement. Keep the reaper from confirming an
/// absent pod while a bounded request is still being delivered to Kubernetes.
pub(crate) fn creation(db: &mut Client, span: Uuid, uid: Option<String>) -> Result<(), ApiError> {
    let updated = match uid {
        None => db.execute("UPDATE compute_groups SET create_until=clock_timestamp()+interval '30 seconds' WHERE active_span=$1 AND fenced_at IS NULL AND expires_at>clock_timestamp() AND pod_uid IS NULL", &[&span.to_string()]),
        Some(uid) => db.execute("UPDATE compute_groups SET create_until=NULL,pod_uid=$2 WHERE active_span=$1 AND (pod_uid IS NULL OR pod_uid=$2)", &[&span.to_string(),&uid]),
    }.map_err(db_error)?;
    if updated != 1 {
        return Err(unavailable());
    }
    Ok(())
}

/// Fencing is durable before issuing DELETE. The UID precondition on deletion
/// protects a replacement object with the same name.
pub(crate) fn retiring(
    db: &mut Client,
    pod: &str,
) -> Result<Option<(Option<String>, bool)>, ApiError> {
    db.query_opt("UPDATE compute_groups SET fenced_at=COALESCE(fenced_at,clock_timestamp()) WHERE pod_name=$1 RETURNING pod_uid,create_until IS NULL OR create_until<=clock_timestamp()", &[&pod])
        .map(|row|row.map(|r|(r.get(0),r.get(1)))).map_err(db_error)
}

pub(crate) fn opened(
    db: &mut impl GenericClient,
    span: Uuid,
    session: Uuid,
) -> Result<(), ApiError> {
    let updated = db.execute("UPDATE compute_groups SET active_session=$2 WHERE active_span=$1 AND fenced_at IS NULL AND expires_at>clock_timestamp()", &[&span.to_string(),&session.to_string()]).map_err(db_error)?;
    if updated == 0 {
        return Err(unavailable());
    }
    db.execute("UPDATE compute_group_members SET session_id=$2,opened_at=clock_timestamp() WHERE open_span_id=$1", &[&span.to_string(),&session.to_string()]).map_err(db_error)?;
    Ok(())
}

pub(crate) fn closed(db: &mut Client, session: Uuid) -> Result<bool, ApiError> {
    let mut tx = db.transaction().map_err(db_error)?;
    let id = session.to_string();
    let member = tx.execute("UPDATE compute_group_members SET closed_at=COALESCE(closed_at,clock_timestamp()) WHERE session_id=$1", &[&id]).map_err(db_error)?;
    if member != 0 {
        tx.execute("UPDATE compute_groups SET active_session=NULL,active_span=NULL,idle_until=clock_timestamp()+interval '60 seconds' WHERE active_session=$1",&[&id]).map_err(db_error)?;
    }
    tx.commit().map_err(db_error)?;
    Ok(member != 0)
}

pub(crate) fn fence_open(db: &mut Client, span: Uuid) -> Result<(), ApiError> {
    db.execute("UPDATE compute_groups SET fenced_at=COALESCE(fenced_at,clock_timestamp()) WHERE active_span=$1", &[&span.to_string()]).map_err(db_error)?;
    Ok(())
}

pub(crate) fn expired(db: &mut Client) -> Result<Vec<String>, ApiError> {
    db.execute("UPDATE compute_groups SET fenced_at=clock_timestamp() WHERE fenced_at IS NULL AND LEAST(expires_at,idle_until)<=clock_timestamp()", &[]).map_err(db_error)?;
    db.query("SELECT g.pod_name FROM compute_groups g JOIN compute_history h ON h.pod_name=g.pod_name WHERE g.fenced_at IS NOT NULL AND h.ended_at IS NULL ORDER BY g.fenced_at LIMIT 64", &[]).map_err(db_error).map(|rows|rows.into_iter().map(|r|r.get(0)).collect())
}

pub(crate) fn live_session(db: &mut Client, session: Uuid) -> Result<bool, ApiError> {
    db.query_one("SELECT EXISTS(SELECT 1 FROM compute_groups WHERE active_session=$1 AND fenced_at IS NULL AND expires_at>clock_timestamp())",&[&session.to_string()]).map(|row|row.get(0)).map_err(db_error)
}

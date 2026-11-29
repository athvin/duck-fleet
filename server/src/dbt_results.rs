//! Final dbt verdicts belong to the authenticated execution and expire with its history.
use crate::{
    ApiError,
    authz::{self, Action},
    credentials::Identity,
    failure,
};
use postgres::Client;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Report {
    invocation_id: Uuid,
    results: Vec<Node>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Node {
    model_id: String,
    model_run_id: Uuid,
    status: Status,
    failures: Option<i64>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Success,
    Pass,
    Warn,
    Fail,
    Error,
    Skipped,
    PartialSuccess,
    #[serde(rename = "runtime error")]
    RuntimeError,
}

fn unavailable(_: postgres::Error) -> ApiError {
    ApiError::new(failure::UNAVAILABLE, "dbt result storage unavailable")
}

impl Report {
    pub(crate) fn store(&self, db: &mut Client, identity: &Identity) -> Result<i64, ApiError> {
        let mut seen = BTreeSet::new();
        if !(1..=100).contains(&self.results.len())
            || self.results.iter().any(|r| {
                r.model_id.is_empty()
                    || r.model_id.len() > 512
                    || r.model_id.chars().any(char::is_control)
                    || r.failures.is_some_and(|n| n < 0)
                    || !seen.insert(r.model_run_id)
            })
        {
            return Err(ApiError::bad(
                "expected up to 100 distinct dbt node executions with valid labels and nonnegative failure counts",
            ));
        }
        let mut tx = db.transaction().map_err(unavailable)?;
        authz::bounded(&mut tx).map_err(|_| ApiError::internal())?;
        authz::lock_actor_in(&mut tx, identity)?;
        let access = authz::resolve_in(&mut tx, identity)?;
        let actor = &access.actor;
        if let Err(error) = authz::require_in(
            &mut tx,
            &access,
            Action::QueryExecute,
            actor.principal_id.as_deref(),
        ) {
            tx.commit().map_err(unavailable)?;
            return Err(error);
        }
        let entries = serde_json::to_string(&self.results).map_err(|_| ApiError::internal())?;
        // Lock retained members in a consistent order across concurrent replays. An
        // immutable verdict is accepted once. A conflicting batch rolls back in full.
        let row = tx.query_one("WITH submitted AS (
            SELECT * FROM jsonb_to_recordset($5::text::jsonb) r(model_id text,model_run_id text,status text,failures bigint)
        ), members AS MATERIALIZED (
            SELECT h.query_id,h.dbt_status AS prior,h.dbt_failures AS prior_failures,r.*
            FROM submitted r JOIN query_history h ON h.context::jsonb ->> 'model_run_id' = r.model_run_id
            WHERE h.namespace_id=$1 AND h.owner_principal_id IS NOT DISTINCT FROM $2 AND h.principal=$3
            AND h.context::jsonb #>> '{dbt,invocation_id}'=$4 AND h.context::jsonb #>> '{dbt,node_id}'=r.model_id
            ORDER BY h.history_id FOR UPDATE OF h
        ), applied AS (
            UPDATE query_history h SET dbt_status=m.status,dbt_failures=m.failures
            FROM members m WHERE h.query_id=m.query_id AND m.prior IS NULL RETURNING h.query_id
        ) SELECT count(DISTINCT model_run_id),COALESCE(bool_or(prior IS NOT NULL AND
            (prior<>status OR prior_failures IS DISTINCT FROM failures)),false) FROM members",
            &[&actor.namespace_id,&actor.principal_id,&actor.principal,&self.invocation_id.to_string(),&entries]
        ).map_err(unavailable)?;
        if row.get::<_, bool>(1) {
            return Err(ApiError::bad(
                "a different final dbt result already exists for this execution",
            ));
        }
        let matched = row.get(0);
        tx.commit().map_err(unavailable)?;
        Ok(matched)
    }
}

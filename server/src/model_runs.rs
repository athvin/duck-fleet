//! Read node executions from the same retained, owner-scoped statement records as history.
use super::*;

struct Members {
    from: String,
    owner: String,
    sql_visible: String,
    bounds: String,
    namespace: usize,
}

impl AuthorizedSource {
    fn model_run_members(&self, bindings: &mut Bindings) -> Members {
        let (privacy, ns) = self.privacy(bindings, Relation::History, "h");
        let SourceBounds::TimeRange { from, until } = self.bounds else {
            unreachable!("model runs require a validated time window")
        };
        let lo = bindings.push(BindValue::Timestamp(from)).index();
        let hi = bindings.push(BindValue::Timestamp(until)).index();
        // Find possible executions using the history time index, then read the complete
        // retained execution by the model-run expression index. A time bound must not
        // split a node at midnight. Apply ownership again on these member rows.
        let run = "(h.context::jsonb ->> 'model_run_id')";
        let candidates = format!(
            "(SELECT DISTINCT {run} AS run_id FROM {} WHERE {} AND h.accepted_at >= ${lo}
              AND h.accepted_at < ${hi} AND octet_length({run}) BETWEEN 1 AND 512)",
            privacy.from, privacy.visible
        );
        let from = format!(
            "{} JOIN {candidates} candidates ON candidates.run_id={run} AND {}
             AND octet_length(h.context::jsonb #>> '{{dbt,node_id}}') BETWEEN 1 AND 512
             AND octet_length(h.context::jsonb #>> '{{dbt,invocation_id}}') BETWEEN 1 AND 512",
            privacy.from, privacy.visible
        );
        Members {
            from,
            owner: privacy.owner,
            sql_visible: privacy.sql_visible,
            bounds: format!("b.started_at>=${lo} AND b.started_at<${hi}"),
            namespace: ns,
        }
    }

    pub(super) fn model_runs_probe(&self, max_rows: u32, mut bindings: Bindings) -> BoundSql {
        let members = self.model_run_members(&mut bindings);
        let mut sizes = Vec::new();
        for id in self.uses.projected.union(&self.uses.evaluated) {
            use ColumnId::*;
            let field = match id {
                ModelRunId => "h.context::jsonb ->> 'model_run_id'",
                ModelId => "h.context::jsonb #>> '{dbt,node_id}'",
                InvocationId => "h.context::jsonb #>> '{dbt,invocation_id}'",
                OwnerPrincipalName => "h.principal",
                OwnerPrincipalId => &members.owner,
                NamespaceId => "h.namespace_id",
                Tags => "h.tags::text",
                Status => "h.status",
                DbtStatus => "COALESCE(h.dbt_status,'unknown')",
                FailureKind => "h.failure_kind",
                SelectedMode => "d.selected_mode",
                SelectedPool => "d.selected_pool",
                _ => continue,
            };
            let bytes = format!("COALESCE(octet_length({field}),0)::bigint");
            sizes.push(if id.definition().sensitivity == Sensitivity::Sql {
                format!("CASE WHEN {} THEN {bytes} ELSE 0 END", members.sql_visible)
            } else {
                bytes
            });
        }
        // Bound underlying statements and selected payload before aggregation, including
        // full runs crossing the end of the window. The caller never returns a partial run.
        let dimensions = if [ColumnId::SelectedMode, ColumnId::SelectedPool]
            .iter()
            .any(|id| self.uses.projected.contains(id) || self.uses.evaluated.contains(id))
        {
            history_enrichment(
                Some(&self.schema),
                "h",
                "d",
                members.namespace,
                &members.owner,
            )
        } else {
            String::new()
        };
        let bytes = if sizes.is_empty() {
            "0::bigint".into()
        } else {
            sizes.join("+")
        };
        BoundSql::new(
            format!(
                "SELECT COUNT(*)::bigint AS eligible_rows,
            COALESCE(SUM(bytes),0)::bigint AS selected_payload_bytes FROM
            (SELECT {bytes} AS bytes FROM {} {dimensions} LIMIT {}) eligible",
                members.from,
                u64::from(max_rows) + 1
            ),
            bindings,
        )
    }

    pub(super) fn model_runs_base(&self, bindings: &mut Bindings) -> RenderSource {
        let members = self.model_run_members(bindings);
        let enrichment = history_enrichment(
            Some(&self.schema),
            "h",
            "d",
            members.namespace,
            &members.owner,
        );
        let needs_wait = self
            .uses
            .projected
            .union(&self.uses.evaluated)
            .any(|id| SESSION_WAITS.contains(id));
        let wait = if needs_wait {
            pod_wait_join(Some(&self.schema), "h", members.namespace, &members.owner)
        } else {
            " LEFT JOIN (SELECT NULL::bigint AS session_pod_ready_wait_ms, NULL::bigint AS session_capacity_wait_ms, NULL::bigint AS session_pod_startup_ms) pw ON TRUE".into()
        };
        let source = format!(
            include_str!("model_runs.sql"),
            members = members.from,
            owner = members.owner,
            sql_visible = members.sql_visible,
            enrichment = enrichment,
            wait = wait
        );
        RenderSource {
            from: format!("({source}) b"),
            predicate: members.bounds,
            owner: "b.owner_principal_id".into(),
            sql_visible: "b.sql_visible".into(),
            profile_visible: "false".into(),
        }
    }
}

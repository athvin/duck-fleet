//! dbt's recorded blocking-thread waits during the fan-out. These spans start
//! after its reporting threshold and can overlap when operations share a node.
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::BufRead;

#[derive(Default)]
pub(super) struct Node {
    run: Option<(i64, i64)>,
    waits: Vec<(i64, i64)>,
}

pub(super) fn read(reader: impl BufRead, invocation: &str) -> Result<BTreeMap<String, Node>> {
    let trace_id = uuid::Uuid::parse_str(invocation)?.simple().to_string();
    let mut nodes = BTreeMap::<String, Node>::new();
    for line in reader.lines() {
        let record: Value = serde_json::from_str(&line?)?;
        if record["record_type"] != "SpanEnd" || record["trace_id"] != trace_id {
            continue;
        }
        let attributes = &record["attributes"];
        let is_run = record["event_type"] == "v1.public.events.fusion.node.NodeEvaluated"
            && attributes["phase"] == "EXECUTION_PHASE_RUN";
        if !is_run && record["event_type"] != "v1.public.events.fusion.process.ThreadPoolWait" {
            continue;
        }
        // A wait on an invocation-wide operation has no model attribution.
        let Some(model) = attributes["unique_id"].as_str() else {
            continue;
        };
        let timestamp = |key: &str| -> Result<i64> {
            Ok(record[key]
                .as_str()
                .context("dbt span timestamp")?
                .parse()?)
        };
        let interval = (
            timestamp("start_time_unix_nano")?,
            timestamp("end_time_unix_nano")?,
        );
        ensure!(interval.0 <= interval.1, "reversed dbt span for {model}");
        let node = nodes.entry(model.to_owned()).or_default();
        if is_run {
            ensure!(
                node.run.replace(interval).is_none(),
                "duplicate dbt run span for {model}"
            );
        } else {
            node.waits.push(interval);
        }
    }
    Ok(nodes)
}

impl Node {
    // The reported dbt interval uses its own clock. The subdivision at the
    // gateway pod request uses both hosts' UTC timestamps, as does the existing
    // pre-request interval. Count their overlap once.
    pub(super) fn report(&self, begin: i64, end: i64, requested: i64) -> Result<Value> {
        let (run_start, run_end) = self
            .run
            .context("missing dbt run span for the fan-out model")?;
        let start = begin.max(run_start);
        let finish = end.min(run_end);
        ensure!(
            start <= finish,
            "dbt run span did not overlap the reported execution envelope"
        );
        let mut intervals: Vec<_> = self
            .waits
            .iter()
            .map(|&(a, b)| (a.max(start), b.min(finish)))
            .filter(|&(a, b)| a < b)
            .collect();
        intervals.sort_unstable();
        let mut through = start;
        let mut total = 0;
        let mut before_request = 0;
        for &(a, b) in &intervals {
            let a = a.max(through);
            total += (b - a).max(0);
            before_request += (b.min(requested) - a).max(0);
            through = through.max(b);
        }
        let intervals_ms: Vec<_> = intervals
            .into_iter()
            .map(|(a, b)| [(a - begin) / 1_000_000, (b - begin) / 1_000_000])
            .collect();
        Ok(json!({
            "recorded_intervals_ms_from_dbt_start": intervals_ms,
            "recorded_ms_in_execute": total / 1_000_000,
            "recorded_ms_before_pod_request": before_request / 1_000_000
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overlapping_waits_are_counted_once_and_clipped_at_the_pod_request() {
        let ms = 1_000_000;
        let node = Node {
            run: Some((10 * ms, 90 * ms)),
            waits: vec![(60 * ms, 100 * ms), (0, 35 * ms), (25 * ms, 50 * ms)],
        };
        let report = node.report(0, 100 * ms, 65 * ms).unwrap();
        assert_eq!(report["recorded_ms_in_execute"], 70);
        assert_eq!(report["recorded_ms_before_pod_request"], 45);
        assert_eq!(
            report["recorded_intervals_ms_from_dbt_start"],
            json!([[10, 35], [25, 50], [60, 90]])
        );
    }
}

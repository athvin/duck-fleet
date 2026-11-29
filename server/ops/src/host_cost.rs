//! Allocate observed host capacity once over each interval between placement changes.
use anyhow::{Context, Result, ensure};
use chrono::DateTime;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Window {
    from: String,
    until: String,
}

fn instant(s: &str) -> Result<i64> {
    Ok(DateTime::parse_from_rfc3339(s)
        .with_context(|| format!("invalid offset-bearing timestamp {s:?}"))?
        .timestamp_micros())
}

impl Window {
    fn times(&self) -> Result<(i64, i64)> {
        let range = (instant(&self.from)?, instant(&self.until)?);
        ensure!(range.1 > range.0, "empty or reversed time interval");
        Ok(range)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Host {
    id: String,
    host_type: String,
    window: Window,
    cpu: f64,
    memory_bytes: u64,
    hourly_micros: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    Succeeded,
    Failed,
    Unfinished,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Placement {
    attempt: String,
    workload: Option<String>,
    host: Option<String>,
    window: Window,
    cpu: f64,
    memory_bytes: u64,
    outcome: Outcome,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reference {
    source: String,
    window: Window,
    cost_boundary: String,
    currency: Option<String>,
    host_minutes_by_type: Option<BTreeMap<String, f64>>,
    finalized_charge_micros: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    window: Window,
    cost_boundary: String,
    host_source: String,
    placement_source: String,
    host_coverage_complete: bool,
    placement_coverage_complete: bool,
    currency: Option<String>,
    price_source: Option<String>,
    hosts: Vec<Host>,
    placements: Vec<Placement>,
    reference: Option<Reference>,
}

#[derive(Default)]
struct Allocation {
    cpu_seconds: f64,
    gib_seconds: f64,
    known_micros: f64,
    missing_price: bool,
}

impl Allocation {
    fn add(&mut self, cpu: f64, gib: f64, fraction: f64, seconds: f64, rate: Option<u64>) {
        self.cpu_seconds += cpu * seconds;
        self.gib_seconds += gib * seconds;
        if fraction > 0.0 {
            if let Some(rate) = rate {
                self.known_micros += rate as f64 * seconds / 3600.0 * fraction;
            } else {
                self.missing_price = true;
            }
        }
    }
    fn json(&self) -> Value {
        json!({"cpu_seconds":self.cpu_seconds, "gib_seconds":self.gib_seconds,
            "known_cost_micros":self.known_micros, "cost_micros":(!self.missing_price).then_some(self.known_micros)})
    }
}

#[derive(Default)]
struct Work {
    capacity: Allocation,
    failed_capacity: Allocation,
    succeeded: usize,
    failed: usize,
}

struct Observation<'a> {
    p: &'a Placement,
    from: i64,
    until: i64,
    matched_micros: i64,
}

#[derive(Default)]
struct Report {
    total: Allocation,
    idle: Allocation,
    unattributed: Allocation,
    work: BTreeMap<String, Work>,
    minutes: BTreeMap<String, f64>,
    over_cpu: f64,
    over_gib: f64,
}

const GIB: f64 = 1_073_741_824.0;

impl Report {
    fn host(
        &mut self,
        h: &Host,
        from: i64,
        until: i64,
        placements: &mut [Observation<'_>],
        complete: bool,
    ) {
        let mut changes =
            BTreeMap::<i64, Vec<(usize, bool)>>::from([(from, vec![]), (until, vec![])]);
        for (i, o) in placements.iter_mut().enumerate() {
            if o.p.host.as_deref() != Some(&h.id) {
                continue;
            }
            let (start, end) = (o.from.max(from), o.until.min(until));
            if end > start {
                o.matched_micros += end - start;
                changes.entry(start).or_default().push((i, true));
                changes.entry(end).or_default().push((i, false));
            }
        }
        let mut active = BTreeSet::<usize>::new();
        let mut start = from;
        let (cpu, gib) = (h.cpu, h.memory_bytes as f64 / GIB);
        for (end, events) in changes {
            let seconds = (end - start) as f64 / 1e6;
            let demand_cpu: f64 = active.iter().map(|&i| placements[i].p.cpu).sum();
            let demand_gib: f64 = active
                .iter()
                .map(|&i| placements[i].p.memory_bytes as f64 / GIB)
                .sum();
            self.over_cpu += (demand_cpu - cpu).max(0.0) * seconds;
            self.over_gib += (demand_gib - gib).max(0.0) * seconds;
            for &i in &active {
                let p = placements[i].p;
                let cpu_share = p.cpu / cpu.max(demand_cpu);
                let mem_share = (p.memory_bytes as f64 / GIB) / gib.max(demand_gib);
                let allocation = match &p.workload {
                    Some(workload) => {
                        let work = self.work.entry(workload.clone()).or_default();
                        if matches!(p.outcome, Outcome::Failed) {
                            work.failed_capacity.add(
                                cpu * cpu_share,
                                gib * mem_share,
                                (cpu_share + mem_share) / 2.0,
                                seconds,
                                h.hourly_micros,
                            );
                        }
                        &mut work.capacity
                    }
                    None => &mut self.unattributed,
                };
                allocation.add(
                    cpu * cpu_share,
                    gib * mem_share,
                    (cpu_share + mem_share) / 2.0,
                    seconds,
                    h.hourly_micros,
                );
            }
            let free_cpu = (cpu - demand_cpu).max(0.0);
            let free_gib = (gib - demand_gib).max(0.0);
            let free = if complete {
                &mut self.idle
            } else {
                &mut self.unattributed
            };
            free.add(
                free_cpu,
                free_gib,
                (free_cpu / cpu + free_gib / gib) / 2.0,
                seconds,
                h.hourly_micros,
            );
            self.total.add(cpu, gib, 1.0, seconds, h.hourly_micros);
            *self.minutes.entry(h.host_type.clone()).or_default() += seconds / 60.0;
            for (i, begin) in events {
                if begin {
                    active.insert(i);
                } else {
                    active.remove(&i);
                }
            }
            start = end;
        }
    }
}

// A zero reference agrees only with a zero observation. Keep an undefined
// percentage null instead of turning a discrepancy into an infinite JSON number.
fn compare(measured: f64, expected: f64) -> Value {
    let fraction = (expected > 0.0).then(|| (measured - expected).abs() / expected);
    json!({"observed":measured,"reference":expected,"difference":measured-expected,
        "percent_difference":fraction.map(|v|v*100.0),
        "within_five_percent":fraction.map_or(measured==expected,|v|v<=0.05)})
}

fn report(input: Input) -> Result<Value> {
    let window = input.window.times()?;
    ensure!(
        !input.cost_boundary.trim().is_empty()
            && !input.host_source.trim().is_empty()
            && !input.placement_source.trim().is_empty(),
        "name the cost boundary and observation sources"
    );
    if let Some(currency) = &input.currency {
        ensure!(
            currency.len() == 3 && currency.bytes().all(|c| c.is_ascii_uppercase()),
            "currency must be a three-letter code"
        );
    }
    let mut state = Report::default();
    let mut ids = BTreeSet::new();
    let mut placements = vec![];
    for p in &input.placements {
        ensure!(
            !p.attempt.trim().is_empty() && ids.insert(&p.attempt),
            "duplicate or empty attempt ID {}",
            p.attempt
        );
        ensure!(
            p.workload.as_ref().is_none_or(|s| !s.trim().is_empty())
                && p.host.as_ref().is_none_or(|s| !s.trim().is_empty())
                && p.cpu.is_finite()
                && p.cpu >= 0.0,
            "invalid placement for {}",
            p.attempt
        );
        let (from, until) = p.window.times()?;
        if until <= window.0 || from >= window.1 {
            continue;
        }
        if let Some(id) = &p.workload {
            let w = state.work.entry(id.clone()).or_default();
            if until <= window.1 {
                match p.outcome {
                    Outcome::Succeeded => w.succeeded += 1,
                    Outcome::Failed => w.failed += 1,
                    Outcome::Unfinished => (),
                }
            }
        }
        placements.push(Observation {
            p,
            from: from.max(window.0),
            until: until.min(window.1),
            matched_micros: 0,
        });
    }
    let mut intervals = BTreeMap::<&str, Vec<(i64, i64)>>::new();
    for h in &input.hosts {
        ensure!(
            h.cpu.is_finite()
                && h.cpu > 0.0
                && h.memory_bytes > 0
                && !h.id.trim().is_empty()
                && !h.host_type.trim().is_empty(),
            "invalid host capacity or identity"
        );
        if h.hourly_micros.is_some() {
            ensure!(
                input.currency.is_some()
                    && input
                        .price_source
                        .as_ref()
                        .is_some_and(|s| !s.trim().is_empty()),
                "priced hosts require currency and price_source"
            );
        }
        let (from, until) = h.window.times()?;
        let (from, until) = (from.max(window.0), until.min(window.1));
        if until <= from {
            continue;
        }
        intervals.entry(&h.id).or_default().push((from, until));
        state.host(
            h,
            from,
            until,
            &mut placements,
            input.placement_coverage_complete,
        );
    }
    for (id, ranges) in &mut intervals {
        ranges.sort();
        ensure!(
            ranges.windows(2).all(|r| r[0].1 <= r[1].0),
            "overlapping observations for host {id}"
        );
    }
    let mut unmatched = vec![];
    let mut requested_cpu_seconds = 0.0;
    let mut matched_cpu_seconds = 0.0;
    for obs in &placements {
        let cpu = obs.p.cpu;
        let seconds = (obs.until - obs.from) as f64 / 1e6;
        let matched = obs.matched_micros as f64 / 1e6;
        requested_cpu_seconds += seconds * cpu;
        matched_cpu_seconds += matched * cpu;
        if obs.matched_micros < obs.until - obs.from {
            let missing = seconds - matched;
            unmatched.push(json!({"attempt":obs.p.attempt,"seconds":missing,
                "requested_cpu_seconds":missing*cpu,
                "requested_gib_seconds":missing*obs.p.memory_bytes as f64/GIB}));
            if let Some(id) = &obs.p.workload {
                let work = state.work.get_mut(id).expect("observed workload");
                work.capacity.missing_price = true;
                if matches!(obs.p.outcome, Outcome::Failed) {
                    work.failed_capacity.missing_price = true;
                }
            }
        }
    }
    let complete = input.host_coverage_complete && unmatched.is_empty();
    let priced = complete && !state.total.missing_price && input.currency.is_some();
    let completions: usize = state.work.values().map(|w| w.succeeded).sum();
    let mut validation = Value::Null;
    let mut reconciled = false;
    if let Some(r) = &input.reference {
        ensure!(
            r.window.times()? == window
                && r.cost_boundary == input.cost_boundary
                && !r.source.trim().is_empty(),
            "reference requires the same window, cost boundary and an independent source"
        );
        let mut time = BTreeMap::new();
        if let Some(reference) = &r.host_minutes_by_type {
            for ty in reference
                .keys()
                .chain(state.minutes.keys())
                .collect::<BTreeSet<_>>()
            {
                let expected = reference.get(ty).copied().unwrap_or(0.0);
                ensure!(
                    expected.is_finite() && expected >= 0.0,
                    "invalid reference host minutes"
                );
                time.insert(
                    ty,
                    compare(state.minutes.get(ty).copied().unwrap_or(0.0), expected),
                );
            }
        }
        let charge = if let Some(expected) = r.finalized_charge_micros {
            ensure!(
                r.currency.is_some() && r.currency == input.currency,
                "billing reference currency mismatch"
            );
            priced.then(|| compare(state.total.known_micros, expected as f64))
        } else {
            None
        };
        let host_gate = complete
            && r.host_minutes_by_type.is_some()
            && time.values().all(|v| v["within_five_percent"] == true);
        reconciled = host_gate
            && charge
                .as_ref()
                .is_some_and(|v| v["within_five_percent"] == true);
        validation = json!({"source":r.source,"host_minutes":time,"host_gate_passed":host_gate,"finalized_charge_micros":r.finalized_charge_micros,"charge_comparison":charge});
    }
    let mut workloads = BTreeMap::new();
    for (id, w) in &state.work {
        let cost_per_success =
            (w.succeeded > 0 && !w.capacity.missing_price && input.currency.is_some())
                .then(|| w.capacity.known_micros / w.succeeded as f64);
        workloads.insert(
            id,
            json!({
                "capacity":w.capacity.json(),
                "failed_attempt_capacity":w.failed_capacity.json(),
                "successful_attempts":w.succeeded,
                "failed_attempts":w.failed,
                "allocated_cost_per_success_micros":cost_per_success
            }),
        );
    }
    Ok(json!({
        "window": {"from":input.window.from,"until":input.window.until},
        "cost_boundary":input.cost_boundary,
        "currency":input.currency,
        "price_source":input.price_source,
        "host_source":input.host_source,
        "placement_source":input.placement_source,
        "host_coverage_complete":input.host_coverage_complete,
        "placement_coverage_complete":input.placement_coverage_complete,
        "matched_requested_cpu_fraction":(requested_cpu_seconds>0.0).then(||matched_cpu_seconds/requested_cpu_seconds),
        "unmatched_placements":unmatched,
        "host_minutes_by_type":state.minutes,
        "observed_host_capacity":state.total.json(),
        "window_cost_micros":priced.then_some(state.total.known_micros),
        "idle":state.idle.json(),
        "unattributed":state.unattributed.json(),
        "oversubscribed_cpu_seconds":state.over_cpu,
        "oversubscribed_gib_seconds":state.over_gib,
        "workloads":workloads,
        "successful_attempts":completions,
        "cost_per_observed_success_micros":(priced && completions>0).then(||state.total.known_micros/completions as f64),
        "window_cost_per_success_micros":(priced && input.placement_coverage_complete && completions>0)
            .then(||state.total.known_micros/completions as f64),
        "reference":validation,
        "reconciled_charge":reconciled
    }))
}

pub fn run(args: Vec<String>) -> Result<()> {
    let [input] = args.as_slice() else {
        anyhow::bail!("usage: report-host-cost observations.json");
    };
    let input = serde_json::from_reader(std::io::BufReader::new(std::fs::File::open(input)?))?;
    println!("{}", serde_json::to_string_pretty(&report(input)?)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Value {
        let window = json!({"from":"2026-01-01T00:00:00Z","until":"2026-01-01T01:00:00Z"});
        let host = json!({"id":"a","host_type":"test","cpu":2,"memory_bytes":2_u64<<30,"hourly_micros":1000,"window":window});
        let small = json!({"attempt":"first","workload":"batch","host":"a","cpu":1,"memory_bytes":1_u64<<30,"window":window,"outcome":"succeeded"});
        let retry = json!({"attempt":"retry","workload":"batch","host":"a","cpu":1,"memory_bytes":1_u64<<30,
            "window":{"from":"2026-01-01T00:00:00Z","until":"2026-01-01T00:30:00Z"},"outcome":"failed"});
        json!({"window":window,"cost_boundary":"compute","currency":"USD","host_source":"inventory","placement_source":"scheduler",
            "host_coverage_complete":true,"placement_coverage_complete":true,"price_source":"operator estimate",
            "hosts":[host],"placements":[small,retry],"reference":{"source":"independent bill and uptime","window":window,
                "cost_boundary":"compute","currency":"USD","host_minutes_by_type":{"test":60},"finalized_charge_micros":1000}})
    }
    fn calculate(input: Value) -> Result<Value> {
        report(serde_json::from_value(input)?)
    }

    #[test]
    fn sharing_idle_and_failures_reconcile() {
        let actual = calculate(sample()).unwrap();
        assert_eq!(actual["window_cost_micros"], 1000.0);
        assert_eq!(
            actual["workloads"]["batch"]["allocated_cost_per_success_micros"],
            750.0
        );
        assert_eq!(
            actual["workloads"]["batch"]["failed_attempt_capacity"]["cost_micros"],
            250.0
        );
        assert_eq!(actual["idle"]["cost_micros"], 250.0);
        assert_eq!(actual["window_cost_per_success_micros"], 1000.0);
        assert_eq!(actual["reconciled_charge"], true);
    }

    #[test]
    fn incomplete_coverage_and_prices_remain_unknown() {
        let mut input = sample();
        input["placements"][0]["host"] = json!("unknown");
        input["hosts"][0]["hourly_micros"] = Value::Null;
        input["placement_coverage_complete"] = json!(false);
        let actual = calculate(input).unwrap();
        assert_eq!(actual["unmatched_placements"][0]["seconds"], 3600.0);
        assert!(actual["window_cost_micros"].is_null());
        assert!(actual["workloads"]["batch"]["allocated_cost_per_success_micros"].is_null());
        assert_eq!(actual["unattributed"]["cpu_seconds"], 5400.0);
        assert_eq!(actual["reconciled_charge"], false);
    }

    #[test]
    fn partial_coverage_distinguishes_observed_and_total_successes() {
        let mut input = sample();
        input["placement_coverage_complete"] = json!(false);
        input["placements"][0]["cpu"] = json!(0.5);
        let actual = calculate(input).unwrap();
        assert_eq!(actual["cost_per_observed_success_micros"], 1000.0);
        assert!(actual["window_cost_per_success_micros"].is_null());
        assert_eq!(
            actual["workloads"]["batch"]["capacity"]["cpu_seconds"],
            3600.0
        );
    }

    #[test]
    fn overcommit_cannot_multiply_spend_and_zero_completions_keep_cost() {
        let mut input = sample();
        input["placements"][0]["cpu"] = json!(4);
        input["placements"][0]["outcome"] = json!("failed");
        let result = calculate(input).unwrap();
        assert_eq!(result["successful_attempts"], 0);
        assert!(result["window_cost_per_success_micros"].is_null());
        assert_eq!(result["window_cost_micros"], 1000.0);
        assert_eq!(
            result["workloads"]["batch"]["capacity"]["cost_micros"],
            875.0
        );
        assert_eq!(result["idle"]["cost_micros"], 125.0);
        assert_eq!(result["oversubscribed_cpu_seconds"], 9000.0);
    }
    #[test]
    fn overlapping_hosts_and_mismatched_references_are_rejected() {
        let mut input = sample();
        input["hosts"]
            .as_array_mut()
            .unwrap()
            .push(sample()["hosts"][0].clone());
        assert!(calculate(input).is_err());
        let mut input = sample();
        input["reference"]["window"]["until"] = json!("2026-01-02T00:00:00Z");
        assert!(calculate(input).is_err());
    }
}

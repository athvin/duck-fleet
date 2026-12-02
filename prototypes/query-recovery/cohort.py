"""Aggregate the frozen recovery cohort from gateway history, EC2 events and the CUR.

`export` reads one deployment's history over the operator listener. Its output contains
tenant SQL and stays local. `report` prints aggregates and identifiers only.
"""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import statistics
import sys
import urllib.error
import urllib.request

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
import opportunity  # noqa: E402

INTERRUPTION_KINDS = {"interrupted", "session_lost", "canceled", "timeout", "queue_drained",
                      "draining", "compute_unavailable"}
SIZES = {"large": 2, "xlarge": 4, "2xlarge": 8, "4xlarge": 16, "8xlarge": 32}
GIB_PER_VCPU = {"m6a": 4, "m6i": 4, "r6i": 8, "r7i": 8}
CTAS_BODY = re.compile(r"\bas\s*(\(\s*)?((with|select|from)\b.*)$", re.I | re.S)


def ts(value):
    if value is None:
        return None
    value = value.replace(" ", "T").replace("Z", "+00:00")
    if value.endswith("+00"):
        value += ":00"
    return datetime.fromisoformat(value).astimezone(timezone.utc)


def export(args):
    token = Path(args.token_file).read_text().strip()

    def call(path, body=None):
        request = urllib.request.Request(
            args.url + path, data=None if body is None else json.dumps(body).encode(),
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return json.loads(response.read())
        except urllib.error.HTTPError as error:
            raise SystemExit(f"{path}: HTTP {error.code}") from None

    queries, before = [], None
    while True:  # Keyset pages until the gateway reports no older row.
        page = call("/v1/queries?limit=500" + (f"&before={before}" if before else ""))
        queries += page["queries"]
        before = page["next_before"]
        if before is None:
            break
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "query-history.json").write_text(json.dumps({"queries": queries}))
    details = {q["query_id"]: call(f"/v1/requests/{q['query_id']}")
               for q in queries if q.get("selected_mode") == "isolated"}
    (out / "request-details.json").write_text(json.dumps(details))
    columns = ("request_id,session_id,pod_name,observation_source,model_id,requested_cpu,"
               "requested_memory_bytes,requested_at,started_at,ready_at,ended_at,node_name,"
               "instance_type,state,failure_kind")
    window = [args.from_, args.until]
    result = call("/v1/system/query", {
        "contract_version": 1, "format": "json", "parameters": window,
        "sql": f"SELECT {columns} FROM compute_history WHERE requested_at >= $1 "
               "AND requested_at < $2 ORDER BY requested_at LIMIT 10000"})
    count = call("/v1/system/query", {
        "contract_version": 1, "format": "json", "parameters": window,
        "sql": "SELECT COUNT(*) FROM compute_history WHERE requested_at >= $1 AND requested_at < $2"})
    names = [c["name"] for c in result["columns"]]
    rows = [dict(zip(names, row)) for row in result["rows"]]
    if int(count["rows"][0][0]) != len(rows):
        raise SystemExit("compute history exceeded one result page")
    (out / "compute-history.json").write_text(json.dumps(rows))
    print(json.dumps({"history_rows": len(queries), "isolated_details": len(details),
                      "compute_rows": len(rows)}))


def verdict(con, admit, sql):
    """The pinned admission verdict, then a coarse shape bucket for a rejection."""
    result = opportunity.classify(con, admit, sql)
    if result != "unsupported":
        return result, result
    statements = con.extract_statements(sql)
    if len(statements) != 1:
        return result, "multi_statement"
    kind = statements[0].type.name
    if kind != "SELECT":
        return result, "not_select:" + kind.lower()
    tree = json.loads(con.execute("SELECT json_serialize_sql(?)", [sql]).fetchone()[0])
    source = (tree["statements"][0]["node"].get("from_table") or {}).get("type") or "none"
    return result, "base_table_shape" if source == "BASE_TABLE" else "from:" + source.lower()


def ctas_body(con, admit, sql):
    """Heuristic upper bound: the admission verdict for a CTAS query body, as if unwrapped."""
    match = CTAS_BODY.search(sql)
    if not match:
        return "no_query_body"
    body = match.group(2).rstrip().rstrip(";").rstrip()
    if match.group(1) and body.endswith(")"):
        body = body[:-1]
    try:
        return verdict(con, admit, body)[1]
    except duckdb.Error:
        return "unparsed"


def spread(values):
    values = sorted(v for v in values if v is not None)
    if not values:
        return None
    p95 = values[min(len(values) - 1, round(0.95 * (len(values) - 1)))]
    return {"n": len(values), "min": values[0], "median": statistics.median(values),
            "p95": p95, "max": values[-1], "sum": sum(values)}


def pool_hosts(paths, pool):
    hosts, ends = {}, {}
    for path in paths:
        sample = json.loads(Path(path).read_text())
        if "NextToken" in sample:
            raise SystemExit(f"{path}: incomplete CloudTrail page")
        for event in sample["Events"]:
            record = json.loads(event["CloudTrailEvent"])
            items = ((record.get("responseElements") or {}).get("instancesSet") or {}).get("items", [])
            if record.get("errorCode"):
                continue
            for item in items:
                if record["eventName"] == "TerminateInstances":
                    ends.setdefault(item["instanceId"], (ts(record["eventTime"]),
                                                         record["userIdentity"].get("arn")))
                    continue
                tags = {t["key"]: t["value"] for t in (item.get("tagSet") or {}).get("items", [])}
                if tags.get("eks:kubernetes-node-pool-name") == pool:
                    family, size = item["instanceType"].split(".")
                    hosts[item["instanceId"]] = {
                        "type": item["instanceType"], "az": item["placement"]["availabilityZone"],
                        "cluster": tags.get("eks:eks-cluster-name"), "launch": ts(record["eventTime"]),
                        "cpu": SIZES[size], "gib": SIZES[size] * GIB_PER_VCPU[family]}
    for host_id, host in hosts.items():
        host["terminate"], host["terminated_by"] = ends.get(host_id, (None, None))
    return hosts


def cur_lines(cur, ids):
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    rows = con.execute("""
        SELECT line_item_resource_id, line_item_usage_type, line_item_usage_start_date,
               line_item_usage_amount, line_item_unblended_rate, line_item_unblended_cost,
               pricing_public_on_demand_cost, bill_invoice_id
        FROM read_parquet(?) WHERE line_item_line_item_type = 'Usage'
          AND list_contains(?, line_item_resource_id)""", [str(cur), sorted(ids)]).fetchall()
    return [dict(host=r[0], kind="ec2" if "BoxUsage" in r[1] else "auto_mode" if "EKS-Auto" in r[1]
                 else "other", hour=r[2].replace(tzinfo=timezone.utc), usage=r[3], rate=float(r[4] or 0),
                 micros=r[5] * 1e6, public_micros=r[6] * 1e6, invoice=r[7]) for r in rows]


def overlap(a0, a1, b0, b1):
    return max(0.0, (min(a1, b1) - max(a0, b0)).total_seconds())


def apportion(lines, hosts, host_id, start, end):
    """Each hourly line spread evenly over the part of its hour the instance existed."""
    host, out = hosts[host_id], Counter()
    for line in lines:
        if line["host"] != host_id or line["kind"] == "other":
            continue
        hour_end = line["hour"] + timedelta(hours=1)
        billed = (max(line["hour"], host["launch"]), min(hour_end, host["terminate"] or hour_end))
        seconds = (billed[1] - billed[0]).total_seconds()
        if seconds > 0:
            out[line["kind"]] += line["micros"] * overlap(start, end, *billed) / seconds
    return {k: round(v, 2) for k, v in out.items()}


def admission_evidence(verdicts):
    """Historical SQL can rule a shape out; a shape match still needs the original binding."""
    if not verdicts:
        return "no_observed_statements"
    if "needs_snapshot_types" in verdicts:
        return "needs_snapshot_types"
    return "unsupported" if verdicts == {"unsupported"} else "unknown"


def warehouse_submissions(queries, details, outcome):
    kinds = Counter()
    jobs = defaultdict(set)
    missing_logical_id = 0
    for row in queries:
        request_id = row["query_id"]
        detail = details.get(request_id, {})
        if detail.get("request_id") != request_id:
            detail = {}
        kind = detail.get("work_kind") or "unknown"
        kinds[kind] += 1
        if kind == "job":
            logical_id = detail.get("logical_request_id")
            if logical_id:
                jobs[logical_id].add(outcome[request_id])
            else:
                missing_logical_id += 1
    return {
        "attempts_by_work_kind": kinds,
        "job_attempts_without_logical_id": missing_logical_id,
        "observed_logical_jobs": len(jobs),
        "logical_jobs_by_admission_evidence": Counter(admission_evidence(v) for v in jobs.values()),
    }


def report(args):
    admit = opportunity.load_admission(args.checkpoint)
    start, end = ts(args.from_), ts(args.until)
    sample = Path(args.sample)
    queries = json.loads((sample / "query-history.json").read_text())["queries"]
    details = json.loads((sample / "request-details.json").read_text())
    pods = json.loads((sample / "compute-history.json").read_text())
    queries = [q for q in queries if start <= ts(q["accepted_at"]) < end]
    ids = sorted(q["history_id"] for q in queries)
    con = duckdb.connect()
    shapes, ctas, outcome = Counter(), Counter(), {}
    for q in queries:
        sql = q["sql"] if q["sql_status"] == "available" else None
        result, shape = verdict(con, admit, sql) if sql else ("unavailable", "sql_unavailable")
        outcome[q["query_id"]] = result
        shapes[(q["selected_mode"], q["status"], shape)] += 1
        if shape == "not_select:create":
            ctas[(q["selected_mode"], ctas_body(con, admit, sql))] += 1
    accepted = [ts(q["accepted_at"]) for q in queries]
    out = {
        "window": {"from": args.from_, "until": args.until, "rows": len(queries),
                   "history_ids": [ids[0], ids[-1]] if ids else None,
                   "contiguous_ids": ids == list(range(ids[0], ids[-1] + 1)) if ids else None,
                   "first_accepted": min(accepted).isoformat() if accepted else None,
                   "last_accepted": max(accepted).isoformat() if accepted else None,
                   "active_utc_days": len({a.date() for a in accepted})},
        "statements": {
            "by_mode_status_shape": {"/".join(k): v for k, v in sorted(shapes.items())},
            "verdicts": Counter(outcome.values()),
            "ctas_body_upper_bound": {"/".join(k): v for k, v in sorted(ctas.items())},
            "retries": sum(q.get("retry_of") is not None for q in queries),
            "interruptions": sum(q["status"] in ("canceled", "interrupted")
                                 or q.get("failure_kind") in INTERRUPTION_KINDS for q in queries),
            "failure_kinds": Counter(q["failure_kind"] for q in queries if q["failure_kind"]),
        },
    }
    isolated = [q for q in queries if q["selected_mode"] == "isolated"]
    out["warehouse_submissions"] = warehouse_submissions(isolated, details, outcome)
    by_session = defaultdict(list)
    for q in isolated:
        if q["session_id"] is not None:
            by_session[q["session_id"]].append(q)
    pods = [p for p in pods if start <= ts(p["requested_at"]) < end]
    known = {p["session_id"] for p in pods}
    out["window"]["active_utc_hours"] = len(
        {t.replace(minute=0, second=0, microsecond=0)
         for t in accepted + [ts(p["requested_at"]) for p in pods]})
    out["statements"]["isolated_profile"] = {
        "engine_ms": spread([q["elapsed_ms"] for q in isolated]),
        "rows_scanned": spread([q.get("profile_rows_scanned") for q in isolated]),
        "bytes_read": spread([q.get("bytes_read") for q in isolated]),
        "result_rows": spread([q.get("result_rows") for q in isolated])}
    hosts = pool_hosts(args.cloudtrail, args.pool) if args.cloudtrail else {}
    lines = cur_lines(args.cur, hosts) if args.cur and hosts else []
    rates = {h["type"]: line["rate"] for line in lines if line["kind"] == "ec2"
             for h in [hosts[line["host"]]]}
    allocations, allocated = [], Counter()
    for pod in pods:
        statements = by_session.get(pod["session_id"], [])
        evidence = admission_evidence({outcome[q["query_id"]] for q in statements})
        placed = pod["state"] != "failed" or pod["failure_kind"] != "not_placeable"
        p0, p1 = ts(pod["requested_at"]), ts(pod["ended_at"]) or end
        ready = ts(pod["ready_at"]) or p1
        alive = [h for h in hosts.values() if placed and h["launch"] <= p1
                 and (h["terminate"] is None or h["terminate"] >= p0)]
        # Price per requested vCPU and GiB on each candidate: half by CPU, half by memory.
        prices = {(rates[h["type"]] / 2 / h["cpu"], rates[h["type"]] / 2 / h["gib"])
                  for h in alive if h["type"] in rates}
        cpu, gib = float(pod["requested_cpu"]), int(pod["requested_memory_bytes"]) / 2**30
        # Request-to-end bounds the reservation from above; worker-ready-to-end from below.
        low = min(((p1 - ready).total_seconds() / 3600 * (c * cpu + g * gib) * 1e6
                   for c, g in prices), default=None)
        high = max(((p1 - p0).total_seconds() / 3600 * (c * cpu + g * gib) * 1e6
                    for c, g in prices), default=None)
        failed = any(q["status"] != "succeeded" for q in statements)
        allocations.append({
            "request_id": pod["request_id"], "placed": placed, "admission": evidence,
            "statements": len(statements), "failed_statements": failed,
            "wall_s": (p1 - p0).total_seconds(), "candidate_hosts": len(alive),
            "priced": low is not None, "price_points": len(prices),
        })
        for key in ("all", evidence, "failed" if failed else None):
            if key and low is not None:
                allocated[key + "_low"] += low
                allocated[key + "_high"] += high
    out["pod_allocations"] = {
        "requested": len(pods), "placed": sum(p["placed"] for p in allocations),
        "refused_before_placement": sum(not p["placed"] for p in allocations),
        "placed_without_statements": sum(p["placed"] and not p["statements"] for p in allocations),
        "sessions_missing_from_compute": len(set(by_session) - known),
        "with_failed_statement": sum(p["failed_statements"] for p in allocations),
        "by_admission_evidence": Counter(p["admission"] for p in allocations),
        "observation_sources": Counter(p["observation_source"] for p in pods),
        "recorded_node": sum(p["node_name"] is not None for p in pods),
        "wall_s": spread([p["wall_s"] for p in allocations if p["placed"]]),
        "statements_per_allocation": spread([p["statements"] for p in allocations if p["placed"]]),
        "candidate_hosts": Counter(p["candidate_hosts"] for p in allocations if p["placed"]),
        "unpriced_placed": sum(p["placed"] and not p["priced"] for p in allocations),
        "distinct_prices_per_allocation": Counter(p["price_points"] for p in allocations if p["placed"]),
        "allocated_micros": {k: round(v, 2) for k, v in sorted(allocated.items())},
        "refusals": [p["request_id"] for p in allocations if not p["placed"]],
    }
    if hosts:
        # Whole-hour lines of every pool host in the window, for the attribution denominator.
        h0 = start.replace(minute=0, second=0, microsecond=0)
        in_window = [line for line in lines if h0 <= line["hour"] < end]
        out["pool"] = {
            "hosts_launched": len(hosts), "types": Counter(h["type"] for h in hosts.values()),
            "terminated_by": Counter((h["terminated_by"] or "running").split("/")[-2:][0]
                                     for h in hosts.values()),
            "first_launch": min(h["launch"] for h in hosts.values()).isoformat(),
            "cur_hosts_in_window": len({line["host"] for line in in_window}),
            "cur_micros_in_window": {k: round(sum(x["micros"] for x in in_window if x["kind"] == k), 2)
                                     for k in ("ec2", "auto_mode", "other")},
            "unblended_equals_public_on_demand": all(
                abs(x["micros"] - x["public_micros"]) < 0.01 for x in in_window),
            "invoices": sorted({x["invoice"] or "" for x in in_window}),
        }
    reconciled = []
    for spec in args.host_window or []:
        host_id, w0, w1 = spec.split(",")
        w0, w1 = ts(w0), ts(w1)
        busy = [q for q in queries if ts(q["accepted_at"]) < w1 and ts(q["finished_at"] or q["accepted_at"]) >= w0]
        reconciled.append({
            "host": host_id, "window": [w0.isoformat(), w1.isoformat()],
            "type": hosts[host_id]["type"], "az": hosts[host_id]["az"],
            "launch": hosts[host_id]["launch"].isoformat(),
            "terminate": hosts[host_id]["terminate"] and hosts[host_id]["terminate"].isoformat(),
            "cur_lines": [{k: (v.isoformat() if isinstance(v, datetime) else v)
                           for k, v in line.items() if k not in ("host", "public_micros")}
                          for line in lines if line["host"] == host_id
                          and line["kind"] != "other" and overlap(w0, w1, line["hour"],
                                                                  line["hour"] + timedelta(hours=1))],
            "apportioned_micros": apportion(lines, hosts, host_id, w0, w1),
            "other_pool_hosts_alive": sorted(h for h, v in hosts.items() if h != host_id and
                                             v["launch"] < w1 and (v["terminate"] or w1) > w0),
            "statements_overlapping": len(busy),
            "pods_overlapping": [
                {"request_id": p["request_id"], "cpu": p["requested_cpu"], "state": p["state"],
                 "statements": len(by_session.get(p["session_id"], []))}
                for p in pods if ts(p["requested_at"]) < w1 and ts(p["ended_at"]) >= w0],
        })
    out["host_windows"] = reconciled
    print(json.dumps(out, indent=2, sort_keys=True, default=str))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    ex = sub.add_parser("export")
    ex.add_argument("--url", required=True)
    ex.add_argument("--token-file", required=True)
    ex.add_argument("--out", required=True)
    rp = sub.add_parser("report")
    rp.add_argument("checkpoint", type=Path)
    rp.add_argument("--sample", required=True)
    rp.add_argument("--cloudtrail", nargs="+", help="lookup-events JSON for Run/TerminateInstances")
    rp.add_argument("--cur", type=Path, help="CUR 2.0 Parquet for the billing period")
    rp.add_argument("--pool", default="duckfleet")
    rp.add_argument("--host-window", action="append", help="instance-id,from,until")
    for p in (ex, rp):
        p.add_argument("--from", dest="from_", default="2026-11-03T00:00:00Z")
        p.add_argument("--until", default="2026-12-01T00:00:00Z")
    args = parser.parse_args()
    if duckdb.__version__ != "2.0.1":
        raise SystemExit("use duckdb==2.0.1")
    export(args) if args.command == "export" else report(args)


if __name__ == "__main__":
    main()

"""Join real dbt client observations, caller timing and DuckFleet history for verified reads."""
from collections import defaultdict
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import tempfile
import time
import uuid

from direct import Gateway

WORKLOADS = {
    "lookup": ("select i from range(4096) t(i) where i = 42", 42),
    "aggregate": ("select sum(i)::bigint from range(1000000) t(i)", 499999500000),
}
READS = 3
MARKER = re.compile(r"DFTIMING/([\w.]+)/([0-9]+)/(begin|end)!")
QUERY_FIELDS = ("request_id session_id model_id session_sequence selected_mode selected_pool status "
                "statement_type result_rows worker_id worker_boot_id accepted_at finished_at lifecycle_ms queue_wait_ms engine_elapsed_ms "
                "session_capacity_wait_ms session_pod_startup_ms session_node_newly_added").split()
POD_FIELDS = "model_id session_id pod_name requested_at started_at ready_at ended_at state node_newly_added".split()

MATERIALIZATION = """{% materialization timed_read, default %}
  {% for n in range(var('timed_reads')) %}
    {% do log('DFTIMING/' ~ model.unique_id ~ '/' ~ n ~ '/begin!', info=true) %}
    {% set result = run_query(sql) %}
    {% do log('DFTIMING/' ~ model.unique_id ~ '/' ~ n ~ '/end!', info=true) %}
    {% if result.rows | length != 1 or result.rows[0][0] | int != config.get('meta')['expected'] %}
      {{ exceptions.raise_compiler_error('read returned an unexpected result') }}
    {% endif %}
  {% endfor %}
  {{ return({'relations': []}) }}
{% endmaterialization %}
{% macro drop_trial_schema() %}
  {% do run_query('drop schema if exists ' ~ target.schema ~ ' cascade') %}
{% endmacro %}
"""


def fixture(project, modes):
    (project / "models").mkdir()
    (project / "macros").mkdir()
    (project / "dbt_project.yml").write_text(
        "name: timing_trial\nversion: 1.0.0\nconfig-version: 2\nprofile: timing_trial\n"
        f"vars: {{timed_reads: {READS}}}\n")
    schema = "timing_trial_" + uuid.uuid4().hex
    (project / "profiles.yml").write_text("""timing_trial:
  target: trial
  outputs:
    trial:
      type: duckfleet
      endpoint: "{{ env_var('DUCKFLEET_URL') }}"
      token: "{{ env_var('DUCKFLEET_TOKEN') }}"
      database: lake
      threads: 4
      schema: """ + schema + "\n")
    (project / "macros/timed_read.sql").write_text(MATERIALIZATION)
    models = {}
    for mode in modes:
        for workload, (sql, expected) in WORKLOADS.items():
            for replica in range(2):
                name = f"{mode}_{workload}_{replica}"
                meta = {"expected": expected}
                if mode == "isolated":
                    meta["platform"] = {"cpu": 1, "memory": "1Gi", "disk": "2Gi"}
                config = "{{ config(materialized='timed_read', meta=" + json.dumps(meta) + ") }}"
                (project / "models" / (name + ".sql")).write_text(config + "\n" + sql + "\n")
                models["model.timing_trial." + name] = (mode, workload)
    return models


def execute(project, threads, env):
    command = ["dbt", "--profiles-dir", ".", "run", "--threads", str(threads), "--otel-file-name", "timing.jsonl",
               "--show", "taskdispatch"]
    marks = {}
    began = time.perf_counter_ns()
    with subprocess.Popen(command, cwd=project, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          text=True, bufsize=1) as proc:
        tail = []
        for line in proc.stdout:
            received = time.perf_counter_ns()
            tail = (tail + [line.rstrip()])[-12:]
            if match := MARKER.search(line):
                key = (match[1], int(match[2]), match[3])
                if key in marks:
                    raise ValueError(f"duplicate caller marker {key}")
                marks[key] = received
        if proc.wait():
            raise RuntimeError("\n".join(tail).replace(env["DUCKFLEET_TOKEN"], "[credential]"))
    return (time.perf_counter_ns() - began) / 1e6, marks


def history(gateway, invocation, since, relation, fields, column):
    sql = (f"SELECT {', '.join(fields)} FROM duckfleet_system.{relation} WHERE {column} >= $1 "
           f"AND {column} < $2 AND invocation_id = $3 ORDER BY {column}")
    until = datetime.now(timezone.utc) + timedelta(seconds=2)
    with gateway.request("POST", "/v1/system/query", {
        "sql": sql, "parameters": [since.isoformat(), until.isoformat(), invocation]
    }) as response:
        return [dict(zip(fields, row, strict=True)) for row in json.load(response)["rows"]]


def telemetry(project):
    opens, queries, spans, marks, closes = {}, {}, {}, {}, []
    worker_events = defaultdict(dict)
    for line in (project / "logs/timing.jsonl").read_text().splitlines():
        event = json.loads(line)
        attrs = event.get("attributes", {})
        if attrs.get("result_type") == "duckfleet_transport":
            rec = json.loads(attrs["content"])
            if rec["operation"] == "session_close":
                closes.append(rec)
                continue
            if rec["operation"] == "session_open":
                target, key = opens, rec["session"]
            elif rec["operation"] == "query":
                target, key = queries, rec["request"]
            else:
                continue
            if key in target:
                raise ValueError(f"duplicate transport observation {key}")
            target[key] = rec
        elif attrs.get("result_type") in ("task_dispatch", "task_worker_complete"):
            node, stage = attrs["content"], attrs["result_type"]
            if stage in worker_events[node]:
                raise ValueError(f"{node}: duplicate worker event {stage}")
            worker_events[node][stage] = int(event["time_unix_nano"]) / 1000
        elif (event["record_type"] == "SpanEnd" and event["event_type"].endswith(".NodeEvaluated")
              and attrs.get("phase") == "EXECUTION_PHASE_RUN"):
            spans[attrs["unique_id"]] = [int(event[k]) / 1000 for k in ("start_time_unix_nano", "end_time_unix_nano")]
        elif event["event_type"].endswith(".UserLogMessage") and (m := MARKER.fullmatch(event.get("body", ""))):
            marks[(m[1], int(m[2]), m[3])] = int(event["time_unix_nano"]) / 1000
    return opens, queries, spans, marks, closes, worker_events


def distribution(values):
    return {"n": len(values), "median_ms": round(median(values), 3),
            "p95_ms": round(sorted(values)[math.ceil(0.95 * len(values)) - 1], 3)}


def collect(project, models, invocation, gateway, since, marks, wall, threads):
    opens, queries, spans, wall_marks, closes, worker_events = telemetry(project)
    rows = history(gateway, invocation, since, "query_history", QUERY_FIELDS, "accepted_at")
    expected_pods = {node for node, (mode, _) in models.items() if mode == "isolated"}
    deadline = time.monotonic() + 90
    while True:
        pods = history(gateway, invocation, since, "compute_history", POD_FIELDS, "requested_at")
        ended = {p["model_id"] for p in pods if p["started_at"] and p["ended_at"] and p["state"] == "terminated"}
        if expected_pods <= ended:
            break
        if time.monotonic() >= deadline:
            raise ValueError(f"timed out waiting for terminal pod history for {sorted(expected_pods - ended)}")
        time.sleep(2)
    observed = []
    measured_sessions = {}
    cells = defaultdict(list)
    for node, (mode, workload) in models.items():
        statements = sorted((r for r in rows if r["model_id"] == node), key=lambda r: int(r["session_sequence"]))
        if [int(r["session_sequence"]) for r in statements] != list(range(1, READS + 1)):
            raise ValueError(f"{node}: missing or additional model statements")
        sessions = {r["session_id"] for r in statements}
        if len(sessions) != 1:
            raise ValueError(f"{node}: expected one model session")
        session = sessions.pop()
        op = opens[session]
        if not op["complete"] or op["node"] != node or op["invocation"] != invocation or session in measured_sessions:
            raise ValueError(f"{node}: missing independent session open")
        attempts = op["attempt_intervals"]
        if len(attempts) != op["attempts"] or not attempts:
            raise ValueError(f"{node}: incomplete session-open attempt list")
        previous_us = op["first_attempt_us"]
        for i, attempt in enumerate(attempts):
            if not previous_us <= attempt["begin_us"] <= attempt["end_us"] <= op["total_us"]:
                raise ValueError(f"{node}: reversed or overlapping session-open attempts")
            if attempt["will_retry"] != (i + 1 < len(attempts)):
                raise ValueError(f"{node}: retry decision disagrees with the following attempt")
            previous_us = attempt["end_us"]
        if attempts[-1]["outcome"] != "response_headers" or not 200 <= attempts[-1]["http_status"] < 300:
            raise ValueError(f"{node}: successful session has no successful final HTTP response")
        start_us, end_us = spans[node]
        dispatch_us = worker_events[node]["task_dispatch"]
        complete_us = worker_events[node]["task_worker_complete"]
        if not start_us <= dispatch_us <= complete_us <= end_us:
            raise ValueError(f"{node}: worker dispatch or completion outside the model envelope")
        attempt_us = op["start_unix_us"] + op["first_attempt_us"]
        details = {"dispatch_us": dispatch_us, "worker_complete_us": complete_us,
                   "node_execute_to_dispatch_ms": (dispatch_us - start_us) / 1000,
                   "dispatch_to_first_open_attempt_ms": (attempt_us - dispatch_us) / 1000,
                   "open": op, "node_execute_start_us": start_us, "node_execute_end_us": end_us,
                   "node_execute_to_first_open_attempt_ms": (op["start_unix_us"] + op["first_attempt_us"] - start_us) / 1000}
        node_pods = [p for p in pods if p["model_id"] == node and p["session_id"] == session and p["started_at"]]
        if len(node_pods) != int(mode == "isolated"):
            raise ValueError(f"{node}: compute history disagrees with selected mode")
        if node_pods:
            pod = node_pods[0]
            if not pod["ready_at"] or not pod["ended_at"] or pod["state"] != "terminated":
                raise ValueError(f"{node}: incomplete pod history")
            requested_us = datetime.fromisoformat(pod["requested_at"]).timestamp() * 1e6
            details["pod"] = pod
            details["first_open_attempt_to_pod_request_ms"] = (requested_us - op["start_unix_us"] - op["first_attempt_us"]) / 1000
        measured_sessions[session] = details
        for pos, row in enumerate(statements):
            q = queries[row["request_id"]]
            if (row["selected_mode"] != mode or (mode == "persistent" and row["selected_pool"] != "small")
                    or row["status"] != "succeeded" or row["statement_type"] != "select" or int(row["result_rows"]) != 1
                    or q["session"] != session or not q["complete"] or q["read_error"] or not q["bytes"]):
                raise ValueError(f"{node}: incorrect result, placement or transport observation")
            boundaries = [q[k] for k in ("headers_us", "first_body_us", "first_batch_us", "total_us")]
            if any(v is None for v in boundaries) or boundaries != sorted(boundaries):
                raise ValueError(f"{node}: missing or reversed client timestamps")
            begin_key, end_key = (node, pos, "begin"), (node, pos, "end")
            caller_ms = (marks[end_key] - marks[begin_key]) / 1e6
            # A lazy open may happen inside the first run_query. Count only its intersection
            # with that caller bracket. All interval boundaries here are on the dbt host.
            overlap_us = max(0, min(op["start_unix_us"] + op["total_us"], wall_marks[end_key])
                             - max(op["start_unix_us"], wall_marks[begin_key]))
            gap_without_close = caller_ms - (boundaries[-1] + overlap_us) / 1000
            # Rebinding a thread can synchronously close its previous model's session.
            # Join by the incoming node and interval so concurrent closes remain separate.
            handoffs = [c for c in closes if c["reason"] == "rebind" and c["incoming_node"] == node
                        and c["invocation"] == invocation and c["session"] != session
                        and wall_marks[begin_key] <= c["start_unix_us"] < q["start_unix_us"]]
            if len(handoffs) > 1:
                raise ValueError(f"{node}: ambiguous close during one read")
            close = handoffs[0] if handoffs else None
            if close and (not close["complete"] or close["start_unix_us"] + close["total_us"] > q["start_unix_us"]):
                raise ValueError(f"{node}: incomplete or overlapping close and submission")
            if close and overlap_us and close["start_unix_us"] + close["total_us"] > op["start_unix_us"]:
                raise ValueError(f"{node}: preceding session close overlaps the new open")
            gap = gap_without_close - (close["total_us"] / 1000 if close else 0)
            first_start = op["start_unix_us"] if overlap_us else q["start_unix_us"]
            bracket = {"begin_us": wall_marks[begin_key], "end_us": wall_marks[end_key],
                       "begin_to_first_transport_ms": (first_start - wall_marks[begin_key]) / 1000,
                       "open_ready_to_submission_ms": ((q["start_unix_us"] - op["start_unix_us"] - op["total_us"]) / 1000
                                                       if overlap_us else None),
                       "consumed_to_end_ms": (wall_marks[end_key] - q["start_unix_us"] - q["total_us"]) / 1000}
            group = f"{mode}/{workload}/" + ("fresh" if pos == 0 else "reused")
            rec = {"cell": group, "position": pos + 1, "history": row, "transport": q,
                   "caller_ms": caller_ms, "open_inside_caller_ms": overlap_us / 1000,
                   "previous_session_close": close, "caller_minus_open_and_query_ms": gap_without_close,
                   "caller_minus_observed_ms": gap, "dbt_log_bracket": bracket, "reconciled": abs(gap) <= max(50, caller_ms * 0.05)}
            observed.append(rec)
            cells[group].append(rec)
    summary = {}
    for group, data in cells.items():
        summary[group] = {"caller": distribution([r["caller_ms"] for r in data]),
                          "open_once": distribution([measured_sessions[r["history"]["session_id"]]["open"]["total_us"] / 1000
                                                     for r in data]) if data[0]["position"] == 1 else None,
                          "reconciled": sum(r["reconciled"] for r in data)}
        for key in ("headers_us", "first_body_us", "first_batch_us", "total_us"):
            summary[group][key.removesuffix("_us")] = distribution([r["transport"][key] / 1000 for r in data])
    other = [{"history": row, "transport": queries.get(row["request_id"])} for row in rows if row["model_id"] not in models]
    return {"threads": threads, "invocation": invocation, "dbt_wall_ms": wall, "sessions": measured_sessions,
            "other_invocation_queries": other, "session_closes": closes,
            "sum_model_execution_ms": sum((v[1] - v[0]) / 1000 for v in spans.values()),
            "sum_model_worker_ms": sum((s["worker_complete_us"] - s["dispatch_us"]) / 1000 for s in measured_sessions.values()),
            "sum_model_query_ms": sum(r["transport"]["total_us"] / 1000 for r in observed),
            "requests": observed, "summary": summary}


def measure(directory, analyst, modes=("persistent", "isolated")):
    env = {**os.environ, "DUCKFLEET_TOKEN": analyst, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
           "DBT_ENGINE_EXPERIMENTAL_DUCKFLEET_CLIENT_TIMING": "1"}
    gateway = Gateway(env["DUCKFLEET_URL"], analyst)
    try:
        for threads in (1, 4):
            with tempfile.TemporaryDirectory() as tmp:
                project = Path(tmp)
                models = fixture(project, modes)
                since = datetime.now(timezone.utc) - timedelta(seconds=2)
                try:
                    wall, marks = execute(project, threads, env)
                    results = json.loads((project / "target/run_results.json").read_text())
                    if ({r["unique_id"] for r in results["results"]} != set(models)
                            or any(r["status"] != "success" for r in results["results"])):
                        raise ValueError("dbt did not verify every selected model")
                    output = collect(project, models, results["metadata"]["invocation_id"], gateway, since, marks, wall, threads)
                    (directory / f"dbt-threads-{threads}.json").write_text(json.dumps(output, indent=2) + "\n")
                    print(f"{threads} threads verified {len(output['requests'])} reads", flush=True)
                finally:
                    subprocess.run(["dbt", "--profiles-dir", ".", "run-operation", "drop_trial_schema"],
                                   cwd=project, env=env, stdout=subprocess.DEVNULL, check=True, timeout=120)
    finally:
        gateway.http.close()

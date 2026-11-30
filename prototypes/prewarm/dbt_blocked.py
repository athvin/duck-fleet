"""Run actual blocked and cancelled dbt selections against a physically prepared isolated worker in Kind."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import timedelta
from pathlib import Path
from uuid import UUID, uuid4

import claim_store as store
import psycopg
from dispatch_gate import (
    CONTEXT,
    NAMESPACE,
    QUERY_FIELDS,
    allocations,
    open_child,
    ready_container,
    scoped,
    terminal,
)
from fenced_dispatch import now, transition
from kind_capture import dbt
from kubernetes import client, config
from observations import declaration, execution_gates
from session_handoff import Gateway, history, require, sql

CHILD = "model.prewarm_trial.child"
EXCLUDED = "model.prewarm_trial.excluded"
ROOTS = {"model.prewarm_trial.left_root", "model.prewarm_trial.right_root"}
TEST = "test.prewarm_trial.parent_gate"
ISOLATED = {"mode": "isolated", "pool": None, "cpu": 1, "memory_bytes": 2**31, "disk_bytes": 2**31}
PERSISTENT = {"mode": "persistent", "pool": "small", "cpu": 1, "memory_bytes": 2**30, "disk_bytes": 2**31}


def project(path, schema):
    (path / "models").mkdir()
    (path / "tests").mkdir()
    (path / "dbt_project.yml").write_text(
        "name: prewarm_trial\nversion: '1.0'\nconfig-version: 2\nprofile: prewarm_trial\n"
    )
    (path / "profiles.yml").write_text(
        """prewarm_trial:
  target: trial
  outputs:
    trial:
      type: duckfleet
      endpoint: "{{ env_var('DUCKFLEET_URL') }}"
      token: "{{ env_var('DUCKFLEET_TOKEN') }}"
      database: lake
      schema: """
        + schema
        + "\n      threads: 1\n"
    )
    materialize = "{{ config(materialized='table') }}\n"
    sized = "{{ config(materialized='table', meta={'platform': {'cpu': 1, 'memory':'2Gi', 'disk':'2Gi'}}) }}\n"
    for name, body in {
        "left_root": materialize + "select 17::bigint as n",
        "right_root": materialize + "select 3::bigint as n",
        "child": sized
        + "select l.n+r.n as n from {{ ref('left_root') }} l cross join {{ ref('right_root') }} r",
        "excluded": sized + "select 111::bigint as n",
    }.items():
        (path / "models" / (name + ".sql")).write_text(body + "\n")
    (path / "tests/parent_gate.sql").write_text(
        "select n from {{ ref('left_root') }} where {{ 'true' if var('fail_gate',false) else 'false' }}\n"
    )


def consume_first_parent(path, process, manifest):
    offset, graph = 0, None
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        if path.exists():
            with path.open("rb") as stream:
                stream.seek(offset)
                for line in stream:
                    if not line.endswith(b"\n"):
                        break
                    offset += len(line)
                    entry = json.loads(line)
                    attrs = entry.get("attributes") or {}
                    if attrs.get("result_type") == "task_graph":
                        gates = execution_gates(json.loads(attrs["content"])["tasks"])
                        candidates = {
                            node for node in gates if declaration(manifest["nodes"][node])["warm_candidate"]
                        }
                        require(
                            set(gates) == ROOTS | {CHILD, TEST} and candidates == {CHILD},
                            "candidate selection diverged",
                        )
                        require(
                            set(gates[CHILD]) == ROOTS | {TEST} and EXCLUDED not in gates,
                            "incorrect direct dependencies",
                        )
                        graph = {
                            "invocation": str(UUID(entry["trace_id"])),
                            "selected": sorted(gates),
                            "candidate": CHILD,
                            "shape": declaration(manifest["nodes"][CHILD])["requested"],
                            "announcement_ns": int(entry["time_unix_nano"]),
                            "received_ns": time.time_ns(),
                        }
                        require(
                            graph["shape"] == {"cpu": 1, "memory": "2Gi", "disk": "2Gi"},
                            "unexpected isolated shape",
                        )
                    elif attrs.get("result_type") == "task_dispatch" and attrs["content"] in ROOTS:
                        require(
                            graph and str(UUID(entry["trace_id"])) == graph["invocation"],
                            "dispatch has no matching plan",
                        )
                        graph.update(
                            parent=attrs["content"],
                            parent_dispatch_ns=int(entry["time_unix_nano"]),
                            parent_received_ns=time.time_ns(),
                        )
                        return graph
        require(process.poll() is None, "dbt exited before the reader observed a parent dispatch")
        time.sleep(0.005)
    raise TimeoutError("dbt did not publish the plan and first direct-parent dispatch")


def stop_process(process):
    if process.poll() is None:
        process.send_signal(signal.SIGCONT)
        process.terminate()
        try:
            process.wait(10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def run_case(path, operator, api, prepare, interrupt):
    label = ("cancelled" if interrupt else "failed-test") + ("-prepared" if prepare else "-control")
    scoped_name = "dbt-gate-" + uuid4().hex[:12]
    schema = "dispatch_" + uuid4().hex
    project(path, schema)
    since = now() - timedelta(seconds=2)
    trace = path / "logs/schedule.jsonl"
    with ExitStack() as cleanup:
        token, _ = scoped(
            cleanup, operator, "dbt-gate", ISOLATED, principal=scoped_name, additional_shapes=(PERSISTENT,)
        )
        analyst = Gateway(os.environ["DUCKFLEET_URL"], token)
        cleanup.callback(analyst.http.close)
        check_session = analyst.open({"mode": "persistent", "pool": "small"})
        cleanup.callback(analyst.close, check_session)
        cleanup.callback(sql, analyst, check_session, f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        dbt(path, token, "parse")
        manifest = json.loads((path / "target/manifest.json").read_text())
        args = [
            "dbt",
            "--profiles-dir",
            ".",
            "build",
            "--select",
            "+child",
            "--exclude",
            "excluded",
            "--threads",
            "1",
            "--otel-file-name",
            "schedule.jsonl",
            "--show",
            "taskgraph",
            "taskdispatch",
            "--vars",
            "{fail_gate: " + ("false" if interrupt else "true") + "}",
        ]
        env = {
            **os.environ,
            "DUCKFLEET_TOKEN": token,
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
            "NO_COLOR": "1",
        }
        with (path / "build.log").open("w") as log:
            process = subprocess.Popen(args, cwd=path, env=env, stdout=log, stderr=subprocess.STDOUT)
            cleanup.callback(stop_process, process)
            event = consume_first_parent(trace, process, manifest)
            process.send_signal(signal.SIGSTOP)
            invocation = event["invocation"]
            record = {"case": label, "graph": event, "artificial_dispatch_pause": True, "worker": None}
            with ThreadPoolExecutor(max_workers=1) as pool:
                if prepare:
                    key, claim = uuid4(), uuid4()
                    scope = store.Scope(
                        NAMESPACE, scoped_name, invocation, CHILD, str(uuid4()), 1, 2**31, 2**31, "analyst"
                    )
                    with psycopg.connect() as db:
                        db.execute(
                            "INSERT INTO warm_authority VALUES (%s,%s,%s,%s,%s,%s)",
                            (NAMESPACE, scoped_name, scope.authority, 1, scope.memory_bytes, scope.disk_bytes),
                        )
                        require(
                            store.prepare(db, key, scope, now()) and store.begin_create(db, key, now()),
                            "reservation rejected",
                        )
                    opener = Gateway(os.environ["DUCKFLEET_URL"], token)
                    cleanup.callback(opener.http.close)
                    requested_ns = time.time_ns()
                    pending = pool.submit(open_child, opener, invocation, CHILD)
                    before, uid = ready_container(operator, invocation, since, CHILD)
                    healthy_ns = time.time_ns()
                    require(
                        before["session_id"] is None and not pending.done(),
                        "worker opened before model dispatch",
                    )
                    require(
                        transition(store.observe_pod, key, UUID(uid), True, now()),
                        "ready worker was not recorded",
                    )
                    record["worker"] = {
                        "pod": before["pod_name"],
                        "uid": uid,
                        "before": before,
                        "reservation": str(key),
                        "requested_ns": requested_ns,
                        "healthy_ns": healthy_ns,
                    }
                if interrupt:
                    record["cancel_signal_ns"] = time.time_ns()
                    process.send_signal(signal.SIGINT)
                record["resume_ns"] = time.time_ns()
                process.send_signal(signal.SIGCONT)
                if not interrupt:
                    require(process.wait(140) == 1, "blocking data test did not fail")
                    record["build_finished_ns"] = time.time_ns()
                    outcomes = {
                        r["unique_id"]: r["status"]
                        for r in json.loads((path / "target/run_results.json").read_text())["results"]
                    }
                    require(
                        outcomes == {**dict.fromkeys(ROOTS, "success"), TEST: "fail", CHILD: "skipped"},
                        "unexpected dbt verdicts",
                    )
                    record["verdicts"] = outcomes
                if prepare:
                    require(not pending.done(), "the worker timed out before the observed dbt withdrawal")
                    reason = "invocation_cancelled" if interrupt else "failed_upstream"
                    require(
                        transition(store.withdraw, key, now(), reason), "withdrawal lost to a phantom dispatch"
                    )
                    require(
                        transition(store.claim, key, scope, claim, now()) == "refused",
                        "late claim revived the skipped child",
                    )
                    record["worker"]["withdrawn_ns"] = time.time_ns()
                    api.delete_namespaced_pod(
                        before["pod_name"],
                        NAMESPACE,
                        body=client.V1DeleteOptions(
                            grace_period_seconds=0, preconditions=client.V1Preconditions(uid=uid)
                        ),
                    )
                    status, reply = pending.result(timeout=50)
                    require(status >= 400 and not reply.get("session_id"), "withdrawn open returned a session")
                    ended = terminal(operator, invocation, since, model=CHILD)
                    require(
                        ended["pod_name"] == before["pod_name"] and ended["session_id"] is None,
                        "skipped worker gained a session",
                    )
                    require(
                        not api.list_namespaced_pod(
                            NAMESPACE, field_selector="metadata.name=" + before["pod_name"]
                        ).items,
                        "withdrawn worker remains live",
                    )
                    require(
                        transition(store.confirm_removed, key, now(), absent=True),
                        "physical capacity was not released",
                    )
                    record["worker"].update(
                        open_http=status,
                        terminal=ended,
                        reconciled_ns=time.time_ns(),
                        remaining_holds=0,
                        remaining_workers=0,
                    )
                if interrupt:
                    require(process.wait(100) == 130, "dbt did not return its interrupted exit code")
                    record["build_finished_ns"] = time.time_ns()
        records = [json.loads(line) for line in trace.read_text().splitlines()]
        emitted = [
            r["attributes"]["content"]
            for r in records
            if (r.get("attributes") or {}).get("result_type") == "task_dispatch"
        ]
        require(CHILD not in emitted and EXCLUDED not in emitted, "blocked or excluded model dispatched")
        actual = allocations(operator, invocation, since, None)
        require(
            len(actual) == int(prepare) and all(r["model_id"] == CHILD for r in actual),
            "an extra worker was requested",
        )
        queries = history(operator, "query_history", QUERY_FIELDS, "accepted_at", invocation, since)
        require(
            not any(q["model_id"] in (CHILD, EXCLUDED) for q in queries), "blocked or excluded model ran SQL"
        )
        tables = sql(
            analyst,
            check_session,
            f"SELECT table_name FROM information_schema.tables WHERE table_schema='{schema}' AND table_name IN ('child','excluded')",
        )
        require(not tables, "blocked model wrote a table")
        record.update(
            dbt_exit=process.returncode,
            dispatched=emitted,
            dispatch_events=[
                {"node": r["attributes"]["content"], "emitted_ns": int(r["time_unix_nano"])}
                for r in records
                if (r.get("attributes") or {}).get("result_type") == "task_dispatch"
            ],
            model_statements=0,
            model_tables=0,
            isolated_allocations=len(actual),
        )
        return record


if __name__ == "__main__":
    config.load_kube_config(context=CONTEXT, config_file=os.environ["KUBECONFIG"])
    observer = Gateway(os.environ["DUCKFLEET_URL"], os.environ.pop("DUCKFLEET_TOKEN"))
    try:
        for interrupted in (False, True):
            for prepared in (False, True):
                with tempfile.TemporaryDirectory() as temp:
                    result = run_case(Path(temp), observer, client.CoreV1Api(), prepared, interrupted)
                (Path(sys.argv[1]) / ("dbt-" + result["case"] + ".json")).write_text(
                    json.dumps(result, indent=2) + "\n"
                )
    finally:
        observer.http.close()

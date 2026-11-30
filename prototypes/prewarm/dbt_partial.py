"""Observe two overlapping dbt builds that select the same isolated child as their only model."""

import json
import os
import signal
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from uuid import UUID, uuid4

import claim_store as store
import psycopg
from dbt_blocked import (
    CHILD,
    EXCLUDED,
    ISOLATED,
    PERSISTENT,
    ROOTS,
    project,
    stop_process,
)
from dbt_handoff import Handoff, loopback, prepare_open
from dispatch_gate import (
    CONTEXT,
    NAMESPACE,
    allocations,
    dispatch,
    ready_container,
    scoped,
    terminal,
)
from fenced_dispatch import now, transition
from kind_capture import dbt
from kubernetes import client, config
from observations import declaration, execution_gates
from session_handoff import Gateway, history, require, sql


def stop_at_announcement(trial):
    path, proc = trial["trace"], trial["proc"]
    deadline, offset = time.monotonic() + 120, 0
    while time.monotonic() < deadline:
        if path.exists():
            with path.open("rb") as stream:
                stream.seek(offset)
                for line in stream:
                    if not line.endswith(b"\n"):
                        break
                    offset += len(line)
                    event = json.loads(line)
                    attrs = event.get("attributes") or {}
                    if attrs.get("result_type") != "task_graph":
                        continue
                    proc.send_signal(signal.SIGSTOP)
                    gates = execution_gates(json.loads(attrs["content"])["tasks"])
                    require(
                        gates == {CHILD: []},
                        "partial selection announced an unselected parent or sibling",
                    )
                    declared = declaration(trial["manifest"]["nodes"][CHILD])
                    require(
                        declared
                        == {
                            "warm_candidate": True,
                            "requested": {"cpu": 1, "memory": "2Gi", "disk": "2Gi"},
                        },
                        "unexpected resources on the selected root",
                    )
                    invocation = str(UUID(event["trace_id"]))
                    trial["handoff"].invocation = invocation
                    trial["record"].update(
                        invocation=invocation,
                        selected=gates,
                        requested=declared["requested"],
                        announced_ns=int(event["time_unix_nano"]),
                        eligible_received_ns=time.time_ns(),
                    )
                    return
        require(proc.poll() is None, "dbt exited before the partial plan appeared")
        time.sleep(0.005)
    raise TimeoutError("no partial selection announcement")


def make_trial(clean, analyst, check, token, url, prepared, parent_values):
    path = Path(clean.enter_context(tempfile.TemporaryDirectory()))
    schema = "overlap_" + uuid4().hex
    project(path, schema)
    sql(analyst, check, f'CREATE SCHEMA "{schema}"')
    clean.callback(sql, analyst, check, f'DROP SCHEMA "{schema}" CASCADE')
    for name, value in zip(("left_root", "right_root"), parent_values, strict=True):
        sql(
            analyst,
            check,
            f'CREATE TABLE "{schema}".{name} AS SELECT {value}::bigint AS n',
        )
    dbt(path, token, "parse")
    manifest = json.loads((path / "target/manifest.json").read_text())
    handoff = Handoff(prepared)
    endpoint = clean.enter_context(loopback(url, token, handoff))
    log = clean.enter_context((path / "build.log").open("w"))
    return {
        "path": path,
        "trace": path / "logs/schedule.jsonl",
        "schema": schema,
        "manifest": manifest,
        "handoff": handoff,
        "endpoint": endpoint,
        "log": log,
        "record": {"parents": parent_values, "expected": sum(parent_values)},
    }


def dispatch_trial(trial, operator, analyst, check, token, url, api, pool, since):
    record, handoff, proc = trial["record"], trial["handoff"], trial["proc"]
    invocation = record["invocation"]
    if handoff.prepared:
        key, scope, claimant = trial["key"], trial["scope"], uuid4()
        require(
            transition(store.begin_create, key, now()), "could not create reserved root"
        )
        require(
            not transition(store.begin_create, key, now()),
            "duplicate announcement duplicated physical create",
        )
        pending = pool.submit(prepare_open, url, token, invocation)
        before, uid = ready_container(operator, invocation, since, CHILD)
        require(
            before["session_id"] is None and not pending.done(),
            "preparation already had a session",
        )
        require(
            transition(store.observe_pod, key, UUID(uid), True, now()),
            "unable to bind the physical worker",
        )
        record["healthy_ns"] = time.time_ns()
    record["resume_ns"] = time.time_ns()
    proc.send_signal(signal.SIGCONT)
    require(handoff.received.wait(90), "the selected root did not open its session")
    if handoff.prepared:
        require(
            transition(store.claim, key, scope, claimant, now()) == "ready",
            "real root could not claim its worker",
        )
    else:
        before, uid = ready_container(operator, invocation, since, CHILD)
    dispatch(before["pod_name"], uid)
    if handoff.prepared:
        status, payload = pending.result(60)
        require(
            status in (200, 201)
            and payload["placement"]["worker_id"] == before["pod_name"],
            "incorrect prepared worker",
        )
        handoff.open_response.set_result((status, payload))
    require(proc.wait(100) == 0 and not handoff.errors, "partial dbt build failed")
    emitted = [
        e
        for e in map(json.loads, trial["trace"].read_text().splitlines())
        if (e.get("attributes") or {}).get("result_type") == "task_dispatch"
    ]
    require(
        len(emitted) == 1
        and emitted[0]["attributes"]["content"] == CHILD
        and str(UUID(emitted[0]["trace_id"])) == invocation,
        "an unselected node dispatched",
    )
    record["dispatch_ns"] = int(emitted[0]["time_unix_nano"])
    require(
        record["announced_ns"]
        <= record["eligible_received_ns"]
        <= record["resume_ns"]
        <= record["dispatch_ns"]
        <= handoff.open_ns,
        "the root dispatched before the controlled eligibility observation",
    )
    rows = sql(analyst, check, f'SELECT n FROM "{trial["schema"]}".child')
    require(rows == [{"n": record["expected"]}], "invocations crossed parent data")
    ended = terminal(operator, invocation, since, model=CHILD)
    require(
        len(allocations(operator, invocation, since, None)) == 1
        and ended["pod_name"] == before["pod_name"]
        and ended["session_id"] == handoff.sid
        and ended["state"] == "terminated",
        "wrong or extra isolated allocation",
    )
    require(
        not api.list_namespaced_pod(
            NAMESPACE, field_selector="metadata.name=" + before["pod_name"]
        ).items,
        "partial build retained its pod",
    )
    queries = history(
        operator,
        "query_history",
        ["model_id", "model_run_id", "session_id", "request_id", "status"],
        "accepted_at",
        invocation,
        since,
    )
    require(
        not any(q["model_id"] in ROOTS | {EXCLUDED} for q in queries),
        "an unselected model ran SQL",
    )
    child = [q for q in queries if q["model_id"] == CHILD]
    require(
        child
        and len(child) == len(set(handoff.queries)) == len(handoff.queries)
        and {q["request_id"] for q in child} == set(handoff.queries)
        and all(
            q["model_run_id"] == handoff.run_id
            and q["session_id"] == handoff.sid
            and q["status"] == "succeeded"
            for q in child
        ),
        "query history disagrees with the actual dbt request IDs",
    )
    verdicts = json.loads((trial["path"] / "target/run_results.json").read_text())[
        "results"
    ]
    require(
        [(v["unique_id"], v["status"]) for v in verdicts] == [(CHILD, "success")],
        "partial dbt verdict changed",
    )
    if handoff.prepared:
        require(
            transition(store.end_dispatch, key, claimant, now(), "completed")
            and transition(store.confirm_removed, key, now(), absent=True),
            "hold survived the completed root",
        )
        require(
            not transition(store.prepare, key, scope, now()),
            "late progress reopened a terminal reservation",
        )
    record.update(
        uid=uid,
        session=handoff.sid,
        model_run_id=handoff.run_id,
        open_ns=handoff.open_ns,
        terminal=ended,
        results=rows,
        requests=handoff.queries,
        finished_ns=time.time_ns(),
        remaining_pods=0,
    )


def pair(operator, api, prepared):
    url = os.environ["DUCKFLEET_URL"]
    principal = "overlap-" + uuid4().hex[:12]
    since = now() - timedelta(seconds=2)
    with ExitStack() as clean, ThreadPoolExecutor(max_workers=2) as pool:
        token, _ = scoped(
            clean,
            operator,
            "overlap",
            ISOLATED,
            principal=principal,
            additional_shapes=(PERSISTENT,),
        )
        analyst = Gateway(url, token)
        clean.callback(analyst.http.close)
        check = analyst.open({"mode": "persistent", "pool": "small"})
        clean.callback(analyst.close, check)
        trials = [
            make_trial(clean, analyst, check, token, url, prepared, v)
            for v in [(17, 3), (71, 8)]
        ]
        watchers = []
        for trial in trials:
            trial["record"]["process_started_ns"] = time.time_ns()
            trial["proc"] = subprocess.Popen(
                [
                    "dbt",
                    "--profiles-dir",
                    ".",
                    "build",
                    "--select",
                    "child",
                    "--exclude",
                    "excluded",
                    "--threads",
                    "1",
                    "--otel-file-name",
                    "schedule.jsonl",
                    "--show",
                    "taskgraph",
                    "taskdispatch",
                ],
                cwd=trial["path"],
                env={
                    **os.environ,
                    "DUCKFLEET_TOKEN": token,
                    "DUCKFLEET_URL": trial["endpoint"],
                    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
                },
                stdout=trial["log"],
                stderr=subprocess.STDOUT,
            )
            clean.callback(stop_process, trial["proc"])
            watchers.append(pool.submit(stop_at_announcement, trial))
        for f in watchers:
            f.result(130)
        if prepared:
            with psycopg.connect() as db:
                db.execute(
                    "INSERT INTO warm_authority VALUES (%s,%s,%s,%s,%s,%s)",
                    (NAMESPACE, principal, "analyst", 1, 2**31, 2**31),
                )
                for trial in trials:
                    trial["key"] = uuid4()
                    trial["scope"] = store.Scope(
                        NAMESPACE,
                        principal,
                        trial["record"]["invocation"],
                        CHILD,
                        str(uuid4()),
                        1,
                        2**31,
                        2**31,
                        "analyst",
                    )
                    require(
                        store.prepare(db, trial["key"], trial["scope"], now())
                        and store.prepare(db, trial["key"], trial["scope"], now()),
                        "duplicate eligibility was not idempotent",
                    )
            for trial, other in zip(trials, reversed(trials), strict=True):
                wrong = replace(trial["scope"], invocation=other["scope"].invocation)
                require(
                    transition(store.claim, trial["key"], wrong, uuid4(), now())
                    == "refused",
                    "identical model in another invocation claimed this worker",
                )
        for trial in trials:
            dispatch_trial(
                trial, operator, analyst, check, token, url, api, pool, since
            )
        records = [trial["record"] for trial in trials]
        require(
            max(trial["eligible_received_ns"] for trial in records)
            < min(trial["resume_ns"] for trial in records),
            "the selected invocations did not overlap",
        )
        for field in ("invocation", "uid", "session", "model_run_id"):
            require(
                len({trial[field] for trial in records}) == 2,
                "both builds shared " + field,
            )
        return {
            "policy": "prepared" if prepared else "on-demand",
            "same_named_principal": True,
            "overlapping_plans": True,
            "cross_invocation_refusals": 2 if prepared else 0,
            "cases": records,
        }


if __name__ == "__main__":
    config.load_kube_config(context=CONTEXT, config_file=os.environ["KUBECONFIG"])
    operator = Gateway(os.environ["DUCKFLEET_URL"], os.environ.pop("DUCKFLEET_TOKEN"))
    try:
        for prepared in (False, True):
            report = pair(operator, client.CoreV1Api(), prepared)
            (
                Path(sys.argv[1]) / ("dbt-overlap-" + report["policy"] + ".json")
            ).write_text(json.dumps(report, indent=2) + "\n")
    finally:
        operator.http.close()

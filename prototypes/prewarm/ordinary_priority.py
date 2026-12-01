"""Time an already-runnable isolated session behind an ordinary active transaction."""

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

from dbt_blocked import ISOLATED, PERSISTENT
from dispatch_gate import (
    CONTEXT,
    NAMESPACE,
    QUERY_FIELDS,
    allocations,
    open_child,
    scoped,
    terminal,
)
from fenced_dispatch import now
from kubernetes import client, config
from priority_transactions import (
    HANDOFF_SECONDS,
    one_slot,
    timed_runnable_open,
    wait_for,
)
from session_handoff import Gateway, history, require, sql


def read_worker(api, opened):
    pod = api.read_namespaced_pod(opened["placement"]["worker_id"], NAMESPACE)
    require(not pod.spec.readiness_gates, "ordinary worker had a custom readiness gate")
    return pod


def trial(api, observer, url):
    original, demand = str(uuid4()), str(uuid4())
    since = now() - timedelta(seconds=2)
    table = "priority_" + uuid4().hex
    with ExitStack() as clean:
        token, _ = scoped(clean, observer, "ordinary", ISOLATED, additional_shapes=(PERSISTENT,))
        holder, runnable, standing = [Gateway(url, token) for _ in range(3)]
        for gateway in (holder, runnable, standing):
            clean.callback(gateway.http.close)
        sid = standing.open({"mode": "persistent", "pool": "small"})
        clean.callback(standing.close, sid)
        sql(standing, sid, f"CREATE TABLE {table}(n BIGINT)")
        clean.callback(sql, standing, sid, f"DROP TABLE IF EXISTS {table}")
        quota, ceiling = one_slot(api, clean)
        with ThreadPoolExecutor(max_workers=1) as pool, ExitStack() as holder_session:
            status, opened = open_child(holder, original, "model.priority_holder")
            require(status < 300, "ordinary holder did not open")
            holder_id = opened["session_id"]
            holder_session.callback(holder.close, holder_id)
            first = read_worker(api, opened)
            sql(holder, holder_id, "BEGIN")
            sql(holder, holder_id, f"INSERT INTO {table} VALUES (99)")
            sql(holder, holder_id, "ROLLBACK")
            sql(holder, holder_id, "BEGIN")
            sql(holder, holder_id, f"INSERT INTO {table} VALUES (41)")
            wait_for(
                lambda: (
                    api.read_namespaced_resource_quota(quota, NAMESPACE).status.used["count/pods"]
                    == str(ceiling)
                ),
                "holder did not occupy the last pod slot",
            )
            marks = {"demand_submitted": time.monotonic_ns()}
            incoming = pool.submit(timed_runnable_open, runnable, demand)

            def queued():
                rows = allocations(observer, demand, since, "model.runnable")
                return len(rows) == 1 and not rows[0]["started_at"] and not incoming.done()

            wait_for(queued, "runnable request did not queue behind the holder")
            marks["queue_observed"] = time.monotonic_ns()
            pods = api.list_namespaced_pod(NAMESPACE, label_selector="duckfleet-compute=isolated").items
            require(
                [p.metadata.uid for p in pods] == [first.metadata.uid],
                "the old worker did not own the only slot",
            )
            require(
                sql(standing, sid, f"SELECT n FROM {table}") == [], "an uncommitted or rolled-back row leaked"
            )
            sql(holder, holder_id, f"INSERT INTO {table} VALUES (83)")
            sql(holder, holder_id, "COMMIT")
            marks["commit_acknowledged"] = time.monotonic_ns()
            holder_session.close()
            marks["holder_close_acknowledged"] = time.monotonic_ns()
            wait_for(
                lambda: (
                    not api.list_namespaced_pod(
                        NAMESPACE, field_selector="metadata.name=" + first.metadata.name
                    ).items
                ),
                "ordinary holder remained on the node",
            )
            marks["holder_absence_observed"] = time.monotonic_ns()
            status, opened, sent, received = incoming.result(timeout=40)
            marks["observer_joined"] = time.monotonic_ns()
            require(status < 300 and opened["session_id"], "ordinary runnable caller failed")
            try:
                marks.update(runnable_open_started=sent, runnable_open_received=received)
                second = read_worker(api, opened)
                require(
                    second.metadata.uid != first.metadata.uid and opened["session_id"] != holder_id,
                    "the two independent models shared a pod or session",
                )
                rows = sql(runnable, opened["session_id"], f"SELECT n FROM {table} ORDER BY n")
                require(
                    rows == [{"n": 41}, {"n": 83}], "the runnable caller observed the wrong committed values"
                )
            finally:
                runnable.close(opened["session_id"])
        held = terminal(observer, original, since)
        other = terminal(observer, demand, since)
        require(
            (held["pod_name"], held["session_id"]) == (first.metadata.name, holder_id)
            and (other["pod_name"], other["session_id"]) == (second.metadata.name, opened["session_id"]),
            "terminal history belongs to another worker or session",
        )
        held_sql, next_sql = [
            history(observer, "query_history", QUERY_FIELDS, "accepted_at", inv, since)
            for inv in (original, demand)
        ]
        require(
            len(held_sql) == 7
            and len(next_sql) == 1
            and len({q["request_id"] for q in held_sql + next_sql}) == 8
            and all(q["status"] == "succeeded" and q["session_id"] == holder_id for q in held_sql)
            and next_sql[0]["session_id"] == opened["session_id"]
            and next_sql[0]["status"] == "succeeded",
            "SQL did not settle exactly once in the two expected sessions",
        )
        wait_for(
            lambda: not api.list_namespaced_pod(NAMESPACE, label_selector="duckfleet-compute=isolated").items,
            "an ordinary isolated worker remains",
        )
    start = marks["demand_submitted"]
    release = marks["commit_acknowledged"]
    end = marks["observer_joined"]
    require(
        start <= sent <= marks["queue_observed"] <= release <= received <= end,
        "ordinary timing did not reconcile",
    )
    return {
        "ordinary_readiness_gates": [],
        "holder_history": held,
        "runnable_history": other,
        "holder_uid": first.metadata.uid,
        "runnable_uid": second.metadata.uid,
        "holder_invocation": original,
        "runnable_invocation": demand,
        "holder_queries": held_sql,
        "runnable_queries": next_sql,
        "runnable_rows": rows,
        "quota_pod_ceiling": ceiling,
        "remaining_isolated_pods": 0,
        "handoff_limit_seconds": HANDOFF_SECONDS,
        "events_ns": {k: v - start for k, v in marks.items()},
        "demand_to_open_seconds": (end - start) / 1e9,
        "release_to_open_seconds": (end - release) / 1e9,
        "release_to_caller_response_seconds": (received - release) / 1e9,
        "within_bound": end - release <= HANDOFF_SECONDS * 1_000_000_000,
    }


if __name__ == "__main__":
    url = os.environ["DUCKFLEET_URL"]
    address = urlsplit(url)
    require(
        os.environ.get("DUCKFLEET_KIND_CLUSTER") == "duckfleet-handoff"
        and address.scheme == "http"
        and address.hostname == "127.0.0.1",
        "expected the disposable Kind gateway",
    )
    config.load_kube_config(context=CONTEXT, config_file=os.environ["KUBECONFIG"])
    observer = Gateway(url, os.environ.pop("DUCKFLEET_TOKEN"))
    try:
        result = trial(client.CoreV1Api(), observer, url)
    finally:
        observer.http.close()
    Path(sys.argv[1]).write_text(json.dumps(result, indent=2) + "\n")
    print(
        f"ordinary transaction handoff {result['release_to_open_seconds']:.3f} s, within bound {result['within_bound']}"
    )

"""Observe whether runnable isolated work preserves a claimed transaction in a one-slot Kind trial."""

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import claim_store as store
import psycopg
from claim_priority import HANDOFF_SECONDS
from dbt_blocked import ISOLATED, PERSISTENT
from dispatch_gate import (
    CONTEXT,
    NAMESPACE,
    QUERY_FIELDS,
    allocations,
    dispatch,
    open_child,
    ready_container,
    scoped,
    terminal,
)
from fenced_dispatch import now, transition
from kubernetes import client, config
from session_handoff import Gateway, history, require, sql


def wait_for(check, detail):
    until = time.monotonic() + 30
    while time.monotonic() < until:
        if value := check():
            return value
        time.sleep(0.1)
    raise TimeoutError(detail)


def timed_runnable_open(gateway, invocation):
    started = time.monotonic_ns()
    status, opened = open_child(gateway, invocation, "model.runnable")
    return status, opened, started, time.monotonic_ns()


def one_slot(api, clean):
    baseline = api.read_namespaced_resource_quota("duckfleet", NAMESPACE)
    occupied = int(baseline.status.used["count/pods"])
    quota = api.create_namespaced_resource_quota(
        NAMESPACE,
        {
            "metadata": {"generateName": "priority-transaction-"},
            "spec": {"hard": {"count/pods": str(occupied + 1)}},
        },
    )
    name = quota.metadata.name
    clean.callback(
        api.delete_namespaced_resource_quota,
        name,
        NAMESPACE,
        body=client.V1DeleteOptions(preconditions=client.V1Preconditions(uid=quota.metadata.uid)),
    )

    def published():
        status = api.read_namespaced_resource_quota(name, NAMESPACE).status
        return status and status.used and status.used.get("count/pods") == str(occupied)

    wait_for(published, "one-slot quota did not match the starting inventory")
    return name, occupied + 1


def trial(api, observer, url, directory, active):
    case = "claimed" if active else "unclaimed"
    key, winner, demand = uuid4(), uuid4(), str(uuid4())
    model = "model.priority_holder"
    scope = store.Scope(
        NAMESPACE,
        "priority-" + key.hex[:14],
        str(uuid4()),
        model,
        str(uuid4()),
        1,
        2**31,
        2**31,
        "analyst",
    )
    since = now() - timedelta(seconds=2)
    table = "priority_" + key.hex
    result = {
        "case": case,
        "holder_invocation": scope.invocation,
        "runnable_invocation": demand,
    }
    with ExitStack() as clean:
        token, _ = scoped(
            clean,
            observer,
            "priority",
            ISOLATED,
            principal=scope.principal,
            additional_shapes=(PERSISTENT,),
        )
        holder, runnable, standing = [Gateway(url, token) for _ in range(3)]
        for gateway in (holder, runnable, standing):
            clean.callback(gateway.http.close)
        sid = standing.open({"mode": "persistent", "pool": "small"})
        clean.callback(standing.close, sid)
        sql(standing, sid, f"CREATE TABLE {table}(n BIGINT)")
        clean.callback(sql, standing, sid, f"DROP TABLE IF EXISTS {table}")
        quota, ceiling = one_slot(api, clean)
        with psycopg.connect() as db:
            db.execute(
                "INSERT INTO warm_authority VALUES (%s,%s,'analyst',1,%s,%s)",
                (NAMESPACE, scope.principal, scope.memory_bytes, scope.disk_bytes),
            )
            require(
                store.prepare(db, key, scope, now()) and store.begin_create(db, key, now()),
                "could not reserve the physical worker",
            )
        with ThreadPoolExecutor(max_workers=2) as pool, ExitStack() as holder_session:
            warm_open = pool.submit(open_child, holder, scope.invocation, model)
            warm, uid = ready_container(observer, scope.invocation, since)
            name = warm["pod_name"]
            require(
                transition(store.observe_pod, key, UUID(uid), True, now()),
                "unobserved physical holder",
            )
            require(
                warm["session_id"] is None and not warm_open.done(),
                "unexpected speculative session",
            )
            require(
                not history(
                    observer,
                    "query_history",
                    QUERY_FIELDS,
                    "accepted_at",
                    scope.invocation,
                    since,
                ),
                "unsolicited speculative SQL",
            )
            if active:
                require(
                    transition(store.claim, key, scope, winner, now()) == "ready",
                    "claim failed",
                )
                dispatch(name, uid)
                status, opened = warm_open.result(timeout=35)
                require(status < 300, "claimed session did not open")
                holder_id = opened["session_id"]
                holder_session.callback(holder.close, holder_id)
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
                "holder did not fill the observed quota",
            )
            start = time.monotonic_ns()
            marks = {"demand_submitted": start}
            incoming = pool.submit(timed_runnable_open, runnable, demand)

            def queued():
                rows = allocations(observer, demand, since, "model.runnable")
                return len(rows) == 1 and not rows[0]["started_at"] and not incoming.done()

            wait_for(queued, "runnable session did not reach the occupied slot")
            marks["runnable_queue_observed"] = time.monotonic_ns()
            isolated = api.list_namespaced_pod(NAMESPACE, label_selector="duckfleet-compute=isolated").items
            require(
                [p.metadata.uid for p in isolated] == [uid],
                "unexpected pod while the runnable open was waiting",
            )
            withdrawn = transition(store.withdraw, key, now(), "runnable_demand")
            marks["withdrawal_answered"] = time.monotonic_ns()
            require(
                withdrawn != active,
                "runnable demand displaced a claim or left an unclaimed worker",
            )
            if active:
                require(
                    not api.read_namespaced_pod(name, NAMESPACE).metadata.deletion_timestamp,
                    "claimed worker is being removed",
                )
                require(
                    sql(standing, sid, f"SELECT n FROM {table}") == [],
                    "uncommitted or rolled-back row leaked",
                )
                sql(holder, holder_id, f"INSERT INTO {table} VALUES (83)")
                sql(holder, holder_id, "COMMIT")
                release = marks["commit_acknowledged"] = time.monotonic_ns()
                holder_session.close()
                marks["holder_close_acknowledged"] = time.monotonic_ns()
                require(
                    transition(store.end_dispatch, key, winner, now(), "completed"),
                    "claim did not finish",
                )
            else:
                release = marks["holder_delete_requested"] = time.monotonic_ns()
                api.delete_namespaced_pod(
                    name,
                    NAMESPACE,
                    body=client.V1DeleteOptions(
                        grace_period_seconds=0,
                        preconditions=client.V1Preconditions(uid=uid),
                    ),
                )
                marks["holder_delete_acknowledged"] = time.monotonic_ns()
                status, opened = warm_open.result(timeout=35)
                marks["withdrawn_open_joined"] = time.monotonic_ns()
                require(
                    status >= 400 and not opened.get("session_id"),
                    "withdrawn holder opened a session",
                )
            wait_for(
                lambda: not api.list_namespaced_pod(NAMESPACE, field_selector="metadata.name=" + name).items,
                "old physical holder still exists",
            )
            marks["holder_absence_observed"] = time.monotonic_ns()
            require(
                transition(store.confirm_removed, key, now(), absent=True),
                "capacity hold did not retire",
            )
            marks["hold_release_confirmed"] = time.monotonic_ns()
            other, other_uid = ready_container(observer, demand, since)
            marks["runnable_container_ready_observed"] = time.monotonic_ns()
            require(other_uid != uid, "runnable work reused the holder's physical identity")
            marks["dispatch_patch_started"] = time.monotonic_ns()
            dispatch(other["pod_name"], other_uid)
            marks["dispatch_patch_acknowledged"] = time.monotonic_ns()
            status, opened, sent, received = incoming.result(timeout=40)
            require(status < 300 and opened["session_id"], "runnable session failed")
            ready = time.monotonic_ns()
            marks.update(runnable_open_started=sent, runnable_open_received=received, observer_joined=ready)
            try:
                require(
                    start <= sent <= marks["runnable_queue_observed"] <= release
                    <= marks["dispatch_patch_started"] <= received <= ready,
                    "handoff does not reconcile to the caller's open interval",
                )
                rows = sql(runnable, opened["session_id"], f"SELECT n FROM {table} ORDER BY n")
                require(
                    rows == ([{"n": 41}, {"n": 83}] if active else []),
                    "runnable caller read the wrong transaction",
                )
            finally:
                runnable.close(opened["session_id"])
        old_history = terminal(observer, scope.invocation, since)
        new_history = terminal(observer, demand, since)
        holder_sql = history(
            observer,
            "query_history",
            QUERY_FIELDS,
            "accepted_at",
            scope.invocation,
            since,
        )
        require(
            len(holder_sql) == (7 if active else 0) and all(q["status"] == "succeeded" for q in holder_sql),
            "the holder's SQL was lost, repeated or executed without dispatch",
        )
        require(
            all(q["session_id"] == old_history["session_id"] for q in holder_sql),
            "holder session identity changed",
        )
        require(
            new_history["session_id"] == opened["session_id"]
            and new_history["pod_name"] == other["pod_name"],
            "runnable lineage disagrees with terminal history",
        )
        wait_for(
            lambda: not api.list_namespaced_pod(NAMESPACE, label_selector="duckfleet-compute=isolated").items,
            "an isolated worker remains",
        )
        demand_sql = history(observer, "query_history", QUERY_FIELDS, "accepted_at", demand, since)
        require(
            len(demand_sql) == 1
            and demand_sql[0]["session_id"] == new_history["session_id"]
            and demand_sql[0]["status"] == "succeeded",
            "runnable SQL identity diverged",
        )
        require(
            old_history["pod_name"] == name and old_history["session_id"] == (holder_id if active else None),
            "terminal holder lineage diverged",
        )
        result.update(
            runnable_queries=demand_sql,
            holder_uid=uid,
            runnable_uid=other_uid,
            quota_pod_ceiling=ceiling,
            withdrawn=withdrawn,
            holder_queries=holder_sql,
            runnable_rows=rows,
            holder_history=old_history,
            runnable_history=new_history,
            demand_to_open_seconds=(ready - start) / 1e9,
            release_to_open_seconds=(ready - release) / 1e9,
            caller_open_seconds=(received - sent) / 1e9,
            release_to_caller_response_seconds=(received - release) / 1e9,
            handoff_events_ns={name: stamp - start for name, stamp in marks.items()},
            remaining_isolated_pods=0,
            handoff_limit_seconds=HANDOFF_SECONDS,
            within_bound=ready - (release if active else start) <= HANDOFF_SECONDS * 1_000_000_000,
        )
    (directory / f"priority-transaction-{case}.json").write_text(json.dumps(result, indent=2) + "\n")
    return result


def main():
    url = os.environ["DUCKFLEET_URL"]
    address = urlsplit(url)
    require(
        os.environ.get("DUCKFLEET_KIND_CLUSTER") == "duckfleet-handoff"
        and address.scheme == "http"
        and address.hostname == "127.0.0.1",
        "expected disposable Kind gateway",
    )
    config.load_kube_config(context=CONTEXT, config_file=os.environ["KUBECONFIG"])
    gateway = Gateway(url, os.environ.pop("DUCKFLEET_TOKEN"))
    try:
        cases = [
            trial(client.CoreV1Api(), gateway, url, Path(sys.argv[1]), active) for active in (False, True)
        ]
        for case in cases:
            print(
                f"{case['case']}: demand to open {case['demand_to_open_seconds']:.3f}s, "
                f"release to open {case['release_to_open_seconds']:.3f}s, "
                f"within registered bound {case['within_bound']}",
                flush=True,
            )
    finally:
        gateway.http.close()


if __name__ == "__main__":
    main()

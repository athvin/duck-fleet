"""Observe a real isolated worker before opening its user session in disposable Kind."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import json
import os
import socket
from pathlib import Path
import subprocess
import sys
import time
from uuid import uuid4

from session_handoff import Gateway, history, lost_write, request, require, sql


GATE = "trial.duckfleet.dev/Dispatched"
CONTEXT = "kind-duckfleet-handoff"
NAMESPACE = "duckfleet-dev"
POD_FIELDS = ["pod_name", "session_id", "started_at", "ready_at", "ended_at", "state", "failure_kind"]
QUERY_FIELDS = ["request_id", "session_id", "status", "model_id"]


def kube(*args):
    return subprocess.check_output(["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE, *args], text=True, timeout=15)


def scoped(cleanup, operator, label, compute, *, principal=None, additional_shapes=()):
    principal = principal or label + "-" + uuid4().hex[:12]
    credential = request(operator, "POST", "/v1/credentials", {"principal": principal, "expires_seconds": 900})
    live = True

    def revoke():
        nonlocal live
        if live:
            request(operator, "DELETE", "/v1/credentials/" + credential["credential_id"])
            live = False

    cleanup.callback(revoke)
    request(operator, "PUT", f"/v1/principals/{principal}/policy",
            {"roles": ["analyst"], "permissions": [], "disabled": False, "compute": [compute, *additional_shapes]})
    return credential["token"], revoke


def open_child(client, invocation, model="model.gated_child"):
    payload = {"compute": {"cpu": 1, "memory": "2Gi", "disk": "2Gi"},
               "context": {"dbt": {"invocation_id": invocation, "node_id": model}}}
    client.http.request("POST", client.prefix + "/v1/sessions", json.dumps(payload).encode(), client.headers)
    with client.http.getresponse() as res:
        return res.status, json.loads(res.read())


def allocations(observer, invocation, since, model):
    rows = history(observer, "compute_history", [*POD_FIELDS, "model_id"], "requested_at", invocation, since)
    return rows if model is None else [r for r in rows if r["model_id"] == model]


def ready_container(observer, invocation, since, model=None):
    deadline = time.monotonic() + 80
    while time.monotonic() < deadline:
        rows = allocations(observer, invocation, since, model)
        require(len(rows) <= 1, "an open created multiple allocations")
        if rows and rows[0]["started_at"]:
            pod = json.loads(kube("get", "pod", rows[0]["pod_name"], "-o", "json"))
            configured = {g["conditionType"] for g in pod["spec"].get("readinessGates", [])}
            require(GATE in configured, "the test pod has no dispatch gate")
            conditions = {c["type"]: c["status"] for c in pod.get("status", {}).get("conditions", [])}
            if conditions.get("ContainersReady") == "True":
                require(conditions.get("Ready") == "False", "gateway could already open a session")
                return rows[0], pod["metadata"]["uid"]
        time.sleep(0.2)
    raise RuntimeError("physical worker did not pass its own readiness probe while dispatch was held")


def dispatch(pod, uid):
    # Kubernetes merges status.conditions by type. The UID makes a replacement
    # object ineligible for a delayed patch from an earlier trial.
    patch = {"metadata": {"uid": uid}, "status": {"conditions": [
        {"type": GATE, "status": "True", "reason": "FixtureDispatched",
         "lastTransitionTime": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}]}}
    kube("patch", "pod", pod, "--subresource=status", "--type=strategic", "-p", json.dumps(patch))


def run_case(operator, url, output, revoke_at_dispatch):
    origin = time.monotonic_ns()
    elapsed = lambda: round((time.monotonic_ns() - origin) / 1e6, 3)
    invocation = str(uuid4())
    since = datetime.now(timezone.utc) - timedelta(seconds=2)
    table = "gated_" + uuid4().hex
    result = {"invocation": invocation, "revoke_before_dispatch": revoke_at_dispatch}
    with ExitStack() as cleanup:
        def named(token):
            client = Gateway(url, token)
            cleanup.callback(client.http.close)
            return client

        shape = {"cpu": 1, "disk_bytes": 2**31}
        parent_token, _ = scoped(cleanup, operator, "parent", {**shape, "mode": "persistent", "pool": "small", "memory_bytes": 2**30})
        child_token, revoke = scoped(cleanup, operator, "child", {**shape, "mode": "isolated", "pool": None, "memory_bytes": 2**31})
        parent, child, opener = named(parent_token), named(child_token), named(child_token)
        parent_id = parent.open({"pool": "small", "mode": "persistent"})
        cleanup.callback(parent.close, parent_id)
        sql(parent, parent_id, f"CREATE TABLE {table} (n bigint)")
        cleanup.callback(sql, parent, parent_id, f"DROP TABLE IF EXISTS {table}")
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(open_child, opener, invocation)
            before, uid = ready_container(operator, invocation, since)
            pod = before["pod_name"]
            try:
                require(not pending.done() and before["session_id"] is None and before["ready_at"] is None,
                        "a session opened before dispatch")
                require(not history(operator, "query_history", QUERY_FIELDS, "accepted_at", invocation, since),
                        "a statement ran before dispatch")
                result.update(pod=pod, uid=uid, pre_dispatch_history=before,
                              worker_health_probe_passed_ms=elapsed(), pre_dispatch_statements=0)
                sql(parent, parent_id, "BEGIN TRANSACTION")
                sql(parent, parent_id, f"INSERT INTO {table} VALUES (41)")
                sql(parent, parent_id, "COMMIT")
                result["parent_commit_ack_ms"] = elapsed()
                if revoke_at_dispatch:
                    revoke()
                    result["credential_revoked_ms"] = elapsed()
            finally:
                result["dispatch_gate_release_ms"] = elapsed()
                dispatch(pod, uid)
            status, value = pending.result(timeout=40)
        result.update(open_http=status, open_response_ms=elapsed())
        if revoke_at_dispatch:
            require(status in (401, 403) and not value.get("session_id"), "revoked credential opened the worker")
            result["refusal_kind"] = value.get("failure_kind")
        else:
            require(status in (200, 201) and value["placement"]["worker_id"] == pod, "dispatch lost the prepared worker")
            session = value["session_id"]
            cleanup.callback(child.close, session)
            result.update(session=session, worker_boot=value["placement"]["worker_boot_id"])
            require(sql(child, session, f"SELECT n FROM {table}") == [{"n": 41}], "late parent commit was invisible")
            result["write"] = lost_write(opener, child, session, table)
            require(result["write"]["history_session"] == session, "accepted write lost its session")
            result["values"] = sql(child, session, f"SELECT n FROM {table} ORDER BY n")
            require(result["values"] == [{"n": 41}, {"n": 83}], "accepted child write was lost or repeated")
    result["state"] = "handoff_verified"
    output.write_text(json.dumps(result, indent=2) + "\n")
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        rows = history(operator, "compute_history", POD_FIELDS, "requested_at", invocation, since)
        if len(rows) == 1 and rows[0]["ended_at"]:
            break
        time.sleep(0.3)
    else:
        raise RuntimeError("gated worker was not retired")
    require(rows[0]["pod_name"] == result["pod"] and rows[0]["session_id"] == result.get("session"),
            "terminal physical allocation had an unexpected session")
    statements = history(operator, "query_history", QUERY_FIELDS, "accepted_at", invocation, since)
    expected_statements = 0 if revoke_at_dispatch else 3
    require(len(statements) == expected_statements and all(r["status"] == "succeeded" for r in statements),
            "unexpected SQL in the model session")
    result.update(state="complete", terminal_history=rows[0], model_statements=len(statements))
    output.write_text(json.dumps(result, indent=2) + "\n")
    print(f"gated worker, revocation={revoke_at_dispatch}, {len(statements)} accepted statements", flush=True)


def terminal(observer, invocation, since, timeout=90, model=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        rows = allocations(observer, invocation, since, model)
        if len(rows) == 1 and rows[0]["ended_at"]:
            return rows[0]
        time.sleep(0.3)
    raise TimeoutError("physical allocation remained live beyond the reconciliation deadline")


def interrupted_case(operator, url, output, abandon):
    invocation = str(uuid4())
    since = datetime.now(timezone.utc) - timedelta(seconds=2)
    result = {"case": "client_disconnect" if abandon else "readiness_timeout", "invocation": invocation}
    with ExitStack() as cleanup:
        shape = {"mode": "isolated", "pool": None, "cpu": 1, "memory_bytes": 2**31, "disk_bytes": 2**31}
        token, _ = scoped(cleanup, operator, "interrupted", shape)
        client = Gateway(url, token)
        cleanup.callback(client.http.close)
        with ThreadPoolExecutor(max_workers=1) as pool:
            opener = pool.submit(open_child, client, invocation)
            before, uid = ready_container(operator, invocation, since)
            require(before["session_id"] is None and not opener.done(), "child was admitted before its gate")
            result.update(pod=before["pod_name"], uid=uid, pre_dispatch_history=before)
            started = time.monotonic()
            if abandon:
                # The caller exits without reading headers. Release the separate
                # readiness gate afterwards to expose a race with gateway cleanup.
                require(client.http.sock is not None, "no connection available to disconnect")
                client.http.sock.shutdown(socket.SHUT_RDWR)
                try:
                    opener.result(timeout=5)
                except OSError:
                    pass
                else:
                    raise RuntimeError("disconnected caller received a session")
                client.http.close()
                dispatch(before["pod_name"], uid)
            else:
                status, error = opener.result(timeout=70)
                require(status >= 400 and not error.get("session_id"), "unready worker admitted a session")
                result.update(open_http=status, failure_kind=error.get("failure_kind"))
        result["state"] = "caller_ended"
        output.write_text(json.dumps(result, indent=2) + "\n")
        try:
            ended = terminal(operator, invocation, since)
            result["automatic_terminal"] = True
        except TimeoutError:
            live = history(operator, "compute_history", POD_FIELDS, "requested_at", invocation, since)
            require(abandon and len(live) == 1 and live[0]["session_id"],
                    "unclaimed allocation could not be reconciled by its owning test client")
            result.update(automatic_terminal=False, at_deadline=live[0],
                          seconds_before_fixture_cleanup=round(time.monotonic() - started, 3))
            output.write_text(json.dumps(result, indent=2) + "\n")
            client.close(live[0]["session_id"])
            ended = terminal(operator, invocation, since)
        elapsed = time.monotonic() - started
        require(ended["pod_name"] == before["pod_name"], "physical worker changed")
        require(not history(operator, "query_history", QUERY_FIELDS, "accepted_at", invocation, since),
                "interrupted worker executed model SQL")
        if not abandon:
            require(ended["session_id"] is None, "failed startup left a user session")
        result.update(terminal_history=ended, model_statements=0, observed_terminal_seconds=round(elapsed, 3))
        if not abandon:
            # Retry only a definite failed open. The new authorized attempt gets a
            # distinct identity. It runs one checked read on the normal SQL path.
            recovery = str(uuid4())
            with ThreadPoolExecutor(max_workers=1) as pool:
                opener = pool.submit(open_child, client, recovery)
                ready, next_uid = ready_container(operator, recovery, since)
                require(next_uid != uid, "recovery adopted the failed physical pod")
                dispatch(ready["pod_name"], next_uid)
                status, value = opener.result(timeout=40)
            require(status in (200, 201) and value["placement"]["worker_id"] == ready["pod_name"], "recovery open failed")
            sid = value["session_id"]
            try:
                require(sql(client, sid, "SELECT 42::bigint AS answer") == [{"answer": 42}], "recovery result changed")
            finally:
                client.close(sid)
            recovered = terminal(operator, recovery, since)
            rows = history(operator, "query_history", QUERY_FIELDS, "accepted_at", recovery, since)
            require(recovered["session_id"] == sid and len(rows) == 1 and rows[0]["status"] == "succeeded",
                    "recovery did not produce one session and one successful read")
            result["recovery"] = {"invocation": recovery, "uid": next_uid, "terminal_history": recovered,
                                  "accepted_statements": 1, "answer": 42}
    result["state"] = "complete"
    output.write_text(json.dumps(result, indent=2) + "\n")
    print(f"{result['case']}: terminal allocation and zero model statements", flush=True)


def main(directory):
    directory.mkdir(parents=True, exist_ok=True)
    url = os.environ["DUCKFLEET_URL"]
    operator = Gateway(url, os.environ.pop("DUCKFLEET_TOKEN"))
    try:
        for n, revoked in enumerate((False, True)):
            run_case(operator, url, directory / f"gated-{n}.json", revoked)
        for mode, abandon in (("timeout", False), ("disconnected", True)):
            interrupted_case(operator, url, directory / f"{mode}.json", abandon)
    finally:
        operator.http.close()


if __name__ == "__main__":
    main(Path(sys.argv[1]))

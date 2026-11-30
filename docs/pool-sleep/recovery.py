"""Observe interrupted opens against the disposable one-slot pool wake fixture."""
import argparse
import http.client
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from uuid import uuid4

import pyarrow.ipc

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "client-timing"))
from direct import Gateway

CONTEXT = "kind-duckfleet-pool-wake"
WORKER = "deployment/worker-pool-interactive-0"
LABEL = "trial.duckfleet.dev/pool-wake"
NODE = "duckfleet-pool-wake-control-plane"
DEADLINE = 30


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def kube(*args):
    return subprocess.check_output(
        ["kubectl", "--context", CONTEXT, "--namespace", "duckfleet-dev", *args],
        text=True, timeout=20).strip()


def resource(*args):
    return json.loads(kube("get", *args, "-o", "json"))


def pods(selector):
    return resource("pods", "-l", selector)["items"]


def until(message, observe, timeout=60):
    limit = time.monotonic() + timeout
    while time.monotonic() < limit:
        value = observe()
        if value:
            return value
        time.sleep(.25)
    raise RuntimeError("timed out waiting for " + message)


def rows(statement):
    raw = kube("exec", "statefulset/duckfleet-postgres", "--", "psql", "-XqAt",
               "-v", "ON_ERROR_STOP=1", "-U", "duckfleet", "-d", "platform", "-c",
               "SELECT coalesce(json_agg(t), '[]') FROM (" + statement + ") t")
    return json.loads(raw)


def spans(principal):
    require(re.fullmatch(r"wake-[a-f0-9]{32}", principal), "unexpected experiment principal")
    return rows("SELECT open_span_id, scope, session_id, opened_at, closed_at, finished_at, error "
                f"FROM session_events WHERE principal='{principal}' ORDER BY provisioning_started_at")


def queries(principal):
    require(re.fullmatch(r"wake-[a-f0-9]{32}", principal), "unexpected experiment principal")
    return rows("SELECT query_id, session_id, status FROM query_history "
                f"WHERE principal='{principal}' ORDER BY accepted_at")


def request(client, method, path, body=None):
    with client.request(method, path, body) as res:
        raw = res.read()
        return json.loads(raw) if raw else None


def pending_open(client, pool):
    body = {"context": {"connection_name": "pool-wake-recovery"},
            "compute": {"mode": "persistent", "pool": pool}}
    client.http.request("POST", client.prefix + "/v1/sessions", json.dumps(body).encode(), client.headers)


def outcome(client):
    with client.http.getresponse() as res:
        return res.status, json.load(res)


def expected_failure(client, status, kind):
    actual, body = outcome(client)
    require((actual, body.get("failure_kind")) == (status, kind),
            f"expected {status}/{kind}, received {actual}/{body.get('failure_kind')}")
    return {"http": actual, "failure_kind": kind}


def worker_state():
    deployment = resource(WORKER)
    return {"generation": deployment["metadata"]["generation"], "desired": deployment["spec"]["replicas"],
            "ready": deployment["status"].get("readyReplicas", 0)}


def pending_uid():
    workers = pods("duckfleet-pool=interactive")
    if len(workers) == 1 and not workers[0]["spec"].get("nodeName") and workers[0]["status"]["phase"] == "Pending":
        return workers[0]["metadata"]["uid"]
    return None


def gateway_uid():
    gateways = pods("app=duckfleet-gateway")
    require(len(gateways) == 1, "expected one gateway")
    return gateways[0]["metadata"]["uid"]


def prove_slot(client, pool, principal, *, check_duplicate=False):
    started = time.monotonic()
    pending_open(client, pool)
    status, opened = outcome(client)
    open_ms = round((time.monotonic() - started) * 1000)
    require(200 <= status < 300,
            f"open on {pool} returned HTTP {status}: {opened.get('failure_kind')} / {opened.get('error')}")
    session = opened["session_id"]
    path = f"/v1/sessions/{session}/queries"
    accepted = []

    def execute(sql):
        body = {"request_id": str(uuid4()), "sql": sql}
        with client.request("POST", path, body) as res:
            result = pyarrow.ipc.open_stream(res.read()).read_all().to_pylist()
        accepted.append({"query_id": body["request_id"], "session_id": session, "status": "succeeded"})
        return body, result

    proof = {"worker_id": opened["placement"]["worker_id"], "session_id": session, "open_ms": open_ms}
    try:
        if check_duplicate:
            execute("CREATE TEMP TABLE wake_once (answer INTEGER)")
            insertion, result = execute("INSERT INTO wake_once VALUES (42) RETURNING answer")
            require(result == [{"answer": 42}], "accepted write returned the wrong value")
            client.http.request("POST", client.prefix + path, json.dumps(insertion).encode(), client.headers)
            proof["duplicate"] = expected_failure(client, 409, "duplicate_request")
            _, result = execute("SELECT count(*) AS copies, sum(answer) AS total FROM wake_once")
            require(result == [{"copies": 1, "total": 42}], "retried request changed the table twice")
            proof["copies"] = 1
        else:
            _, result = execute("SELECT 42 AS answer")
            require(result == [{"answer": 42}], "wrong answer on recovered slot")
    finally:
        client.close(session)
    observed = queries(principal)
    require(all(row in observed for row in accepted), "accepted statement absent from durable history")
    return {**proof, "answer": 42, "accepted": accepted}


def blocked_span(principal, earlier):
    for span in spans(principal):
        if span["open_span_id"] not in earlier and not span["finished_at"] and not span["session_id"]:
            return span["open_span_id"]
    return None


def before(record, url, operator):
    starting = worker_state()
    require(starting["desired"] == 0 and not pods("duckfleet-pool=interactive"), "worker started awake")
    gateway = gateway_uid()
    gate = {"spec": {"template": {"spec": {"nodeSelector": {LABEL: "ready"}}}}}
    require(LABEL not in resource("node", NODE)["metadata"]["labels"], "worker node already eligible")
    kube("patch", WORKER, "--type=merge", "-p", json.dumps(gate))
    baseline = worker_state()
    principal = "wake-" + uuid4().hex
    credential = request(operator, "POST", "/v1/credentials", {"principal": principal, "expires_seconds": 900})
    # The replacement gateway revokes the credential. Only its public lookup ID crosses the restart.
    record("fixture", {"principal": principal, "credential_id": credential["credential_id"],
                       "gateway_uid": gateway, "baseline": baseline, "wake_deadline_seconds": DEADLINE})
    client = Gateway(url, credential["token"])
    caller = Gateway(url, credential["token"])
    try:
        pending_open(client, "interactive")
        status, denied = outcome(client)
        require(status == 403 and worker_state() == baseline, "unauthorized open changed replica state")
        record("denied", {"http": status, "failure_kind": denied.get("failure_kind")})
        grants = [{"mode": "persistent", "pool": p, "cpu": 1, "memory_bytes": 2**30, "disk_bytes": 2**31}
                  for p in ("small", "interactive")]
        request(operator, "PUT", f"/v1/principals/{principal}/policy",
                {"roles": ["analyst"], "permissions": [], "disabled": False, "compute": grants})

        pending_open(caller, "interactive")
        uid = until("one unscheduled worker", pending_uid)
        pending_open(client, "small")
        record("capacity", expected_failure(client, 429, "capacity"))
        abandoned = time.monotonic()
        caller.http.close()
        until("canceled open", lambda: any(s["error"] == "canceled" for s in spans(principal)),
              timeout=DEADLINE)
        record("canceled", {"observed_ms": round((time.monotonic() - abandoned) * 1000),
                            "pending_uid": uid, "slot_probe": prove_slot(client, "small", principal)})

        started = time.monotonic()
        pending_open(client, "interactive")
        expired = expected_failure(client, 408, "queue_timeout")
        elapsed = time.monotonic() - started
        require(DEADLINE <= elapsed < DEADLINE + 15, f"wake deadline observed at {elapsed:.3f}s")
        record("deadline", {**expired, "elapsed_seconds": elapsed, "slot_probe": prove_slot(client, "small", principal)})
        # A denial can be classified before the gateway starts a provisioning span.
        failures = [s["error"] for s in spans(principal) if s["error"] not in ("forbidden", None)]
        require(sorted(failures) == ["canceled", "capacity", "queue_timeout"], f"failure spans: {failures}")
        require(all(not s["opened_at"] and not s["session_id"] for s in spans(principal) if s["error"]),
                "a rejected wake obtained a session")
        require(len(queries(principal)) == 2, "unexpected accepted statement before restart")

        earlier = {s["open_span_id"] for s in spans(principal)}
        pending_open(caller, "interactive")
        span = until("next waiting open", lambda: blocked_span(principal, earlier))
        expected = {"generation": baseline["generation"] + 1, "desired": 1, "ready": 0}
        require(worker_state() == expected and pending_uid() == uid, "waiters did not share a single physical wake")
        record("restarting", {"span": span, "worker": expected, "pending_uid": uid})
        kube("rollout", "restart", "deployment/server")
        try:
            record("interrupted_client", expected_failure(caller, 408, "queue_timeout"))
        except (http.client.RemoteDisconnected, ConnectionResetError, BrokenPipeError) as exc:
            record("interrupted_client", {"transport": type(exc).__name__})
    finally:
        caller.http.close()
        client.http.close()


def after(evidence, record, url, operator):
    fixture = evidence["fixture"]
    principal = fixture["principal"]
    gateway = gateway_uid()
    require(gateway != fixture["gateway_uid"], "old gateway still active")
    prior = evidence["restarting"]
    require(worker_state() == prior["worker"] and pending_uid() == prior["pending_uid"],
            "gateway replacement duplicated or abandoned the pending worker")
    interrupted, = [s for s in spans(principal) if s["open_span_id"] == prior["span"]]
    require(interrupted["session_id"] is None and interrupted["opened_at"] is None, "interrupted open obtained a session")
    record("replaced", {"gateway_uid": gateway, "interrupted_span": interrupted})
    request(operator, "DELETE", "/v1/credentials/" + fixture["credential_id"])
    credential = request(operator, "POST", "/v1/credentials", {"principal": principal, "expires_seconds": 600})
    client = Gateway(url, credential["token"])
    try:
        kube("label", "node", NODE, LABEL + "=ready")
        replay = prove_slot(client, "interactive", principal, check_duplicate=True)
        workers = pods("duckfleet-pool=interactive")
        require(len(workers) == 1 and workers[0]["metadata"]["uid"] == prior["pending_uid"],
                "successful caller used a different physical worker")
        worker, = [c for c in workers[0]["spec"]["containers"] if c["name"] == "worker"]
        limits = worker["resources"]["limits"]
        require(limits["cpu"] == "1" and limits["memory"] == "1Gi", "worker exceeded the declared resource shape")
        expected = [evidence["canceled"]["slot_probe"], evidence["deadline"]["slot_probe"], replay]
        require(queries(principal) == [row for probe in expected for row in probe["accepted"]],
                "statement history did not match the verified client results")
        final_spans = spans(principal)
        require(sorted(s["session_id"] for s in final_spans if s["session_id"]) ==
                sorted(p["session_id"] for p in expected), "unexpected open sessions")
        require(all(s["closed_at"] for s in final_spans if s["session_id"]), "a session did not close")
        record("recovered", {"slot_probe": replay, "worker_limits": limits, "spans": final_spans,
                             "statements": queries(principal)})
        until("pool to drain", lambda: worker_state()["desired"] == 0 and not pods("duckfleet-pool=interactive"), 150)
        drained = worker_state()
        require(drained["generation"] == fixture["baseline"]["generation"] + 2, "unexpected replica transitions")
        record("drained", drained)
    except Exception as error:
        record("recovery_error", str(error))
        fleet = request(operator, "GET", "/v1/workers")
        fields = ("endpoint", "worker_id", "pool", "state", "ready", "draining", "last_success_at",
                  "cpu", "memory_bytes", "disk_bytes", "max_sessions", "open_sessions")
        record("at_failure", {"worker": worker_state(), "spans": spans(principal), "statements": queries(principal),
                              "fleet": [{k: worker.get(k) for k in fields} for worker in fleet["workers"]]})
        raise
    finally:
        client.http.close()
        request(operator, "DELETE", "/v1/credentials/" + credential["credential_id"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("before", "after"))
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    url = os.environ["DUCKFLEET_URL"]
    require(re.fullmatch(r"http://127\.0\.0\.1:\d+", url), "expected forwarded loopback gateway")
    path = args.output / "recovery.json"
    evidence = json.loads(path.read_text()) if args.phase == "after" else {}

    def record(key, value):
        evidence[key] = value
        path.write_text(json.dumps(evidence, indent=2) + "\n")
        print(key, flush=True)

    operator = Gateway(url, os.environ["DUCKFLEET_TOKEN"])
    try:
        if args.phase == "before":
            before(record, url, operator)
        else:
            after(evidence, record, url, operator)
    finally:
        operator.http.close()


if __name__ == "__main__":
    main()

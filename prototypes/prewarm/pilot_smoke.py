"""Run one unpaired, unpaused orders build on the explicitly disposable handoff cluster."""

import contextlib
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import claim_budget
import claim_store as store
import psycopg
from dbt_blocked import ISOLATED, PERSISTENT, stop_process
from dbt_handoff import loopback
from dispatch_gate import CONTEXT, GATE, NAMESPACE, scoped
from evaluation_projects import expected, write_project
from fenced_dispatch import now
from kind_capture import dbt
from kubernetes import client, config
from live_forecast import FROZEN, TRAINING_SHA256, Forecast, monitor
from pilot_capacity import inspect, worker_template
from pilot_dispatch import Gates
from pilot_router import PilotRouter
from session_handoff import Gateway, history, require, sql


class LivePlan(Forecast):
    """The scheduler observer records offers while a separate loop checks live placement."""

    def __init__(self, *args, router):
        super().__init__(*args)
        self.router = router
        self.lock = threading.Lock()

    def accept(self, record):
        with self.lock:
            changed = super().accept(record)
            if changed and self.trace and not self.router.invocation:
                self.router.announce(self.trace)
            return changed

    def tick(self, received_ns):
        with self.lock:
            super().tick(received_ns)

    def dispatched(self, node):
        with self.lock:
            return node in self.dispatches

    def snapshot(self):
        with self.lock:
            return dict(self.offers), dict(self.dispatches)


def collect(path, directory, api, observer, clean, token, principal, schema):
    url = os.environ["DUCKFLEET_URL"]
    spec = worker_template(api)
    require(
        {"conditionType": GATE} in spec["readinessGates"],
        "missing physical dispatch gate",
    )
    baseline = inspect(api, spec)
    require(len(baseline["nodes"]) == 1, "unverified smoke host")
    digest = write_project(path, "orders", schema)
    frozen = FROZEN.read_bytes()
    require(
        hashlib.sha256(frozen).hexdigest() == TRAINING_SHA256, "training inputs changed"
    )
    hist = next(
        h
        for h in json.loads(frozen)["histories"]
        if (h["project"], h["threads"]) == ("orders", 1)
    )
    require(hist["project_sha256"] == digest, "smoke project changed")
    typed = {n for n, v in hist["nodes"].items() if "shape" in v}
    router = PilotRouter(typed)
    checker = Gateway(url, token)
    clean.callback(checker.http.close)
    sid = checker.open({"mode": "persistent", "pool": "small"})
    clean.callback(checker.close, sid)
    clean.callback(sql, checker, sid, f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
    dbt(path, token, "parse")
    planner = LivePlan(
        hist,
        json.loads((path / "target/manifest.json").read_text()),
        digest,
        "single Kind node ready before trial",
        router=router,
    )
    endpoint = clean.enter_context(loopback(url, token, router))
    trace = path / "logs/schedule.jsonl"
    since = now() - timedelta(seconds=2)
    state = {
        "kind": "unpaired functional smoke",
        "training_sha256": TRAINING_SHA256,
        "project_sha256": digest,
        "baseline": baseline,
        "success": False,
    }
    evidence = directory / "pilot-orders-unpaired.json"
    evidence.write_text(json.dumps(state, indent=2) + "\n")
    with ThreadPoolExecutor(max_workers=2) as pool:
        gates = Gates(
            url, token, principal, api, observer, router, pool, since, spec, True
        )
        done, errors = threading.Event(), []
        watcher = threading.Thread(target=monitor, args=(trace, planner, done, errors))
        watcher.start()
        try:
            with (path / "build.log").open("w") as log:
                proc = subprocess.Popen(
                    [
                        "dbt",
                        "--profiles-dir",
                        ".",
                        "build",
                        "--threads",
                        "1",
                        "--otel-file-name",
                        "schedule.jsonl",
                        "--show",
                        "taskgraph",
                        "taskdispatch",
                    ],
                    cwd=path,
                    env={
                        **os.environ,
                        "DUCKFLEET_URL": endpoint,
                        "DUCKFLEET_TOKEN": token,
                        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
                    },
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
                try:
                    start = time.monotonic()
                    while proc.poll() is None:
                        require(
                            time.monotonic() - start < 190,
                            "orders smoke exceeded its limit",
                        )
                        if errors:
                            raise errors[0]
                        offers, dispatches = planner.snapshot()
                        for node, offer in offers.items():
                            gates.offer(node, offer["received_ns"], planner.dispatched)
                        gates.reconcile(dispatches)
                        time.sleep(0.1)
                    state["dbt_exit"] = proc.returncode
                    state["build_seconds"] = time.monotonic() - start
                    require(
                        proc.returncode == 0 and not router.errors,
                        f"dbt exit {proc.returncode}, handler errors {router.errors}",
                    )
                finally:
                    stop_process(proc)
        finally:
            done.set()
            watcher.join()
            _, dispatches = planner.snapshot()
            limit = time.monotonic() + 40
            while any(not r.removed for r in gates.holds.values()):
                gates.reconcile(dispatches, stop=True)
                if time.monotonic() >= limit:
                    break
                time.sleep(0.2)
            state.update(
                offers=gates.offers,
                gate_releases=gates.releases,
                forecast=planner.report(),
                remaining_holds=sum(not r.removed for r in gates.holds.values()),
            )
            evidence.write_text(json.dumps(state, indent=2) + "\n")
    if errors:
        raise errors[0]
    require(state["remaining_holds"] == 0, "a physical reservation remains")
    require(not planner.refusal and planner.trace, "forecast had no matching history")
    inv = str(UUID(planner.trace))
    rows = sql(checker, sid, f'SELECT * FROM "{schema}".orders_result ORDER BY segment')
    require(rows == expected("orders"), "orders result differs from generated input")
    fields = [
        "model_id",
        "pod_name",
        "session_id",
        "requested_at",
        "started_at",
        "ready_at",
        "ended_at",
        "state",
        "failure_kind",
        "tags",
    ]
    allocations = history(
        observer, "compute_history", fields, "requested_at", inv, since
    )
    require(
        all(r["ended_at"] for r in allocations), "allocation missing terminal history"
    )
    queries = history(
        observer,
        "query_history",
        ["model_id", "model_run_id", "request_id", "session_id", "status"],
        "accepted_at",
        inv,
        since,
    )
    verdicts = history(
        observer,
        "model_runs",
        ["model_id", "model_run_id", "dbt_status", "statement_count"],
        "started_at",
        inv,
        since,
    )
    outcomes = {}
    for node, attempts in router.attempts.items():
        successful = [a for a in attempts if a.sid]
        require(len(successful) == 1, "model did not own exactly one session")
        a = successful[0]
        statements = [q for q in queries if q["model_id"] == node]
        require(
            len(statements) == len(a.queries) > 0
            and set(a.queries) == {q["request_id"] for q in statements}
            and all(
                q["status"] == "succeeded"
                and q["session_id"] == a.sid
                and q["model_run_id"] == a.run_id
                for q in statements
            ),
            "model query identity diverged",
        )
        runs = [r for r in verdicts if r["model_id"] == node]
        require(
            len(runs) == 1
            and runs[0]["model_run_id"] == a.run_id
            and runs[0]["dbt_status"] == "success"
            and int(runs[0]["statement_count"]) == len(statements),
            "invalid typed dbt result",
        )
        outcomes[node] = {
            "prepared": a.prepared,
            "session": a.sid,
            "model_run_id": a.run_id,
            "query_ids": a.queries,
            "open_statuses": [i.status for i in attempts],
        }
    require(
        any(v["prepared"] for v in outcomes.values()),
        "no speculative worker completed real dbt SQL",
    )
    state.update(
        success=True,
        invocation=inv,
        allocations=allocations,
        checked_rows=rows,
        models=outcomes,
    )
    evidence.write_text(json.dumps(state, indent=2) + "\n")


def main():
    # Only the explicitly created Kind context and loopback gateway are used by this fixture.
    require(
        os.environ.get("DUCKFLEET_KIND_CLUSTER") == "duckfleet-handoff",
        "select the disposable handoff cluster",
    )
    config.load_kube_config(context=CONTEXT, config_file=os.environ["KUBECONFIG"])
    url = os.environ["DUCKFLEET_URL"]
    address = urlsplit(url)
    require(
        address.scheme == "http"
        and address.hostname == "127.0.0.1"
        and address.port
        and address.username is None
        and address.password is None
        and address.path in ("", "/")
        and not address.query
        and not address.fragment,
        "expected the local Kind gateway",
    )
    directory = Path(sys.argv[1])
    with psycopg.connect() as db:
        db.execute(store.SCHEMA)
        db.execute(claim_budget.SCHEMA)
        db.execute(
            "INSERT INTO warm_budget VALUES (%s,2,2,%s,1,1,%s)",
            (NAMESPACE, 2**32, 2**31),
        )
    operator = Gateway(url, os.environ.pop("DUCKFLEET_TOKEN"))
    with contextlib.ExitStack() as clean:
        clean.callback(operator.http.close)
        principal = "pilot-" + uuid4().hex[:16]
        token, _ = scoped(
            clean,
            operator,
            "pilot",
            ISOLATED,
            principal=principal,
            additional_shapes=(PERSISTENT,),
        )
        with psycopg.connect() as db:
            db.execute(
                "INSERT INTO warm_authority VALUES (%s,%s,'analyst',1,%s,%s)",
                (NAMESPACE, principal, 2**31, 2**31),
            )
        path = Path(clean.enter_context(tempfile.TemporaryDirectory()))
        collect(
            path,
            directory,
            client.CoreV1Api(),
            operator,
            clean,
            token,
            principal,
            "pilot_" + uuid4().hex,
        )


if __name__ == "__main__":
    main()

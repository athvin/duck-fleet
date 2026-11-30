"""Compare ordinary dbt dispatch with a claimed worker in an isolated, loopback-only Kind fixture."""

import contextlib
import hmac
import http.client
import http.server
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid4

import claim_store as store
import psycopg
from dbt_blocked import (
    CHILD,
    EXCLUDED,
    ISOLATED,
    PERSISTENT,
    ROOTS,
    TEST,
    consume_first_parent,
    project,
    stop_process,
)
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
from session_handoff import Gateway, history, require, sql

SHAPE = {"cpu": 1, "memory": "2Gi", "disk": "2Gi"}
SESSION_PATH = re.compile(r"/v1/sessions/([0-9a-f-]{36})(?:/(queries|cancel))?")


class Handoff:
    def __init__(self, prepared, model=CHILD):
        self.model = model
        self.prepared = prepared
        self.invocation = None
        self.received = threading.Event()
        self.open_response = Future()
        self.sid = None
        self.run_id = None
        self.open_ns = None
        self.queries = []
        self.errors = []
        self.lock = threading.Lock()

    def recognize(self, body):
        ctx = body["context"]
        if ctx.get("dbt", {}).get("node_id") != self.model:
            return False
        require(
            ctx["dbt"] == {"invocation_id": self.invocation, "node_id": self.model}
            and ctx.get("connection_name") == self.model
            and body["compute"] == SHAPE
            and set(body) == {"compute", "context"}
            and set(ctx) == {"connection_name", "dbt", "model_run_id"},
            "unexpected dbt child context, tags or resource shape",
        )
        with self.lock:
            require(self.run_id is None, "unexpected second child session-open")
            self.run_id = str(UUID(ctx["model_run_id"]))
            self.open_ns = time.time_ns()
            self.received.set()
        return True

    def opening(self, body):
        return self if self.recognize(body) else None

    def session(self, sid):
        return self if self.sid == sid else None

    def finish_open(self, status, payload):
        if status in (200, 201):
            self.sid = payload["session_id"]

    def shutdown(self):
        if not self.open_response.done():
            self.open_response.set_exception(RuntimeError("trial ended"))


@contextlib.contextmanager
def loopback(url, token, handoff):
    address = urlsplit(url)
    require(
        address.scheme == "http"
        and address.hostname in ("localhost", "127.0.0.1", "::1")
        and address.path in ("", "/"),
        "this fixture accepts only a disposable loopback gateway",
    )
    header = "Bearer " + token

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def send(self, status, body, kind):
            self.send_response(status)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def handle_request(self):
            if not hmac.compare_digest(self.headers.get("Authorization", ""), header):
                self.send(401, b"{}", "application/json")
                return
            matched = SESSION_PATH.fullmatch(self.path)
            if not matched and self.path not in (
                "/v1/sessions",
                "/v1/dbt/results",
                "/healthz",
                "/v1/workers",
            ):
                self.send(404, b"{}", "application/json")
                return
            try:
                data = self.rfile.read(int(self.headers.get("Content-Length", 0)))
                opening = None
                if self.command == "POST" and self.path == "/v1/sessions":
                    opening = handoff.opening(json.loads(data))
                if opening and opening.prepared:
                    status, payload = opening.open_response.result(timeout=100)
                    opening.finish_open(status, payload)
                    self.send(status, json.dumps(payload).encode(), "application/json")
                    return
                if matched and matched[2] == "queries" and self.command == "POST":
                    owner = handoff.session(matched[1])
                    if owner:
                        payload = json.loads(data)
                        owner.queries.append(str(UUID(payload["request_id"])))
                        if owner.prepared:
                            # Only the adapter knows its model-run UUID at dispatch.
                            require(payload["context"] == {}, "unexpected query-level dbt context")
                            payload["context"]["model_run_id"] = owner.run_id
                            data = json.dumps(payload).encode()
                headers = {
                    k: v
                    for k, v in self.headers.items()
                    if k.lower() in ("authorization", "content-type", "user-agent", "accept")
                }
                with contextlib.closing(
                    http.client.HTTPConnection(address.hostname, address.port, timeout=125)
                ) as upstream:
                    upstream.request(self.command, self.path, body=data, headers=headers)
                    with upstream.getresponse() as reply:
                        raw = reply.read()
                        if opening:
                            opening.finish_open(reply.status, json.loads(raw))
                        self.send(
                            reply.status,
                            raw,
                            reply.getheader("Content-Type", "application/json"),
                        )
            except (
                ValueError,
                KeyError,
                OSError,
                http.client.HTTPException,
                RuntimeError,
            ) as error:
                handoff.errors.append(type(error).__name__ + ": " + str(error))
                self.send(500, b'{"error":"disposable handoff failed"}', "application/json")

        do_GET = do_POST = do_DELETE = handle_request

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield "http://127.0.0.1:" + str(server.server_port)
        finally:
            handoff.shutdown()
            server.shutdown()
            worker.join()


def prepare_open(url, token, invocation, model=CHILD, *, reservation=None):
    gateway = Gateway(url, token)
    try:
        body = {
            "context": {
                "connection_name": model,
                "dbt": {"invocation_id": invocation, "node_id": model},
            },
            "compute": SHAPE,
        }
        if reservation is not None:
            body["tags"] = {"trial_reservation": str(reservation)}
        gateway.http.request("POST", "/v1/sessions", json.dumps(body), gateway.headers)
        with gateway.http.getresponse() as reply:
            return reply.status, json.loads(reply.read())
    finally:
        gateway.http.close()


def run_case(path, operator, api, prepared):
    schema = "dbt_positive_" + uuid4().hex
    principal = "dbt-handoff-" + uuid4().hex[:12]
    since = now() - timedelta(seconds=2)
    url = os.environ["DUCKFLEET_URL"]
    handoff = Handoff(prepared)
    project(path, schema)
    with contextlib.ExitStack() as clean:
        token, _ = scoped(
            clean,
            operator,
            "dbt-handoff",
            ISOLATED,
            principal=principal,
            additional_shapes=(PERSISTENT,),
        )
        analyst = Gateway(url, token)
        clean.callback(analyst.http.close)
        check = analyst.open({"mode": "persistent", "pool": "small"})
        clean.callback(analyst.close, check)
        clean.callback(sql, analyst, check, f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
        dbt(path, token, "parse")
        manifest = json.loads((path / "target/manifest.json").read_text())
        endpoint = clean.enter_context(loopback(url, token, handoff))
        log = clean.enter_context((path / "build.log").open("w"))
        proc = subprocess.Popen(
            [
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
        clean.callback(stop_process, proc)
        trace = path / "logs/schedule.jsonl"
        graph = consume_first_parent(trace, proc, manifest)
        inv = graph["invocation"]
        handoff.invocation = inv
        proc.send_signal(signal.SIGSTOP)
        key, winner = uuid4(), uuid4()
        scope = store.Scope(NAMESPACE, principal, inv, CHILD, str(uuid4()), 1, 2**31, 2**31, "analyst")
        result = {
            "arm": "prepared" if prepared else "on-demand",
            "graph": graph,
            "artificial_parent_pause": True,
        }
        with ThreadPoolExecutor(max_workers=1) as pool:
            if prepared:
                with psycopg.connect() as db:
                    db.execute(
                        "INSERT INTO warm_authority VALUES (%s,%s,%s,%s,%s,%s)",
                        (NAMESPACE, principal, "analyst", 1, 2**31, 2**31),
                    )
                    require(
                        store.prepare(db, key, scope, now()) and store.begin_create(db, key, now()),
                        "reservation refused",
                    )
                pending = pool.submit(prepare_open, url, token, inv)
                before, uid = ready_container(operator, inv, since, CHILD)
                require(
                    not pending.done() and before["session_id"] is None,
                    "preparation opened a session",
                )
                require(
                    transition(store.observe_pod, key, UUID(uid), True, now()),
                    "unable to record physical identity",
                )
                result.update(healthy_before_parent_resume_ns=time.time_ns(), pre_dispatch=before)
            proc.send_signal(signal.SIGCONT)
            require(
                handoff.received.wait(100),
                "dbt did not issue its child open: " + str(handoff.errors),
            )
            if not prepared:
                before, uid = ready_container(operator, inv, since, CHILD)
            dispatches = [
                r
                for r in map(json.loads, trace.read_text().splitlines())
                if r.get("attributes", {}).get("result_type") == "task_dispatch"
                and r["attributes"].get("content") == CHILD
            ]
            require(
                len(dispatches) == 1 and str(UUID(dispatches[0]["trace_id"])) == inv,
                "missing real child dispatch",
            )
            dispatch_ns = int(dispatches[0]["time_unix_nano"])
            require(
                dispatch_ns <= handoff.open_ns,
                "child open preceded actual task dispatch",
            )
            if prepared:
                require(
                    result["healthy_before_parent_resume_ns"] < dispatch_ns,
                    "worker was prepared too late",
                )
                require(
                    transition(store.claim, key, scope, winner, now()) == "ready",
                    "ordinary child failed to claim",
                )
            dispatch(before["pod_name"], uid)
            if prepared:
                status, payload = pending.result(50)
                require(
                    status in (200, 201) and payload["placement"]["worker_id"] == before["pod_name"],
                    "claim lost worker identity",
                )
                handoff.open_response.set_result((status, payload))
            code = proc.wait(120)
            require(
                code == 0 and not handoff.errors,
                f"dbt exit {code}, handoff errors {handoff.errors}",
            )
        verdicts = {
            r["unique_id"]: r["status"]
            for r in json.loads((path / "target/run_results.json").read_text())["results"]
        }
        require(
            verdicts == {**dict.fromkeys(ROOTS | {CHILD}, "success"), TEST: "pass"},
            "unexpected selected outcomes",
        )
        require(
            sql(analyst, check, f'SELECT n FROM "{schema}".child') == [{"n": 20}],
            "child missed parent writes",
        )
        require(
            not sql(
                analyst,
                check,
                f"SELECT table_name FROM information_schema.tables WHERE table_schema='{schema}' AND table_name='excluded'",
            ),
            "excluded model wrote a table",
        )
        ended = terminal(operator, inv, since, model=CHILD)
        require(
            ended["state"] == "terminated"
            and ended["session_id"] == handoff.sid
            and ended["pod_name"] == before["pod_name"]
            and len(allocations(operator, inv, since, None)) == 1,
            "extra or incorrect worker",
        )
        queries = history(
            operator,
            "query_history",
            [
                "model_id",
                "model_run_id",
                "session_id",
                "request_id",
                "status",
                "statement_type",
            ],
            "accepted_at",
            inv,
            since,
        )
        child = [q for q in queries if q["model_id"] == CHILD]
        require(
            child
            and len(handoff.queries) == len(set(handoff.queries)) == len(child)
            and {q["request_id"] for q in child} == set(handoff.queries)
            and all(
                q["status"] == "succeeded"
                and q["session_id"] == handoff.sid
                and q["model_run_id"] == handoff.run_id
                for q in child
            )
            and not any(q["model_id"] == EXCLUDED for q in queries),
            "session or query attribution changed",
        )
        runs = history(
            operator,
            "model_runs",
            ["model_id", "model_run_id", "statement_count", "dbt_status"],
            "started_at",
            inv,
            since,
        )
        model = [m for m in runs if m["model_id"] == CHILD]
        for entry in model:
            entry["statement_count"] = int(entry["statement_count"])
        require(
            model
            == [
                {
                    "model_id": CHILD,
                    "model_run_id": handoff.run_id,
                    "statement_count": len(child),
                    "dbt_status": "success",
                }
            ],
            "reported dbt outcome did not join to its real execution",
        )
        require(
            not api.list_namespaced_pod(
                NAMESPACE, field_selector="metadata.name=" + before["pod_name"]
            ).items,
            "finished child retained its worker",
        )
        if prepared:
            require(
                transition(store.end_dispatch, key, winner, now(), "completed")
                and transition(store.confirm_removed, key, now(), absent=True),
                "physical hold was not released",
            )
        result.update(
            uid=uid,
            dbt_open_ns=handoff.open_ns,
            dispatch_ns=dispatch_ns,
            model_run_id=handoff.run_id,
            session=handoff.sid,
            verdicts=verdicts,
            queries=child,
            terminal=ended,
            model_result=model[0],
            checked_rows=[{"n": 20}],
            remaining_workers=0,
        )
        return result


if __name__ == "__main__":
    config.load_kube_config(context=CONTEXT, config_file=os.environ["KUBECONFIG"])
    observer = Gateway(os.environ["DUCKFLEET_URL"], os.environ.pop("DUCKFLEET_TOKEN"))
    try:
        observations = []
        for arm in (False, True):
            with tempfile.TemporaryDirectory() as temp:
                result = run_case(Path(temp), observer, client.CoreV1Api(), arm)
            (Path(sys.argv[1]) / ("dbt-handoff-" + result["arm"] + ".json")).write_text(
                json.dumps(result, indent=2) + "\n"
            )
            observations.append(result)
        baseline, prepared = observations
        require(
            baseline["uid"] != prepared["uid"]
            and baseline["session"] != prepared["session"]
            and baseline["verdicts"] == prepared["verdicts"]
            and baseline["checked_rows"] == prepared["checked_rows"]
            and sorted(q["statement_type"] for q in baseline["queries"])
            == sorted(q["statement_type"] for q in prepared["queries"]),
            "matched build outcomes differ",
        )
    finally:
        observer.http.close()

"""Run one named-pool or size-only dbt trial against a configured gateway."""

import argparse
import contextlib
import datetime
import json
import os
import re
import subprocess
import tempfile
import threading
import time
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from pyarrow import ipc

SIZE = {"cpu": 1, "memory": "1Gi", "disk": "2Gi"}
MODEL = """select count(*)::BIGINT as n, sum((i%97)::BIGINT)+max(hook_seed.v) as answer
from range(9000000) tbl(i) cross join hook_seed
"""
PROFILE = """{project}:
  target: trial
  outputs:
    trial:
      type: duckfleet
      endpoint: '{{{{ env_var("DUCKFLEET_URL") }}}}'
      token: '{{{{ env_var("DUCKFLEET_TOKEN") }}}}'
      database: lake
      schema: {schema}
      threads: 1
"""


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


class Gateway:
    def __init__(self, pool):
        self.pool = pool
        self.url = os.environ["DUCKFLEET_URL"].rstrip("/")
        self.token = os.environ["DUCKFLEET_TOKEN"]

    def request(self, path, data=None, method=None):
        req = urllib.request.Request(
            self.url + path, method=method,
            data=None if data is None else json.dumps(data).encode(),
            headers={"Authorization": "Bearer " + self.token, "Content-Type": "application/json"},
        )
        with urllib.request.urlopen(req, timeout=180) as response:
            return response.read()

    @contextlib.contextmanager
    def session(self):
        opened = json.loads(self.request("/v1/sessions", {"compute": {"pool": self.pool}}))
        path = "/v1/sessions/" + opened["session_id"]
        try:
            def query(sql):
                result = self.request(path + "/queries", {"request_id": str(uuid.uuid4()), "sql": sql})
                return ipc.open_stream(result).read_all()
            yield query
        finally:
            self.request(path, method="DELETE")


def background(gateway, stop):
    completed = 0
    with gateway.session() as query:
        while not stop.is_set():
            query("select sum(i % 97)::bigint from range(45000000) t(i)")
            completed += 1
    return completed


def run(args, gateway):
    schema = "df_pool_trial_" + uuid.uuid4().hex[:12]
    compute = dict(SIZE)
    if args.mode == "pool":
        compute["pool"] = args.pool
    with tempfile.TemporaryDirectory(prefix="duckfleet-placement-") as temp:
        project = Path(temp)
        (project / "models").mkdir()
        (project / "dbt_project.yml").write_text(
            f"name: {args.project}\nversion: '1.0'\nconfig-version: 2\nprofile: {args.project}\nquery-comment: null\n")
        (project / "profiles.yml").write_text(PROFILE.format(project=args.project, schema=schema))
        config = ("{{ config(materialized='table', meta={'platform': " + repr(compute)
                  + "}, pre_hook='create temp table hook_seed as select 42::BIGINT as v', "
                  + "post_hook='select count(*) from {{ this }}') }}\n")
        (project / "models/checksum.sql").write_text(config + MODEL)
        started_at = now()
        started = time.monotonic()
        try:
            subprocess.run([args.dbt, "--profiles-dir", temp, "build"], cwd=temp, check=True)
            caller_s = time.monotonic() - started
            result = json.loads((project / "target/run_results.json").read_text())
            invocation = result["metadata"]["invocation_id"]
            history = json.loads(gateway.request("/v1/queries?limit=100&invocation_id=" + invocation))
            assert history["next_before"] is None, "unexpected additional page of history"
            rows = [r for r in history["queries"] if r["model_id"] == f"model.{args.project}.checksum"]
            assert rows and len({r["session_id"] for r in rows}) == 1
            assert len({r["worker_id"] for r in rows}) == 1
            assert any("create temp table hook_seed" in r["sql"].lower() for r in rows)
            assert any("select count(*) from" in r["sql"].lower() for r in rows)
            for row in rows:
                if args.mode == "pool":
                    assert row["selected_mode"] == "persistent" and row["requested_pool"] == row["selected_pool"] == args.pool
                else:
                    assert row["selected_mode"] == "isolated" and row["worker_id"].startswith("duckfleet-session-")
            with gateway.session() as query:
                answer = query(f"SELECT n,answer::BIGINT AS answer FROM {schema}.checksum").to_pylist()
            assert answer == [{"n": 9000000, "answer": 431998866}], answer
            return {"invocation": invocation, "started_at": started_at, "caller_s": caller_s,
                    "model_s": result["results"][0]["execution_time"], "answer": answer,
                    "statements": [{k: r[k] for k in ("session_id", "worker_id", "requested_pool", "selected_pool",
                                   "selected_mode", "queued_at", "selected_at")} for r in rows]}
        finally:
            with gateway.session() as query:
                query(f"DROP SCHEMA IF EXISTS {schema} CASCADE")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pool", required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--mode", required=True, choices=["pool", "isolated"])
    parser.add_argument("--load", required=True, choices=["idle", "busy"])
    parser.add_argument("--dbt", default="dbt")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[a-z][a-z0-9_]*", args.project):
        parser.error("dbt project name must be a lowercase identifier")
    gateway = Gateway(args.pool)
    start = time.monotonic()
    window = now()
    stop = threading.Event()
    with ThreadPoolExecutor(max_workers=2) as executor:
        loads = [executor.submit(background, gateway, stop) for _ in range(2)] if args.load == "busy" else []
        try:
            time.sleep(4)
            report = run(args, gateway)
        finally:
            stop.set()
        completions = [future.result() for future in loads]
    time.sleep(max(4, 55 - (time.monotonic() - start)))
    report.update(pool=args.pool, mode=args.mode, load=args.load, background_statements=completions,
                  window_start=window, window_end=now())
    args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()

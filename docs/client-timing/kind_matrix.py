"""Measure verified reads through the disposable Kind gateway's loopback port-forward."""
import argparse
import itertools
import json
import os
from pathlib import Path
import subprocess
import sys
import uuid

from direct import Gateway
from report import summarize


COMPUTE = {
    "persistent": {"mode": "persistent", "pool": "small"},
    "isolated": {"cpu": 1, "memory": "1Gi", "disk": "2Gi"},
}


def measure_run(path, analyst, mode, workload, sessions, callers, requests, interval_ms=0):
    direct = Path(__file__).with_name("direct.py")
    subprocess.run(
        [sys.executable, str(direct), "--requests", str(requests), "--callers", str(callers),
         "--workload", workload, "--sessions", sessions, "--compute", json.dumps(COMPUTE[mode]),
         "--interval-ms", str(interval_ms), "--trace", "--output", str(path)],
        env={**os.environ, "DUCKFLEET_TOKEN": analyst}, check=True,
    )
    run = json.loads(path.read_text())
    workers = [row.get("worker_id") for row in run["requests"]]
    if len(workers) != callers * requests or any(
        not worker or worker.startswith("duckfleet-session-") != (mode == "isolated") for worker in workers
    ):
        raise ValueError(f"{path.stem}: query history did not confirm the requested placement")
    return run


def measure(directory, analyst):
    summary = []
    for mode, workload, sessions, callers in itertools.product(
        COMPUTE, ("lookup", "aggregate"), ("fresh", "reused"), (1, 2)
    ):
        path = directory / f"{mode}-{workload}-{sessions}-{callers}.json"
        run = measure_run(path, analyst, mode, workload, sessions, callers, 3)
        summary.append({"mode": mode, "workload": workload, "sessions": sessions, "callers": callers,
                        "all_requests": summarize([run]),
                        "after_open": summarize([run], reused_only=True) if sessions == "reused" else None})
        (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def matched_lookups(directory, analyst, interval_ms):
    # Balance which arm runs first. The caller follows the same arrival schedule in both arms.
    runs = {"fresh": [], "reused": []}
    measure_run(directory / "warm-up.json", analyst, "persistent", "lookup", "reused", 1, 4)
    worker_ids = set()
    for block, order in enumerate((('fresh', 'reused'), ('reused', 'fresh'),
                                   ('reused', 'fresh'), ('fresh', 'reused'))):
        for sessions in order:
            path = directory / f"block-{block}-{sessions}.json"
            run = measure_run(path, analyst, "persistent", "lookup", sessions, 1, 16, interval_ms)
            worker_ids.update(row["worker_id"] for row in run["requests"])
            if len(worker_ids) != 1:
                raise ValueError("matched lookup blocks must use the same persistent worker")
            runs[sessions].append(run)
    summary = {arm: summarize(blocks) for arm, blocks in runs.items()}
    (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--study", choices=("matrix", "matched-lookups", "dbt-transport"), default="matrix")
    parser.add_argument("--lookup-interval-ms", type=int, default=4000)
    options = parser.parse_args()
    if options.study == "matched-lookups" and options.lookup_interval_ms <= 0:
        parser.error("the matched lookup study requires a positive arrival interval")
    principal = "timing-kind-" + uuid.uuid4().hex[:12]
    directory = options.directory / principal
    directory.mkdir(parents=True, exist_ok=False)
    operator = Gateway(os.environ["DUCKFLEET_URL"], os.environ.pop("DUCKFLEET_TOKEN"))
    try:
        with operator.request("POST", "/v1/credentials", {"principal": principal, "expires_seconds": 1800}) as response:
            credential = json.load(response)
        try:
            shape = {"cpu": 1, "memory_bytes": 1073741824, "disk_bytes": 2147483648}
            grants = [{"mode": "persistent", "pool": "small", **shape}]
            if options.study in ("matrix", "dbt-transport"):
                grants.append({"mode": "isolated", "pool": None, **shape})
            policy = {"roles": ["analyst"], "permissions": [], "disabled": False, "compute": grants}
            with operator.request("PUT", f"/v1/principals/{principal}/policy", policy) as response:
                response.read()
            operator.http.close()
            if options.study == "matrix":
                measure(directory, credential["token"])
            elif options.study == "dbt-transport":
                import dbt_matrix
                dbt_matrix.measure(directory, credential["token"])
            else:
                matched_lookups(directory, credential["token"], options.lookup_interval_ms)
        finally:
            with operator.request("DELETE", "/v1/credentials/" + credential["credential_id"]) as response:
                response.read()
    finally:
        operator.http.close()


if __name__ == "__main__":
    main()

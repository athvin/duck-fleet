"""Compare two disposable gateways on confirmed closes and read-only dbt model handoffs."""
import argparse
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import time
import uuid

import pyarrow.ipc
from dbt_matrix import Gateway, WORKLOADS, distribution, run_case


@contextmanager
def analyst(url, operator_token):
    operator = Gateway(url, operator_token)
    principal = "idle-close-" + uuid.uuid4().hex[:12]
    try:
        with operator.request("POST", "/v1/credentials", {"principal": principal, "expires_seconds": 3600}) as response:
            credential = json.load(response)
        try:
            shape = {"mode": "persistent", "pool": "small", "cpu": 1, "memory_bytes": 2**30, "disk_bytes": 2 * 2**30}
            with operator.request("PUT", f"/v1/principals/{principal}/policy",
                                  {"roles": ["analyst"], "permissions": [], "disabled": False, "compute": [shape]}) as response:
                response.read()
            with ExitStack() as connections:
                client = Gateway(url, credential["token"])
                connections.callback(client.http.close)
                yield client, {**os.environ, "DUCKFLEET_TOKEN": credential["token"], "DUCKFLEET_URL": url,
                               "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DBT_ENGINE_EXPERIMENTAL_DUCKFLEET_CLIENT_TIMING": "1"}
        finally:
            with operator.request("DELETE", "/v1/credentials/" + credential["credential_id"]) as response:
                response.read()
    finally:
        operator.http.close()


def direct_reads(client, count):
    rows = []
    for _ in range(count):
        request = str(uuid.uuid4())
        start = time.perf_counter_ns()
        session = client.open({"mode": "persistent", "pool": "small"})
        opened = time.perf_counter_ns()
        try:
            with client.request("POST", f"/v1/sessions/{session}/queries",
                                {"request_id": request, "sql": "select 42::bigint as n"}) as response:
                result = pyarrow.ipc.open_stream(response.read()).read_all().to_pylist()
            if result != [{"n": 42}]:
                raise ValueError("lookup returned an unexpected result")
            consumed = time.perf_counter_ns()
        finally:
            client.close(session)
        closed = time.perf_counter_ns()
        with client.request("GET", "/v1/queries/" + request) as response:
            server = json.load(response)
        if server["session_id"] != session or server["query_id"] != request:
            raise ValueError("lookup did not match gateway history")
        rows.append({"request": request, "session": session, "boot": server["worker_boot_id"],
                     "open_ms": (opened - start) / 1e6, "query_ms": (consumed - opened) / 1e6,
                     "close_ms": (closed - consumed) / 1e6, "cycle_ms": (closed - start) / 1e6})
    return rows


def summary(directory, arm):
    direct, builds = [], {1: [], 4: []}
    for block in range(4):
        direct.extend(json.loads((directory / f"direct-{block}-{arm}.json").read_text()))
        for threads in builds:
            builds[threads].append(json.loads((directory / f"dbt-{block}-{arm}-{threads}.json").read_text()))
    records = [r for runs in builds.values() for run in runs for r in run["requests"]]
    requests = {r["request"] for r in direct} | {r["history"]["request_id"] for r in records}
    boots = {r["boot"] for r in direct} | {r["history"]["worker_boot_id"] for r in records}
    if len(direct) != 64 or len(records) != 336 or len(requests) != 400 or len(boots) != 1 or None in boots:
        raise ValueError(f"{arm}: unexpected request count or worker identity")
    result = {"verified_reads": len(requests), "worker_boot_id": boots.pop(),
              "direct": {k: distribution([r[k] for r in direct]) for k in ("open_ms", "query_ms", "close_ms", "cycle_ms")},
              "dbt": {}}
    for threads, runs in builds.items():
        cells = {"build_wall_ms": distribution([r["dbt_wall_ms"] for r in runs]),
                 "block_wall_ms": [r["dbt_wall_ms"] for r in runs]}
        for name, first in (("first", True), ("reused", False)):
            cells[name] = distribution([q["caller_ms"] for r in runs for q in r["requests"] if (q["position"] == 1) == first])
        result["dbt"][threads] = cells
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--summarize-only", action="store_true")
    args = parser.parse_args()
    names = ("control", "candidate")
    if not args.summarize_only:
        args.directory.mkdir(parents=True, exist_ok=False)
        token = os.environ.pop("DUCKFLEET_TOKEN")
        with ExitStack() as stack:
            arms = {name: stack.enter_context(analyst(os.environ["DUCKFLEET_" + name.upper() + "_URL"], token))
                    for name in names}
            for client, _ in arms.values():
                direct_reads(client, 2)
            for block in range(4):
                for arm in (names if block % 2 == 0 else reversed(names)):
                    client, env = arms[arm]
                    rows = direct_reads(client, 16)
                    (args.directory / f"direct-{block}-{arm}.json").write_text(json.dumps(rows, indent=2) + "\n")
                    for threads in ((1, 4) if block % 2 == 0 else (4, 1)):
                        run_case(args.directory / f"dbt-{block}-{arm}-{threads}.json", client, env,
                                 ("persistent",), threads, {"lookup": WORKLOADS["lookup"]}, replicas=14)
    result = {name: summary(args.directory, name) for name in names}
    (args.directory / "summary.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()

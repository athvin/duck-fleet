"""Run dbt on two disposable local gateways at the same measured SELECT arrival rate."""
import argparse
import contextlib
import http.client
import http.server
import json
import re
import threading
import time
from urllib.parse import urlsplit
from pathlib import Path
import os

from dbt_matrix import WORKLOADS, distribution, run_case
from idle_close_compare import analyst, direct_reads


@contextlib.contextmanager
def pace(url, interval_ms):
    upstream_url = urlsplit(url)
    if upstream_url.scheme != "http" or upstream_url.hostname not in {"localhost", "127.0.0.1", "::1"} or upstream_url.path not in ("", "/"):
        raise ValueError("the comparison requires a disposable gateway on local HTTP")
    samples = {}
    lock = threading.Lock()
    targets = []
    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def forward(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            headers = {k: v for k, v in self.headers.items() if k.lower() in ("authorization", "content-type", "accept", "user-agent")}
            sample = None
            if self.command == "POST" and re.fullmatch(r"/v1/sessions/[0-9a-f-]+/queries", self.path):
                query = json.loads(body)
                if WORKLOADS["lookup"][0].lower() in query["sql"].lower():
                    ingress = time.perf_counter_ns()
                    with lock:
                        target = targets[0] + len(targets) * interval_ms * 10**6 if targets else ingress + 500_000_000
                        targets.append(target)
                        request = query["request_id"]
                        if request in samples:
                            raise ValueError("duplicate query ID")
                        sample = {"slot": len(targets) - 1, "target_ns": target, "ingress_ns": ingress}
                        samples[request] = sample
            with contextlib.closing(http.client.HTTPConnection(upstream_url.hostname, upstream_url.port, timeout=60)) as upstream:
                # Connect before waiting so the scheduled send excludes connection establishment.
                upstream.connect()
                if sample is not None:
                    before = time.perf_counter_ns()
                    if before < target:
                        time.sleep((target - before) / 1e9)
                    sent = time.perf_counter_ns()
                    sample.update(hold_ns=(sent - before if before < target else 0), sent_ns=sent)
                upstream.request(self.command, self.path, body, headers)
                res = upstream.getresponse()
                self.send_response(res.status)
                self.send_header("Content-Type", res.getheader("Content-Type", "application/json"))
                length = res.getheader("Content-Length")
                if length is not None:
                    self.send_header("Content-Length", length)
                self.end_headers()
                while chunk := res.read(16384):
                    self.wfile.write(chunk)
                self.wfile.flush()
                if sample is not None:
                    sample["response_ns"] = time.perf_counter_ns()

        do_GET = do_POST = do_DELETE = do_PUT = forward

    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler) as srv:
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            yield f"http://127.0.0.1:{srv.server_port}", samples
        finally:
            srv.shutdown()
            t.join()


def measure(directory, arms):
    directory.mkdir(parents=True, exist_ok=False)
    names = ("control", "candidate")
    for client, _ in arms.values():
        direct_reads(client, 2)
    for block in range(4):
        for arm in (names if block % 2 == 0 else reversed(names)):
            client, env = arms[arm]
            for threads in ((1, 4) if block % 2 == 0 else (4, 1)):
                path = directory / f"dbt-{block}-{arm}-{threads}.json"
                with pace(env["DUCKFLEET_URL"], 600 if threads == 1 else 250) as (address, slots):
                    result = run_case(path, client, {**env, "DUCKFLEET_URL": address}, ("persistent",), threads,
                                      {"lookup": WORKLOADS["lookup"]}, replicas=14)
                rows = result["requests"]
                if len(slots) != 42 or {r["history"]["request_id"] for r in rows} != set(slots):
                    raise ValueError("dbt request IDs did not match the arrival schedule")
                for row in rows:
                    sample = slots[row["history"]["request_id"]]
                    began, ended = row["caller_bracket_ns"]
                    if not began <= sample["ingress_ns"] <= sample["sent_ns"] < ended:
                        raise ValueError("scheduled send fell outside its caller interval")
                    row["pacing"] = {**sample, "arrival_lag_ms": (sample["sent_ns"] - sample["target_ns"]) / 1e6,
                                     "adjusted_ms": (ended - began - sample["hold_ns"]) / 1e6,
                                     "scheduled_to_result_ms": (ended - sample["target_ns"]) / 1e6}
                path.write_text(json.dumps(result, indent=2) + "\n")


def summary(directory, arm):
    summary = {}
    boots, request_ids = set(), set()
    for threads in (1, 4):
        runs = [json.loads((directory / f"dbt-{block}-{arm}-{threads}.json").read_text()) for block in range(4)]
        rows = [r for run in runs for r in run["requests"]]
        boots.update(r["history"]["worker_boot_id"] for r in rows)
        request_ids.update(r["history"]["request_id"] for r in rows)
        summary[threads] = cell = {
            "wall_ms": distribution([r["dbt_wall_ms"] for r in runs]),
            "send_lag": distribution([r["pacing"]["arrival_lag_ms"] for r in rows]),
            "sends_over_50ms_late": sum(r["pacing"]["arrival_lag_ms"] > 50 for r in rows),
            "blocks_sent_out_of_order": sum(
                [r["pacing"]["slot"] for r in sorted(run["requests"], key=lambda r: r["pacing"]["sent_ns"])] != list(range(42))
                for run in runs),
            "unreconciled": sum(not r["reconciled"] for r in rows)}
        for name, first in (("first", True), ("reused", False)):
            samples = [r for r in rows if (r["position"] == 1) == first]
            cell[name] = {k: distribution([r["pacing"][k] for r in samples])
                          for k in ("adjusted_ms", "scheduled_to_result_ms", "arrival_lag_ms")}
            cell[name]["unadjusted_ms"] = distribution([r["caller_ms"] for r in samples])
            cell[name]["queue_ms"] = distribution([int(r["history"]["queue_wait_ms"]) for r in samples])
            cell[name]["block_adjusted_p95_ms"] = [distribution([r["pacing"]["adjusted_ms"] for r in run["requests"]
                                                                 if (r["position"] == 1) == first])["p95_ms"] for run in runs]
    if len(boots) != 1 or None in boots or len(request_ids) != 336:
        raise ValueError("comparison lost a worker generation or verified request")
    return {"worker_boot_id": boots.pop(), "verified_reads": len(request_ids), "threads": summary}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--summarize-only", action="store_true")
    args = parser.parse_args()
    names = ("control", "candidate")
    if not args.summarize_only:
        token = os.environ.pop("DUCKFLEET_TOKEN")
        with contextlib.ExitStack() as stack:
            arms = {name: stack.enter_context(analyst(os.environ["DUCKFLEET_" + name.upper() + "_URL"], token))
                    for name in names}
            measure(args.directory, arms)
    result = {name: summary(args.directory, name) for name in names}
    (args.directory / "paced-comparison.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()

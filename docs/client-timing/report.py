"""Summarize one workload from the direct client's JSON runs."""
import argparse
from collections import Counter
import json
import math
from pathlib import Path
import statistics

CLIENT_PHASES = ("setup_ms", "submit_to_first_byte_ms", "first_byte_to_first_result_ms",
                 "first_result_to_finish_ms")
SERVER_PHASES = ("queue_ms", "preparation_ms", "execution_ms")


def distribution(values):
    if not values:
        return None
    values = sorted(values)
    return {"samples": len(values), "p50": round(statistics.median(values), 3),
            "p95": round(values[math.ceil(len(values) * .95) - 1], 3)}


def summarize(runs, reused_only=False):
    settings = [(r["workload"], r["sessions"], r["callers"], r["trace"], r.get("interval_ms", 0))
                for r in runs]
    if len(set(settings)) != 1:
        raise ValueError("choose runs with the same workload, session use, callers, tracing and arrival interval")
    workload, sessions, callers, traced, interval_ms = settings[0]
    rows = [row for run in runs for row in run["requests"]
            if not reused_only or not row["session_opened"]]
    if not rows:
        raise ValueError("no requests match the selected session use")
    phases = ("client_ms", "open_ms", "first_result_ms", *CLIENT_PHASES, "server_ms",
              *SERVER_PHASES, "engine_ms", "close_ms")
    if interval_ms:
        phases += ("arrival_lag_ms",)
    samples = {p: [r[p] for r in rows if r.get(p) is not None and
                   (p != "open_ms" or r["session_opened"])] for p in phases}
    partial = Counter()
    complete = 0
    reconciled = 0
    outside_server = []
    for row in rows:
        if row.get("status") != "complete" or row.get("close_error"):
            partial[row.get("last_observed", "start")] += 1
            continue
        if not traced:
            continue
        if any(row.get(k) is None for k in ("client_ms", "first_result_ms", *CLIENT_PHASES)) or (
                row["session_opened"] and row.get("open_ms") is None):
            partial["missing client timestamps after " + row.get("last_observed", "start")] += 1
            continue
        if any(row.get(k) is None for k in ("server_ms", *SERVER_PHASES)):
            partial["missing query history after " + row.get("last_observed", "start")] += 1
            continue
        complete += 1
        elapsed = row["client_ms"]
        reconciled += abs(elapsed - sum(row[k] for k in CLIENT_PHASES)) <= max(50, elapsed * .05)
        outside_server.append(row["submit_to_first_byte_ms"] - row["server_ms"])
    return {
        "workload": workload, "sessions": sessions, "callers": callers,
        "trace": traced, "interval_ms": interval_ms, "reused_only": reused_only,
        "runs": len(runs), "requests": len(rows),
        "observed_server_spans": sum(r.get("server_ms") is not None for r in rows),
        "successful_results": sum(r["status"] == "complete" for r in rows),
        "fully_observed": complete, "reconciled": reconciled, "partial_by_last_phase": dict(partial),
        "milliseconds": {k: distribution(v) for k, v in samples.items()},
        "submit_to_first_byte_minus_server_ms": distribution(outside_server),
        "run_wall_ms_including_closes": round(sum(r["wall_ms_including_closes"] for r in runs), 3),
        "selected_request_work_ms": round(sum(samples["client_ms"]), 3),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", type=Path, nargs="+")
    parser.add_argument("--reused-only", action="store_true", help="exclude each session's opening request")
    options = parser.parse_args()
    print(json.dumps(summarize([json.loads(p.read_text()) for p in options.files], options.reused_only), indent=2))

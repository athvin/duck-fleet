"""Compare first and reused reads within real dbt model sessions on a persistent worker."""
import argparse
from collections import defaultdict
import json
import os
from pathlib import Path

from dbt_matrix import Gateway, WORKLOADS, distribution, run_case

# Complete cycles of 0..12 plus the final partial cycle.
ROWS = 40_000_000
cycles, remaining = divmod(ROWS, 13)
WORKLOAD = {**WORKLOADS, "aggregate": (f"select sum(i % 13)::bigint from range({ROWS}) t(i)",
                                      cycles * 78 + remaining * (remaining - 1) // 2)}


def summarize(directory):
    cells = defaultdict(list)
    blocks, ids, boots = [], set(), set()
    for i in range(4):
        for threads in (1, 4):
            run = json.loads((directory / f"{i}-{threads}.json").read_text())
            if run["threads"] != threads or len(run["sessions"]) != 28 or len(run["requests"]) != 84:
                raise ValueError("unexpected model or statement count")
            blocks.append({"block": i, "threads": threads, "wall_ms": run["dbt_wall_ms"],
                           "sum_worker_ms": run["sum_model_worker_ms"],
                           "verified_reads_per_second": 84000 / run["dbt_wall_ms"]})
            for row in run["requests"]:
                q, server = row["transport"], row["history"]
                if q["request"] in ids or not server["worker_boot_id"]:
                    raise ValueError("duplicate request or missing worker identity")
                ids.add(q["request"])
                boots.add(server["worker_boot_id"])
                close = row["previous_session_close"]
                opening = run["sessions"][q["session"]]["open"]
                cells[threads, row["cell"]].append({
                    "block": i, "caller_ms": row["caller_ms"], "engine_ms": float(server["engine_elapsed_ms"]),
                    "queue_ms": float(server["queue_wait_ms"]), "lifecycle_ms": float(server["lifecycle_ms"]),
                    "open_ms": opening["total_us"] / 1000 if row["position"] == 1 else None,
                    "previous_close_ms": close["total_us"] / 1000 if close else None,
                    "submit_to_headers_ms": q["headers_us"] / 1000,
                    "body_to_consumed_ms": (q["total_us"] - q["first_body_us"]) / 1000,
                    "unexplained_ms": row["caller_minus_observed_ms"], "reconciled": row["reconciled"],
                })
    if len(boots) != 1:
        raise ValueError("the comparison crossed worker generations")
    summary = []
    for (threads, condition), rows in sorted(cells.items()):
        metrics = {}
        for key in rows[0]:
            if key.endswith("_ms"):
                values = [r[key] for r in rows if r[key] is not None]
                metrics[key] = distribution(values) if values else None
        summary.append({"threads": threads, "condition": condition, "requests": len(rows),
                        "reconciled": sum(r["reconciled"] for r in rows), "metrics": metrics,
                        "caller_by_block": [distribution([r["caller_ms"] for r in rows if r["block"] == i])
                                            for i in range(4)]})
    return {"blocks": blocks, "conditions": summary, "worker_boot_id": boots.pop()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--summarize-only", action="store_true")
    args = parser.parse_args()
    if not args.summarize_only:
        args.directory.mkdir(parents=True, exist_ok=False)
        env = {**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DBT_ENGINE_EXPERIMENTAL_DUCKFLEET_CLIENT_TIMING": "1"}
        client = Gateway(env["DUCKFLEET_URL"], env["DUCKFLEET_TOKEN"])
        try:
            for block, order in enumerate(((1, 4), (4, 1), (1, 4), (4, 1))):
                for threads in order:
                    run_case(args.directory / f"{block}-{threads}.json", client, env, ("persistent",),
                             threads, WORKLOAD, replicas=14)
        finally:
            client.http.close()
    (args.directory / "summary.json").write_text(json.dumps(summarize(args.directory), indent=2) + "\n")


if __name__ == "__main__":
    main()

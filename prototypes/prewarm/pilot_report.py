"""Summarize all registered arms, including unobserved strata and incomplete costs."""

import json
import math
import sys
from datetime import datetime
from pathlib import Path
from statistics import median

from pilot_blocks import BLOCKS


def elapsed(end, start):
    if not end or not start:
        return None
    return (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds()


def p95(samples):
    return sorted(samples)[math.ceil(0.95 * len(samples)) - 1] if samples else None


def arm(directory, block, policy):
    evidence = directory / f"block-{block.number:02}-{policy}.json"
    exit_record = directory / f"block-{block.number}-{policy}-exit.json"
    exit_state = json.loads(exit_record.read_text()) if exit_record.exists() else {}
    data = json.loads(evidence.read_text()) if evidence.exists() else {}
    result = {
        "block": block.number,
        "stratum": block.stratum,
        "policy": policy,
        "started": bool(data.get("invocation_started_ns")),
        "checked_success": bool(data.get("success")),
        "fixture_exit": exit_state.get("fixture_exit"),
        "build_seconds": data.get("build_seconds"),
        "cohort_seconds": data.get("cohort_seconds"),
    }
    if not result["started"]:
        result["coverage"] = (
            data.get("coverage_reason")
            or exit_state.get("reason")
            or (
                "fixed runner cannot create a provider host"
                if block.stratum == "cold-start"
                else "no timed invocation recorded"
            )
        )
        return result
    rows = data.get("allocations", [])
    binds = data.get("models", {})
    planner = data.get("forecast", {}).get("candidates", {})
    offers = data.get("offers", {})
    result["coverage"] = (
        "verified" if result["checked_success"] else "failed or incomplete"
    )
    result["allocation_attempts"] = len(rows)
    result["prestart_failures"] = sum(
        not p["started_at"] and p["state"] == "failed" for p in rows
    )
    result["unended_allocations"] = sum(not p["ended_at"] for p in rows)
    result["remaining_holds"] = data.get("remaining_holds")
    result["outcomes"] = {}
    for node, entry in offers.items():
        result["outcomes"][node] = {
            "decision": entry["outcome"],
            "withdrawal": entry.get("withdrawal"),
            "terminal": entry.get("terminal"),
        }
    result["residual_startup_seconds"] = []
    result["unused_prepared_pod_seconds"] = 0.0
    result["ready_idle_before_dispatch_seconds"] = 0.0
    result["placed_pod_seconds"] = 0.0
    for row in rows:
        node = row["model_id"]
        duration = elapsed(row["ended_at"], row["pod_created_at"])
        if duration is not None:
            result["placed_pod_seconds"] += duration
        if (
            row["session_id"]
            and node in binds
            and row["session_id"] == binds[node]["session"]
            and row["ready_at"]
            and node in planner
        ):
            dispatch = planner[node]["actual_dispatch_ns"]
            if dispatch is not None:
                ready = datetime.fromisoformat(row["ready_at"]).timestamp()
                result["residual_startup_seconds"].append(
                    max(0, ready - dispatch / 1e9)
                )
        tags = row["tags"]
        if isinstance(tags, str):
            tags = json.loads(tags)
        if tags.get("trial_reservation"):
            if not row["session_id"] and duration is not None:
                result["unused_prepared_pod_seconds"] += duration
            offer = offers.get(node, {})
            if offer.get("healthy_ns") and row["session_id"] and node in planner:
                dt = planner[node]["actual_dispatch_ns"] - offer["healthy_ns"]
                result["ready_idle_before_dispatch_seconds"] += max(0, dt / 1e9)
    waits = [
        elapsed(q["selected_at"], q["queued_at"])
        for q in data.get("statement_queue", [])
    ]
    result["statement_queue_seconds"] = [t for t in waits if t is not None]
    return result


def summarize(directory):
    manifest = json.loads((directory / "frozen-pilot.json").read_text())
    arms = [arm(directory, b, p) for b in BLOCKS for p in b.policies]
    complete = {
        b.number
        for b in BLOCKS
        if all(a["checked_success"] for a in arms if a["block"] == b.number)
    }
    output = {
        "candidate": manifest["candidate"],
        "arms": arms,
        "complete_pairs": sorted(complete),
        "weights": {b.stratum: manifest["stratum_weight"] for b in BLOCKS},
        "policies": {},
    }
    for policy in ("on-demand", "jit"):
        starts = [a for a in arms if a["policy"] == policy and a["started"]]
        passed = [a for a in starts if a["checked_success"]]
        times = [a["build_seconds"] for a in passed]
        windows = [
            a["cohort_seconds"] for a in starts if a["cohort_seconds"] is not None
        ]
        rate = manifest["published_runner_price_usd_per_minute"]
        output["policies"][policy] = {
            "started": len(starts),
            "succeeded": len(passed),
            "success_rate": len(passed) / len(starts) if starts else None,
            "median_success_seconds": median(times) if times else None,
            "p95_success_seconds": p95(times),
            "observed_fixed_runner_minutes": sum(windows) / 60,
            "missing_cohort_windows": len(starts) - len(windows),
            "fixed_runner_usd_per_success": sum(windows) / 60 * rate / len(passed)
            if passed and len(windows) == len(starts)
            else None,
            "aws_incremental_usd_per_success": None,
            "aws_fully_allocated_usd_per_success": None,
        }
    # The frozen mix cannot be renormalized when a stratum is missing.
    output["complete_registered_mix"] = len(complete) == len(BLOCKS)
    return output


if __name__ == "__main__":
    root = Path(sys.argv[1])
    (root / "pilot-results.json").write_text(
        json.dumps(summarize(root), indent=2, allow_nan=False) + "\n"
    )

"""Paired routing trials with a second, unrelated read-only caller on the same two readers."""

import os
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime
from math import ceil
from statistics import median
from uuid import uuid4

from gateway_probe import (
    GRANT,
    READERS,
    Gateway,
    object_paths,
    query,
    request,
    session,
    traffic,
    wait_for_counts,
)
from hint_pairs import OLD, aggregate


def percentile95(samples):
    return sorted(samples)[ceil(0.95 * len(samples)) - 1]


def scan(reader, table, label, start):
    time.sleep(max(0, start - time.monotonic()))
    begin = time.monotonic()
    with session(reader, "small-reader", label) as sid:
        opened = time.monotonic()
        qid, rows = query(
            reader, sid, f"SELECT count(*) AS n, sum(units) AS units FROM {table}"
        )
        consumed = time.monotonic()
        detail = request(reader, "GET", "/v1/queries/" + qid)
        if (
            rows != [{"n": OLD[0], "units": OLD[1]}]
            or detail["session_id"] != sid
            or detail["worker_id"] not in READERS
        ):
            raise ValueError("reader placement or result diverged")
        queued, selected = (
            datetime.fromisoformat(detail[k].replace("Z", "+00:00"))
            for k in ("queued_at", "selected_at")
        )
        return {
            "session": sid,
            "query": qid,
            "worker": detail["worker_id"],
            "start_lag_ms": 1000 * (begin - start),
            "open_ms": 1000 * (opened - begin),
            "open_to_result_ms": 1000 * (consumed - begin),
            "queue_ms": 1000 * (selected - queued).total_seconds(),
        }


def arm(operator, hot, observer, writer, schema, block, policy, entry, save):
    tables = {user: f"{user}_{policy}_{block}" for user in ("popular", "bystander")}
    for table in tables.values():
        query(
            operator,
            writer,
            f"CREATE TABLE {schema}.{table} AS SELECT i AS id, "
            "(hash(i)%1000000)::BIGINT AS units FROM range(800000) AS src(i)",
        )
    a, b = READERS
    paths = {
        user: object_paths(operator, writer, schema, table)
        for user, table in tables.items()
    }
    popular, other = (schema + "." + tables[user] for user in ("popular", "bystander"))
    label = f"{schema}.{block}.popular" if policy == "hint" else None
    idle = dict.fromkeys(READERS, 0)
    wait_for_counts(operator, idle)
    # Warm the bystander's data on both readers. The popular viewer's initial
    # open then learns B using the same procedure under both placement policies.
    with session(observer, "small-reader") as first:
        aggregate(observer, first, other, OLD, a)
        wait_for_counts(operator, {a: 1, b: 0})
        with session(observer, "small-reader") as second:
            aggregate(observer, second, other, OLD, b)
        wait_for_counts(operator, {a: 1, b: 0})
        with session(hot, "small-reader", label) as primer:
            aggregate(hot, primer, popular, OLD, b)
    before = {k: traffic(p) for k, p in paths.items()}
    began = time.monotonic()
    with ThreadPoolExecutor(max_workers=2) as pool:
        for wave in range(16):
            wait_for_counts(operator, idle)
            start = time.monotonic() + 0.1
            attempts = {
                "popular": pool.submit(scan, hot, popular, label, start),
                "bystander": pool.submit(scan, observer, other, None, start + 0.150),
            }
            result = {"wave": wave}
            for user, future in attempts.items():
                try:
                    result[user] = future.result(timeout=160)
                except (OSError, ValueError, RuntimeError) as error:
                    result[user] = {"error": type(error).__name__, "detail": str(error)}
            entry["waves"].append(result)
            save()
            if any("error" in result[user] for user in attempts):
                raise RuntimeError(f"incomplete {policy} wave {wave}")
    entry["window_seconds"] = time.monotonic() - began
    entry["traffic"] = {}
    for name, targets in paths.items():
        delta = traffic(targets) - before[name]
        entry["traffic"][name] = {
            "gets": delta["GET"],
            "heads": delta["HEAD"],
            "bytes": delta["bytes"],
        }
    wait_for_counts(operator, idle)


def run(operator, hot, writer, schema, report, save):
    trials = report["reader_interference"] = {
        "bystander_p95_tolerance": 0.05,
        "start_offset_ms": 150,
        "arms": [],
    }
    principal = "independent-reader-" + uuid4().hex[:16]
    with ExitStack() as cleanup:
        key = request(
            operator,
            "POST",
            "/v1/credentials",
            {"principal": principal, "expires_seconds": 1800},
        )

        def revoke():
            with operator.request(
                "DELETE", "/v1/credentials/" + key["credential_id"]
            ) as res:
                res.read()

        cleanup.callback(revoke)
        with operator.request(
            "PUT",
            "/v1/principals/" + principal + "/policy",
            {
                "roles": ["viewer"],
                "permissions": [],
                "disabled": False,
                "compute": [GRANT],
            },
        ) as res:
            res.read()
        observer = Gateway(os.environ["DUCKFLEET_READERS_URL"], key["token"])
        cleanup.callback(observer.http.close)
        for block in range(4):
            policies = ("control", "hint") if block % 2 == 0 else ("hint", "control")
            for policy in policies:
                entry = {"block": block, "policy": policy, "waves": []}
                trials["arms"].append(entry)
                arm(operator, hot, observer, writer, schema, block, policy, entry, save)
                save()
    summary = {}
    for policy in ("control", "hint"):
        waves = [w for a in trials["arms"] if a["policy"] == policy for w in a["waves"]]
        if len(waves) != 64:
            raise ValueError("incomplete paired workload")
        summary[policy] = {}
        for user in ("popular", "bystander"):
            samples = [w[user] for w in waves]
            if (
                len({s["session"] for s in samples}) != 64
                or len({s["query"] for s in samples}) != 64
            ):
                raise ValueError("repeated session or query in paired workload")
            summary[policy][user] = {
                "count": len(samples),
                "p50_ms": median(s["open_to_result_ms"] for s in samples),
                "p95_ms": percentile95([s["open_to_result_ms"] for s in samples]),
                "queue_p95_ms": percentile95([s["queue_ms"] for s in samples]),
                "max_start_lag_ms": max(s["start_lag_ms"] for s in samples),
                "placements": {
                    n: sum(s["worker"] == n for s in samples) for n in READERS
                },
            }
    trials["summary"] = summary
    trials["bystander_latency_within_tolerance"] = (
        summary["hint"]["bystander"]["p95_ms"]
        <= 1.05 * summary["control"]["bystander"]["p95_ms"]
    )
    save()

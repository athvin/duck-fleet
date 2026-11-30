"""Estimate isolated-worker readiness against a fixed trace of actual dbt dispatches."""
import argparse
import bisect
import collections
import datetime
import heapq
import json
import math
from pathlib import Path
import statistics


POLICIES = ("on_demand", "invocation_start", "dependency_start", "just_in_time")


class ScheduleConflict(ValueError):
    """The recorded execution intervals exceed the thread or dependency gates."""


def training_samples(runs):
    """Only earlier runs with the same schedule and capacity class feed this replay."""
    durations = collections.defaultdict(list)
    startups = collections.defaultdict(list)
    for run in runs:
        starts = {}
        for event in run["events"]:
            node, at = event["node"], event["at"]
            if event["event"] == "start":
                starts[node] = at
                if "startup" in event:
                    shape = run["nodes"][node]["shape"]
                    startups[shape].append(event["startup"])
            elif event["event"] == "finish":
                since = starts.pop(node)
                if event.get("outcome", "success") == "success":
                    durations[node].append(at - since)
    return durations, startups


def dispatch_forecast(now, nodes, threads, running, finished, skipped, durations, released=()):
    """List-schedule the remaining selected graph with historical node durations."""
    done = set(finished)
    predicted = {}
    active = []
    occupied = set(running).difference(released)
    # A running node that has outlasted every observation has no known finish.
    for node, since in running.items():
        if node in durations:
            end = since + statistics.median(durations[node])
            if end >= now:
                heapq.heappush(active, (end, node))
                continue
        heapq.heappush(active, (math.inf, node))
    pending = [n for n in nodes if n not in done and n not in skipped and n not in running]
    at = now
    while pending or active:
        for node in pending.copy():
            if len(occupied) >= threads:
                break
            if done.issuperset(nodes[node]["parents"]):
                predicted[node] = at
                pending.remove(node)
                occupied.add(node)
                duration = statistics.median(durations[node]) if node in durations else math.inf
                heapq.heappush(active, (at + duration, node))
        if not active or not math.isfinite(active[0][0]):
            break
        at = active[0][0]
        while active and active[0][0] == at:
            _, node = heapq.heappop(active)
            occupied.discard(node)
            done.add(node)
    return predicted


def replay(run, training, policy, cpu_cap, lease):
    nodes = run["nodes"]
    durations, startups = training
    running, finished, skipped = {}, set(), set()
    released = set()
    rows = {n: {"node": n, "shape": spec["shape"]} for n, spec in nodes.items() if "shape" in spec}
    pending = set(rows)
    warm = {}
    peak_cpu = 0
    events = collections.defaultdict(list)
    for event in run["events"]:
        events[event["at"]].append(event)
    times = sorted({0, *events})
    expected_dispatch = {}

    def release(node, now, outcome):
        start = warm.pop(node)
        row = rows[node]
        row["release"] = now
        row["release_reason"] = outcome
        if outcome != "claim":
            row["unclaimed_seconds"] = now - start

    def start_warm(node, now):
        nonlocal peak_cpu
        if node not in pending:
            return
        cpu = sum(nodes[n]["cpu"] for n in warm) + nodes[node]["cpu"]
        if cpu > cpu_cap:
            return
        warm[node] = now
        rows[node]["prepare"] = now
        pending.remove(node)
        peak_cpu = max(peak_cpu, cpu)

    announced = False
    while times or warm:
        deadlines = [start + lease for start in warm.values()]
        now = min(([times[0]] if times else []) + deadlines)
        # Selection arrives before dispatch, including nodes starting at timestamp zero.
        current = []
        if announced:
            if times and times[0] == now:
                times.pop(0)
            current = events.pop(now, [])
        announced = True
        for node in list(warm):
            if warm[node] + lease <= now:
                release(node, now, "expired")
        for event in current:
            node, kind = event["node"], event["event"]
            if kind == "start":
                running[node] = now
                if node in rows:
                    row = rows[node]
                    pending.discard(node)
                    began = warm.get(node, now)
                    if node in warm:
                        release(node, now, "claim")
                    ready = began + event["startup"]
                    row.update(dispatch=now, worker_start=began, ready=ready, startup=event["startup"],
                               wait=max(0, ready - now), idle=max(0, now - ready))
            elif kind == "worker_complete":
                released.add(node)
            elif kind == "finish":
                del running[node]
                released.discard(node)
                if event.get("outcome", "success") == "success":
                    finished.add(node)
                else:
                    skipped.add(node)
            elif kind == "skip":
                skipped.add(node)
                pending.discard(node)
                if node in warm:
                    release(node, now, "withdrawn")
            else:
                raise ValueError(f"unknown event {kind}")
        # Withdraw speculative interest as soon as a failed or skipped gate is observed.
        blocked = set(skipped)
        changed = True
        while changed:
            descendants = {n for n, spec in nodes.items() if blocked.intersection(spec["parents"])}
            changed = not descendants.issubset(blocked)
            blocked.update(descendants)
        pending.difference_update(blocked)
        for node in warm.keys() & blocked:
            release(node, now, "withdrawn")
        if policy == "invocation_start":
            candidates = pending.copy()
        elif policy == "dependency_start":
            candidates = {n for n in pending if not nodes[n]["parents"] or
                          (running.keys() | finished).intersection(nodes[n]["parents"])}
        elif policy == "just_in_time":
            forecast = dispatch_forecast(now, nodes, run["threads"], running, finished, skipped, durations, released)
            candidates = set()
            for node in pending:
                samples = startups.get(nodes[node]["shape"])
                if not samples or node not in forecast:
                    continue
                expected_dispatch[node] = forecast[node]
                trigger = forecast[node] - statistics.median(samples)
                if trigger <= now:
                    candidates.add(node)
                elif trigger not in times:
                    bisect.insort(times, trigger)
        else:
            candidates = set()
        for node in nodes:  # Stable selection order breaks ties at the cap.
            if node in candidates:
                start_warm(node, now)

    claimed = [r for r in rows.values() if "dispatch" in r]
    attempted = [r for r in rows.values() if "prepare" in r]
    waits = sorted(r["wait"] for r in claimed)
    idle = collections.Counter()
    for row in claimed:
        idle[row["shape"]] += row["idle"]
    return {
        "policy": policy, "timeline": list(rows.values()),
        "median_residual_seconds": statistics.median(waits) if waits else None,
        "p95_residual_seconds": waits[math.ceil(.95 * len(waits)) - 1] if waits else None,
        "idle_seconds_by_shape": dict(idle),
        "unclaimed_worker_seconds": sum(r.get("unclaimed_seconds", 0) for r in attempted),
        "peak_speculative_cpu": peak_cpu,
        "fraction_claimed": (sum(r.get("release_reason") == "claim" for r in attempted) / len(attempted)
                             if attempted else None),
        "dispatches": len(claimed),
        "fraction_without_forecast": (
            sum(r["node"] not in expected_dispatch for r in claimed) / len(claimed)
            if claimed and policy == "just_in_time" else None
        ),
    }


def validate(run):
    nodes, threads = run["nodes"], run["threads"]
    if not isinstance(threads, int) or threads < 1:
        raise ValueError("threads must be a positive integer")
    for node, spec in nodes.items():
        parents = spec["parents"]
        if not set(parents) <= nodes.keys() or node in parents or len(set(parents)) != len(parents):
            raise ValueError(f"{node}: expected selected, distinct parents")
        if "shape" in spec and (not spec["shape"] or not 0 < spec["cpu"] < math.inf):
            raise ValueError(f"{node}: missing isolated shape or positive CPU")
    running, done, skipped = set(), set(), set()
    occupied = set()
    previous = 0
    for event in run["events"]:
        node, at, kind = event["node"], event["at"], event["event"]
        if node not in nodes or not math.isfinite(at) or at < previous:
            raise ValueError("unknown node or out-of-order timestamp")
        previous = at
        if kind == "start" and node not in running | done | skipped:
            if len(occupied) >= threads or not done.issuperset(nodes[node]["parents"]):
                raise ScheduleConflict(f"{node}: dispatch violates thread or dependency gate")
            running.add(node)
            occupied.add(node)
            if "shape" in nodes[node] and not (0 <= event["startup"] < math.inf):
                raise ValueError(f"{node}: missing observed startup")
        elif kind == "worker_complete" and node in occupied:
            occupied.remove(node)
        elif kind == "finish" and node in running:
            occupied.discard(node)
            running.remove(node)
            if event.get("outcome", "success") == "success":
                done.add(node)
            else:
                skipped.add(node)
        elif kind == "skip" and node not in running | done | skipped:
            skipped.add(node)
        else:
            raise ValueError(f"{node}: invalid transition {kind}")
    if running or (done | skipped) != nodes.keys():
        raise ValueError("trace must give each selected node a terminal observation")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    args = parser.parse_args()
    source = json.loads(args.trace.read_text())
    train, evaluate = source["training"], source["evaluation"]
    for run in [*train, *evaluate]:
        validate(run)
    cap, lease = source["speculative_cpu"], source["lease_seconds"]
    if not 0 <= cap < math.inf or not (0 < lease < math.inf):
        raise ValueError("invalid speculative budget or lease")
    ids = [r["id"] for r in [*train, *evaluate]]
    if len(set(ids)) != len(ids):
        raise ValueError("training and evaluation require distinct invocation IDs")
    observed = {r["id"]: datetime.datetime.fromisoformat(r["announced_at"].replace("Z", "+00:00"))
                for r in [*train, *evaluate]}
    if any(at.tzinfo is None for at in observed.values()):
        raise ValueError("observation timestamps require UTC offsets")
    train_ends = [observed[r["id"]] + datetime.timedelta(seconds=r["events"][-1]["at"]) for r in train if r["events"]]
    if train_ends and evaluate and max(train_ends) >= min(observed[r["id"]] for r in evaluate):
        raise ValueError("training must finish before the held-out evaluations")
    for run in evaluate:
        matched = [r for r in train if (r["workload"], r["capacity"], r["threads"], r["nodes"]) ==
                   (run["workload"], run["capacity"], run["threads"], run["nodes"])]
        training = training_samples(matched)
        result = {"trace": run["id"], "training": [r["id"] for r in matched],
                  "estimated": [replay(run, training, policy, cap, lease) for policy in POLICIES]}
        print(json.dumps(result, allow_nan=False))


if __name__ == "__main__":
    main()

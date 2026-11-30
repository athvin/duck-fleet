"""Observe prospective just-in-time recommendations while an ordinary dbt build is running."""

import hashlib
import json
import threading
import time
from datetime import datetime
from pathlib import Path
from statistics import median

from observations import declaration, execution_gates
from replay import dispatch_forecast

SHAPE = "1 CPU / 2 GiB memory / 2 GiB disk"
FROZEN = Path(__file__).with_name("observations") / "pilot-training-46456992112.json"


TRAINING_SHA256 = "08b066fabd023939cc45351768d9f3b88d8d1c3ada8cf81ca76e96aeabf6e90e"
# Completion of the workflow that produced this snapshot, after all three builds.
TRAINING_CUTOFF = datetime.fromisoformat("2026-11-30T16:23:17+00:00").timestamp()


class Forecast:
    def __init__(self, history, manifest, project_hash, capacity):
        self.history = history
        self.manifest = {**manifest["nodes"], **manifest.get("unit_tests", {})}
        self.compatible = (
            project_hash == history["project_sha256"]
            and capacity == history["capacity"]
        )
        self.durations = {n: [v] for n, v in history["duration_seconds"].items()}
        self.nodes = {}
        self.trace = None
        self.origin = None
        self.plan_content = None
        self.running = {}
        self.released = set()
        self.finished = set()
        self.skipped = set()
        self.received = {}
        self.active = None
        self.offers = {}
        self.dispatches = {}
        self.next_check = None
        self.refusal = None

    def announce(self, record, at, content):
        if self.trace:
            if (
                self.trace != record["trace_id"]
                or self.origin != at
                or self.plan_content != content
            ):
                raise ValueError("conflicting schedule announcement")
            return
        self.trace, self.origin, self.plan_content = record["trace_id"], at, content
        gates = execution_gates(json.loads(content)["tasks"])
        for node in sorted(gates):
            spec = self.nodes[node] = {"parents": gates[node]}
            declared = declaration(self.manifest[node])
            if declared["warm_candidate"]:
                if declared["requested"] != {"cpu": 1, "memory": "2Gi", "disk": "2Gi"}:
                    self.refusal = "shape differs from frozen data"
                    return
                spec.update(shape=SHAPE, cpu=1)
        if not self.compatible or self.nodes != self.history["nodes"]:
            self.refusal = "no matching project, graph or capacity history"
        elif self.trace == self.history["invocation"] or at / 1e9 <= TRAINING_CUTOFF:
            self.refusal = "training is not an earlier invocation"

    def accept(self, record):
        attrs = record.get("attributes") or {}
        kind = attrs.get("result_type")
        if kind == "task_graph":
            self.announce(record, int(record["time_unix_nano"]), attrs["content"])
            return True
        if not self.trace or record.get("trace_id") != self.trace or self.refusal:
            return False
        if kind in ("task_dispatch", "task_worker_complete"):
            node, timestamp = attrs["content"], int(record["time_unix_nano"])
        elif (
            record.get("record_type") == "SpanEnd"
            and record.get("event_type", "").endswith(".NodeEvaluated")
            and attrs.get("phase") == "EXECUTION_PHASE_RUN"
        ):
            kind, node, timestamp = (
                "finish",
                attrs["unique_id"],
                int(record["end_time_unix_nano"]),
            )
        else:
            return False
        if node not in self.nodes or timestamp < self.origin:
            raise ValueError("event outside the selected graph")
        key = (kind, node)
        if key in self.received:
            if self.received[key] != timestamp:
                raise ValueError("conflicting timing for a task event")
            return False
        self.received[key] = timestamp
        if kind == "task_dispatch":
            self.running[node] = (timestamp - self.origin) / 1e9
            self.dispatches[node] = timestamp
            if node == self.active:
                self.active = None
        elif kind == "task_worker_complete":
            self.released.add(node)
        else:
            self.running.pop(node, None)
            self.released.discard(node)
            if (
                attrs.get("node_outcome") != "NODE_OUTCOME_SUCCESS"
                or self.manifest[node]["resource_type"] != "model"
            ):
                # The registered workloads contain only SQL models. A successful
                # test span alone is insufficient evidence that its assertion passed.
                self.skipped.add(node)
            else:
                self.finished.add(node)
        return True

    def tick(self, received_ns):
        self.next_check = None
        if not self.trace or self.refusal:
            return
        now = (received_ns - self.origin) / 1e9
        if now < 0:
            raise ValueError("observation clock precedes the graph")
        if self.active is not None:
            expiry = self.offers[self.active]["received_ns"] + 90_000_000_000
            if received_ns < expiry:
                self.next_check = expiry
                return
            self.offers[self.active]["expired_before_dispatch"] = True
            self.active = None
        forecast = dispatch_forecast(
            now,
            self.nodes,
            self.history["threads"],
            self.running,
            self.finished,
            self.skipped,
            self.durations,
            self.released,
        )
        for node, spec in self.nodes.items():
            if (
                "shape" not in spec
                or node in self.offers
                or node not in forecast
                or node in self.dispatches
            ):
                continue
            estimate = median(self.history["startup_seconds"][spec["shape"]])
            due = forecast[node] - estimate
            if due <= now:
                self.active = node
                self.offers[node] = {
                    "received_ns": received_ns,
                    "forecast_dispatch_seconds": forecast[node],
                    "historical_startup_seconds": estimate,
                    "expired_before_dispatch": False,
                }
                self.next_check = received_ns + 90_000_000_000
                return
            wake = self.origin + round(due * 1e9)
            self.next_check = (
                wake if self.next_check is None else min(wake, self.next_check)
            )

    def report(self):
        candidates = {n for n, s in self.nodes.items() if "shape" in s}
        outcomes = {}
        for node in sorted(candidates):
            offer, actual = self.offers.get(node), self.dispatches.get(node)
            outcomes[node] = {
                "recommendation": offer,
                "actual_dispatch_ns": actual,
                "lead_seconds": None
                if not offer or actual is None
                else (actual - offer["received_ns"]) / 1e9,
            }
        return {
            "invocation": self.trace,
            "historical_invocation": self.history["invocation"],
            "fallback": self.refusal,
            "announced_ns": self.origin,
            "candidates": outcomes,
            "measurement": "recommendations only",
        }


def monitor(path, planner, stop, errors):
    offset = 0
    try:
        while True:
            finished = stop.is_set()
            changed = False
            if path.exists():
                with path.open("rb") as stream:
                    stream.seek(offset)
                    for line in stream:
                        if not line.endswith(b"\n"):
                            break
                        offset += len(line)
                        changed |= planner.accept(json.loads(line))
            received = time.time_ns()
            if finished:
                return
            if changed or (
                planner.next_check is not None and planner.next_check <= received
            ):
                planner.tick(received)
            stop.wait(0.005)
    except (KeyError, ValueError, OSError) as error:
        errors.append(error)


def observe_build(build, project, token, args, name, threads, project_hash, capacity):
    frozen = FROZEN.read_bytes()
    if hashlib.sha256(frozen).hexdigest() != TRAINING_SHA256:
        raise ValueError("live forecast inputs differ from the frozen training archive")
    source = json.loads(frozen)
    history = next(
        h
        for h in source["histories"]
        if (h["project"], h["threads"]) == (name, threads)
    )
    build(project, token, "parse")
    manifest = json.loads((project / "target/manifest.json").read_text())
    planner = Forecast(history, manifest, project_hash, capacity)
    done, errors = threading.Event(), []
    observer = threading.Thread(
        target=monitor, args=(project / "logs/schedule.jsonl", planner, done, errors)
    )
    observer.start()
    begin = time.monotonic()
    try:
        build(project, token, *args)
        elapsed = time.monotonic() - begin
    finally:
        done.set()
        observer.join()
    if errors:
        raise errors[0]
    return elapsed, planner.report()

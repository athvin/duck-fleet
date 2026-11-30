"""Freeze on-demand training inputs before evaluating full builds with prepared workers."""

import argparse
import hashlib
import json
from datetime import datetime
from pathlib import Path
from statistics import median

from evaluation_projects import expected
from measured_trace import trace_run
from replay import training_samples


def freeze(directory):
    capacity = json.loads((directory / "node-before-trial.json").read_text())
    build = json.loads((directory / "dbt-build.json").read_text())
    histories = []
    for project, threads in (("orders", 1), ("sensors", 1), ("sensors", 4)):
        filename = f"qualification-{project}-{threads}.json"
        raw = (directory / filename).read_bytes()
        case = json.loads(raw)
        if (case["project"], case["threads"], case["state"]) != (
            project,
            threads,
            "qualified",
        ):
            raise ValueError(f"{filename}: incomplete or mislabeled invocation")
        if case["checked_rows"] != expected(project):
            raise ValueError(f"{filename}: result differs from independent input")
        schedule = case["schedule"]
        for pod in case["pods"]:
            if pod["ended"] is None:
                raise ValueError(f"{filename}: allocation missing terminal observation")
            if pod["scheduled"] is None:
                if pod["state"] != "failed" or pod["session"] is not None:
                    raise ValueError(f"{filename}: unexpected unstarted allocation")
                continue
            requested = datetime.fromisoformat(pod["requested"].replace("Z", "+00:00"))
            dispatch_ms = schedule["nodes"][pod["model"]]["dispatch_ms"]
            pod["dispatch_to_request_ms"] = round(
                requested.timestamp() * 1000
                - schedule["announced_unix_nano"] / 1e6
                - dispatch_ms,
                3,
            )
        # Use the same schedule checks, shape validation and node-ID order that
        # nominated the live policy. Qualifying builds supply no treatment data.
        data = {**case, "state": "complete", "compute_history": case["pods"]}
        run = trace_run(data, capacity, False)
        durations, startups = training_samples([run])
        if set(durations) != set(run["nodes"]) or len(startups) != 1:
            raise ValueError(
                f"{filename}: missing successful node durations or isolated shape"
            )
        histories.append(
            {
                "project": project,
                "threads": threads,
                "project_sha256": case["project_sha256"],
                "source_file": filename,
                "source_sha256": hashlib.sha256(raw).hexdigest(),
                "invocation": run["id"],
                "announced_at": run["announced_at"],
                "capacity": run["capacity"],
                "unstarted_refusals": sum(
                    pod["scheduled"] is None for pod in case["pods"]
                ),
                "nodes": run["nodes"],
                "duration_seconds": {
                    node: median(durations[node]) for node in run["nodes"]
                },
                "startup_seconds": {
                    shape: sorted(samples) for shape, samples in startups.items()
                },
            }
        )
    return {
        "dbt_build": build,
        "node_before_training": capacity,
        "histories": histories,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    print(json.dumps(freeze(parser.parse_args().capture), indent=2, allow_nan=False))

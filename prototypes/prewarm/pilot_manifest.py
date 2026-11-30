"""Freeze the image set, workloads, arm order and available budget before a paired build."""

import hashlib
import json
import os
import sys
from dataclasses import asdict
from pathlib import Path

from evaluation_projects import expected
from pilot_blocks import BLOCKS

TRAINING_SHA = "08b066fabd023939cc45351768d9f3b88d8d1c3ada8cf81ca76e96aeabf6e90e"
DBT_SHA = "692670f2167ee7fd2e9d1a537de6a728e4329442"


def freeze(directory, dbt, host):
    run = os.environ["GITHUB_RUN_ID"]
    attempt = os.environ["GITHUB_RUN_ATTEMPT"]
    source = (
        Path(__file__).with_name("observations") / "pilot-training-46456992112.json"
    )
    raw = source.read_bytes()
    if hashlib.sha256(raw).hexdigest() != TRAINING_SHA:
        raise ValueError("pilot training archive changed")
    database = json.loads(raw)
    if database["dbt_build"]["head_sha"] != DBT_SHA:
        raise ValueError("pilot dbt revision changed")
    workloads = {}
    for h in database["histories"]:
        name = h["project"]
        rows = json.dumps(
            expected(name), separators=(",", ":"), sort_keys=True
        ).encode()
        workloads[name] = {
            "project_sha256": h["project_sha256"],
            "expected_rows_sha256": hashlib.sha256(rows).hexdigest(),
        }
    with dbt.open("rb") as binary:
        binary_sha = hashlib.file_digest(binary, "sha256").hexdigest()
    pins = host["images"]
    if any(len(d) != 71 or not d.startswith("sha256:") for d in pins.values()):
        raise ValueError("missing image identity")
    manifest = {
        "run": run,
        "attempt": attempt,
        "candidate": host["candidate"],
        "server_tree": host["server_tree"],
        "dbt_revision": DBT_SHA,
        "dbt_binary_sha256": binary_sha,
        "kind_version": host["kind_version"],
        "training_sha256": TRAINING_SHA,
        "images": pins,
        "workloads": workloads,
        "seed": 20261130,
        "stratum_weight": 0.2,
        "job_limit_minutes": 155,
        "total_study_runner_ceiling_minutes": 300,
        "aws_spend_ceiling_usd": 0,
        "host_class": "fixed ubuntu-24.04 GitHub-hosted runner",
        "host_window": "process start through confirmed return to original pod inventory and schedulable resources",
        "published_runner_price_usd_per_minute": 0.0,
        "price_basis": "public repository, standard GitHub-hosted ubuntu-24.04",
        "price_source": "https://docs.github.com/en/actions/concepts/billing-and-usage",
        "paid_aws_host_cost": None,
        "blocks": [asdict(b) for b in BLOCKS],
    }
    with (directory / "frozen-pilot.json").open("x") as out:
        json.dump(manifest, out, indent=2)
        out.write("\n")
    plan = []
    for b in BLOCKS:
        if b.stratum == "cold-start":
            with (directory / f"block-{b.number:02}-missing.json").open("x") as out:
                json.dump(
                    {
                        "block": b.number,
                        "stratum": b.stratum,
                        "status": "unobserved",
                        "reason": "the fixed runner has no provider node scale-out and the AWS budget is zero",
                    },
                    out,
                    indent=2,
                )
            continue
        for policy in b.policies:
            plan.append(f"{b.number}\t{policy}")
    return "\n".join(plan)


if __name__ == "__main__":
    directory, dbt, source = map(Path, sys.argv[1:])
    print(freeze(directory, dbt, json.loads(source.read_text())))

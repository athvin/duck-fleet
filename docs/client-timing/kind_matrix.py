"""Measure verified reads through the disposable Kind gateway's loopback port-forward."""
import argparse
import itertools
import json
import os
from pathlib import Path
import subprocess
import sys
import uuid

from direct import Gateway
from report import summarize


COMPUTE = {
    "persistent": {"mode": "persistent", "pool": "small"},
    "isolated": {"cpu": 1, "memory": "1Gi", "disk": "2Gi"},
}


def measure(directory, analyst):
    direct = Path(__file__).with_name("direct.py")
    summary = []
    for mode, workload, sessions, callers in itertools.product(
        COMPUTE, ("lookup", "aggregate"), ("fresh", "reused"), (1, 2)
    ):
        stem = f"{mode}-{workload}-{sessions}-{callers}"
        path = directory / f"{stem}.json"
        subprocess.run(
            [sys.executable, str(direct), "--requests", "3", "--callers", str(callers),
             "--workload", workload, "--sessions", sessions, "--compute", json.dumps(COMPUTE[mode]),
             "--trace", "--output", str(path)],
            env={**os.environ, "DUCKFLEET_TOKEN": analyst}, check=True,
        )
        run = json.loads(path.read_text())
        rows = run["requests"]
        workers = [row.get("worker_id") for row in rows]
        if any(not worker or worker.startswith("duckfleet-session-") != (mode == "isolated")
               for worker in workers):
            raise ValueError(f"{stem}: query history did not confirm the requested placement")
        report = summarize([run])
        summary.append({"mode": mode, "workload": workload, "sessions": sessions, "callers": callers,
                        "all_requests": report,
                        "after_open": summarize([run], reused_only=True) if sessions == "reused" else None})
        (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    principal = "timing-kind-" + uuid.uuid4().hex[:12]
    directory = parser.parse_args().directory / principal
    directory.mkdir(parents=True, exist_ok=False)
    operator = Gateway(os.environ["DUCKFLEET_URL"], os.environ.pop("DUCKFLEET_TOKEN"))
    try:
        with operator.request("POST", "/v1/credentials", {"principal": principal, "expires_seconds": 1800}) as response:
            credential = json.load(response)
        try:
            shape = {"cpu": 1, "memory_bytes": 1073741824, "disk_bytes": 2147483648}
            policy = {"roles": ["analyst"], "permissions": [], "disabled": False,
                      "compute": [{"mode": "persistent", "pool": "small", **shape},
                                  {"mode": "isolated", "pool": None, **shape}]}
            with operator.request("PUT", f"/v1/principals/{principal}/policy", policy) as response:
                response.read()
            operator.http.close()
            measure(directory, credential["token"])
        finally:
            with operator.request("DELETE", "/v1/credentials/" + credential["credential_id"]) as response:
                response.read()
    finally:
        operator.http.close()


if __name__ == "__main__":
    main()

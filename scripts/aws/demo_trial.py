"""Run a pinned demo checkout under a temporary named er-dev analyst."""
import json
import os
from pathlib import Path
import subprocess
import sys
import urllib.request
import uuid

URL = "http://127.0.0.1:18080"


def request(bootstrap, path, method, data=None):
    req = urllib.request.Request(URL + path, method=method,
                                 headers={"Authorization": "Bearer " + bootstrap, "Content-Type": "application/json"},
                                 data=json.dumps(data).encode() if data is not None else None)
    with urllib.request.urlopen(req, timeout=30) as response:
        body = response.read()
        return json.loads(body) if body else None


def run(work, project, trial, bootstrap):
    commands = {"fanout": ["./fanout"], **{
        "scale-" + scale: ["./verify", "--scale", scale, "--measure-storage"] for scale in ("1", "10", "100")}}
    command = commands[trial]
    name = "demo-eks-" + uuid.uuid4().hex
    policy = json.loads((project / "policy.json").read_text())
    issued = request(bootstrap, "/v1/credentials", "POST", {"principal": name, "expires_seconds": 7200})
    try:
        request(bootstrap, "/v1/principals/" + name + "/policy", "PUT", policy)
        # All AWS and Kubernetes access stays in the deploying process. The
        # checkout sees its analyst and the released dbt binary.
        env = {"DUCKFLEET_URL": URL, "DUCKFLEET_TOKEN": issued["token"], "HOME": str(work / "home"),
               "PATH": str(work / "bin") + os.pathsep + "/usr/local/bin:/usr/bin:/bin",
               "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "LANG": "C.UTF-8"}
        if trial == "fanout":
            schema = "demo_verify_" + uuid.uuid4().hex
            env["DUCKFLEET_SCHEMA"] = schema
            try:
                subprocess.run(command, cwd=project, env=env, check=True, timeout=6900)
            finally:
                subprocess.run(["dbt", "--profiles-dir", ".", "run-operation", "cleanup_verification",
                                "--args", json.dumps({"schema": schema}), "--target-path", "target/fanout-cleanup"],
                               cwd=project, env=env, check=True, timeout=120)
        else:
            subprocess.run(command, cwd=project, env=env, check=True, timeout=6900)
    finally:
        request(bootstrap, "/v1/credentials/" + issued["credential_id"], "DELETE")


if __name__ == "__main__":
    run(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3], sys.stdin.read().strip())

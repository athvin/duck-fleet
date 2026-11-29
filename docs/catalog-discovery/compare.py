"""Compare supported DuckDB listings and a constant at the same gateway."""

import argparse
import json
import os
import uuid
from pathlib import Path

from benchmark import Gateway, measure, restart_worker

LISTINGS = {
    "information_schema": """SELECT table_name, table_type FROM information_schema.tables
        WHERE table_catalog='lake' AND table_schema='target'""",
    "duckdb_functions": """SELECT table_name, 'BASE TABLE' AS table_type FROM duckdb_tables()
        WHERE database_name='lake' AND schema_name='target'
        UNION ALL SELECT view_name AS table_name, 'VIEW' AS table_type FROM duckdb_views()
        WHERE database_name='lake' AND schema_name='target'""",
    "constant": "SELECT 42 AS v",
}
EXPECTED = {("Fixed Table", "BASE TABLE"), ("Quoted View", "VIEW")}


def run(project, port, repetitions, output):
    if not project.startswith("dfcatalog") or not project.isalnum():
        raise ValueError("expected a disposable catalog benchmark project")
    admin = Gateway(port, os.getenv("DUCKFLEET_TOKEN", "duckfleet-local-development-token"))
    name = "list-comparison-" + uuid.uuid4().hex[:8]
    credential = json.loads(admin.api("/v1/credentials", "POST", {"principal": name, "expires_seconds": 7200}))
    admin.api("/v1/principals/" + name + "/policy", "PUT", {
        "roles": ["analyst"], "permissions": [], "disabled": False,
        "compute": [{"mode": "persistent", "pool": "small", "cpu": 1,
                     "memory_bytes": 1 << 30, "disk_bytes": 2 << 30}],
    })
    gateway = Gateway(port, credential["token"])
    measurements = []
    stages = list(LISTINGS)
    for i in range(repetitions):
        offset = i % len(stages)
        for stage in stages[offset:] + stages[:offset]:
            restart_worker(project)
            with gateway.session() as query:
                for temperature in ("cold", "warm"):
                    measured, rows = measure(project + "-postgres-1", lambda: query(LISTINGS[stage]))
                    if stage == "constant":
                        assert rows == [{"v": 42}], rows
                    else:
                        assert {(r["table_name"], r["table_type"]) for r in rows} == EXPECTED, rows
                    measurements.append(dict(measured, stage=stage, temperature=temperature, repetition=i))
        output.write_text(json.dumps(measurements, indent=2) + "\n")
        print(f"completed repetition {i + 1}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--repetitions", type=int, default=10)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    run(args.project, args.port, args.repetitions, args.output)

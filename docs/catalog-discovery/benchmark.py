"""Run against a disposable Compose fixture prepared as described in README.md."""

import argparse
import concurrent.futures
import contextlib
import json
import os
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from pyarrow import ipc


def command(args, **options):
    result = subprocess.run(
        args, text=True, capture_output=True, check=False, **options
    )
    if result.returncode:
        detail = (result.stdout + result.stderr)[-1000:]
        token = options.get("env", {}).get("DUCKFLEET_TOKEN")
        if token:
            detail = detail.replace(token, "[redacted]")
        raise RuntimeError(f"{args[0]} exited {result.returncode}: {detail}")
    return result.stdout


def pg(container, database, sql):
    return command(
        [
            "docker",
            "exec",
            "-i",
            container,
            "psql",
            "-XAtq",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "duckfleet",
            "-d",
            database,
        ],
        input=sql,
    ).strip()


class Gateway:
    def __init__(self, port, token):
        self.url = f"http://127.0.0.1:{port}"
        self.token = token

    def api(self, path, method="GET", body=None):
        req = urllib.request.Request(
            self.url + path,
            method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={
                "Authorization": "Bearer " + self.token,
                "Content-Type": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(req, timeout=120) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            raise RuntimeError(
                f"{method} {path}: HTTP {error.code} {error.read().decode()[:400]}"
            ) from None

    @contextlib.contextmanager
    def session(self):
        opened = json.loads(
            self.api(
                "/v1/sessions",
                "POST",
                {
                    "compute": {"pool": "small"},
                    "context": {"operation": "discovery_benchmark"},
                },
            )
        )
        session = "/v1/sessions/" + opened["session_id"]
        try:

            def query(sql):
                result = self.api(
                    session + "/queries",
                    "POST",
                    {
                        "request_id": str(uuid.uuid4()),
                        "sql": sql,
                        "timeout_seconds": 120,
                    },
                )
                return ipc.open_stream(result).read_all().to_pylist()

            yield query
        finally:
            self.api(session, "DELETE")


def counter(db):
    return tuple(
        map(
            float,
            pg(
                db,
                "platform",
                """SELECT coalesce(sum(calls),0),coalesce(sum(total_exec_time),0) FROM pg_stat_statements WHERE dbid=(SELECT oid FROM pg_database WHERE datname='lake');""",
            ).split("|"),
        )
    )


def measure(db, run):
    before = counter(db)

    def timed_run():
        started = time.monotonic()
        value = run()
        return (time.monotonic() - started) * 1000, value

    def backends():
        return int(
            pg(
                db,
                "platform",
                "SELECT numbackends FROM pg_stat_database WHERE datname='lake'",
            )
        )

    peak = backends()
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
        task = executor.submit(timed_run)
        while True:
            try:
                wall_ms, value = task.result(timeout=0.2)
                break
            except concurrent.futures.TimeoutError:
                if task.done():
                    raise
                peak = max(peak, backends())
    after = counter(db)
    return {
        "wall_ms": wall_ms,
        "postgres_calls": int(after[0] - before[0]),
        "postgres_exec_ms": after[1] - before[1],
        "max_lake_connections": peak,
    }, value


def restart_worker(project):
    command(["docker", "restart", project + "-worker-small-1"])
    until = time.monotonic() + 90
    while time.monotonic() < until:
        status = command(
            [
                "docker",
                "inspect",
                "--format",
                "{{.State.Health.Status}}",
                project + "-worker-small-1",
            ]
        ).strip()
        if status == "healthy":
            return
        time.sleep(0.4)
    raise RuntimeError("fixture worker did not become healthy")


def fixture(project, port, output, table_count, direct_reps, dbt_reps, dbt):
    dbt_version = command([dbt, "--version"]).strip()
    if not dbt_version.startswith("dbt-oss 2."):
        raise ValueError(f"expected DuckFleet dbt v2, got {dbt_version}")
    if not project.startswith("dfcatalog") or not project.isalnum():
        raise ValueError("expected a disposable dfcatalog Compose project")
    db = project + "-postgres-1"
    pg(db, "platform", "CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
    admin = Gateway(
        port, os.environ.get("DUCKFLEET_TOKEN", "duckfleet-local-development-token")
    )
    name = "discovery-" + uuid.uuid4().hex[:8]
    token = json.loads(
        admin.api(
            "/v1/credentials", "POST", {"principal": name, "expires_seconds": 14400}
        )
    )["token"]
    admin.api(
        "/v1/principals/" + name + "/policy",
        "PUT",
        {
            "roles": ["analyst"],
            "permissions": [],
            "compute": [
                {
                    "mode": "persistent",
                    "pool": "small",
                    "cpu": 1,
                    "memory_bytes": 1073741824,
                    "disk_bytes": 2147483648,
                }
            ],
            "disabled": False,
        },
    )
    gw = Gateway(port, token)

    def listing(schema):
        return (
            "SELECT table_name, table_type FROM information_schema.tables WHERE table_catalog = 'lake' AND table_schema = '"
            + schema
            + "'"
        )

    target_type = "SELECT table_type FROM information_schema.tables WHERE table_catalog = 'lake' AND table_schema = 'target' AND table_name = 'Fixed Table' LIMIT 1"
    with gw.session() as q:
        # A clean fixture is required so pre-existing lake objects cannot enter a comparison.
        q("CREATE SCHEMA target")
        q("CREATE SCHEMA noise")
        q("CREATE SCHEMA empty_schema")
        q('CREATE TABLE target."Fixed Table" (v INTEGER)')
        q('CREATE VIEW target."Quoted View" AS SELECT 42 AS v')
        q('ALTER TABLE target."Fixed Table" RENAME TO "Renamed Table"')
        assert {r["table_name"] for r in q(listing("target"))} == {
            "Renamed Table",
            "Quoted View",
        }
        q('ALTER TABLE target."Renamed Table" RENAME TO "Fixed Table"')
        q('CREATE TABLE target."Drop Me" AS SELECT 1 AS v')
        assert any(r["table_name"] == "Drop Me" for r in q(listing("target")))
        q('DROP TABLE target."Drop Me"')
        assert q(listing("empty_schema")) == []
        q("CREATE TABLE noise.ticks(n INTEGER)")
        commits = []
        q("BEGIN")
        for n in range(table_count):
            q(
                f"CREATE TABLE noise.t_{n} (v INTEGER)"
                if n % 2 == 0
                else f"CREATE VIEW noise.v_{n} AS SELECT 1 AS v"
            )
        q("INSERT INTO noise.ticks VALUES (0)")
        t = time.monotonic()
        q("COMMIT")
        commits.append(1000 * (time.monotonic() - t))
        version = q("SELECT version() AS version")[0]["version"]
    print("fixture ready", table_count, "unrelated relations", flush=True)
    expected = {("Fixed Table", "BASE TABLE"), ("Quoted View", "VIEW")}
    samples = []
    with tempfile.TemporaryDirectory(prefix="df-discovery-dbt-") as directory:
        root = Path(directory)
        (root / "models").mkdir()
        (root / "dbt_project.yml").write_text(
            "name: catalog_probe\nversion: '1.0'\nconfig-version: 2\nprofile: catalog_probe\n"
        )
        (root / "profiles.yml").write_text(
            "catalog_probe:\n  target: dev\n  outputs:\n    dev:\n      type: duckfleet\n      endpoint: '{{ env_var(\"DUCKFLEET_URL\") }}'\n      token: '{{ env_var(\"DUCKFLEET_TOKEN\") }}'\n      database: lake\n      schema: dbt_probe\n      threads: 1\n"
        )
        (
            root / "models" / "constant.sql"
        ).write_text("""{{ config(materialized='view') }}
{% if execute %}
  {% set relation = adapter.get_relation(database='lake', schema='target', identifier='Quoted View') %}
  {% if relation is none or not relation.is_view %}
    {{ exceptions.raise_compiler_error('expected target."Quoted View"') }}
  {% endif %}
{% endif %}
select v from target."Quoted View"
""")
        env = {
            **os.environ,
            "DUCKFLEET_URL": gw.url,
            "DUCKFLEET_TOKEN": token,
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        }
        snapshot_counts = {}
        for snapshots in [0, 64]:
            if snapshots:
                with gw.session() as q:
                    for n in range(snapshots):
                        q("BEGIN")
                        q(f"INSERT INTO noise.ticks VALUES ({n + 1})")
                        t = time.monotonic()
                        q("COMMIT")
                        commits.append((time.monotonic() - t) * 1000)
            with gw.session() as q:
                snapshot_counts[snapshots] = q(
                    "SELECT count(*) AS n FROM ducklake_snapshots('lake')"
                )[0]["n"]
            for i in range(direct_reps):
                for kind, sql in (("list", listing("target")), ("type", target_type)):
                    restart_worker(project)
                    with gw.session() as q:
                        for temperature in ("cold", "warm"):
                            data, rows = measure(db, lambda sql=sql: q(sql))
                            if kind == "list":
                                assert {
                                    (r["table_name"], r["table_type"]) for r in rows
                                } == expected, rows
                            else:
                                assert rows == [{"table_type": "BASE TABLE"}], rows
                            samples.append(
                                dict(
                                    data,
                                    stage=kind,
                                    temperature=temperature,
                                    snapshots=snapshots,
                                    repetition=i,
                                )
                            )
            output.write_text(
                json.dumps(
                    {
                        "engine": version,
                        "dbt": dbt_version,
                        "unrelated_relations": table_count,
                        "commit_ms": commits,
                        "total_snapshots_at_measurement": snapshot_counts,
                        "samples": samples,
                    },
                    indent=2,
                )
                + "\n"
            )
            print("measured direct lookups", table_count, snapshots, flush=True)
            for stage in ("compile", "build"):
                for i in range(dbt_reps):
                    restart_worker(project)
                    for temperature in ("cold", "warm"):
                        t0 = pg(db, "platform", "SELECT clock_timestamp()::text")
                        data, _ = measure(
                            db,
                            lambda stage=stage: command(
                                [dbt, "--profiles-dir", str(root), stage],
                                cwd=root,
                                env=env,
                            ),
                        )
                        calls = pg(
                            db,
                            "platform",
                            "SELECT count(*) FILTER(WHERE sql ILIKE '%table_name, table_type FROM information_schema.tables%'),count(*) FILTER(WHERE sql ILIKE '%SELECT table_type FROM information_schema.tables%'),coalesce(sum(elapsed_ms),0) FROM query_history WHERE principal='"
                            + name
                            + "' AND accepted_at>='"
                            + t0
                            + "'::timestamptz;",
                        )
                        list_n, type_n, wall = map(int, calls.split("|"))
                        reservation = pg(
                            db,
                            "platform",
                            "SELECT coalesce(sum(extract(epoch FROM (coalesce(closed_at,clock_timestamp())-opened_at))*1000),0) FROM session_events WHERE principal='"
                            + name
                            + "' AND opened_at>='"
                            + t0
                            + "'::timestamptz",
                        )
                        samples.append(
                            dict(
                                data,
                                stage=stage,
                                temperature=temperature,
                                snapshots=snapshots,
                                repetition=i,
                                list_calls=list_n,
                                type_calls=type_n,
                                statement_elapsed_ms=wall,
                                reserved_session_ms=float(reservation),
                            )
                        )
                        if stage == "build":
                            with gw.session() as q:
                                assert q("SELECT v FROM dbt_probe.constant") == [
                                    {"v": 42}
                                ]
            output.write_text(
                json.dumps(
                    {
                        "engine": version,
                        "dbt": dbt_version,
                        "unrelated_relations": table_count,
                        "commit_ms": commits,
                        "total_snapshots_at_measurement": snapshot_counts,
                        "samples": samples,
                    },
                    indent=2,
                )
                + "\n"
            )
            print(
                "completed",
                table_count,
                "relations,",
                snapshots,
                "extra snapshots,",
                len(samples),
                "samples",
                flush=True,
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--dbt", default="dbt", help="Path to the DuckFleet dbt v2 executable"
    )
    parser.add_argument("--project", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--unrelated-relations", type=int, choices=[0, 256], required=True
    )
    parser.add_argument("--direct-reps", type=int, default=10)
    parser.add_argument("--dbt-reps", type=int, default=5)
    a = parser.parse_args()
    fixture(
        a.project,
        a.port,
        a.output,
        a.unrelated_relations,
        a.direct_reps,
        a.dbt_reps,
        a.dbt,
    )

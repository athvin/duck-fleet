"""Replay expiry and cleanup only in a new, private temporary DuckLake."""

import argparse
import json
import os
import time
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb

from report import integrate, preview, quote_literal


def now():
    return datetime.now(timezone.utc)


def run(directory, use_s3):
    database = duckdb.connect()
    database.execute("LOAD ducklake")
    if use_s3:
        import boto3
        from botocore.config import Config
        from botocore.exceptions import EndpointConnectionError, ConnectionClosedError

        endpoint = os.environ["RETENTION_FIXTURE_S3"]
        if (
            not endpoint.startswith("127.0.0.1:")
            or not endpoint.split(":")[1].isdigit()
        ):
            raise ValueError("S3 fixture requires a loopback endpoint")
        password = os.environ["RETENTION_FIXTURE_PASSWORD"]
        port = int(os.environ["RETENTION_FIXTURE_PGPORT"])
        meta = f"host=127.0.0.1 port={port} dbname=retention user=retention password={password} sslmode=disable"
        metadata_uri = "postgres:" + meta
        backend, schema = "postgres", "public"
        bucket = "retention"
        root = "s3://" + bucket + "/lake"
        client = boto3.client(
            "s3",
            endpoint_url="http://" + endpoint,
            aws_access_key_id="DFRETENTION",
            aws_secret_access_key=password,
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}),
        )
        deadline = time.monotonic() + 60
        while True:
            try:
                client.create_bucket(Bucket=bucket)
                break
            except (EndpointConnectionError, ConnectionClosedError):
                if time.monotonic() >= deadline:
                    raise
                time.sleep(1)
        database.execute(
            "CREATE SECRET retention_fixture (TYPE s3, KEY_ID 'DFRETENTION', "
            f"SECRET {quote_literal(password)}, REGION 'us-east-1', ENDPOINT {quote_literal(endpoint)}, "
            "URL_STYLE 'path', USE_SSL false, SCOPE 's3://retention/')"
        )
        client.put_object(
            Bucket=bucket, Key="lake/operator-notes.txt", Body=b"outside DuckLake"
        )
        unrelated = root + "/operator-notes.txt"

        def inventory():
            pages = client.get_paginator("list_objects_v2").paginate(
                Bucket=bucket, Prefix="lake/"
            )
            entries = [
                {"path": "s3://" + bucket + "/" + obj["Key"], "bytes": obj["Size"]}
                for page in pages
                for obj in page.get("Contents", [])
            ]
            return {"observed_at": now().isoformat(), "root": root, "objects": entries}
    else:
        meta = str(directory / "catalog.duckdb")
        metadata_uri = meta
        backend, schema = "duckdb", "main"
        objects = directory / "objects"
        objects.mkdir()
        root = str(objects)
        unrelated = str(objects / "operator-notes.txt")
        Path(unrelated).write_bytes(b"outside DuckLake")

        def inventory():
            return {
                "observed_at": now().isoformat(),
                "root": root,
                "objects": [
                    {"path": str(p), "bytes": p.stat().st_size}
                    for p in objects.rglob("*")
                    if p.is_file()
                ],
            }

    attach = f"ATTACH {quote_literal('ducklake:' + metadata_uri)} AS lake (DATA_PATH {quote_literal(root)})"
    database.execute(attach)
    sql = database.execute

    def scal(statement):
        return sql(statement).fetchone()[0]

    print("DuckDB", scal("SELECT version()"), backend, flush=True)
    samples = []

    def measure(label, cutoff):
        sql("DETACH lake")
        inv = inventory()
        sample = preview(meta, backend, schema, inv, cutoff)
        assert not sample["missing_from_inventory"] and not sample["size_mismatches"]
        assert sum(sample["object_bytes"].values()) == sum(
            o["bytes"] for o in inv["objects"]
        )
        assert sample["untracked_objects"] == [str(unrelated)]
        samples.append(sample)
        sql(attach)
        print(
            label,
            sample["files"],
            sample["object_bytes"],
            "preview",
            sample["preview_reclaimable_bytes"],
        )
        return sample

    try:
        sql("CREATE TABLE lake.steady AS SELECT i AS id FROM range(60000) t(i)")
        sql(
            "CREATE TABLE lake.churn AS SELECT i AS id, hash(i) AS value FROM range(200000) t(i)"
        )
        sql("CREATE TABLE lake.tiny AS SELECT 7 AS i")
        head_only = now() + timedelta(days=1)
        base = measure("baseline", head_only)
        assert base["object_bytes"]["current"] > 0 and any(
            i["contains_rows"] for i in base["inline_storage_tables"]
        )
        sql("DELETE FROM lake.churn WHERE id % 7 = 0")
        deleted = measure("delete", head_only)
        assert deleted["distinct_delete_objects"] > 0
        before_rewrite = now()
        sql("BEGIN")
        sql("DELETE FROM lake.churn")
        sql(
            "INSERT INTO lake.churn SELECT i AS id,hash(i + 11) AS value FROM range(180000) t(i)"
        )
        sql("COMMIT")
        rewritten = measure("rewritten", head_only)
        assert rewritten["object_bytes"]["history_only"] > 0
        assert (
            rewritten["preview_reclaimable_bytes"]
            == rewritten["object_bytes"]["history_only"]
        )
        current = scal("SELECT max(snapshot_id) FROM ducklake_snapshots('lake')")
        snapshots = [
            r[0]
            for r in sql(
                "SELECT snapshot_id FROM ducklake_snapshots('lake') ORDER BY snapshot_id"
            ).fetchall()
        ]
        expected_current = set()
        expected_history = set()
        # Public point-in-time file listings independently check the metadata interval calculation.
        for version in snapshots:
            for table, first in [("steady", 1), ("churn", 2)]:
                if version < first:
                    continue
                entries = sql(
                    "SELECT data_file,delete_file FROM ducklake_list_files('lake',?,snapshot_version=>?)",
                    [table, version],
                ).fetchall()
                for pair in entries:
                    (
                        expected_current if version == current else expected_history
                    ).update(path for path in pair if path)
        sizes = {item["path"]: item["bytes"] for item in inventory()["objects"]}
        assert rewritten["object_bytes"]["current"] == sum(
            sizes[p] for p in expected_current
        )
        history = expected_history - expected_current
        assert rewritten["object_bytes"]["history_only"] == sum(
            sizes[p] for p in history
        )
        protected = measure("history retained", before_rewrite - timedelta(minutes=1))
        assert protected["preview_reclaimable_bytes"] == 0
        expired_versions = [v for v in snapshots if v != current]
        sql("CALL ducklake_expire_snapshots('lake', versions=>?)", [expired_versions])
        expired = measure("expired", head_only)
        assert expired["object_bytes"].get("history_only", 0) == 0
        assert (
            expired["object_bytes"]["pending"]
            == rewritten["object_bytes"]["history_only"]
        )
        assert sum(expired["object_bytes"].values()) == sum(
            rewritten["object_bytes"].values()
        )
        sql("CALL ducklake_cleanup_old_files('lake',cleanup_all=>true)")
        cleaned = measure("cleaned", head_only)
        assert cleaned["object_bytes"].get("pending", 0) == 0
        assert (
            sum(expired["object_bytes"].values())
            - sum(cleaned["object_bytes"].values())
            == expired["object_bytes"]["pending"]
        )
        assert unrelated in {item["path"] for item in inventory()["objects"]}
        # A missing inventory entry is visible and contributes zero verified bytes.
        partial_inventory = inventory()
        tracked = next(
            obj for obj in partial_inventory["objects"] if obj["path"] != unrelated
        )
        partial_inventory["objects"].remove(tracked)
        sql("DETACH lake")
        partial = preview(meta, backend, schema, partial_inventory, head_only)
        assert partial["missing_from_inventory"] == [tracked["path"]]
        assert (
            partial["object_bytes"]["current"] + tracked["bytes"]
            == cleaned["object_bytes"]["current"]
        )
        day = timedelta(days=1)
        start = now()
        observation = dict(cleaned, sampled_at=start.isoformat(), inventory_age_s=0)
        later = dict(cleaned, sampled_at=(start + day).isoformat(), inventory_age_s=0)
        interval = integrate([observation, later], day.total_seconds(), 0.01)
        assert (
            interval["gib_days"]["current"]
            == cleaned["object_bytes"]["current"] / 2**30
        )
        assert (
            integrate([observation, later], 60, None)["unsampled_seconds"]
            == day.total_seconds()
        )
        assert (
            integrate(
                [dict(observation, missing_from_inventory=["absent"]), later],
                day.total_seconds(),
                None,
            )["covered_seconds"]
            == 0
        )
        print(
            "actual sampled intervals",
            json.dumps(integrate(samples, 300, None), sort_keys=True),
        )
        return samples
    finally:
        database.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output", type=Path, help="Write raw samples from the private fixture"
    )
    parser.add_argument(
        "--s3",
        action="store_true",
        help="Use the disposable loopback services from s3-trial.sh",
    )
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="df-storage-retention-") as fixture:
        results = run(Path(fixture), args.s3)
    if args.output:
        args.output.write_text(json.dumps(results, indent=2) + "\n")

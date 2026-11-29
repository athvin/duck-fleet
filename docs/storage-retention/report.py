"""Read-only DuckLake format 1.1 file retention preview using an independent inventory."""

import argparse
import bisect
import json
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path
from threading import Timer
from math import isfinite

import duckdb


def quote_identifier(value):
    return '"' + value.replace('"', '""') + '"'


def quote_literal(value):
    return "'" + value.replace("'", "''") + "'"


def utc(value):
    timestamp = datetime.fromisoformat(value)
    if timestamp.tzinfo is None:
        raise ValueError("timestamps require a UTC offset")
    return timestamp.astimezone(timezone.utc)


def limited(rows, maximum, kind):
    if len(rows) > maximum:
        raise ValueError(f"{kind} exceeds the sample limit of {maximum}")
    return rows


def has_snapshot(versions, begin, end):
    index = bisect.bisect_left(versions, begin)
    return index < len(versions) and (end is None or versions[index] < end)


def preview(metadata, backend, schema, inventory, retain_since, maximum=200000):
    sampled = datetime.now(timezone.utc)
    objects = {}
    for row in limited(inventory["objects"], maximum, "inventory"):
        key, size = row["path"], row["bytes"]
        if key in objects or not isinstance(size, int) or size < 0:
            raise ValueError(
                "inventory keys must be unique and each byte count nonnegative"
            )
        objects[key] = size
    root_prefix = inventory["root"].rstrip("/") + "/"
    if any(not path.startswith(root_prefix) for path in objects):
        raise ValueError("inventory contains an object outside its stated root")
    inventory_at = utc(inventory["observed_at"])
    if inventory_at > sampled:
        raise ValueError("inventory is dated after the catalog sample")
    con = duckdb.connect()
    timer = Timer(120, con.interrupt)
    timer.daemon = True
    timer.start()
    try:
        attach = "TYPE postgres, READ_ONLY" if backend == "postgres" else "READ_ONLY"
        con.execute(f"ATTACH {quote_literal(metadata)} AS meta ({attach})")
        con.execute("USE meta." + quote_identifier(schema))
        con.execute("BEGIN TRANSACTION READ ONLY")
        con.execute("SET TimeZone='UTC'")
        options = dict(
            con.execute(
                "SELECT key,value FROM ducklake_metadata WHERE scope IS NULL AND key IN ('version','data_path')"
            ).fetchall()
        )
        if options.get("version") != "1.1":
            raise ValueError("this report requires DuckLake metadata format 1.1")
        root = options["data_path"].rstrip("/") + "/"
        if root != inventory["root"].rstrip("/") + "/":
            raise ValueError("the catalog and inventory cover different data paths")
        snaps = limited(
            con.execute(
                "SELECT snapshot_id,snapshot_time FROM ducklake_snapshot ORDER BY snapshot_id LIMIT ?",
                [maximum + 1],
            ).fetchall(),
            maximum,
            "retained snapshots",
        )
        versions = [number for number, _ in snaps]
        head = versions[-1]
        keep = sorted(
            {
                head,
                *(number for number, timestamp in snaps if timestamp >= retain_since),
            }
        )
        refs = limited(
            con.execute(
                Path(__file__).with_name("catalog.sql").read_text(),
                {"root": root, "cap": maximum + 1},
            ).fetchall(),
            maximum,
            "file references",
        )
        registered = con.execute(
            "SELECT (SELECT count(*) FROM ducklake_data_file)+(SELECT count(*) FROM ducklake_delete_file)"
        ).fetchone()[0]
        identities = {(row[0], row[4]) for row in refs}
        if (
            len(identities) != registered
            or len({(row[0], row[4], row[7]) for row in refs}) != registered
        ):
            raise ValueError(
                "unresolved or duplicate physical IDs in the metadata sample"
            )
        pending = limited(
            con.execute(
                "SELECT CASE WHEN path_is_relative THEN ? || path ELSE path END "
                "FROM ducklake_files_scheduled_for_deletion LIMIT ?",
                [root, maximum + 1],
            ).fetchall(),
            maximum,
            "pending files",
        )
        inline = limited(
            con.execute(
                "SELECT table_id,table_name FROM ducklake_inlined_data_tables ORDER BY table_id LIMIT ?",
                [maximum + 1],
            ).fetchall(),
            maximum,
            "inline catalogs",
        )
        inline = [
            {
                "table_id": tid,
                "metadata_table": name,
                "contains_rows": con.execute(
                    "SELECT EXISTS(SELECT 1 FROM "
                    + quote_identifier(name)
                    + " LIMIT 1)"
                ).fetchone()[0],
            }
            for tid, name in inline
        ]
        con.execute("COMMIT")
    finally:
        timer.cancel()
        timer.join()
        con.close()

    paths = {}

    def empty_reference():
        return {
            "tables": set(),
            "kinds": set(),
            "sizes": set(),
            "current": False,
            "historical": False,
            "retained": False,
            "pending": False,
        }

    for _, tid, schema_name, table, kind, begin, end, path, size in refs:
        if not path:
            raise ValueError("catalog file location could not be resolved")
        record = paths.setdefault(path, empty_reference())
        record["tables"].add(tid)
        record["kinds"].add(kind)
        record["sizes"].add(size)
        record["current"] |= has_snapshot([head], begin, end)
        record["historical"] |= has_snapshot(versions, begin, end)
        record["retained"] |= has_snapshot(keep, begin, end)
    names = defaultdict(set)
    for _, tid, schema_name, table, *_ in refs:
        names[tid].add(f"{schema_name}.{table}")
    for (path,) in pending:
        record = paths.setdefault(path, empty_reference())
        record["pending"] = True

    counts, measured_bytes, table_bytes = Counter(), Counter(), defaultdict(Counter)
    missing, unknown, mismatch, untracked = [], [], [], []
    reclaimable = 0
    for path in sorted(paths.keys() | objects.keys()):
        size = objects.get(path)
        if path not in paths:
            counts["untracked"] += 1
            measured_bytes["untracked"] += size
            untracked.append(path)
            continue
        info = paths[path]
        if info["pending"] and info["historical"]:
            raise ValueError(f"catalog marks a reachable file pending deletion: {path}")
        category = (
            "current"
            if info["current"]
            else "history_only"
            if info["historical"]
            else "pending"
            if info["pending"]
            else "unreferenced_catalog"
        )
        counts[category] += 1
        reported = info["sizes"]
        if None in reported or (not reported and not info["pending"]):
            unknown.append(path)
        if size is None:
            missing.append(path)
            continue
        measured_bytes[category] += size
        if reported - {None, size}:
            mismatch.append(path)
        owners = sorted(info["tables"])
        owner = (
            str(owners[0])
            if len(owners) == 1
            else "shared"
            if owners
            else "unattributed"
        )
        table_bytes[owner][category] += size
        if category == "history_only" and not info["retained"]:
            reclaimable += size
            table_bytes[owner]["preview_reclaimable"] += size

    return {
        "sampled_at": sampled.isoformat(),
        "inventory_at": inventory_at.isoformat(),
        "inventory_age_s": (sampled - inventory_at).total_seconds(),
        "root": root,
        "sample_limit": maximum,
        "snapshots": versions,
        "kept_snapshots": keep,
        "retain_since": retain_since.isoformat(),
        "files": dict(counts),
        "object_bytes": dict(measured_bytes),
        "preview_reclaimable_bytes": reclaimable,
        "tables": {
            owner: {
                "names": sorted(names.get(int(owner), set()))
                if owner.isdigit()
                else [],
                "object_bytes": dict(totals),
            }
            for owner, totals in table_bytes.items()
        },
        "missing_from_inventory": missing,
        "unknown_catalog_size": unknown,
        "size_mismatches": mismatch,
        "untracked_objects": untracked,
        "inline_storage_tables": inline,
        "file_references": len(refs),
        "distinct_delete_objects": sum("delete" in r["kinds"] for r in paths.values()),
    }


def integrate(samples, maximum_gap, rate):
    if (
        not isfinite(maximum_gap)
        or maximum_gap <= 0
        or (rate is not None and (not isfinite(rate) or rate < 0))
    ):
        raise ValueError(
            "maximum gap must be positive and the optional rate nonnegative"
        )
    if len(samples) < 2 or len({s["root"] for s in samples}) != 1:
        raise ValueError("use at least two samples from one lake")
    samples = sorted(samples, key=lambda s: utc(s["sampled_at"]))
    covered = missing = 0.0
    gib_days = Counter()
    for left, right in zip(samples, samples[1:]):
        seconds = (utc(right["sampled_at"]) - utc(left["sampled_at"])).total_seconds()
        if not seconds:
            raise ValueError("duplicate sample timestamp")
        if (
            seconds > maximum_gap
            or left["inventory_age_s"] > maximum_gap
            or left["missing_from_inventory"]
            or left["size_mismatches"]
        ):
            missing += seconds
            continue
        covered += seconds
        for category, size in left["object_bytes"].items():
            gib_days[category] += size * seconds / (2**30 * 86400)
    result = {
        "covered_seconds": covered,
        "unsampled_seconds": missing,
        "gib_days": dict(gib_days),
    }
    if rate is not None:
        result.update(usd_per_gib_day=rate, estimated_usd=sum(gib_days.values()) * rate)
    return result


if __name__ == "__main__":
    import os

    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    sample = commands.add_parser("sample")
    sample.add_argument("--backend", choices=["duckdb", "postgres"], required=True)
    sample.add_argument("--schema", required=True)
    sample.add_argument("--inventory", type=Path, required=True)
    sample.add_argument("--retain-since", type=utc, required=True)
    sample.add_argument("--limit", type=int, default=200000)
    history = commands.add_parser("integrate")
    history.add_argument("--max-gap-seconds", type=float, required=True)
    history.add_argument("--usd-per-gib-day", type=float)
    history.add_argument("samples", type=Path, nargs="+")
    args = parser.parse_args()
    if args.command == "sample":
        if not 1 <= args.limit <= 200000:
            parser.error("--limit must be between 1 and 200000")
        data = preview(
            os.environ["DUCKLAKE_METADATA"],
            args.backend,
            args.schema,
            json.loads(args.inventory.read_text()),
            args.retain_since,
            args.limit,
        )
    else:
        data = integrate(
            [json.loads(p.read_text()) for p in args.samples],
            args.max_gap_seconds,
            args.usd_per_gib_day,
        )
    print(json.dumps(data, indent=2))

"""Replay public development samples against the pinned recovery admission contract."""

import argparse
from collections import Counter
from contextlib import closing
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile

import duckdb


ADMISSION_SHA256 = "2307dcc56e8edb8e6b33a35858f8c152313a37df6e08e9e8bcd1b810e7c14910"
SHAPE = "SELECT k,count(*),sum(v) FROM lake.main.{} GROUP BY k"


def load_admission(path):
    if hashlib.sha256(path.read_bytes()).hexdigest() != ADMISSION_SHA256:
        raise ValueError("expected tools/query_checkpoint/checkpoint.py from 959463e086")
    spec = importlib.util.spec_from_file_location("checkpoint", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.admit_query


def classify(con, admit, sql):
    """Inspect SQL without executing it. A shape match still needs historical bindings."""
    if not sql:
        return "unavailable"
    try:
        statements = con.extract_statements(sql)
    except duckdb.Error:
        return "unparsed"
    if len(statements) != 1 or statements[0].type.name != "SELECT":
        return "unsupported"
    tree = json.loads(con.execute("SELECT json_serialize_sql(?)", [sql]).fetchone()[0])
    if tree.get("error"):
        return "unparsed"
    source = tree["statements"][0]["node"].get("from_table") or {}
    if source.get("type") != "BASE_TABLE":
        return "unsupported"
    catalog, schema = source["catalog_name"], source["schema_name"]
    if not catalog:
        # The fork accepts catalog.table as shorthand for catalog.main.table.
        catalog, schema = schema, "main"
    if not catalog:
        return "unsupported"
    try:
        admit(sql, catalog, schema, source["table_name"])
    except ValueError:
        return "unsupported"
    return "needs_snapshot_types"


def fixtures(con, admit, root):
    con.execute("SET threads=1")
    con.execute("ATTACH ? AS lake", [f"ducklake:{root}/catalog.db"])
    con.execute("CREATE TABLE lake.main.facts(k BIGINT, v BIGINT)")
    con.execute("CALL lake.set_option('data_inlining_row_limit',0,table_name=>'facts')")
    con.execute("""
        INSERT INTO lake.main.facts SELECT
          CASE WHEN i % 31 = 0 THEN NULL ELSE i % 17 END,
          CASE WHEN i % 7 = 0 THEN NULL ELSE i END
        FROM range(4096) t(i)
    """)
    con.execute("CREATE TABLE lake.main.wrong(k BIGINT, v INTEGER)")
    snapshot = con.execute("FROM ducklake_current_snapshot('lake')").fetchone()[0]
    cases = {
        "bigints": (SHAPE.format("facts"), "eligible"),
        "wrong_type": (SHAPE.format("wrong"), "unsupported_types"),
        "cte_free_avg": ("SELECT k,avg(v) FROM lake.main.facts GROUP BY k", "unsupported"),
        "join": ("SELECT a.k,count(*),sum(a.v) FROM lake.main.facts a "
                 "JOIN lake.main.facts b USING(k) GROUP BY a.k", "unsupported"),
        "write": ("INSERT INTO lake.main.facts VALUES (1,2)", "unsupported"),
    }
    outcomes = {}
    for case, (sql, expected) in cases.items():
        con.execute("EXPLAIN " + sql)  # Bind each control, including the write.
        result = classify(con, admit, sql)
        if result == "needs_snapshot_types":
            table = "wrong" if case == "wrong_type" else "facts"
            bound = con.execute(
                f"SELECT k,v FROM lake.main.{table} AT (VERSION => {snapshot}) LIMIT 0"
            )
            types = [str(column[1]) for column in bound.description]
            result = "eligible" if types == ["BIGINT", "BIGINT"] else "unsupported_types"
        if result != expected:
            raise ValueError(f"{case}: expected {expected}, observed {result}")
        outcomes[case] = result
    rows, groups = con.execute(
        "SELECT sum(n),count(*) FROM (SELECT k,count(*) n FROM lake.main.facts GROUP BY k)"
    ).fetchone()
    size = con.execute("""
        SELECT sum(data_file_size_bytes) FROM ducklake_list_files('lake','facts')
    """).fetchone()[0]
    return dict(outcomes=outcomes, rows=rows, keys_including_null=groups, parquet_bytes=size)


def eks_fanout(path):
    sample = json.loads(path.read_text())
    models = sample["models"]
    kinds = Counter()
    for model in models:
        groups = model["statement_kinds"]
        if sum(row["statements"] for row in groups) != model["statements"]:
            raise ValueError("missing model statements in fan-out capture")
        for row in groups:
            kinds[row["statement_type"]] += row["statements"]
    return {
        "models": len(models),
        "outcomes": Counter(model["dbt_status"] for model in models),
        "statement_kinds": kinds,
        "unstarted_attempts": sample["unstarted_attempts_by_state_and_reason"],
        "reservation_micro_usd": sum(int(model["amount_micro_usd"]) for model in models),
        "caller_seconds": [min(m["caller_model_seconds"] for m in models),
                           max(m["caller_model_seconds"] for m in models)],
        "instance_types": Counter(m["instance_type"] for m in models),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("--history", type=Path)
    parser.add_argument("--job-detail", type=Path)
    parser.add_argument("--dbt-results", type=Path, nargs="+")
    parser.add_argument("--eks-fanout", type=Path)
    args = parser.parse_args()
    if args.job_detail and not args.history:
        parser.error("--job-detail requires the corresponding --history capture")
    if duckdb.__version__ != "2.0.1":
        raise ValueError("use duckdb==2.0.1")
    admit = load_admission(args.checkpoint)
    # Parse archived text as data. Only the local fixtures above are executed.
    with tempfile.TemporaryDirectory() as tmp, closing(duckdb.connect()) as con:
        report = {"synthetic_controls": fixtures(con, admit, tmp)}
        if args.history:
            queries = json.loads(args.history.read_text())["queries"]
            statements = (q["sql"] if q["sql_status"] == "available" else None for q in queries)
            report["history"] = {
                "verdicts": Counter(classify(con, admit, sql) for sql in statements),
                "outcomes": Counter(q["status"] for q in queries),
                "placement": Counter(q["selected_mode"] for q in queries),
            }
            if args.job_detail:
                job = json.loads(args.job_detail.read_text())
                matches = [q for q in queries if q["query_id"] == job["request_id"]]
                report["job_receipt"] = {
                    "work_kind": job["work_kind"],
                    "outcome": job["status"],
                    "placement": job["selected_mode"],
                    "history_matches": len(matches),
                    "matching_outcome_and_placement": sum(
                        q["status"] == job["status"] and q["selected_mode"] == job["selected_mode"]
                        for q in matches
                    ),
                }
        if args.dbt_results:
            rows = [r for path in args.dbt_results
                    for r in json.loads(path.read_text())["results"]]
            report["dbt_compiled_nodes"] = Counter(
                classify(con, admit, r["compiled_code"]) for r in rows
            )
        if args.eks_fanout:
            report["eks_fanout"] = eks_fanout(args.eks_fanout)
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()

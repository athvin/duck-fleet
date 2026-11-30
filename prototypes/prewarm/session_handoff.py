"""Observe transaction visibility and accepted-write recovery on an already-running isolated DuckFleet worker."""
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
import time
from uuid import uuid4

import pyarrow.ipc

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "docs/client-timing"))
from direct import Gateway


def request(client, method, path, body=None):
    with client.request(method, path, body) as res:
        raw = res.read()
        return json.loads(raw) if raw else None


def sql(client, session, text):
    rid = str(uuid4())
    with client.request("POST", f"/v1/sessions/{session}/queries", {"request_id": rid, "sql": text}) as res:
        return pyarrow.ipc.open_stream(res.read()).read_all().to_pylist()


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def lost_write(client, independent, session, table):
    # The submitter never reads a status line. A separate observer establishes
    # acceptance before the submitter drops its connection and retries the same ID.
    path = f"/v1/sessions/{session}/queries"
    rid = str(uuid4())
    body = json.dumps({"request_id": rid, "sql": f"INSERT INTO {table} VALUES (83)"}).encode()
    client.http.request("POST", client.prefix + path, body, client.headers)
    limit = time.monotonic() + 30
    while time.monotonic() < limit:
        independent.http.request("GET", independent.prefix + "/v1/queries/" + rid, headers=independent.headers)
        with independent.http.getresponse() as res:
            status = res.status
            data = json.loads(res.read())
        if status == 200 and data["status"] == "succeeded":
            break
        if status not in (200, 404):
            raise RuntimeError(f"write acceptance observer received HTTP {status}")
        time.sleep(0.1)
    else:
        raise RuntimeError("write never reached confirmed success")
    client.http.close()
    client.http.request("POST", client.prefix + path, body, client.headers)
    with client.http.getresponse() as res:
        status, duplicate = res.status, json.loads(res.read())
    require(status == 409 and duplicate.get("failure_kind") == "duplicate_request",
            "gateway did not return the expected duplicate outcome")
    return {"request_id": rid, "history_session": data["session_id"], "retry_http": status,
            "failure_kind": duplicate["failure_kind"]}


def history(client, relation, fields, clock, invocation, since):
    params = [since.isoformat(), (datetime.now(timezone.utc) + timedelta(seconds=2)).isoformat(), invocation]
    query = f"SELECT {', '.join(fields)} FROM duckfleet_system.{relation} WHERE {clock} >= $1 AND {clock} < $2 AND invocation_id = $3"
    data = request(client, "POST", "/v1/system/query", {"sql": query, "parameters": params})
    return [dict(zip(fields, row, strict=True)) for row in data["rows"]]


def run_case(client, submitter, mode, output):
    invocation = str(uuid4())
    table = "handoff_" + uuid4().hex
    size = {"cpu": 1, "memory": "2Gi", "disk": "2Gi"}
    tags = {"study": "warm-session-handoff"}
    since = datetime.now(timezone.utc) - timedelta(seconds=1)
    origin = time.monotonic_ns()
    elapsed = lambda: round((time.monotonic_ns() - origin) / 1e6, 3)
    record = {"mode": mode, "invocation": invocation, "primer_sessions": 0}
    generation = None

    def opened(node, compute):
        dbt = {"invocation_id": invocation, "node_id": node}
        if generation and node != "model.parent":
            dbt["compute_group"] = {"name": "standby", "generation": generation}
        return request(client, "POST", "/v1/sessions", {"context": {"dbt": dbt}, "compute": compute, "tags": tags})

    with ExitStack() as cleanup:
        parent = opened("model.parent", {"mode": "persistent", "pool": "small"})
        parent_id = parent["session_id"]
        cleanup.callback(client.close, parent_id)
        sql(client, parent_id, f"CREATE TABLE {table} (n bigint)")
        cleanup.callback(sql, client, parent_id, f"DROP TABLE IF EXISTS {table}")
        if mode == "already-running":
            generation = request(client, "POST", "/v1/compute-groups",
                                 {"invocation_id": invocation, "name": "standby", "compute": size})["generation"]
            cleanup.callback(request, client, "DELETE", f"/v1/compute-groups/{generation}")
            primer = opened("model.primer", size)
            client.close(primer["session_id"])
            record.update(primer_sessions=1, primer_session=primer["session_id"],
                          primer_boot=primer["placement"]["worker_boot_id"], primer_worker=primer["placement"]["worker_id"],
                          primer_closed_ms=elapsed())
        sql(client, parent_id, "BEGIN TRANSACTION")
        sql(client, parent_id, f"INSERT INTO {table} VALUES (41)")
        sql(client, parent_id, "COMMIT")
        record["parent_commit_ack_ms"] = elapsed()
        child = opened("model.child", size)
        child_id = child["session_id"]
        cleanup.callback(client.close, child_id)
        record.update(child_session=child_id, child_boot=child["placement"]["worker_boot_id"],
                      child_worker=child["placement"]["worker_id"], child_open_ack_ms=elapsed(),
                      parent_session=parent_id, parent_worker=parent["placement"]["worker_id"])
        require(record["parent_worker"] != record["child_worker"], "parent and child used the same worker")
        if generation:
            require(child_id != record["primer_session"] and record["primer_worker"] == record["child_worker"]
                    and record["primer_boot"] == record["child_boot"], "primer and child did not use separate sessions on one worker generation")
        record["first_result"] = sql(client, child_id, f"SELECT n FROM {table} ORDER BY n")
        require(record["first_result"] == [{"n": 41}], "child did not observe the late parent commit")
        record["write"] = lost_write(submitter, client, child_id, table)
        require(record["write"]["history_session"] == child_id, "write joined the wrong model session")
        record["final_result"] = sql(client, child_id, f"SELECT n FROM {table} ORDER BY n")
        require(record["final_result"] == [{"n": 41}, {"n": 83}], "accepted write was lost or replayed")
    record["state"] = "sql_verified"
    output.write_text(json.dumps(record, indent=2) + "\n")
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        pods = history(client, "compute_history", ["pod_name", "group_name", "group_members", "state", "started_at", "ended_at"],
                       "requested_at", invocation, since)
        if len(pods) == 1 and pods[0]["ended_at"] and pods[0]["state"] == "terminated":
            break
        time.sleep(0.5)
    else:
        raise RuntimeError("isolated allocation did not reach terminal history")
    require(pods[0]["pod_name"] == record["child_worker"] and pods[0]["group_name"] == ("standby" if generation else None),
            "compute history disagreed with the observed physical worker")
    if generation:
        members = json.loads(pods[0]["group_members"])
        require(len(members) == 2 and {m["session_id"] for m in members} == {record["primer_session"], child_id}
                and all(m["closed_at"] for m in members), "terminal group membership disagreed with the two sessions")
    statements = history(client, "query_history", ["request_id", "model_id", "session_id", "status"],
                         "accepted_at", invocation, since)
    primer_count = sum(r["model_id"] == "model.primer" for r in statements)
    writes = [r for r in statements if r["request_id"] == record["write"]["request_id"]]
    require(primer_count == 0 and len(writes) == 1 and writes[0]["status"] == "succeeded",
            "primer or retry added accepted SQL")
    record.update(state="complete", primer_statements=primer_count, accepted_write_count=len(writes), physical_history=pods,
                  accepted_statement_count=len(statements))
    return record


def main(directory):
    directory.mkdir(parents=True, exist_ok=True)
    url = os.environ["DUCKFLEET_URL"]
    operator = Gateway(url, os.environ.pop("DUCKFLEET_TOKEN"))
    with ExitStack() as cleanup:
        cleanup.callback(operator.http.close)
        principal = "handoff-" + uuid4().hex[:12]
        credential = request(operator, "POST", "/v1/credentials", {"principal": principal, "expires_seconds": 1800})
        cleanup.callback(request, operator, "DELETE", "/v1/credentials/" + credential["credential_id"])
        grant = {"cpu": 1, "disk_bytes": 2**31}
        policy = {"roles": ["analyst"], "permissions": [], "disabled": False, "compute": [
            {**grant, "mode": "persistent", "pool": "small", "memory_bytes": 2**30},
            {**grant, "mode": "isolated", "pool": None, "memory_bytes": 2**31}]}
        request(operator, "PUT", f"/v1/principals/{principal}/policy", policy)
        client, submitter = (Gateway(url, credential["token"]) for _ in range(2))
        cleanup.callback(client.http.close)
        cleanup.callback(submitter.http.close)
        for block, mode in enumerate(("already-running", "on-demand", "on-demand", "already-running")):
            output = directory / f"handoff-{block}.json"
            data = run_case(client, submitter, mode, output)
            output.write_text(json.dumps(data, indent=2) + "\n")
            print(f"{mode}: parent row visible, single accepted write, terminal pod", flush=True)


if __name__ == "__main__":
    main(Path(sys.argv[1]))

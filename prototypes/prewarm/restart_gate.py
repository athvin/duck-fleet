"""Observe a pending, pre-session isolated worker across a disposable gateway replacement."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import http.client
import json
import os
from pathlib import Path
import sys
import time
from uuid import uuid4

from dispatch_gate import QUERY_FIELDS, kube, open_child, ready_container, terminal
from session_handoff import Gateway, history, request, require


def prepare(operator, url, evidence, control):
    invocation = str(uuid4())
    since = datetime.now(timezone.utc) - timedelta(seconds=2)
    principal = "restart-fixture-" + uuid4().hex[:12]
    credential = request(operator, "POST", "/v1/credentials", {"principal": principal, "expires_seconds": 300})
    (control / "credential-id").write_text(credential["credential_id"])
    shape = {"mode": "isolated", "pool": None, "cpu": 1, "memory_bytes": 2**31, "disk_bytes": 2**31}
    request(operator, "PUT", f"/v1/principals/{principal}/policy",
            {"roles": ["analyst"], "permissions": [], "disabled": False, "compute": [shape]})
    opener = Gateway(url, credential["token"])
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(open_child, opener, invocation)
            before, uid = ready_container(operator, invocation, since)
            require(before["session_id"] is None and not pending.done(), "restart fixture opened before dispatch")
            require(not history(operator, "query_history", QUERY_FIELDS, "accepted_at", invocation, since), "unexpected SQL")
            pod = json.loads(kube("get", "pod", before["pod_name"], "-o", "json"))
            owners = [o for o in pod["metadata"]["ownerReferences"] if o["kind"] == "Pod" and o["apiVersion"] == "v1"]
            require(len(owners) == 1, "expected one owning gateway pod")
            state = {"invocation": invocation, "since": since.isoformat(), "pod": before["pod_name"], "uid": uid,
                     "owner_name": owners[0]["name"], "owner_uid": owners[0]["uid"], "pre_restart_history": before,
                     "observed_monotonic": time.monotonic()}
            # Publication tells the workflow exactly when the pending worker can be interrupted.
            tmp = control / "pending.tmp"
            tmp.write_text(json.dumps(state))
            tmp.replace(control / "pending.json")
            try:
                status, response = pending.result(timeout=120)
                require(status >= 400 and not response.get("session_id"), "gateway returned a session through the closed gate")
                caller = {"http_status": status, "failure_kind": response.get("failure_kind")}
            except (http.client.HTTPException, OSError) as error:
                if isinstance(error, TimeoutError):
                    raise
                caller = {"transport_outcome": type(error).__name__}
            (evidence / "restart-caller.json").write_text(json.dumps(caller, indent=2) + "\n")
    finally:
        opener.http.close()


def verify(operator, evidence, control):
    record = json.loads((control / "pending.json").read_text())
    since = datetime.fromisoformat(record["since"])
    try:
        gateways = json.loads(kube("get", "pods", "-l", "app=duckfleet-gateway", "-o", "json"))["items"]
        live = [p["metadata"]["uid"] for p in gateways if not p["metadata"].get("deletionTimestamp")
                and any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"]["conditions"])]
        require(live and record["owner_uid"] not in live, "expected a replacement gateway")
        elapsed = time.monotonic() - record.pop("observed_monotonic")
        began = time.monotonic()
        ended = terminal(operator, record["invocation"], since, timeout=max(0.0, 120-elapsed))
        require(ended["pod_name"] == record["pod"] and ended["session_id"] is None,
                "replacement gateway changed the allocation or created a session")
        pods = json.loads(kube("get", "pods", "--field-selector", "metadata.name=" + record["pod"], "-o", "json"))
        require(not pods["items"], "terminal allocation still had a physical pod")
        queries = history(operator, "query_history", QUERY_FIELDS, "accepted_at", record["invocation"], since)
        require(not queries, "restarted session executed model SQL")
        record.update(state="complete", replacement_gateway_uids=live, terminal_history=ended,
                      model_statements=len(queries), remaining_pods=0,
                      verified_terminal_seconds=round(elapsed + time.monotonic() - began, 3))
        (evidence / "restart.json").write_text(json.dumps(record, indent=2) + "\n")
    finally:
        credential_id = (control / "credential-id").read_text()
        request(operator, "DELETE", "/v1/credentials/" + credential_id)


if __name__ == "__main__":
    stage, evidence, control = sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3])
    url = os.environ["DUCKFLEET_URL"]
    observer = Gateway(url, os.environ.pop("DUCKFLEET_TOKEN"))
    try:
        if stage == "prepare":
            prepare(observer, url, evidence, control)
        elif stage == "verify":
            verify(observer, evidence, control)
        else:
            raise ValueError("unknown restart fixture stage")
    finally:
        observer.http.close()

"""Measure paid host time for the pool floor and sleep policies on EKS Auto Mode.

Four named persistent pools differ only in their floor and their host:

    dfloor  one-worker floor, its own node on the dedicated trial NodePool
    dsleep  sleeps to zero,   its own node on the dedicated trial NodePool
    sfloor  one-worker floor, the release's gateway/PostgreSQL node (shared)
    ssleep  sleeps to zero,   the release's gateway/PostgreSQL node (shared)

    python3 eks_hosts.py place --core-node NODE
    python3 eks_hosts.py run OUT --token-file FILE
    python3 eks_hosts.py report OUT WATCH.jsonl CLOUDTRAIL.json

`run` sends the same two concurrent callers to every pool on one schedule. Each
caller opens a session, runs a checksum and verifies 42, as the Kind
`--pool-floor` and `--pool-wake` harness callers do.
"""

import argparse
import json
import math
import statistics
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "prototypes/prewarm"))
sys.path.insert(0, str(ROOT / "docs/client-timing"))

NAMESPACE = "duckfleet-dev"
DEDICATED_POOL = "duckfleet-pool-sleep-trial"
POOLS = {"dfloor": "dedicated", "dsleep": "dedicated", "sfloor": "shared", "ssleep": "shared"}
OFFSETS = {"dfloor": 0, "dsleep": 90, "sfloor": 180, "ssleep": 270}
FIRST_IDLE_S = 30 * 60
CYCLE_S = 8 * 60
BURSTS = 4
WINDOW_S = 60 * 60
GIB = 2**30
# AWS Price List, us-east-2, effective 2026-11-01: EC2 on-demand Linux, EKS Auto
# Mode management fee, and gp3 for the 80 GiB node volume. USD per hour.
PRICES = {
    "m6a.large": (0.0864 + 0.01037, 2, 8),
    "m6a.xlarge": (0.1728 + 0.02074, 4, 16),
    "m6i.large": (0.0960 + 0.01152, 2, 8),
    "m6i.xlarge": (0.1920 + 0.02304, 4, 16),
    "r6i.large": (0.1260 + 0.01512, 2, 16),
}
EBS_HOURLY = 80 * 0.08 / 730


def now():
    return datetime.now(timezone.utc)


def parse(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")) if value else None


def kubectl(context, *args, data=None):
    return subprocess.run(["kubectl", "--context", context, "--namespace", NAMESPACE, *args],
                          input=data, text=True, check=True, capture_output=True).stdout


def place(args):
    """Pin each pool's worker Deployment to its host; Helm renders one placement."""
    trial = [{"key": "duckfleet.io/pool-sleep-trial", "operator": "Equal", "value": "true",
              "effect": "NoSchedule"}]
    release = [{"key": "duckfleet.io/prewarm-trial", "operator": "Equal", "value": "true",
                "effect": "NoSchedule"}]
    apart = {"podAntiAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": [{
        "topologyKey": "kubernetes.io/hostname",
        "labelSelector": {"matchExpressions": [
            {"key": "duckfleet-pool", "operator": "In", "values": ["dfloor", "dsleep"]}]}}]}}
    for pool, host in POOLS.items():
        if host == "dedicated":
            spec = {"nodeSelector": {"kubernetes.io/os": "linux", "karpenter.sh/nodepool": DEDICATED_POOL},
                    "tolerations": trial, "affinity": apart}
        else:
            spec = {"nodeSelector": {"kubernetes.io/os": "linux", "kubernetes.io/hostname": args.core_node},
                    "tolerations": release}
        patch = [{"op": "add", "path": f"/spec/template/spec/{k}", "value": v} for k, v in spec.items()]
        kubectl(args.context, "patch", "deployment", f"worker-pool-{pool}-0", "--type=json",
                "-p", json.dumps(patch))
        print(f"placed {pool} on the {host} host", flush=True)
        # A Recreate restarts a floor worker; never start two writers together (#371).
        time.sleep(45)


def caller(url, token, pool, sql, origin):
    from direct import Gateway
    from session_handoff import sql as run_sql

    client = Gateway(url, token)
    client.http.timeout = 330
    record = {"pool": pool, "sql": sql}
    start = time.monotonic()
    record["open_requested"] = now().isoformat()
    try:
        with client.request("POST", "/v1/sessions", {
                "context": {"connection_name": "pool sleep eks"},
                "compute": {"pool": pool, "mode": "persistent"}}) as response:
            opened = json.load(response)
        record.update(session=opened["session_id"], worker=opened["placement"]["worker_id"],
                      open_ms=round((time.monotonic() - start) * 1000, 3))
        rows = run_sql(client, opened["session_id"], sql)
        record["first_result_ms"] = round((time.monotonic() - start) * 1000, 3)
        record["verified"] = rows == [{"answer": 42}]
        client.close(opened["session_id"])
    except Exception as error:  # noqa: BLE001 - every failure counts against completion
        record.update(verified=False, error=repr(error)[:300],
                      failed_ms=round((time.monotonic() - start) * 1000, 3))
    finally:
        client.http.close()
    return record


def burst(url, operator, pool, index):
    from dispatch_gate import scoped

    shape = {"mode": "persistent", "pool": pool, "cpu": 1, "memory_bytes": GIB, "disk_bytes": 2 * GIB}
    with ExitStack() as cleanup:
        token, _ = scoped(cleanup, operator, "pool-sleep", shape)
        started = now()
        with ThreadPoolExecutor(max_workers=2) as pool_exec:
            callers = list(pool_exec.map(
                lambda q: caller(url, token, pool, q, started),
                ["SELECT 21 * 2 AS answer", "SELECT 6 * 7 AS answer"]))
    workers = {c.get("worker") for c in callers}
    return {"pool": pool, "burst": index, "started": started.isoformat(), "callers": callers,
            "one_worker": len(workers) == 1 and None not in workers,
            "distinct_sessions": len({c.get("session") for c in callers}) == 2}


def run(args):
    from direct import Gateway

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    origin = now()
    plan = {p: [origin + timedelta(seconds=OFFSETS[p] + FIRST_IDLE_S + k * CYCLE_S) for k in range(BURSTS)]
            for p in POOLS}
    meta = {"origin": origin.isoformat(), "offsets_s": OFFSETS, "first_idle_s": FIRST_IDLE_S,
            "cycle_s": CYCLE_S, "bursts": BURSTS, "window_s": WINDOW_S,
            "plan": {p: [t.isoformat() for t in ts] for p, ts in plan.items()}}
    (out / "plan.json").write_text(json.dumps(meta, indent=2) + "\n")
    lock = threading.Lock()
    results = []

    def operator():
        with open(args.token_file) as handle:
            gateway = Gateway(args.url, handle.read().strip())
        gateway.http.timeout = 60
        return gateway

    def drive(pool):
        for index, at in enumerate(plan[pool]):
            delay = (at - now()).total_seconds()
            if delay > 0:
                time.sleep(delay)
            op = operator()
            try:
                result = burst(args.url, op, pool, index)
            finally:
                op.http.close()
            with lock:
                results.append(result)
                (out / "bursts.json").write_text(json.dumps(results, indent=2) + "\n")
            print(f"{pool} burst {index}: " + ", ".join(
                f"{c.get('first_result_ms', c.get('failed_ms'))} ms {'ok' if c['verified'] else 'FAILED'}"
                for c in result["callers"]), flush=True)

    threads = [threading.Thread(target=drive, args=(p,)) for p in POOLS]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    end = origin + timedelta(seconds=max(OFFSETS.values()) + WINDOW_S)
    delay = (end - now()).total_seconds()
    if delay > 0:
        time.sleep(delay)
    meta["finished"] = now().isoformat()
    (out / "plan.json").write_text(json.dumps(meta, indent=2) + "\n")
    print("window closed", meta["finished"], flush=True)


def nearest_rank(values, q):
    values = sorted(values)
    return values[max(1, math.ceil(q * len(values))) - 1] if values else None


def report(args):
    out = Path(args.out)
    meta = json.loads((out / "plan.json").read_text())
    bursts = json.loads((out / "bursts.json").read_text())
    trail = json.loads(Path(args.cloudtrail).read_text()) if args.cloudtrail else {}
    origin = parse(meta["origin"])
    claims, pods, gaps = {}, {}, []
    last = None
    for line in Path(args.watch).read_text().splitlines():
        row = json.loads(line)
        received = parse(row["received"])
        if last and (received - last).total_seconds() > 300:
            gaps.append([last.isoformat(), received.isoformat()])
        last = received
        obj = row.get("object")
        if not obj:
            continue
        if row["kind"] == "NodeClaim":
            c = claims.setdefault(obj["name"], {"name": obj["name"]})
            c.update({k: obj.get(k) or c.get(k) for k in ("created", "instance_type", "node", "provider_id")})
            if row["event"] == "DELETED":
                c["gone"] = row["received"]
        elif row["kind"] == "Pod" and (obj.get("labels") or {}).get("app") == "duckfleet-worker":
            p = pods.setdefault(obj["name"], {"name": obj["name"]})
            for cond in obj.get("conditions") or []:
                if cond["type"] == "PodScheduled" and cond["status"] == "True":
                    p.setdefault("bound", cond["at"])
                if cond["type"] == "Ready" and cond["status"] == "True":
                    p.setdefault("ready", cond["at"])
            p["node"] = obj.get("node") or p.get("node")
            p["created"] = obj.get("created")
            if row["event"] == "DELETED":
                p["gone"] = row["received"]
    for c in claims.values():
        iid = (c.get("provider_id") or "").rsplit("/", 1)[-1]
        events = trail.get(iid, {}).get("events", [])
        run_at = min((parse(e["time"]) for e in events if e["name"] == "RunInstances"), default=None)
        end_at = min((parse(e["time"]) for e in events if e["name"] == "TerminateInstances"), default=None)
        c.update(instance_id=iid, ec2_run=run_at and run_at.isoformat(), ec2_end=end_at and end_at.isoformat())
    rows = []
    for pool, host in POOLS.items():
        w0 = origin + timedelta(seconds=OFFSETS[pool])
        w1 = w0 + timedelta(seconds=WINDOW_S)
        mine = [p for n, p in pods.items() if n.startswith(f"worker-pool-{pool}-0-") and p.get("bound")]

        def clip(a, b):
            a, b = max(parse(a), w0), min(parse(b) if b else w1, w1)
            return max(0.0, (b - a).total_seconds())

        pod_s = sum(clip(p["bound"], p.get("gone")) for p in mine)
        wakes = sum(1 for p in mine if w0 <= parse(p["bound"]) < w1) if "sleep" in pool else 0
        nodes = {p["node"] for p in mine}
        hosts = [c for c in claims.values() if c.get("node") in nodes]
        host_s = sum(clip(c["created"], c.get("gone")) for c in hosts)
        ec2_s = sum(clip(c["ec2_run"], c.get("ec2_end")) for c in hosts if c.get("ec2_run"))
        rate = {c["name"]: PRICES[c["instance_type"]][0] + EBS_HOURLY for c in hosts}
        cost = sum(clip(c["ec2_run"] or c["created"], c.get("ec2_end") or c.get("gone")) / 3600 * rate[c["name"]]
                   for c in hosts)
        share = []
        for c in hosts:
            _, cpu, gib = PRICES[c["instance_type"]]
            share.append((rate[c["name"]] / 2 * (1 / cpu) + rate[c["name"]] / 2 * (1 / gib)))
        allocated = pod_s / 3600 * (max(share) if share else 0)
        calls = [c for b in bursts if b["pool"] == pool for c in b["callers"]]
        ok = [c for c in calls if c["verified"]]
        first = [c["first_result_ms"] / 1000 for c in ok]
        rows.append({
            "pool": pool, "host": host, "policy": "sleep" if "sleep" in pool else "floor",
            "window": [w0.isoformat(), w1.isoformat()], "idle_first_s": FIRST_IDLE_S, "cycle_s": CYCLE_S,
            "host_types": sorted({c["instance_type"] for c in hosts}), "hosts": len(hosts),
            "host_minutes": round(host_s / 60, 3), "ec2_host_minutes": round(ec2_s / 60, 3),
            "host_cost_usd": round(cost, 5), "allocated_pod_cost_usd": round(allocated, 5),
            "pod_minutes": round(pod_s / 60, 3), "wakes": wakes,
            "callers": len(calls), "completed": len(ok), "failures": len(calls) - len(ok),
            "first_result_s": {"n": len(first), "p50": first and round(statistics.median(first), 3),
                               "p95": first and round(nearest_rank(first, 0.95), 3),
                               "max": first and round(max(first), 3)},
            "first_cycle_first_result_s": [round(c["first_result_ms"] / 1000, 3) for b in bursts
                                           if b["pool"] == pool and b["burst"] == 0 for c in b["callers"]
                                           if c["verified"]],
            "one_worker_bursts": sum(b["one_worker"] for b in bursts if b["pool"] == pool),
        })
    result = {"rows": rows, "watch_gaps_over_300s": gaps, "nodeclaims": list(claims.values())}
    (out / "report.json").write_text(json.dumps(result, indent=2) + "\n")
    for r in rows:
        print(json.dumps({k: r[k] for k in ("pool", "hosts", "host_minutes", "ec2_host_minutes", "host_cost_usd",
                                           "allocated_pod_cost_usd", "pod_minutes", "wakes", "completed",
                                           "failures", "first_result_s")}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("place")
    p.add_argument("--core-node", required=True)
    p.add_argument("--context", default="er-dev-mgmt")
    r = sub.add_parser("run")
    r.add_argument("out")
    r.add_argument("--token-file", required=True)
    r.add_argument("--url", default="http://127.0.0.1:18431")
    rp = sub.add_parser("report")
    rp.add_argument("out")
    rp.add_argument("watch")
    rp.add_argument("cloudtrail", nargs="?")
    args = parser.parse_args()
    {"place": place, "run": run, "report": report}[args.command](args)


if __name__ == "__main__":
    main()

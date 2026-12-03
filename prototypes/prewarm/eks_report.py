"""Reconcile EKS trial arms with Kubernetes host lifetimes, CloudTrail and list prices.

Reads the arm records written by `eks_provider.py`, the Kubernetes watch log from
`eks_watch.py` and a CloudTrail capture, then writes one `report-host-cost`
observation file per arm and a JSON summary.

    python3 eks_report.py collect-trail RUN_DIR      # CloudTrail per trial instance
    python3 eks_report.py summarize RUN_DIR OUT_DIR  # observations and summary
"""

import argparse
import json
import os
import subprocess
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

POOL = "duckfleet-prewarm-trial"
GIB = 2**30
# AWS Price List, us-east-2, effective 2026-11-01. On-demand Linux shared tenancy
# EC2 and the EKS Auto Mode management fee, USD per hour.
PRICES = {
    "m6a.large": (0.0864, 0.01037, 2, 8 * GIB),
    "m6a.xlarge": (0.1728, 0.02074, 4, 16 * GIB),
    "m6a.2xlarge": (0.3456, 0.04147, 8, 32 * GIB),
    "m6i.large": (0.0960, 0.01152, 2, 8 * GIB),
    "m6i.xlarge": (0.1920, 0.02304, 4, 16 * GIB),
    "r6i.large": (0.1260, 0.01512, 2, 16 * GIB),
}
# gp3, 80 GiB node volume from the default NodeClass, $0.08 per GB-month (730 h).
EBS_HOURLY = 80 * 0.08 / 730
PRICE_SOURCE = (
    "AWS Price List API effective 2026-11-01, us-east-2: on-demand Linux shared-tenancy "
    "EC2, EKS Auto Mode management fee per instance type and gp3 storage at $0.08/GB-month "
    "for the 80 GiB node volume"
)


def parse(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def iso(value):
    return value.astimezone(timezone.utc).isoformat()


def load_watch(path):
    claims, nodes, pods, events = {}, {}, defaultdict(list), []
    for line in path.read_text().splitlines():
        row = json.loads(line)
        if "object" not in row:
            continue
        obj, kind, received = row["object"], row["kind"], parse(row["received"])
        if kind == "NodeClaim":
            entry = claims.setdefault(obj["name"], {"name": obj["name"], "conditions": {}})
            entry.update(
                created=obj["created"],
                instance_type=obj.get("instance_type") or entry.get("instance_type"),
                node=obj.get("node") or entry.get("node"),
                provider_id=obj.get("provider_id") or entry.get("provider_id"),
                zone=obj.get("zone") or entry.get("zone"),
            )
            for cond in obj.get("conditions") or []:
                if cond["status"] == "True" and cond["type"] in (
                    "Launched", "Registered", "Initialized", "Empty", "Consolidatable",
                    "Drifted", "Disrupted",
                ):
                    entry["conditions"].setdefault(cond["type"], cond["at"])
            if obj.get("deleting"):
                entry.setdefault("deleting", obj["deleting"])
            if row["event"] == "DELETED":
                entry["gone_received"] = iso(received)
        elif kind == "Node":
            entry = nodes.setdefault(obj["name"], {"name": obj["name"]})
            entry.update(created=obj["created"], instance_type=obj.get("instance_type"))
            if row["event"] == "DELETED":
                entry["gone_received"] = iso(received)
        elif kind == "Pod":
            pods[obj["name"]].append({"received": iso(received), "event": row["event"], **obj})
        elif kind == "Event":
            events.append({"received": iso(received), **obj})
    return claims, nodes, pods, events


def instance_id(provider_id):
    return provider_id.rsplit("/", 1)[-1] if provider_id else None


def collect_trail(run_dir, profile=None, region="us-east-2"):
    profile = profile or os.environ.get("AWS_PROFILE", "er-platform")
    claims, _, _, _ = load_watch(run_dir / "watch.jsonl")
    out = {}
    for claim in claims.values():
        iid = instance_id(claim.get("provider_id"))
        if not iid:
            continue
        raw = subprocess.check_output(
            ["aws", "cloudtrail", "lookup-events", "--region", region, "--profile", profile,
             "--lookup-attributes", f"AttributeKey=ResourceName,AttributeValue={iid}",
             "--max-results", "50", "--output", "json"],
            text=True,
        )
        rows = []
        for event in json.loads(raw)["Events"]:
            if event["EventName"] in ("RunInstances", "TerminateInstances", "CreateFleet"):
                detail = json.loads(event["CloudTrailEvent"])
                rows.append(
                    {
                        "name": event["EventName"],
                        "time": detail["eventTime"],
                        "user": (detail.get("userIdentity") or {}).get("arn"),
                        "error": detail.get("errorCode"),
                    }
                )
        out[iid] = {"nodeclaim": claim["name"], "events": rows}
        time.sleep(0.6)
    (run_dir / "cloudtrail.json").write_text(json.dumps(out, indent=2) + "\n")
    print(f"recorded CloudTrail for {len(out)} instances")


def host_interval(claim):
    start = parse(claim["created"])
    end = parse(claim.get("gone_received"))
    return start, end


def billed(seconds):
    return max(seconds, 60.0) if seconds and seconds > 0 else 0.0


def cost(instance_type, seconds):
    ec2, auto, _, _ = PRICES[instance_type]
    hours = billed(seconds) / 3600
    return {
        "ec2": hours * ec2,
        "auto_mode": hours * auto,
        "ebs": seconds / 3600 * EBS_HOURLY,
        "total": hours * (ec2 + auto) + seconds / 3600 * EBS_HOURLY,
    }


def pod_timeline(history):
    """Scheduled node, first bind, Ready and disappearance from the watch log."""
    node = bound = ready = gone = None
    for row in history:
        if row.get("node") and not node:
            node = row["node"]
        for cond in row.get("conditions") or []:
            if cond["type"] == "PodScheduled" and cond["status"] == "True" and not bound:
                bound = cond["at"]
            if cond["type"] == "Ready" and cond["status"] == "True" and not ready:
                ready = cond["at"]
        if row["event"] == "DELETED":
            gone = row["received"]
    created = history[0]["created"] if history else None
    return {"node": node, "created": created, "bound": bound, "ready": ready, "gone": gone}


def summarize(run_dir, out_dir):
    claims, nodes, pods, events = load_watch(run_dir / "watch.jsonl")
    trail = {}
    if (run_dir / "cloudtrail.json").exists():
        trail = json.loads((run_dir / "cloudtrail.json").read_text())
    core = json.loads((run_dir / "core.json").read_text())
    out_dir.mkdir(parents=True, exist_ok=True)
    nominated = defaultdict(set)
    for event in events:
        if event.get("reason") == "Nominated" and event["involved"]["kind"] == "Pod":
            for word in event["message"].replace(",", " ").split():
                if word.startswith("nodeclaim/") or word.startswith(POOL + "-"):
                    nominated[event["involved"]["name"]].add(word.split("/")[-1])
    summary = {"arms": [], "core": None, "hosts": {}}
    for name, claim in sorted(claims.items(), key=lambda kv: kv[1]["created"]):
        start, end = host_interval(claim)
        iid = instance_id(claim.get("provider_id"))
        ct = trail.get(iid, {}).get("events", []) if iid else []
        run = min((parse(e["time"]) for e in ct if e["name"] == "RunInstances" and not e["error"]), default=None)
        term = min((parse(e["time"]) for e in ct if e["name"] == "TerminateInstances" and not e["error"]), default=None)
        seconds = (end - start).total_seconds() if end else None
        ec2_seconds = (term - run).total_seconds() if run and term else None
        record = {
            "nodeclaim": name,
            "node": claim.get("node"),
            "instance_id": iid,
            "instance_type": claim.get("instance_type"),
            "zone": claim.get("zone"),
            "created": claim["created"],
            "conditions": claim["conditions"],
            "deleting": claim.get("deleting"),
            "gone": claim.get("gone_received"),
            "kubernetes_seconds": seconds,
            "ec2_run": iso(run) if run else None,
            "ec2_terminate": iso(term) if term else None,
            "ec2_seconds": ec2_seconds,
        }
        if seconds is not None and ec2_seconds is not None:
            delta = seconds - ec2_seconds
            record["billing_delta_s"] = round(delta, 3)
            record["billing_deviation"] = abs(delta) > max(60.0, 0.05 * ec2_seconds)
        summary["hosts"][name] = record
    for path in sorted((run_dir / "arms").glob("*.json")):
        arm = json.loads(path.read_text())
        frm, until = parse(arm["window"]["from"]), parse(arm["window"]["until"])
        arm_hosts, refused = [], []
        for name, host in summary["hosts"].items():
            if host["node"] == core["node"]:
                continue
            created = parse(host["created"])
            if frm <= created < until:
                # A NodeClaim the provider never launched has no instance or bill.
                (arm_hosts if host.get("instance_type") else refused).append(host)
        roles = {}
        for session in arm["sessions"]:
            if session.get("pod"):
                roles[session["pod"]] = session
        placements = []
        for pod_name, session in roles.items():
            timeline = pod_timeline(pods.get(pod_name, []))
            session["timeline"] = timeline
            session["nominated"] = sorted(nominated.get(pod_name, ()))
        # Pods the gateway created for warm opens that never returned a session.
        for warm in arm["warms"]:
            for session in arm["sessions"]:
                if session["role"] in ("warm", "claimed-warm") and session["invocation"] == warm["invocation"] and session["model"] == warm["model"]:
                    warm["session"] = session.get("session")
                    warm["pod"] = session.get("pod")
        hosts_by_node = {h["node"]: h for h in arm_hosts}
        obs_hosts, host_cost = [], 0.0
        by_type = defaultdict(float)
        ec2_by_type = defaultdict(float)
        for index, host in enumerate(arm_hosts):
            start, end = parse(host["created"]), parse(host["gone"])
            seconds = (end - start).total_seconds()
            price = PRICES[host["instance_type"]]
            c = cost(host["instance_type"], seconds)
            host["cost_usd"] = c
            host_cost += c["total"]
            by_type[host["instance_type"]] += seconds / 60
            if host.get("ec2_seconds") is not None:
                ec2_by_type[host["instance_type"]] += host["ec2_seconds"] / 60
            obs_hosts.append(
                {
                    "id": host["instance_id"] or host["nodeclaim"],
                    "host_type": host["instance_type"],
                    "window": {"from": iso(start), "until": iso(end)},
                    "cpu": price[2],
                    "memory_bytes": price[3],
                    "hourly_micros": round((price[0] + price[1] + EBS_HOURLY) * 1e6),
                }
            )
        for pod_name, session in roles.items():
            tl = session["timeline"]
            host = hosts_by_node.get(tl["node"])
            if not tl["bound"]:
                continue
            outcome = "succeeded" if session.get("result") == 42 else "unfinished"
            placements.append(
                {
                    "attempt": pod_name,
                    "workload": f"{session['role']}:{session['model']}",
                    "host": (host["instance_id"] or host["nodeclaim"]) if host else None,
                    "cpu": 1,
                    "memory_bytes": 2 * GIB,
                    "outcome": outcome,
                    "window": {
                        "from": iso(parse(tl["bound"])),
                        "until": iso(parse(tl["gone"]) if tl["gone"] else until),
                    },
                }
            )
        boundary = (
            "Instances created by the duckfleet-prewarm-trial NodePool during the arm, "
            "excluding the cordoned core node. EC2 on-demand, EKS Auto Mode management "
            "fee and the 80 GiB gp3 node volume; excludes cluster, network and PVC charges."
        )
        observation = {
            "window": {"from": iso(frm), "until": iso(until)},
            "cost_boundary": boundary,
            "host_source": "NodeClaim creationTimestamp to the watch's DELETED receipt time.",
            "placement_source": "PodScheduled transition to the pod's DELETED receipt time, from the watch log.",
            "host_coverage_complete": all(h.get("gone") for h in arm_hosts),
            "placement_coverage_complete": False,
            "currency": "USD",
            "price_source": PRICE_SOURCE,
            "hosts": obs_hosts,
            "placements": [p for p in placements if p["host"]],
            "reference": {
                "window": {"from": iso(frm), "until": iso(until)},
                "source": "CloudTrail RunInstances to TerminateInstances event times for each trial instance.",
                "cost_boundary": boundary,
                "currency": "USD",
                "host_minutes_by_type": dict(ec2_by_type),
            },
        }
        obs_path = out_dir / "observations" / f"{arm['label']}.json"
        obs_path.parent.mkdir(parents=True, exist_ok=True)
        obs_path.write_text(json.dumps(observation, indent=2) + "\n")
        unused = [w for w in arm["warms"] if "claimed_t" not in w]
        summary["arms"].append(
            {
                "label": arm["label"],
                "case": arm["case"],
                "policy": arm["policy"],
                "outcome": arm["outcome"],
                "window_s": round((until - frm).total_seconds(), 3),
                "nodes": [
                    {k: h.get(k) for k in ("nodeclaim", "instance_type", "kubernetes_seconds", "ec2_seconds", "billing_delta_s")}
                    for h in arm_hosts
                ],
                "refused_nodeclaims": [h["nodeclaim"] for h in refused],
                "host_seconds": round(sum((parse(h["gone"]) - parse(h["created"])).total_seconds() for h in arm_hosts), 3),
                "host_cost_usd": round(host_cost, 6),
                "ec2_host_seconds": round(sum(h["ec2_seconds"] or 0 for h in arm_hosts), 3),
                "ec2_cost_usd": round(
                    sum(cost(h["instance_type"], h["ec2_seconds"])["total"] for h in arm_hosts if h.get("ec2_seconds")), 6
                ),
                "billing_deviations": [h["nodeclaim"] for h in arm_hosts if h.get("billing_deviation")],
                "max_billing_delta_s": max((h.get("billing_delta_s") or 0 for h in arm_hosts), default=None),
                "admissions": arm["admissions"],
                "declines": [e for e in arm["events"] if e["action"] == "declined"],
                "warms": arm["warms"],
                "unused_warm_seconds": round(
                    sum(w.get("removed_t", 0) - w.get("admitted_t", 0) for w in unused if "admitted_t" in w), 3
                ),
                "peak_outstanding": arm["peak_outstanding"],
                "breaches": arm["breaches"],
                "sessions": arm["sessions"],
                "children": [e for e in arm["events"] if e["action"] == "child_finished"],
                "params": arm["params"],
                "probes": arm.get("probes"),
            }
        )
    core_claim = next((h for h in summary["hosts"].values() if h["node"] == core["node"]), None)
    summary["core"] = core_claim
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2, default=str) + "\n")
    print(f"summarized {len(summary['arms'])} arms and {len(summary['hosts'])} hosts")


def derived(arm):
    """Per-arm quantities used by the evidence tables."""
    sessions = arm["sessions"]
    warm_pods = {s["pod"] for s in sessions if s["role"] in ("warm", "claimed-warm") and s.get("pod")}
    warm_claims = sorted({c for s in sessions if s.get("pod") in warm_pods for c in s.get("nominated", [])})
    first = min((s["open_requested_t"] for s in sessions if "open_requested_t" in s), default=0)
    last = max((s.get("closed_t") or 0 for s in sessions), default=0)
    children = arm["children"]
    decision = "on demand"
    if arm["policy"] != "on-demand":
        reserved = [a for a in arm["admissions"] if a["outcome"] == "reserved"]
        if arm["warms"]:
            decision = f"admitted {len(arm['warms'])}"
        elif arm["declines"]:
            decision = "declined: " + arm["declines"][0]["reason"]
        elif not reserved:
            decision = "no admission"
    placed = {}
    for s in sessions:
        node = (s.get("timeline") or {}).get("node") or s.get("node")
        placed.setdefault(s["role"], []).append(node)
    return {
        "nodes": len(arm["nodes"]),
        "types": ",".join(n["instance_type"] or "?" for n in arm["nodes"]),
        "warm_nodeclaims": warm_claims,
        "decision": decision,
        "child_delay": [c.get("start_delay_s") for c in children],
        "child_claim": [c.get("claim") for c in children],
        "build_s": round(last - first, 3) if last else None,
        "placed": placed,
    }


def tables(summary_path):
    summary = json.loads(summary_path.read_text())
    rows = []
    for arm in summary["arms"]:
        d = derived(arm)
        warm_life = [
            round(w["removed_t"] - w["admitted_t"], 3)
            for w in arm["warms"]
            if "removed_t" in w and "admitted_t" in w
        ]
        rows.append(
            "| {label} | {policy} | {outcome} | {decision} | {nodes} ({types}) | {warm} | {hs:.1f} / {ec2:.1f} | {cost:,.0f} | {delay} | {life} | {breaches} |".format(
                label=arm["label"], policy=arm["policy"], outcome=arm["outcome"],
                decision=d["decision"], nodes=d["nodes"], types=d["types"] or "none",
                warm=len(d["warm_nodeclaims"]), hs=arm["host_seconds"],
                ec2=arm.get("ec2_host_seconds") or 0,
                cost=(arm.get("ec2_cost_usd") or arm["host_cost_usd"]) * 1e6,
                delay=", ".join(f"{x:.3f}" for x in d["child_delay"] if x is not None) or "n/a",
                life=", ".join(f"{x:.1f}" for x in warm_life) or "n/a",
                breaches=len(arm["breaches"]),
            )
        )
    print("| Arm | Policy | Outcome | Warm decision | Nodes created | Nodes nominated for a warm | Host-s, Kubernetes / EC2 | EC2-interval cost (µUSD) | Child start after dispatch (s) | Warm admission to removal (s) | Breaches |")
    print("| --- | --- | --- | --- | --- | ---: | ---: | ---: | --- | --- | ---: |")
    print("\n".join(rows))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    trail = sub.add_parser("collect-trail")
    trail.add_argument("run_dir", type=Path)
    summary = sub.add_parser("summarize")
    summary.add_argument("run_dir", type=Path)
    summary.add_argument("out_dir", type=Path)
    table = sub.add_parser("tables")
    table.add_argument("summary", type=Path)
    args = parser.parse_args()
    if args.command == "collect-trail":
        collect_trail(args.run_dir)
    elif args.command == "summarize":
        summarize(args.run_dir, args.out_dir)
    else:
        tables(args.summary)


if __name__ == "__main__":
    main()

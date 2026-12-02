"""Record trial NodeClaims, Nodes, namespace Pods and Events with receipt times.

The record is independent of DuckFleet's own report: it comes only from the
Kubernetes API, with one JSON line per watch event.
"""

import argparse
import json
import os
import threading
import time
from datetime import datetime, timezone

from kubernetes import client, config, watch
from kubernetes.client.exceptions import ApiException

POOL = "duckfleet-prewarm-trial"
LOCK = threading.Lock()


def stamp():
    return datetime.now(timezone.utc).isoformat()


def iso(value):
    return value.isoformat() if hasattr(value, "isoformat") else value


def conditions(items):
    return [
        {
            "type": c.get("type"),
            "status": c.get("status"),
            "reason": c.get("reason"),
            "at": c.get("lastTransitionTime"),
        }
        for c in items or []
    ]


def summarize(kind, obj):
    meta = obj["metadata"]
    base = {
        "name": meta["name"],
        "uid": meta.get("uid"),
        "created": meta.get("creationTimestamp"),
        "deleting": meta.get("deletionTimestamp"),
        "rv": meta.get("resourceVersion"),
    }
    spec, status = obj.get("spec") or {}, obj.get("status") or {}
    labels = meta.get("labels") or {}
    if kind == "NodeClaim":
        base.update(
            pool=labels.get("karpenter.sh/nodepool"),
            instance_type=labels.get("node.kubernetes.io/instance-type"),
            zone=labels.get("topology.kubernetes.io/zone"),
            node=status.get("nodeName"),
            provider_id=status.get("providerID"),
            capacity=status.get("capacity"),
            conditions=conditions(status.get("conditions")),
        )
    elif kind == "Node":
        base.update(
            pool=labels.get("karpenter.sh/nodepool"),
            instance_type=labels.get("node.kubernetes.io/instance-type"),
            provider_id=spec.get("providerID"),
            unschedulable=spec.get("unschedulable", False),
            taints=[f"{t['key']}:{t.get('effect')}" for t in spec.get("taints") or []],
            allocatable=status.get("allocatable"),
            initialized=labels.get("karpenter.sh/initialized"),
            conditions=[
                c for c in conditions(status.get("conditions")) if c["type"] == "Ready"
            ],
        )
    elif kind == "Pod":
        container = (spec.get("containers") or [{}])[0]
        base.update(
            labels={
                k: v
                for k, v in labels.items()
                if k in ("app", "duckfleet-compute", "prewarm-trial/role")
            },
            node=spec.get("nodeName"),
            phase=status.get("phase"),
            nominated=status.get("nominatedNodeName"),
            requests=(container.get("resources") or {}).get("requests"),
            conditions=conditions(status.get("conditions")),
            started=[
                (s.get("state") or {}).get("running", {}).get("startedAt")
                for s in status.get("containerStatuses") or []
            ],
            terminated=[
                {
                    k: (s.get("state") or {}).get("terminated", {}).get(k)
                    for k in ("exitCode", "reason", "message", "finishedAt")
                }
                for s in status.get("containerStatuses") or []
                if (s.get("state") or {}).get("terminated")
            ],
            restarts=sum(s.get("restartCount", 0) for s in status.get("containerStatuses") or []),
        )
    elif kind == "Event":
        involved = obj.get("involvedObject") or obj.get("regarding") or {}
        base.update(
            involved={
                "kind": involved.get("kind"),
                "name": involved.get("name"),
                "uid": involved.get("uid"),
            },
            reason=obj.get("reason"),
            message=(obj.get("message") or obj.get("note") or "")[:600],
            source=(obj.get("source") or {}).get("component")
            or obj.get("reportingController")
            or obj.get("reportingComponent"),
            first=obj.get("firstTimestamp") or obj.get("eventTime"),
            last=obj.get("lastTimestamp"),
            count=obj.get("count"),
        )
    return base


def stream(out, kind, lister, keep=lambda obj: True):
    resource_version = None
    while True:
        try:
            w = watch.Watch()
            kwargs = {"timeout_seconds": 240, "allow_watch_bookmarks": False}
            if resource_version:
                kwargs["resource_version"] = resource_version
            for event in w.stream(lister, **kwargs):
                obj = event["raw_object"]
                resource_version = obj["metadata"].get("resourceVersion")
                if not keep(obj):
                    continue
                line = json.dumps(
                    {
                        "received": stamp(),
                        "monotonic": time.monotonic(),
                        "kind": kind,
                        "event": event["type"],
                        "object": summarize(kind, obj),
                    }
                )
                with LOCK:
                    out.write(line + "\n")
                    out.flush()
        except ApiException as error:
            if error.status == 410:
                resource_version = None
                continue
            with LOCK:
                out.write(
                    json.dumps(
                        {"received": stamp(), "kind": kind, "error": str(error)[:300]}
                    )
                    + "\n"
                )
                out.flush()
            time.sleep(2)
        except Exception as error:  # noqa: BLE001 - keep recording across transient faults
            with LOCK:
                out.write(
                    json.dumps(
                        {"received": stamp(), "kind": kind, "error": repr(error)[:300]}
                    )
                    + "\n"
                )
                out.flush()
            time.sleep(2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output")
    parser.add_argument("--context", default="er-dev-ro")
    parser.add_argument("--namespace", default="duckfleet-dev")
    args = parser.parse_args()
    config.load_kube_config(context=args.context)
    core = client.CoreV1Api()
    custom = client.CustomObjectsApi()

    def nodeclaims(**kwargs):
        return custom.list_cluster_custom_object(
            "karpenter.sh", "v1", "nodeclaims", **kwargs
        )

    def nodes(**kwargs):
        return core.list_node(label_selector="karpenter.sh/nodepool=" + POOL, **kwargs)

    def pods(**kwargs):
        return core.list_namespaced_pod(args.namespace, **kwargs)

    def events(**kwargs):
        return core.list_namespaced_event(args.namespace, **kwargs)

    def cluster_events(**kwargs):
        return core.list_event_for_all_namespaces(**kwargs)

    def trial_object(obj):
        involved = obj.get("involvedObject") or {}
        name = involved.get("name") or ""
        return involved.get("kind") in ("NodeClaim", "Node", "NodePool") and (
            POOL in name or name.startswith("i-")
        )

    out = open(args.output, "a", buffering=1)
    os.chmod(args.output, 0o644)
    threads = [
        threading.Thread(
            target=stream,
            args=(
                out,
                "NodeClaim",
                nodeclaims,
                lambda o: (o["metadata"].get("labels") or {}).get(
                    "karpenter.sh/nodepool"
                )
                == POOL,
            ),
            daemon=True,
        ),
        threading.Thread(target=stream, args=(out, "Node", nodes), daemon=True),
        threading.Thread(target=stream, args=(out, "Pod", pods), daemon=True),
        threading.Thread(target=stream, args=(out, "Event", events), daemon=True),
        threading.Thread(
            target=stream,
            args=(out, "Event", cluster_events, trial_object),
            daemon=True,
        ),
    ]
    for thread in threads:
        thread.start()
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()

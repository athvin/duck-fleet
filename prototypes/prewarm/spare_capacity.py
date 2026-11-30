"""Observe compatible spare capacity and scheduler placement on two fixed, disposable Kind workers."""

import argparse
import json
import os
import time
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
from kubernetes.utils.quantity import parse_quantity

CONTEXT = "kind-duckfleet-spare-trial"
NAMESPACE = "prewarm-spare-trial"
GIB = 2**30
SHAPE = {"cpu": 1000, "memory": 2 * GIB, "ephemeral-storage": 2 * GIB}


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def units(resources):
    """CPU in millicores. Memory and disk in bytes."""
    return {
        k: int(parse_quantity(resources.get(k, "0")) * (1000 if k == "cpu" else 1))
        for k in SHAPE
    }


def requests(pod):
    spec = pod.spec
    # The fixed Kind cluster uses ordinary app and init containers. Decline an
    # unfamiliar accounting mode rather than speculate from an underestimate.
    require(not getattr(spec, "resources", None), "unexpected Pod-level resources")
    containers = [units(c.resources.requests or {}) for c in spec.containers]
    init = spec.init_containers or []
    require(
        all(not getattr(c, "restart_policy", None) for c in init),
        "unexpected restartable init container",
    )
    overhead = units(spec.overhead or {})
    return {
        k: max(
            [
                sum(c[k] for c in containers),
                *[units(c.resources.requests or {})[k] for c in init],
            ]
        )
        + overhead[k]
        for k in SHAPE
    }


def snapshot(api):
    hosts = {}
    for node in api.list_node().items:
        if "node-role.kubernetes.io/control-plane" in node.metadata.labels:
            continue
        ready = any(
            c.type == "Ready" and c.status == "True" for c in node.status.conditions
        )
        require(
            ready and not node.spec.unschedulable and not node.spec.taints,
            "unavailable trial worker",
        )
        hosts[node.metadata.name] = {
            "uid": node.metadata.uid,
            "created": node.metadata.creation_timestamp.isoformat(),
            "free": units(node.status.allocatable),
        }
    require(len(hosts) == 2, "expected two existing schedulable workers")
    for pod in api.list_pod_for_all_namespaces().items:
        if pod.spec.node_name in hosts and pod.status.phase not in (
            "Failed",
            "Succeeded",
        ):
            used = requests(pod)
            free = hosts[pod.spec.node_name]["free"]
            for key in SHAPE:
                free[key] -= used[key]
    return hosts


def fits(hosts):
    return sorted(
        n for n, h in hosts.items() if all(h["free"][k] >= v for k, v in SHAPE.items())
    )


def wait_for(check, description, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if value := check():
            return value
        time.sleep(0.2)
    raise TimeoutError(description)


def create(api, label, resources, node=None):
    spec = {
        "automountServiceAccountToken": False,
        "restartPolicy": "Never",
        "terminationGracePeriodSeconds": 0,
        "containers": [
            {
                "name": "slot",
                "image": "registry.k8s.io/pause:3.10",
                "imagePullPolicy": "IfNotPresent",
                "resources": {
                    "requests": {
                        "cpu": f"{resources['cpu']}m",
                        "memory": str(resources["memory"]),
                        "ephemeral-storage": str(resources["ephemeral-storage"]),
                    }
                },
            }
        ],
    }
    if node:
        spec["affinity"] = {
            "nodeAffinity": {
                "requiredDuringSchedulingIgnoredDuringExecution": {
                    "nodeSelectorTerms": [
                        {
                            "matchFields": [
                                {
                                    "key": "metadata.name",
                                    "operator": "In",
                                    "values": [node],
                                }
                            ]
                        }
                    ]
                }
            }
        }
    return api.create_namespaced_pod(
        NAMESPACE, {"metadata": {"generateName": label + "-"}, "spec": spec}
    )


def read(api, pod):
    try:
        item = api.read_namespaced_pod(pod.metadata.name, NAMESPACE)
    except ApiException as error:
        if error.status == 404:
            return None
        raise
    require(
        item.metadata.uid == pod.metadata.uid, "physical trial pod changed identity"
    )
    return item


def remove(api, pod):
    if read(api, pod):
        api.delete_namespaced_pod(
            pod.metadata.name,
            NAMESPACE,
            body=client.V1DeleteOptions(
                grace_period_seconds=0,
                preconditions=client.V1Preconditions(uid=pod.metadata.uid),
            ),
        )
    wait_for(lambda: read(api, pod) is None, "deleted pod remains present", 20)


def ready(api, pod):
    def status():
        item = read(api, pod)
        if item and any(
            c.type == "Ready" and c.status == "True"
            for c in item.status.conditions or []
        ):
            return item.spec.node_name

    return wait_for(status, "scheduler did not place " + pod.metadata.name)


def blocked(api, pod):
    def status():
        item = read(api, pod)
        return next(
            (
                c.message
                for c in item.status.conditions or []
                if c.type == "PodScheduled"
                and c.status == "False"
                and c.reason == "Unschedulable"
            ),
            None,
        )

    return wait_for(status, "the scheduler did not report unschedulability")


def arm(api, case, treatment):
    started = time.monotonic()
    before = snapshot(api)
    a, b = sorted(before)
    record = {
        "case": case,
        "policy": treatment,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "initial": before,
        "decisions": [],
    }
    events = record["decisions"]

    def event(action, **details):
        events.append(
            {
                "action": action,
                "seconds": round(time.monotonic() - started, 3),
                **details,
            }
        )

    with ExitStack() as cleanup:

        def pod(label, resources, node=None):
            item = create(api, label, resources, node)
            cleanup.callback(remove, api, item)
            return item

        def fill(node, cpu_left, memory_left):
            free = snapshot(api)[node]["free"]
            request = {
                "cpu": free["cpu"] - cpu_left,
                "memory": free["memory"] - memory_left,
                "ephemeral-storage": 0,
            }
            require(
                request["cpu"] > 0 and request["memory"] > 0,
                "worker too small for the declared fixture",
            )
            holder = pod("holder", request, node)
            require(ready(api, holder) == node, "holder landed on the wrong host")
            return holder

        # Each fixture starts with one occupied worker. In the fragmentation case
        # only the combined free resources can satisfy the demand.
        fill(b, 1250 if case == "fragmented" else 250, GIB // 2)
        parent = None
        if case in ("full", "parent-release", "fragmented"):
            parent = fill(a, 250, 3 * GIB if case == "fragmented" else GIB // 2)
        observed = snapshot(api)
        eligible = fits(observed)
        expect_spare = case in ("idle", "headroom-lost")
        require(eligible == ([a] if expect_spare else []), "unexpected initial fit")
        record["decision_snapshot"] = observed
        if case == "fragmented":
            require(
                all(
                    sum(h["free"][k] for h in observed.values()) >= v
                    for k, v in SHAPE.items()
                ),
                "headroom was not actually fragmented across workers",
            )
        warm = None
        if case == "headroom-lost":
            parent = fill(a, 250, GIB // 2)
        if treatment == "verified-spare":
            if eligible:
                selected = eligible[0]
                current = snapshot(api)
                if (
                    selected in fits(current)
                    and current[selected]["uid"] == observed[selected]["uid"]
                ):
                    warm = pod("speculative", SHAPE, selected)
                    require(
                        ready(api, warm) == selected,
                        "speculation left its eligible node",
                    )
                    event("prepared", uid=warm.metadata.uid, node=selected)
                else:
                    event("declined", reason="headroom_lost")
            else:
                event("declined", reason="no_single_node_fits")
        else:
            event("on_demand")
        require(
            (warm is not None) == (treatment == "verified-spare" and case == "idle"),
            "unexpected admission",
        )

        pending = None
        if warm is None:
            # Independently ask kube-scheduler for real placement of runnable demand.
            pending = pod("runnable", SHAPE)
            if case != "idle":
                detail = blocked(api, pending)
                event("runnable_unschedulable", detail=detail, uid=pending.metadata.uid)
                require(
                    "Insufficient" in detail,
                    "scheduler reported no resource constraint",
                )
        if case in ("parent-release", "headroom-lost"):
            event("release_parent", uid=parent.metadata.uid, node=a)
            remove(api, parent)
        if warm is not None or case in ("idle", "parent-release", "headroom-lost"):
            assigned = ready(api, warm if warm is not None else pending)
            require(assigned == a, "demand used a node that did not have room")
            event(
                "runnable_ready",
                node=assigned,
                uid=(warm if warm is not None else pending).metadata.uid,
            )

    after = snapshot(api)
    require(
        all(n in after and after[n]["uid"] == h["uid"] for n, h in before.items()),
        "worker set changed",
    )
    require(not api.list_namespaced_pod(NAMESPACE).items, "trial pods survived cleanup")
    record.update(
        final=after,
        elapsed_seconds=round(time.monotonic() - started, 3),
        completed_at=datetime.now(timezone.utc).isoformat(),
        remaining_pods=0,
    )
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    config.load_kube_config(context=CONTEXT, config_file=os.environ["KUBECONFIG"])
    api = client.CoreV1Api()
    require(
        not api.list_namespaced_pod(NAMESPACE).items,
        "an empty fixture namespace is required",
    )
    evidence = {
        "run_id": str(uuid4()),
        "worker_topology": "two fixed Kind nodes on one hosted runner",
        "measured_provider_host_minutes": None,
        "trials": [],
    }
    for i, case in enumerate(
        ("idle", "full", "fragmented", "headroom-lost", "parent-release")
    ):
        arms = (
            ("on-demand", "verified-spare")
            if i % 2 == 0
            else ("verified-spare", "on-demand")
        )
        for treatment in arms:
            evidence["trials"].append(arm(api, case, treatment))
            args.output.write_text(json.dumps(evidence, indent=2) + "\n")
            print(f"{case} {treatment} verified", flush=True)


if __name__ == "__main__":
    main()

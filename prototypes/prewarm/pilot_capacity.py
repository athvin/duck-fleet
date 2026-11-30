"""Qualify the actual on-demand worker template against the single-node Kind pilot inventory."""

import json
import time

from dispatch_gate import NAMESPACE
from kubernetes.utils.quantity import parse_quantity
from spare_capacity import SHAPE, requests, units


def tolerates(taint, tolerations):
    for rule in tolerations:
        if rule.get("effect") not in (None, "", taint.effect):
            continue
        key = rule.get("key", "")
        if rule.get("operator", "Equal") == "Exists":
            if not key or key == taint.key:
                return True
        elif key == taint.key and rule.get("value", "") == (taint.value or ""):
            return True
    return False


def inspect(api, spec):
    nodes = api.list_node().items
    record = {
        "observed_ns": time.time_ns(),
        "nodes": [n.metadata.uid for n in nodes],
        "quota": {},
    }

    def decline(reason):
        return {**record, "fits": False, "reason": reason}

    if len(nodes) != 1:
        return decline("unverified host inventory")
    node = nodes[0]
    record["node_name"] = node.metadata.name
    statuses = {c.type: c.status for c in node.status.conditions}
    if statuses.get("Ready") != "True" or node.spec.unschedulable:
        return decline("node unavailable")
    if any(
        statuses.get(k) != "False"
        for k in ("MemoryPressure", "DiskPressure", "PIDPressure")
    ):
        return decline("unverified pressure-free node")
    if (
        spec.get("affinity")
        or spec.get("topologySpreadConstraints")
        or spec.get("runtimeClassName")
        or spec.get("nodeName")
        or spec.get("initContainers")
        or len(spec.get("containers", [])) != 1
        or spec.get("schedulerName", "default-scheduler") != "default-scheduler"
    ):
        return decline("unverified template constraints")
    if any(
        node.metadata.labels.get(k) != v
        for k, v in spec.get("nodeSelector", {}).items()
    ):
        return decline("node selector")
    if any(
        t.effect in ("NoSchedule", "NoExecute")
        and not tolerates(t, spec.get("tolerations", []))
        for t in node.spec.taints or []
    ):
        return decline("node taint")
    if any(p.get("hostPort") for p in spec["containers"][0].get("ports", [])) or any(
        v.get("persistentVolumeClaim") for v in spec.get("volumes", [])
    ):
        return decline("unverified host port or volume placement")
    pods = [
        p
        for p in api.list_pod_for_all_namespaces().items
        if p.status.phase not in ("Succeeded", "Failed")
    ]
    if any(not p.spec.node_name for p in pods):
        return decline("other unscheduled demand")
    bound = [p for p in pods if p.spec.node_name == node.metadata.name]
    if len(bound) + 1 > int(node.status.allocatable.get("pods", "0")):
        return decline("node pod limit")
    free = units(node.status.allocatable)
    try:
        for item in bound:
            allocated = requests(item)
            for resource in SHAPE:
                free[resource] -= allocated[resource]
    except (AttributeError, TypeError, ValueError):
        return decline("unverified resident pod requests")
    record["free"] = free
    if any(free[k] < v for k, v in SHAPE.items()):
        return decline("insufficient single-node resources")
    quotas = api.list_namespaced_resource_quota(NAMESPACE).items
    for quota in quotas:
        hard = quota.status.hard or {}
        used = quota.status.used or {}
        if (
            quota.spec.scopes
            or quota.spec.scope_selector
            or not hard
            or set(hard) != set(used)
        ):
            return decline("unverified namespace quota")
        remaining = {}
        for key, limit in hard.items():
            resource = key.split(".")[-1]
            if resource in SHAPE:
                factor = 1000 if resource == "cpu" else 1
                room = int((parse_quantity(limit) - parse_quantity(used[key])) * factor)
                demand = SHAPE[resource]
            elif key in ("count/pods", "pods"):
                room = int(limit) - int(used[key])
                demand = 1
            elif key.startswith(("requests.", "limits.")):
                return decline("unverified quota dimension")
            else:
                continue
            remaining[key] = room
            if room < demand:
                record["quota"][quota.metadata.name] = remaining
                return decline("namespace quota")
        record["quota"][quota.metadata.name] = remaining
    return {**record, "fits": True, "reason": "existing node and quota fit"}


def worker_template(api):
    pod = json.loads(
        api.read_namespaced_config_map("duckfleet-isolated-pod", NAMESPACE).data[
            "pod.json"
        ]
    )
    return pod["spec"]

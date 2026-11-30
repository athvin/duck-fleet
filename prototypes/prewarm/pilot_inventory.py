"""Match existing capacity and prove return to the observed baseline on one disposable node."""

import time

from dispatch_gate import NAMESPACE
from pilot_capacity import inspect
from session_handoff import require
from spare_capacity import SHAPE


class MissingGeometry(ValueError):
    """The observed host cannot represent the registered capacity case."""


def inventory(api):
    result = {}
    for pod in api.list_pod_for_all_namespaces().items:
        if pod.status.phase not in ("Succeeded", "Failed"):
            result[pod.metadata.uid] = [
                pod.metadata.namespace,
                pod.metadata.name,
                pod.spec.node_name,
                pod.status.phase,
            ]
    return result


def baseline(api, spec, stratum):
    limit = time.monotonic() + 60
    while True:
        snap = inspect(api, spec)
        if snap["fits"] and all(v[-1] == "Running" for v in inventory(api).values()):
            break
        if time.monotonic() > limit:
            raise ValueError("no verified starting inventory: " + snap["reason"])
        time.sleep(0.25)
    if stratum == "chain-with-spare" and any(
        snap["free"][k] < 2 * v for k, v in SHAPE.items()
    ):
        raise MissingGeometry(
            "the node cannot fit a parent and a prepared child concurrently"
        )
    if stratum != "parent-releases-host":
        return snap
    # Reserve only the extra scheduler CPU above one isolated slot. The holder
    # performs no work, consumes no client session and lives only in this Kind arm.
    extra = snap["free"]["cpu"] - SHAPE["cpu"]
    require(extra >= 0, "fixture cannot provide one isolated slot")
    if extra:
        pod = api.create_namespaced_pod(
            NAMESPACE,
            {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": {"generateName": "pilot-fixed-headroom-"},
                "spec": {
                    "restartPolicy": "Never",
                    "automountServiceAccountToken": False,
                    "terminationGracePeriodSeconds": 0,
                    "containers": [
                        {
                            "name": "slot",
                            "image": "registry.k8s.io/pause:3.10",
                            "imagePullPolicy": "IfNotPresent",
                            "resources": {
                                "requests": {"cpu": f"{extra}m", "memory": "8Mi"},
                                "limits": {"cpu": f"{extra}m", "memory": "8Mi"},
                            },
                        }
                    ],
                },
            },
        )
        until = time.monotonic() + 60
        while time.monotonic() < until:
            seen = api.read_namespaced_pod(pod.metadata.name, NAMESPACE)
            if (
                seen.status.phase == "Running"
                and seen.spec.node_name == snap["node_name"]
            ):
                break
            time.sleep(0.2)
        else:
            raise TimeoutError("the one-slot geometry was never scheduled")
    actual = inspect(api, spec)
    require(
        actual["fits"] and actual["free"]["cpu"] == SHAPE["cpu"],
        "expected exactly one compatible slot on the existing node",
    )
    return actual


def restored(api, spec, before, original, timeout):
    limit = time.monotonic() + timeout
    while True:
        current = inspect(api, spec)
        pods = inventory(api)
        if (
            current["fits"]
            and before["nodes"] == current["nodes"]
            and before["free"] == current["free"]
            and original == pods
            and before["quota"] == current["quota"]
        ):
            return current
        if time.monotonic() >= limit:
            raise ValueError("the original inventory and headroom did not return")
        time.sleep(0.25)

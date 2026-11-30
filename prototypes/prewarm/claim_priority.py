"""Exercise one runnable request competing with a speculative pod in a one-slot Kind namespace."""
from datetime import datetime, timezone
import json
import os
import time
from uuid import UUID, uuid4

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

import claim_budget as budget
import claim_store as store
from claim_trial import require


HANDOFF_SECONDS = 15
NAMESPACE = "prewarm-claim-trial"
FINALIZER = "trial.duckfleet.dev/observe-priority"


def trial(connect, context):
    if context != "kind-duckfleet-claim-trial":
        raise ValueError("the resource quota fixture requires the disposable Kind cluster")
    config.load_kube_config(context=context, config_file=os.environ["KUBECONFIG"])
    api = client.CoreV1Api()
    before = sorted(n.metadata.uid for n in api.list_node().items)
    require(len(before) == 1 and not api.list_namespaced_pod(NAMESPACE).items, "one empty trial namespace required")
    quota = api.create_namespaced_resource_quota(NAMESPACE, {"metadata": {"name": "one-slot"},
                                                 "spec": {"hard": {"count/pods": "1"}}})
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            state = api.read_namespaced_resource_quota(quota.metadata.name, NAMESPACE)
            if state.status and (state.status.hard or {}).get("count/pods") == "1":
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("one-slot quota was not published")
        results = [one_slot(api, connect, active) for active in (False, True)]
        after = sorted(n.metadata.uid for n in api.list_node().items)
        require(before == after, "the disposable node set changed")
        return {"handoff_deadline_seconds": HANDOFF_SECONDS, "initial_nodes": before, "final_nodes": after,
                "cases": results, "remaining_pods": len(api.list_namespaced_pod(NAMESPACE).items)}
    finally:
        api.delete_namespaced_resource_quota(quota.metadata.name, NAMESPACE,
            body=client.V1DeleteOptions(preconditions=client.V1Preconditions(uid=quota.metadata.uid)))


def one_slot(api, connect, active):
    now = lambda: datetime.now(timezone.utc)
    key, dispatch = uuid4(), uuid4()
    scope = store.Scope("priority-" + key.hex, "runner", str(uuid4()), "model.child", str(uuid4()),
                        1, 2**31, 2**31, "reader")
    with connect() as db:
        db.execute("INSERT INTO warm_authority VALUES (%s,%s,%s,1,%s,%s)",
                   (scope.namespace, scope.principal, scope.authority, scope.memory_bytes, scope.disk_bytes))
        db.execute("INSERT INTO warm_budget VALUES (%s,1,1,%s,1,1,%s)",
                   (scope.namespace, scope.memory_bytes, scope.memory_bytes))
        require(budget.prepare(db, key, scope, now()) == "reserved" and store.begin_create(db, key, now()),
                "fixture could not prepare its only slot")

    def create(name, finalizers=()):
        return api.create_namespaced_pod(NAMESPACE, {"metadata": {"name": name, "finalizers": list(finalizers)},
            "spec": {"automountServiceAccountToken": False, "restartPolicy": "Never",
                     "containers": [{"name": "slot", "image": "registry.k8s.io/pause:3.10",
                                     "resources": {"requests": {"cpu": "1", "memory": "2Gi", "ephemeral-storage": "2Gi"}}}]}})

    def erase(pod):
        api.delete_namespaced_pod(pod.metadata.name, NAMESPACE, body=client.V1DeleteOptions(
            grace_period_seconds=0, preconditions=client.V1Preconditions(uid=pod.metadata.uid)))

    def present(pod):
        try:
            item = api.read_namespaced_pod(pod.metadata.name, NAMESPACE)
            require(item.metadata.uid == pod.metadata.uid, "pod identity changed during reconciliation")
            return item
        except ApiException as error:
            if error.status == 404:
                return None
            raise

    def await_state(pod, absent, deadline):
        while time.monotonic() < deadline:
            item = present(pod)
            if item is None and absent:
                return
            if item and not absent and any(c.type == "Ready" and c.status == "True" for c in item.status.conditions or []):
                return
            time.sleep(0.1)
        raise RuntimeError(f"{pod.metadata.name} did not reach its expected state")

    def requested():
        try:
            return create("runnable-" + key.hex)
        except ApiException as error:
            if error.status == 403 and "exceeded quota" in json.loads(error.body).get("message", ""):
                return None
            raise

    warm = create("speculative-" + key.hex, [FINALIZER])
    runnable = None
    try:
        await_state(warm, False, time.monotonic() + 60)
        with connect() as db:
            require(store.observe_pod(db, key, UUID(warm.metadata.uid), True, now()), "warm worker was not recorded")
            if active:
                require(store.claim(db, key, scope, dispatch, now()) == "ready", "fixture dispatch failed")
        start = time.monotonic()
        runnable = requested()
        require(runnable is None, "runnable pod was admitted while the one-slot quota was full")
        with connect() as db:
            withdrawn = store.withdraw(db, key, now(), "runnable_demand")
        require(withdrawn != active, "runnable demand displaced an active pod or left an unused one")
        if active:
            require(present(warm).metadata.deletion_timestamp is None, "runnable demand evicted active work")
            with connect() as db:
                require(store.end_dispatch(db, key, dispatch, now(), "completed"), "active holder could not finish")
        erase(warm)
        require(present(warm).metadata.deletion_timestamp is not None, "terminating worker was unobserved")
        with connect() as db:
            require(not store.confirm_removed(db, key, now(), absent=False) and budget.usage(db, scope.namespace).workers == 1,
                    "terminating pod lost its capacity hold")
        api.patch_namespaced_pod(warm.metadata.name, NAMESPACE, [
            {"op": "test", "path": "/metadata/uid", "value": warm.metadata.uid},
            {"op": "remove", "path": "/metadata/finalizers"}])
        deadline = start + HANDOFF_SECONDS
        await_state(warm, True, deadline)
        with connect() as db:
            require(store.confirm_removed(db, key, now(), absent=True) and budget.usage(db, scope.namespace).workers == 0,
                    "confirmed physical removal did not release the slot")
        while time.monotonic() < deadline:
            runnable = requested()
            if runnable:
                break
            time.sleep(0.1)
        require(runnable is not None, "runnable pod missed the handoff deadline")
        admitted_s = time.monotonic() - start
        await_state(runnable, False, deadline)
        ready_s = time.monotonic() - start
        erase(runnable)
        await_state(runnable, True, time.monotonic() + 15)
        return {"initial_holder": "claimed" if active else "unclaimed", "speculative_uid": warm.metadata.uid,
                "withdrawn_for_demand": withdrawn, "runnable_uid": runnable.metadata.uid,
                "initial_refusal": "quota", "admission_seconds": round(admitted_s, 3),
                "ready_seconds": round(ready_s, 3)}
    finally:
        for pod in (runnable, warm):
            if pod is not None and (item := present(pod)):
                if item.metadata.finalizers:
                    api.patch_namespaced_pod(pod.metadata.name, NAMESPACE, [
                        {"op": "test", "path": "/metadata/uid", "value": pod.metadata.uid},
                        {"op": "remove", "path": "/metadata/finalizers"}])
                if present(pod):
                    erase(pod)

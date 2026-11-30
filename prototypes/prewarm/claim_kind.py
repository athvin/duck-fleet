"""Repeat a claim and withdrawal race on a real pod in the disposable Kind fixture."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import os
from threading import Barrier
import time
from uuid import UUID, uuid4

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException

import claim_store as store
from claim_trial import require


def trial(connect, context, mode):
    if context != "kind-duckfleet-claim-trial":
        raise ValueError("select the disposable duckfleet-claim-trial Kind cluster")
    config.load_kube_config(context=context, config_file=os.environ["KUBECONFIG"])
    api = client.CoreV1Api()
    namespace = "prewarm-claim-trial"
    clock = lambda: datetime.now(timezone.utc)
    scope = store.Scope("fixture", "kind-reader", str(uuid4()), "model.kind_child", str(uuid4()),
                        1, 2**31, 2**31, "reader")
    key, dispatch = uuid4(), uuid4()
    name = "warm-" + key.hex
    now = clock()
    finalizer = "trial.duckfleet.dev/observe-deletion"
    def call(fn, *args, **kwargs):
        with connect() as db:
            return fn(db, *args, **kwargs)
    with connect() as db:
        db.execute("INSERT INTO warm_authority VALUES (%s,%s,%s,1,%s,%s) ON CONFLICT DO NOTHING",
                   (scope.namespace, scope.principal, scope.authority, scope.memory_bytes, scope.disk_bytes))
    require(call(store.prepare, key, scope, now) and call(store.begin_create, key, now), "missing preparation")
    pod = api.create_namespaced_pod(namespace, {
        "apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "finalizers": [finalizer]},
        "spec": {"automountServiceAccountToken": False, "restartPolicy": "Never",
                 "schedulingGates": [{"name": "trial.duckfleet.dev/ready-to-schedule"}],
                 "containers": [{"name": "worker-slot", "image": "registry.k8s.io/pause:3.10",
                                 "resources": {"requests": {"cpu": "1", "memory": "2Gi", "ephemeral-storage": "2Gi"}}}]}})
    uid = UUID(pod.metadata.uid)
    collection = lambda: api.list_namespaced_pod(namespace, field_selector="metadata.name=" + name).items
    uid_test = {"op": "test", "path": "/metadata/uid", "value": str(uid)}
    deadline = time.monotonic() + 60
    details = {"kind_pod": name, "uid": str(uid), "order": mode}
    try:
        require(pod.spec.scheduling_gates and not pod.spec.node_name, "expected a pending gated pod")
        require(call(store.observe_pod, key, uid, False, clock()), "pod creation was unobserved")
        # A speculative owner and an actual dispatch have independent DB connections.
        barrier = Barrier(2, timeout=10)
        def race(fn, *args):
            with connect() as db:
                barrier.wait()
                return fn(db, *args)
        if mode == "claim-first":
            outcome = call(store.claim, key, scope, dispatch, clock())
            fenced = call(store.withdraw, key, clock(), "cancelled")
        elif mode == "withdraw-first":
            fenced = call(store.withdraw, key, clock(), "cancelled")
            outcome = call(store.claim, key, scope, dispatch, clock())
        else:
            with ThreadPoolExecutor(max_workers=2) as pool:
                claiming = pool.submit(race, store.claim, key, scope, dispatch, clock())
                withdrawing = pool.submit(race, store.withdraw, key, clock(), "cancelled")
                outcome, fenced = claiming.result(), withdrawing.result()
        require((outcome, fenced) in (("waiting", False), ("refused", True)), "inconsistent claim or withdrawal")
        details["result"] = outcome
        if outcome == "waiting":
            api.patch_namespaced_pod(name, namespace, [uid_test, {"op": "remove", "path": "/spec/schedulingGates"}])
            while time.monotonic() < deadline:
                pod = api.read_namespaced_pod(name, namespace)
                if any(c.type == "Ready" and c.status == "True" for c in pod.status.conditions or []):
                    break
                time.sleep(0.25)
            else:
                raise RuntimeError("pending dispatch never saw pod readiness")
            require(UUID(pod.metadata.uid) == uid and call(store.observe_pod, key, uid, True, clock()),
                    "a different physical pod became ready")
            require(call(store.claim, key, scope, dispatch, clock()) == "ready", "ready claim lost its binding")
            require(call(store.claim, key, scope, uuid4(), clock()) == "refused", "duplicate dispatch succeeded")
            require(call(store.end_dispatch, key, dispatch, clock(), "closed"), "owned pod could not close")
        started = time.monotonic()
        api.delete_namespaced_pod(name, namespace, body=client.V1DeleteOptions(
            grace_period_seconds=0, preconditions=client.V1Preconditions(uid=str(uid))))
        pod = api.read_namespaced_pod(name, namespace)
        require(UUID(pod.metadata.uid) == uid and pod.metadata.deletion_timestamp is not None,
                "missing physical deletion observation")
        require(not call(store.confirm_removed, key, clock(), absent=False), "a terminating pod released its hold")
        with connect() as db:
            held = db.execute("SELECT removed_at IS NULL FROM warm_reservation WHERE id=%s", (key,)).fetchone()[0]
        require(held, "capacity was released before confirmed absence")
        api.patch_namespaced_pod(name, namespace, [uid_test, {"op": "remove", "path": "/metadata/finalizers"}])
        while time.monotonic() - started < 15:
            if not collection():
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("pod removal was not confirmed within 15 seconds")
        require(call(store.confirm_removed, key, clock(), absent=True), "confirmed pod disappearance did not release hold")
        require(not call(store.confirm_removed, key, clock(), absent=True), "observed disappearance released twice")
        with connect() as db:
            holds = db.execute("SELECT count(*) FROM warm_reservation WHERE id=%s AND removed_at IS NULL", (key,)).fetchone()[0]
        require(holds == 0, "physical deletion left a reservation")
        details.update(remaining_pods=len(collection()), remaining_holds=holds,
                       cleanup_seconds=round(time.monotonic()-started, 3))
        return details
    finally:
        # This job owns one disposable namespace and always tears down the cluster.
        try:
            pod = api.read_namespaced_pod(name, namespace)
            if pod.metadata.uid == str(uid):
                if pod.metadata.finalizers:
                    api.patch_namespaced_pod(name, namespace, [uid_test, {"op": "remove", "path": "/metadata/finalizers"}])
                api.delete_namespaced_pod(name, namespace, body=client.V1DeleteOptions(
                    grace_period_seconds=0, preconditions=client.V1Preconditions(uid=str(uid))))
        except ApiException as error:
            if error.status != 404:
                raise

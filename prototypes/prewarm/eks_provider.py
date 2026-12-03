"""Run the registered prewarming cases against real EKS Auto Mode provisioning.

Every worker is a real isolated DuckFleet session opened through the gateway.
Admission uses the same disposable PostgreSQL store as the Kind trials
(`claim_store` and `claim_budget`). Placement and host evidence come from the
Kubernetes API, recorded separately by `eks_watch.py`.
"""

import argparse
import contextlib
import dataclasses
import json
import os
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Barrier, Lock
from uuid import UUID, uuid4

import psycopg
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
from kubernetes.utils.quantity import parse_quantity

import claim_budget as budget
import claim_store as store
from dispatch_gate import POD_FIELDS, open_child, scoped
from pilot_capacity import tolerates
from session_handoff import Gateway, history, require, sql
from spare_capacity import SHAPE, requests as pod_requests, units

NAMESPACE = "duckfleet-dev"
POOL = "duckfleet-prewarm-trial"
GIB = 2**30
COMPUTE = {
    "mode": "isolated",
    "pool": None,
    "cpu": 1,
    "memory_bytes": 2 * GIB,
    "disk_bytes": 2 * GIB,
}
DEPLOYMENT = (2, 2, 4 * GIB)
INVOCATION = (1, 1, 2 * GIB)
LIFETIME = 120
OPEN_TIMEOUT = 360
HANDOFF = 15
CHILD_HOLD = 20


def now():
    return datetime.now(timezone.utc)


def call(action, *args, **kwargs):
    # Every actor commits on its own connection, as in the Kind trials.
    with psycopg.connect() as db:
        return action(db, *args, **kwargs)


class Trial:
    def __init__(self, url, token_file, run_dir, context, core_node):
        config.load_kube_config(context=context)
        self.api = client.CoreV1Api()
        self.custom = client.CustomObjectsApi()
        self.url = url
        self.token_file = token_file
        self.run_dir = run_dir
        self.core_node = core_node
        self.operator_lock = Lock()
        template = json.loads(
            self.api.read_namespaced_config_map(
                "duckfleet-isolated-pod", NAMESPACE
            ).data["pod.json"]
        )
        self.template = template["spec"]
        require(
            self.template["nodeSelector"].get("karpenter.sh/nodepool") == POOL,
            "isolated pods are not placed on the trial pool",
        )

    def operator(self):
        with open(self.token_file) as handle:
            client_ = Gateway(self.url, handle.read().strip())
        client_.http.timeout = 60
        return client_

    def history(self, relation, fields, clock, invocation, since):
        with self.operator_lock:
            op = self.operator()
            try:
                return history(op, relation, fields, clock, invocation, since)
            finally:
                op.http.close()

    def claims(self):
        items = self.custom.list_cluster_custom_object(
            "karpenter.sh",
            "v1",
            "nodeclaims",
            label_selector="karpenter.sh/nodepool=" + POOL,
        )["items"]
        return [c for c in items if (c.get("status") or {}).get("nodeName") != self.core_node]

    def isolated_pods(self):
        return [
            p
            for p in self.api.list_namespaced_pod(NAMESPACE).items
            if (p.metadata.labels or {}).get("duckfleet-compute") == "isolated"
            or (p.metadata.labels or {}).get("prewarm-trial/role")
        ]

    def baseline(self, timeout=720):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            claims, pods = self.claims(), self.isolated_pods()
            if not claims and not pods:
                return
            time.sleep(2)
        raise TimeoutError("trial pool did not return to the core node alone")

    def quota_room(self):
        room = None
        for quota in self.api.list_namespaced_resource_quota(NAMESPACE).items:
            hard, used = quota.status.hard or {}, quota.status.used or {}
            for key, limit in hard.items():
                resource = key.split(".")[-1]
                if resource not in ("cpu", "memory") and key not in ("pods", "count/pods"):
                    continue
                if key in ("pods", "count/pods"):
                    slots = int(limit) - int(used.get(key, "0"))
                else:
                    factor = 1000 if resource == "cpu" else 1
                    free = int((parse_quantity(limit) - parse_quantity(used.get(key, "0"))) * factor)
                    slots = free // SHAPE["cpu" if resource == "cpu" else "memory"]
                room = slots if room is None else min(room, slots)
        return room

    def inventory(self):
        """Verify one existing, non-core trial node fits the whole worker."""
        record = {"at": now().isoformat(), "nodes": {}}

        def decline(reason):
            return {**record, "fits": False, "reason": reason}

        for claim in self.claims():
            if claim["metadata"].get("deletionTimestamp"):
                continue
            conds = {
                c["type"]: c["status"]
                for c in (claim.get("status") or {}).get("conditions") or []
            }
            if conds.get("Initialized") != "True":
                return decline("capacity in flight: NodeClaim not initialized")
        for pod in self.api.list_namespaced_pod(NAMESPACE).items:
            if (
                pod.status.phase == "Pending"
                and not pod.spec.node_name
                and not pod.metadata.deletion_timestamp
            ):
                return decline("unscheduled demand is waiting for a node")
        fits = []
        for node in self.api.list_node(label_selector="karpenter.sh/nodepool=" + POOL).items:
            name = node.metadata.name
            if name == self.core_node:
                continue
            entry = record["nodes"][name] = {"uid": node.metadata.uid}
            statuses = {c.type: c.status for c in node.status.conditions or []}
            taints = node.spec.taints or []
            if (
                statuses.get("Ready") != "True"
                or node.spec.unschedulable
                or node.metadata.deletion_timestamp
                or (node.metadata.labels or {}).get("karpenter.sh/initialized") != "true"
                or any(t.key == "karpenter.sh/disrupted" for t in taints)
            ):
                entry["usable"] = False
                continue
            if any(
                t.effect in ("NoSchedule", "NoExecute")
                and not tolerates(t, self.template.get("tolerations", []))
                for t in taints
            ):
                entry["usable"] = False
                continue
            resident = [
                p
                for p in self.api.list_pod_for_all_namespaces(
                    field_selector="spec.nodeName=" + name
                ).items
                if p.status.phase not in ("Succeeded", "Failed")
            ]
            free = units(node.status.allocatable)
            try:
                for pod in resident:
                    used = pod_requests(pod)
                    for key in SHAPE:
                        free[key] -= used[key]
            except (AttributeError, TypeError, ValueError):
                return decline("unverified resident pod requests")
            entry.update(free=free, pods=len(resident))
            if len(resident) + 1 > int(node.status.allocatable.get("pods", "0")):
                continue
            if all(free[k] >= v for k, v in SHAPE.items()):
                fits.append((name, node.metadata.uid))
        room = self.quota_room()
        record["quota_room"] = room
        if room is not None and room < 1:
            return decline("namespace quota")
        if not fits:
            return decline("no single existing node fits the worker")
        return {**record, "fits": True, "node": fits[0][0], "uid": fits[0][1]}

    def pod(self, name):
        try:
            return self.api.read_namespaced_pod(name, NAMESPACE)
        except ApiException as error:
            if error.status == 404:
                return None
            raise

    def wait_absent(self, name, timeout=180):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.pod(name) is None:
                return True
            time.sleep(0.25)
        return False


class Session:
    """One real isolated DuckFleet session for one model."""

    def __init__(self, arm, role, invocation, model, token):
        self.arm, self.role, self.invocation, self.model = arm, role, invocation, model
        self.client = Gateway(arm.trial.url, token)
        self.client.http.timeout = OPEN_TIMEOUT
        self.future = None
        self.sid = self.pod = None
        self.on_open = None
        self.record = {"role": role, "invocation": invocation, "model": model}
        arm.sessions.append(self)

    def start_open(self):
        self.record["open_requested_t"] = self.arm.t()
        self.future = self.arm.pool.submit(self._open)
        return self

    def _open(self):
        # dbt retries an HTTP 503 open, so ordinary demand does too (#371 makes
        # a simultaneous start fail). A warm preparation is withdrawn instead.
        retries = 0 if self.role == "warm" else 2
        while True:
            try:
                status, payload = open_child(self.client, self.invocation, self.model)
            except Exception as error:  # noqa: BLE001 - recorded as a failed open
                status, payload = None, {"error": repr(error)[:300]}
            if status == 503 and retries > 0:
                retries -= 1
                self.record.setdefault("retried", []).append(
                    {"t": self.arm.t(), "failure_kind": payload.get("failure_kind"),
                     "error": (payload.get("error") or "")[:200]}
                )
                continue
            break
        self.record.update(open_returned_t=self.arm.t(), open_http=status)
        if status in (200, 201):
            self.sid = payload["session_id"]
            self.pod = payload["placement"]["worker_id"]
            self.record.update(session=self.sid, pod=self.pod)
            item = self.arm.trial.pod(self.pod)
            if item is not None:
                self.record.update(uid=item.metadata.uid, node=item.spec.node_name)
        else:
            self.record["failure"] = {
                k: payload.get(k) for k in ("failure_kind", "detail", "error") if k in payload
            }
        if self.on_open:
            self.on_open(self)
        return status

    def opened(self, timeout=OPEN_TIMEOUT):
        status = self.future.result(timeout=timeout)
        return status in (200, 201)

    def run_model(self):
        self.record["sql_sent_t"] = self.arm.t()
        rows = sql(self.client, self.sid, "SELECT 42::bigint AS answer")
        self.record["sql_done_t"] = self.arm.t()
        require(rows == [{"answer": 42}], "model statement returned the wrong result")
        self.record["result"] = 42

    def close(self):
        if not self.sid or "closed_t" in self.record:
            return
        self.record["close_requested_t"] = self.arm.t()
        try:
            self.client.close(self.sid)
            self.record["closed_t"] = self.arm.t()
        except Exception as error:  # noqa: BLE001
            self.record["close_error"] = repr(error)[:300]
        finally:
            self.client.http.close()
        if self.pod:
            gone = self.arm.trial.wait_absent(self.pod)
            self.record["pod_absent_t"] = self.arm.t() if gone else None

    def find_pod(self):
        if self.pod:
            return self.pod
        rows = self.arm.trial.history(
            "compute_history",
            [*POD_FIELDS, "model_id"],
            "requested_at",
            self.invocation,
            self.arm.since,
        )
        rows = [r for r in rows if r["model_id"] == self.model and r["pod_name"]]
        return rows[-1]["pod_name"] if rows else None


class Warm:
    def __init__(self, arm, policy, invocation, model, key, scope):
        self.arm, self.policy = arm, policy
        self.key, self.scope = key, scope
        self.session = None
        self.claim_id = None
        self.claimed = False
        self.fenced = None
        self.retiring = False
        self.record = {
            "reservation": str(key),
            "policy": policy,
            "invocation": invocation,
            "model": model,
        }

    def ready(self, session):
        if not session.sid:
            # A failed preparation must not keep its admission charged until the
            # lease ends. A claimed one is retired by the dispatching child.
            if not self.claim_id and not self.fenced:
                self.arm.withdraw(self, "open failed")
            return
        self.record["ready_t"] = session.record["open_returned_t"]
        uid = session.record.get("uid")
        if uid:
            call(store.observe_pod, self.key, UUID(uid), True, now())
        if self.claim_id and not self.fenced:
            outcome = call(store.claim, self.key, self.scope, self.claim_id, now())
            self.record["reclaim"] = outcome


class Arm:
    def __init__(self, trial, case, policy, label, params):
        self.trial, self.case, self.policy, self.label = trial, case, policy, label
        self.params = params
        self.origin = time.monotonic()
        self.started = now()
        self.since = self.started - timedelta(seconds=3)
        self.events, self.sessions, self.warms = [], [], {}
        self.breaches, self.inventories, self.admissions = [], [], []
        self.lock = Lock()
        self.pool = ThreadPoolExecutor(max_workers=24)
        self.peak = {"workers": 0, "cpu": 0, "memory": 0, "pods": 0}
        self.stop = threading.Event()
        self.token = None
        self.principal = None

    def t(self):
        return round(time.monotonic() - self.origin, 3)

    def log(self, action, **details):
        with self.lock:
            self.events.append({"t": self.t(), "at": now().isoformat(), "action": action, **details})

    def sleep_until(self, offset):
        delay = offset - self.t()
        if delay > 0:
            time.sleep(delay)

    def session(self, role, invocation, model):
        return Session(self, role, invocation, model, self.token)

    def scope(self, invocation, model, attempt=None):
        return store.Scope(
            NAMESPACE,
            self.principal,
            invocation,
            model,
            attempt or str(uuid4()),
            1,
            2 * GIB,
            2 * GIB,
            "analyst",
        )

    # Policies -------------------------------------------------------------

    def decide(self, invocation, model, between=None):
        if self.policy == "on-demand":
            self.log("on_demand", invocation=invocation, model=model)
            if between:
                between()
            return None
        if self.policy == "spare-capacity":
            return self.spare(invocation, model, between)
        return self.bounded(invocation, model, between)

    def admit(self, key, scope):
        outcome = call(budget.prepare, key, scope, now())
        self.admissions.append(
            {"t": self.t(), "reservation": str(key), "invocation": scope.invocation,
             "model": scope.model, "outcome": outcome}
        )
        return outcome

    def create(self, warm):
        require(call(store.begin_create, warm.key, now()), "reservation lost before CREATE")
        warm.record["admitted_t"] = self.t()
        session = self.session("warm", warm.scope.invocation, warm.scope.model)
        session.on_open = warm.ready
        warm.session = session
        self.warms[warm.key] = warm
        session.start_open()
        self.log("prepared", reservation=str(warm.key), policy=warm.policy)
        return warm

    def spare(self, invocation, model, between=None):
        first = self.trial.inventory()
        self.inventories.append({"read": "first", **first})
        key, scope = uuid4(), self.scope(invocation, model)
        if not first["fits"]:
            self.log("declined", reason=first["reason"], read="first")
            if between:
                between()
            return None
        outcome = self.admit(key, scope)
        if outcome != "reserved":
            self.log("declined", reason=outcome)
            if between:
                between()
            return None
        if between:
            between()
        second = self.trial.inventory()
        self.inventories.append({"read": "second", **second})
        still = second["fits"] and first["node"] in second["nodes"] and second["nodes"][
            first["node"]
        ].get("uid") == first["uid"] and all(
            second["nodes"][first["node"]].get("free", {}).get(k, -1) >= v
            for k, v in SHAPE.items()
        )
        if not still:
            require(call(store.withdraw, key, now(), "headroom lost"), "could not fence")
            require(call(store.confirm_removed, key, now(), absent=True), "could not release")
            reason = "headroom lost before creation: " + (second.get("reason") or "node changed")
            self.log("declined", reason=reason, read="second")
            return None
        warm = Warm(self, "spare-capacity", invocation, model, key, scope)
        warm.record["verified_node"] = first["node"]
        return self.create(warm)

    def bounded(self, invocation, model, between=None):
        key, scope = uuid4(), self.scope(invocation, model)
        outcome = self.admit(key, scope)
        if between:
            between()
        if outcome != "reserved":
            self.log("declined", reason=outcome)
            return None
        return self.create(Warm(self, "bounded", invocation, model, key, scope))

    # Lifecycle of speculative workers --------------------------------------

    def retire(self, warm, reason):
        with self.lock:
            if warm.retiring:
                return
            warm.retiring = True
        warm.fenced = warm.fenced or reason
        warm.record.update(fenced_t=self.t(), fence_reason=warm.fenced)
        session = warm.session
        deadline = time.monotonic() + LIFETIME + 120
        deleted = set()
        while time.monotonic() < deadline:
            if session.future.done():
                break
            name = session.find_pod()
            if name and name not in deleted:
                item = self.trial.pod(name)
                if item is not None:
                    try:
                        self.trial.api.delete_namespaced_pod(
                            name,
                            NAMESPACE,
                            body=client.V1DeleteOptions(
                                grace_period_seconds=0,
                                preconditions=client.V1Preconditions(uid=item.metadata.uid),
                            ),
                        )
                        deleted.add(name)
                        warm.record.setdefault("deleted_pending_pod_t", self.t())
                    except ApiException as error:
                        if error.status not in (404, 409):
                            raise
            time.sleep(0.25)
        if session.sid:
            session.close()
        name = session.pod or session.find_pod()
        if name:
            require(self.trial.wait_absent(name), "retired warm pod still present")
        require(call(store.confirm_removed, warm.key, now(), absent=True), "removal not confirmed")
        warm.record["removed_t"] = self.t()
        life = warm.record["removed_t"] - warm.record["admitted_t"]
        warm.record["admission_to_absence_s"] = round(life, 3)
        if life > LIFETIME:
            self.breaches.append(
                {"limit": "unclaimed warm lifetime", "reservation": str(warm.key),
                 "observed_s": round(life, 3), "declared_s": LIFETIME}
            )
        self.log("removed", reservation=str(warm.key), reason=warm.fenced)

    def withdraw(self, warm, reason):
        if call(store.withdraw, warm.key, now(), reason):
            warm.fenced = reason
            self.log("withdrawn", reservation=str(warm.key), reason=reason)
            return self.pool.submit(self.retire, warm, reason)
        return None

    def reconcile(self):
        while not self.stop.is_set():
            try:
                for (key,) in call(store.expire, now()):
                    warm = self.warms.get(key)
                    if warm is not None:
                        warm.fenced = "expired"
                        self.log("expired", reservation=str(key))
                        self.pool.submit(self.retire, warm, "expired")
                for warm in list(self.warms.values()):
                    if warm.policy != "spare-capacity" or warm.fenced or warm.claimed:
                        continue
                    name = warm.session.pod or (
                        warm.session.find_pod() if self.t() - warm.record["admitted_t"] > 1 else None
                    )
                    item = self.trial.pod(name) if name else None
                    if item is not None and any(
                        c.type == "PodScheduled" and c.status == "False"
                        for c in item.status.conditions or []
                    ):
                        self.breaches.append(
                            {"limit": "spare capacity placed an unschedulable warm",
                             "reservation": str(warm.key), "t": self.t()}
                        )
                        self.withdraw(warm, "warm pod unschedulable")
                usage = call(budget.usage, NAMESPACE)
                pods = sum(
                    1
                    for w in self.warms.values()
                    if not w.claimed and "removed_t" not in w.record
                )
                with self.lock:
                    self.peak["workers"] = max(self.peak["workers"], usage.workers)
                    self.peak["cpu"] = max(self.peak["cpu"], usage.cpu)
                    self.peak["memory"] = max(self.peak["memory"], usage.memory)
                    self.peak["pods"] = max(self.peak["pods"], pods)
                if (usage.workers, usage.cpu, usage.memory) > (0, 0, 0) and (
                    usage.workers > DEPLOYMENT[0]
                    or usage.cpu > DEPLOYMENT[1]
                    or usage.memory > DEPLOYMENT[2]
                ):
                    self.breaches.append(
                        {"limit": "deployment", "usage": dataclasses.asdict(usage), "t": self.t()}
                    )
            except Exception as error:  # noqa: BLE001 - surfaced in the record
                self.log("reconcile_error", error=repr(error)[:300])
            time.sleep(0.25)

    # Workload ------------------------------------------------------------

    def primer(self, invocation):
        """Leave an empty, initialized node by running and closing one session."""
        s = self.session("primer", invocation, "model.primer").start_open()
        require(s.opened(), "primer did not open")
        s.run_model()
        s.close()
        self.log("primer_closed", node=s.record.get("node"))
        return s

    def child(self, warm, invocation, model, hold=CHILD_HOLD, priority=False):
        record = {"invocation": invocation, "model": model, "dispatch_t": self.t()}
        session = None
        if warm is not None and not warm.fenced:
            warm.claim_id = uuid4()
            outcome = call(store.claim, warm.key, warm.scope, warm.claim_id, now())
            record["claim"] = outcome
            if outcome in ("ready", "waiting"):
                warm.claimed = True
                warm.record["claimed_t"] = self.t()
                while not warm.session.future.done() and not warm.fenced:
                    time.sleep(0.05)
                if warm.session.future.done() and warm.session.sid and not warm.fenced:
                    session = warm.session
                    session.role = session.record["role"] = "claimed-warm"
                else:
                    warm.claimed = False
                    record["claim_lost"] = warm.fenced or "open failed"
                    if not warm.fenced and call(
                        store.end_dispatch, warm.key, warm.claim_id, now(), "open failed"
                    ):
                        warm.fenced = "open failed"
                        self.pool.submit(self.retire, warm, "open failed")
                    # The fallback is ordinary runnable demand and has priority.
                    priority = True
        if session is None:
            if priority:
                self.make_room(record)
            session = self.session("child", invocation, model).start_open()
            require(session.opened(), "on-demand child did not open")
        record["ready_t"] = self.t()
        if record.get("withdrew") and record["ready_t"] - record["dispatch_t"] > HANDOFF:
            self.breaches.append(
                {"limit": "runnable handoff", "model": model,
                 "observed_s": round(record["ready_t"] - record["dispatch_t"], 3), "declared_s": HANDOFF}
            )
        session.run_model()
        record["started_t"] = session.record["sql_done_t"]
        record["start_delay_s"] = round(record["started_t"] - record["dispatch_t"], 3)
        time.sleep(hold)
        session.close()
        record["finished_t"] = session.record.get("closed_t")
        if warm is not None and session is warm.session:
            call(store.end_dispatch, warm.key, warm.claim_id, now(), "worker ended")
            require(call(store.confirm_removed, warm.key, now(), absent=True), "claimed removal")
            warm.record["removed_t"] = self.t()
        self.log("child_finished", **record)
        return record

    def make_room(self, record):
        """Runnable priority: withdraw the youngest unclaimed warm if quota is short."""
        room = self.trial.quota_room()
        record["quota_room_at_dispatch"] = room
        if room is not None and room >= 1:
            return
        # A sibling's warm belongs to work being dispatched with this model.
        candidates = [
            w
            for w in self.warms.values()
            if not w.claimed
            and not w.fenced
            and "removed_t" not in w.record
            and w.scope.invocation != record["invocation"]
        ]
        if not candidates:
            return
        victim = max(candidates, key=lambda w: w.record["admitted_t"])
        record["withdrew"] = str(victim.key)
        self.withdraw(victim, "runnable demand needs quota")

    def finish(self):
        for s in self.sessions:
            if s.future is not None and s.future.done() and s.sid and "closed_t" not in s.record:
                s.close()
        for warm in list(self.warms.values()):
            if "removed_t" not in warm.record and not warm.retiring:
                if call(store.withdraw, warm.key, now(), "arm ended"):
                    warm.fenced = "arm ended"
                self.retire(warm, warm.fenced or "arm ended")
        deadline = time.monotonic() + LIFETIME + 180
        while any("removed_t" not in w.record for w in self.warms.values()):
            require(time.monotonic() < deadline, "warm cleanup did not finish")
            time.sleep(0.5)
        self.stop.set()
        usage = call(budget.usage, NAMESPACE)
        require(dataclasses.astuple(usage) == (0, 0, 0), "admission store kept outstanding holds")
        self.log("workload_done")
        self.workload_done = now()
        self.trial.baseline()
        self.log("scaled_down")

    def result(self):
        return {
            "case": self.case,
            "policy": self.policy,
            "label": self.label,
            "params": self.params,
            "window": {"from": self.started.isoformat(), "until": now().isoformat()},
            "workload_done": getattr(self, "workload_done", now()).isoformat(),
            "events": self.events,
            "admissions": self.admissions,
            "inventories": self.inventories,
            "sessions": [s.record for s in self.sessions],
            "warms": [w.record for w in self.warms.values()],
            "peak_outstanding": self.peak,
            "limits": {
                "deployment": {"workers": DEPLOYMENT[0], "cpu": DEPLOYMENT[1], "memory_bytes": DEPLOYMENT[2]},
                "invocation": {"workers": INVOCATION[0], "cpu": INVOCATION[1], "memory_bytes": INVOCATION[2]},
                "lease_s": store.LEASE.total_seconds(),
                "unclaimed_lifetime_s": LIFETIME,
            },
            "breaches": self.breaches,
        }


# Cases ------------------------------------------------------------------


def case_a2(arm, claimed=True):
    inv = str(uuid4())
    arm.primer(str(uuid4()))
    empty = arm.t()
    arm.sleep_until(empty + 5)
    warm = arm.decide(inv, "model.child")
    if claimed:
        arm.sleep_until(empty + 75)
        arm.child(warm, inv, "model.child")
    elif warm is not None:
        while "removed_t" not in warm.record:
            time.sleep(0.5)


def case_a4(arm):
    inv, other = str(uuid4()), str(uuid4())
    arm.primer(str(uuid4()))
    empty = arm.t()
    arm.sleep_until(empty + 5)
    competitor = arm.session("competitor", other, "model.competitor")

    def compete():
        competitor.start_open()
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            name = competitor.find_pod()
            item = arm.trial.pod(name) if name else None
            if item is not None and item.spec.node_name:
                arm.log("competitor_bound", node=item.spec.node_name)
                return
            time.sleep(0.2)
        arm.log("competitor_not_bound")

    warm = arm.decide(inv, "model.child", between=compete)

    def hold_competitor():
        require(competitor.opened(), "competitor did not open")
        competitor.run_model()
        arm.sleep_until(empty + 60)
        competitor.close()

    done = arm.pool.submit(hold_competitor)
    arm.sleep_until(empty + 40)
    arm.child(warm, inv, "model.child")
    done.result()


def case_a5(arm, in_flight=False):
    inv = str(uuid4())
    runnable = arm.session("runnable", str(uuid4()), "model.parent").start_open()
    if in_flight:
        # Unregistered follow-up: decide only once the provider has a NodeClaim
        # launching for the runnable pod, so the fit is genuinely uncertain.
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline and not arm.trial.claims():
            time.sleep(0.2)
        arm.params["nodeclaim_seen_t"] = arm.t() if arm.trial.claims() else None
    else:
        arm.sleep_until(3)
    warm = arm.decide(inv, "model.child")
    require(runnable.opened(), "runnable session did not open")
    runnable.run_model()
    time.sleep(10)
    runnable.close()
    arm.child(warm, inv, "model.child")


def probe_pod(arm, kind, node):
    spec = {
        "automountServiceAccountToken": False,
        "restartPolicy": "Never",
        "terminationGracePeriodSeconds": 0,
        "nodeSelector": arm.trial.template["nodeSelector"],
        "tolerations": arm.trial.template["tolerations"],
        "securityContext": {
            "runAsNonRoot": True,
            "runAsUser": 65535,
            "runAsGroup": 65535,
            "seccompProfile": {"type": "RuntimeDefault"},
        },
        "containers": [
            {
                "name": "slot",
                "image": "registry.k8s.io/pause:3.10",
                "resources": {
                    "requests": {"cpu": "1", "memory": "2Gi", "ephemeral-storage": "2Gi"},
                    "limits": {"cpu": "1", "memory": "2Gi", "ephemeral-storage": "2Gi"},
                },
                "securityContext": {
                    "allowPrivilegeEscalation": False,
                    "capabilities": {"drop": ["ALL"]},
                    "readOnlyRootFilesystem": True,
                },
            }
        ],
    }
    if kind == "matchFields":
        term = {"matchFields": [{"key": "metadata.name", "operator": "In", "values": [node]}]}
    elif kind == "hostname":
        term = {"matchExpressions": [{"key": "kubernetes.io/hostname", "operator": "In", "values": [node]}]}
    else:
        term = None
    if term:
        spec["affinity"] = {
            "nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [term]}}
        }
    return arm.trial.api.create_namespaced_pod(
        NAMESPACE,
        {"metadata": {"generateName": f"prewarm-probe-{kind.lower()}-",
                      "labels": {"prewarm-trial/role": "probe"}}, "spec": spec},
    )


def case_probe(arm):
    parent = arm.session("parent", str(uuid4()), "model.parent").start_open()
    require(parent.opened(), "probe parent did not open")
    parent.run_model()
    node = parent.record["node"]
    first = arm.trial.inventory()
    arm.inventories.append({"read": "probe-baseline", **first})
    require(not first["fits"], "the probe node still had room for a worker")
    arm.probes = []
    for kind in ("matchFields", "hostname", "unpinned"):
        before = {c["metadata"]["name"] for c in arm.trial.claims()}
        pod = probe_pod(arm, kind, node)
        created_t = arm.t()
        record = {"kind": kind, "pod": pod.metadata.name, "uid": pod.metadata.uid, "created_t": created_t}
        new = set()
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            new = {c["metadata"]["name"] for c in arm.trial.claims()} - before
            if new:
                record["nodeclaim_t"] = arm.t()
                break
            time.sleep(0.5)
        item = arm.trial.pod(pod.metadata.name)
        record.update(
            nodeclaims=sorted(new),
            node=item.spec.node_name if item else None,
            conditions=[
                {"type": c.type, "status": c.status, "reason": c.reason, "message": (c.message or "")[:300]}
                for c in (item.status.conditions or [])
            ] if item else None,
        )
        arm.trial.api.delete_namespaced_pod(
            pod.metadata.name, NAMESPACE,
            body=client.V1DeleteOptions(grace_period_seconds=0,
                                        preconditions=client.V1Preconditions(uid=pod.metadata.uid)),
        )
        require(arm.trial.wait_absent(pod.metadata.name), "probe pod remained")
        record["deleted_t"] = arm.t()
        arm.probes.append(record)
        arm.log("probe", **record)
    parent.close()


def case_b(arm):
    invs = [str(uuid4()) for _ in range(3)]
    models = ["model.a", "model.b"]
    dispatcher, admitted = invs[0], {}
    if arm.policy == "bounded":
        keys = {(i, m): (uuid4(), arm.scope(i, m)) for i in invs for m in models}
        calls = [(i, m, n) for i in invs for m in models for n in (0, 1)]
        gate = Barrier(len(calls), timeout=30)
        outcomes = {}

        def attempt(item):
            i, m, n = item
            key, scope = keys[(i, m)]
            with psycopg.connect() as db:
                gate.wait()
                result = budget.prepare(db, key, scope, now())
            return item, arm.t(), result

        with ThreadPoolExecutor(max_workers=len(calls)) as pool:
            for (i, m, n), at, result in pool.map(attempt, calls):
                outcomes[(i, m, n)] = result
                arm.admissions.append(
                    {"t": at, "reservation": str(keys[(i, m)][0]), "invocation": i, "model": m,
                     "retry": n, "outcome": result}
                )
        reserved = sorted(
            {(i, m) for (i, m, n), r in outcomes.items() if r == "reserved"},
            key=lambda im: min(a["t"] for a in arm.admissions
                               if a["invocation"] == im[0] and a["model"] == im[1] and a["outcome"] == "reserved"),
        )
        arm.log("admission_round", reserved=[list(r) for r in reserved],
                outcomes={f"{i}:{m}:{n}": r for (i, m, n), r in outcomes.items()})
        for i, m in reserved:
            key, scope = keys[(i, m)]
            admitted[(i, m)] = arm.create(Warm(arm, "bounded", i, m, key, scope))
        if reserved:
            dispatcher = reserved[0][0]
    else:
        arm.log("on_demand", invocations=invs)
    arm.params["dispatcher"] = dispatcher
    arm.sleep_until(60)
    futures = [
        arm.pool.submit(arm.child, admitted.get((dispatcher, m)), dispatcher, m, CHILD_HOLD,
                        admitted.get((dispatcher, m)) is None)
        for m in models
    ]
    arm.children = [f.result() for f in futures]


def case_c(arm, lead):
    inv = str(uuid4())
    parent = arm.session("parent", inv, "model.parent").start_open()
    require(parent.opened(), "parent did not open")
    parent.run_model()
    start = arm.t()
    arm.params["parent_started_t"] = start
    beside = arm.trial.inventory()
    arm.inventories.append({"read": "precondition", **beside})
    arm.params["child_fits_beside_parent"] = beside["fits"]
    arm.sleep_until(start + 100 - lead)
    warm = arm.decide(inv, "model.child")
    arm.sleep_until(start + 100)
    parent.close()
    arm.params["parent_closed_t"] = parent.record.get("closed_t")
    arm.child_record = arm.child(warm, inv, "model.child")


def case_pair(arm, pairs=8):
    """Diagnostic: two isolated sessions requested together on a fresh node."""
    arm.pairs = []
    for index in range(pairs):
        inv = str(uuid4())
        sessions = [arm.session("pair", inv, m) for m in ("model.a", "model.b")]
        for s in sessions:
            s.start_open()
        opened = [s.opened() for s in sessions]
        record = {
            "pair": index,
            "opened": opened,
            "nodes": sorted({s.record.get("node") or "" for s in sessions}),
            "pods": [s.record.get("pod") for s in sessions],
            "failures": [s.record.get("failure") for s in sessions],
        }
        for s in sessions:
            if s.sid:
                s.run_model()
                s.close()
        # Cordon the used node so the next pair starts on a fresh one; an empty
        # cordoned node is still consolidated.
        for node in record["nodes"]:
            if node:
                arm.trial.api.patch_node(node, {"spec": {"unschedulable": True}})
        arm.pairs.append(record)
        arm.log("pair", **record)
        if not all(opened):
            break


CASES = {
    "PAIR": case_pair,
    "A2": lambda arm: case_a2(arm, True),
    "A2u": lambda arm: case_a2(arm, False),
    "A4": case_a4,
    "A5": case_a5,
    "A5w": lambda arm: case_a5(arm, True),
    "P": case_probe,
    "B": case_b,
    "C30": lambda arm: case_c(arm, 30),
    "C75": lambda arm: case_c(arm, 75),
}


def run_arm(trial, case, policy, label):
    trial.baseline()
    arm = Arm(trial, case, policy, label, {})
    with contextlib.ExitStack() as cleanup:
        with trial.operator_lock:
            operator = trial.operator()
        cleanup.callback(operator.http.close)
        arm.principal = "prewarm-eks-" + uuid4().hex[:12]
        arm.token, _ = scoped(cleanup, operator, "prewarm-eks", COMPUTE, principal=arm.principal)
        call(lambda db: db.execute(
            "INSERT INTO warm_authority VALUES (%s,%s,%s,%s,%s,%s)",
            (NAMESPACE, arm.principal, "analyst", 1, 2 * GIB, 2 * GIB)))
        reconciler = threading.Thread(target=arm.reconcile, daemon=True)
        reconciler.start()
        try:
            CASES[case](arm)
            arm.outcome = "complete"
        except Exception as error:  # noqa: BLE001 - failed arms keep their position
            arm.outcome = "failed"
            arm.log("arm_failed", error=repr(error)[:500])
        finally:
            try:
                arm.finish()
            except Exception as error:  # noqa: BLE001 - keep the arm's record
                arm.outcome = "failed"
                arm.log("finish_failed", error=repr(error)[:500])
            arm.stop.set()
            arm.pool.shutdown(wait=False)
    result = arm.result()
    result["outcome"] = arm.outcome
    for name in ("probes", "children", "child_record", "pairs"):
        if hasattr(arm, name):
            result[name] = getattr(arm, name)
    path = trial.run_dir / f"{label}.json"
    path.write_text(json.dumps(result, indent=2, default=str) + "\n")
    print(f"{label} {arm.outcome} {result['window']['from']} -> {result['window']['until']}", flush=True)
    return result


def setup_store():
    with psycopg.connect() as db:
        exists = db.execute("SELECT to_regclass('warm_budget')").fetchone()[0]
        if not exists:
            db.execute(store.SCHEMA)
            db.execute(budget.SCHEMA)
            db.execute(
                "INSERT INTO warm_budget VALUES (%s,%s,%s,%s,%s,%s,%s)",
                (NAMESPACE, *DEPLOYMENT, *INVOCATION),
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path)
    parser.add_argument("schedule", help="comma-separated label=case:policy entries")
    parser.add_argument("--url", default="http://127.0.0.1:18431")
    parser.add_argument("--token-file", required=True)
    parser.add_argument("--context", default="er-dev-admin")
    parser.add_argument("--core-node", required=True)
    args = parser.parse_args()
    args.run_dir.mkdir(parents=True, exist_ok=True)
    setup_store()
    trial = Trial(args.url, args.token_file, args.run_dir, args.context, args.core_node)
    for entry in args.schedule.split(","):
        label, spec = entry.split("=")
        case, policy = spec.split(":")
        if (args.run_dir / f"{label}.json").exists():
            print(f"{label} already recorded", flush=True)
            continue
        stop = args.run_dir / "STOP"
        if stop.exists():
            print("stop requested", flush=True)
            break
        run_arm(trial, case, policy, label)


if __name__ == "__main__":
    main()

"""Drive readiness only for requests observed on the named analyst's disposable dbt connection."""

import json
import time
from dataclasses import dataclass, field
from uuid import UUID, uuid4

import claim_budget
import claim_store as store
import psycopg
from dbt_handoff import prepare_open
from dispatch_gate import GATE, NAMESPACE, POD_FIELDS, dispatch
from fenced_dispatch import now, transition
from kubernetes import client
from kubernetes.client.exceptions import ApiException
from pilot_capacity import inspect
from session_handoff import history, require


@dataclass
class Reservation:
    scope: store.Scope
    key: UUID = field(default_factory=uuid4)
    opened: object = None
    name: str = None
    uid: str = None
    winner: UUID = None
    reason: str = None
    removed: bool = False
    first_healthy_ns: int = None


class Gates:
    def __init__(
        self, url, token, principal, api, observer, router, pool, since, spec, prepared
    ):
        self.url, self.token, self.principal = url, token, principal
        self.api, self.observer, self.router, self.pool = api, observer, router, pool
        self.since, self.spec, self.prepared = since, spec, prepared
        self.holds, self.offers, self.releases = {}, {}, {}

    def offer(self, node, receipt_ns, already_dispatched):
        if node in self.offers:
            return
        record = self.offers[node] = {"receipt_ns": receipt_ns}
        if not self.prepared:
            record["outcome"] = "on demand"
            return
        if already_dispatched(node):
            record["outcome"] = "dispatch already observed"
            return
        first = inspect(self.api, self.spec)
        record["initial_fit"] = first
        if not first["fits"]:
            record["outcome"] = first["reason"]
            return
        inv = self.router.invocation
        r = Reservation(
            store.Scope(
                NAMESPACE,
                self.principal,
                inv,
                node,
                str(uuid4()),
                1,
                2**31,
                2**31,
                "analyst",
            )
        )
        second = inspect(self.api, self.spec)
        record["final_fit"] = second
        if not second["fits"] or first["nodes"] != second["nodes"]:
            record["outcome"] = "lost verified headroom"
            return
        # The transaction and router registration precede CREATE. Any real open
        # already observed on the same model wins without creating another pod.
        if already_dispatched(node):
            record["outcome"] = "dispatched while verifying capacity"
            return
        with self.router.condition:
            if not self.router.offer(node):
                record["outcome"] = "ordinary dispatch already arrived"
                return
            with psycopg.connect() as db:
                outcome = claim_budget.prepare(db, r.key, r.scope, now())
                if outcome != "reserved":
                    self.router.withdraw(node)
                    record["outcome"] = outcome
                    return
                require(
                    store.begin_create(db, r.key, now()),
                    "reservation lost before CREATE",
                )
            self.holds[node] = r
            r.opened = self.pool.submit(
                prepare_open, self.url, self.token, inv, node, reservation=r.key
            )
        record.update(
            outcome="preparing", reservation=str(r.key), sent_ns=time.time_ns()
        )

    def fence(self, node, r, reason):
        if r.reason or r.winner:
            return
        if transition(store.withdraw, r.key, now(), reason):
            r.reason = reason
            self.router.withdraw(node)
            self.offers[node]["withdrawal"] = reason

    def release(self, name, pod, node, attempt, trace_ns):
        uid = pod.metadata.uid
        if uid in self.releases:
            return
        require(
            any(g.condition_type == GATE for g in (pod.spec.readiness_gates or [])),
            "observed worker lacks the fixture gate",
        )
        require(
            trace_ns <= attempt.open_ns, "session-open preceded actual dbt dispatch"
        )
        dispatch(name, uid)
        self.releases[uid] = {
            "pod": name,
            "node": node,
            "dispatch_ns": trace_ns,
            "open_ns": attempt.open_ns,
            "gate_ns": time.time_ns(),
        }

    def reconcile(self, dispatches, *, stop=False):
        inv = self.router.invocation
        if not inv:
            return
        rows = history(
            self.observer,
            "compute_history",
            [*POD_FIELDS, "model_id", "tags"],
            "requested_at",
            inv,
            self.since,
        )
        for row in rows:
            if isinstance(row["tags"], str):
                row["tags"] = json.loads(row["tags"])
        pods = {
            p.metadata.name: p for p in self.api.list_namespaced_pod(NAMESPACE).items
        }
        with psycopg.connect() as db:
            expired = {row[0] for row in store.expire(db, now())}
        for node, r in self.holds.items():
            if r.removed:
                continue
            if r.key in expired:
                r.reason = "expired"
                self.router.withdraw(node)
            if stop:
                self.fence(node, r, "build ended")
            matches = [
                row
                for row in rows
                if row["model_id"] == node
                and row["tags"].get("trial_reservation") == str(r.key)
            ]
            require(
                len(matches) <= 1, "duplicate physical creation for the reservation"
            )
            if matches:
                require(
                    r.name in (None, matches[0]["pod_name"]), "reservation changed pod"
                )
                r.name = matches[0]["pod_name"]
            pod = pods.get(r.name)
            attempt = self.router.active(node)
            if pod:
                require(
                    r.uid in (None, pod.metadata.uid), "prepared pod name was reused"
                )
                healthy = any(
                    c.type == "ContainersReady" and c.status == "True"
                    for c in pod.status.conditions or []
                )
                if r.uid is None or (healthy and r.first_healthy_ns is None):
                    r.uid = pod.metadata.uid
                    require(
                        transition(
                            store.observe_pod, r.key, UUID(r.uid), healthy, now()
                        ),
                        "unable to bind prepared pod",
                    )
                    if healthy:
                        r.first_healthy_ns = time.time_ns()
                if not r.reason and not r.winner and not (attempt and attempt.prepared):
                    competing = any(
                        other != node
                        and (a := self.router.active(other))
                        and a.status is None
                        for other in self.router.models
                    )
                    if competing and not inspect(self.api, self.spec)["fits"]:
                        self.fence(node, r, "runnable demand needs headroom")
                if r.reason and not pod.metadata.deletion_timestamp:
                    try:
                        self.api.delete_namespaced_pod(
                            r.name,
                            NAMESPACE,
                            body=client.V1DeleteOptions(
                                grace_period_seconds=0,
                                preconditions=client.V1Preconditions(uid=r.uid),
                            ),
                        )
                    except ApiException as err:
                        if err.status != 404:
                            raise
                elif (
                    attempt
                    and attempt.prepared
                    and not r.reason
                    and r.uid not in self.releases
                ):
                    actual = dispatches.get(node)
                    if actual is not None:
                        winner = UUID(attempt.run_id)
                        outcome = transition(store.claim, r.key, r.scope, winner, now())
                        require(
                            outcome in ("ready", "waiting"),
                            "actual dispatch lost claim",
                        )
                        r.winner = winner
                        if outcome == "ready":
                            self.release(r.name, pod, node, attempt, actual)
            if r.opened.done():
                status, payload = r.opened.result()
                if status in (200, 201):
                    require(
                        r.winner
                        and r.uid in self.releases
                        and payload["placement"]["worker_id"] == r.name,
                        "session crossed its dispatch gate",
                    )
                elif not r.reason and not r.winner:
                    self.fence(node, r, "gateway refused preparation")
                if attempt and attempt.prepared and not attempt.open_response.done():
                    attempt.open_response.set_result((status, payload))
                if not pod:
                    if r.winner and not r.reason:
                        require(
                            transition(
                                store.end_dispatch,
                                r.key,
                                r.winner,
                                now(),
                                "worker ended",
                            ),
                            "unable to retire dispatched reservation",
                        )
                        r.reason = "worker ended"
                    if r.reason and transition(
                        store.confirm_removed, r.key, now(), absent=True
                    ):
                        r.removed = True
                        self.offers[node].update(
                            terminal=r.reason,
                            removed_ns=time.time_ns(),
                            pod=r.name,
                            uid=r.uid,
                            healthy_ns=r.first_healthy_ns,
                        )
        for row in rows:
            node, name = row["model_id"], row["pod_name"]
            if node not in self.router.models or name not in pods:
                continue
            r = self.holds.get(node)
            if row["tags"].get("trial_reservation") or (r and name == r.name):
                continue
            attempt = self.router.active(node)
            actual = dispatches.get(node)
            if (
                attempt
                and not attempt.prepared
                and actual is not None
                and not row["ended_at"]
            ):
                self.release(name, pods[name], node, attempt, actual)

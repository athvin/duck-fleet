"""Exercise pilot decisions that affect live dbt retry and scheduler ownership."""

import unittest
from types import SimpleNamespace as NS
from uuid import uuid4

from dbt_handoff import SHAPE
from pilot_capacity import inspect
from pilot_router import PilotRouter


class PilotRouteTests(unittest.TestCase):
    def setUp(self):
        self.node = "model.orders.daily"
        self.inv = str(uuid4())
        self.run_id = str(uuid4())
        self.router = PilotRouter([self.node])
        self.router.announce(self.inv)

    def body(self):
        return {
            "compute": SHAPE,
            "context": {
                "dbt": {"invocation_id": self.inv, "node_id": self.node},
                "connection_name": self.node,
                "model_run_id": self.run_id,
            },
        }

    def test_retry_after_refusal_keeps_client_model_run(self):
        self.assertTrue(self.router.offer(self.node))
        first = self.router.opening(self.body())
        self.assertTrue(first.prepared)
        with self.assertRaises(ValueError):
            self.router.opening(self.body())
        first.finish_open(503, {"failure_kind": "capacity_unavailable"})
        retry = self.router.opening(self.body())
        self.assertFalse(retry.prepared)
        sid = str(uuid4())
        retry.finish_open(201, {"session_id": sid})
        self.assertIs(retry, self.router.session(sid))
        self.assertEqual(retry.run_id, first.run_id)
        self.assertFalse(self.router.offer(self.node))

    def test_scope_and_unknown_outcome(self):
        self.assertTrue(self.router.offer(self.node))
        self.router.withdraw(self.node)
        body = self.body()
        body["context"]["dbt"]["invocation_id"] = str(uuid4())
        with self.assertRaises(ValueError):
            self.router.opening(body)
        ordinary = self.router.opening(self.body())
        self.assertFalse(ordinary.prepared)
        ordinary.finish_open(500, {})
        with self.assertRaises(ValueError):
            self.router.opening(self.body())


class PilotFitTests(unittest.TestCase):
    def setUp(self):
        self.node = NS(
            metadata=NS(uid="node-uid", name="existing", labels={}),
            status=NS(
                conditions=[
                    NS(type="Ready", status="True"),
                    *[
                        NS(type=p, status="False")
                        for p in ("DiskPressure", "MemoryPressure", "PIDPressure")
                    ],
                ],
                allocatable={
                    "cpu": "3",
                    "memory": "4Gi",
                    "ephemeral-storage": "5Gi",
                    "pods": "12",
                },
            ),
            spec=NS(taints=[], unschedulable=False),
        )
        self.pods = []
        self.quotas = []
        self.api = NS(
            list_node=lambda: NS(items=[self.node]),
            list_pod_for_all_namespaces=lambda: NS(items=self.pods),
            list_namespaced_resource_quota=lambda _: NS(items=self.quotas),
        )
        self.spec = {"containers": [{}]}

    def test_existing_host_and_pending_demand(self):
        self.assertTrue(inspect(self.api, self.spec)["fits"])
        self.pods.append(NS(spec=NS(node_name=None), status=NS(phase="Pending")))
        self.assertEqual(
            inspect(self.api, self.spec)["reason"], "other unscheduled demand"
        )

    def test_single_host_and_namespace_ceilings(self):
        self.node.status.allocatable["ephemeral-storage"] = "2047Mi"
        self.assertFalse(inspect(self.api, self.spec)["fits"])
        self.node.status.allocatable["ephemeral-storage"] = "2Gi"
        self.quotas.append(
            NS(
                metadata=NS(name="demo"),
                spec=NS(scopes=None, scope_selector=None),
                status=NS(hard={"requests.cpu": "3"}, used={"requests.cpu": "2100m"}),
            )
        )
        self.assertEqual(inspect(self.api, self.spec)["reason"], "namespace quota")
        self.quotas[0].status.used["requests.cpu"] = "2"
        self.assertTrue(inspect(self.api, self.spec)["fits"])


if __name__ == "__main__":
    unittest.main()

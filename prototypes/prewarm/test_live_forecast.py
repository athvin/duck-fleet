import json
import unittest

from live_forecast import SHAPE, TRAINING_CUTOFF, Forecast


class ProspectiveForecastTest(unittest.TestCase):
    def setUp(self):
        self.origin = int(TRAINING_CUTOFF + 60) * 10**9
        self.history = {
            "threads": 1,
            "project_sha256": "source",
            "capacity": "existing",
            "invocation": "training",
            "announced_at": "2026-11-30T16:00:00+00:00",
            "nodes": {
                "a": {"parents": [], "shape": SHAPE, "cpu": 1},
                "b": {"parents": ["a"], "shape": SHAPE, "cpu": 1},
            },
            "duration_seconds": {"a": 9.0, "b": 12.0},
            "startup_seconds": {SHAPE: [4.0, 6.0]},
        }
        spec = {
            "resource_type": "model",
            "config": {
                "materialized": "table",
                "meta": {"platform": {"cpu": 1, "memory": "2Gi", "disk": "2Gi"}},
            },
        }
        self.manifest = {"nodes": {"a": spec, "b": spec}}
        tasks = [
            {
                "index": i,
                "prerequisites": list(range(i)),
                "nodes": [n],
                "work_node_id": n,
                "type": "run",
                "phase": "run",
            }
            for i, n in enumerate(("a", "b"))
        ]
        self.plan = self.event(0, "task_graph", json.dumps({"tasks": tasks}))

    def event(self, sec, kind, content):
        return {
            "trace_id": "evaluation",
            "time_unix_nano": self.origin + sec * 10**9,
            "attributes": {"result_type": kind, "content": content},
        }

    def test_due_timer_uses_the_prior_shape_median_and_incoming_events(self):
        f = Forecast(self.history, self.manifest, "source", "existing")
        f.accept(self.plan)
        f.tick(self.origin)
        self.assertEqual("a", f.active)
        f.accept(self.event(1, "task_dispatch", "a"))
        f.tick(self.origin + 10**9)
        self.assertIsNone(f.active)
        self.assertEqual(self.origin + 5 * 10**9, f.next_check)
        f.tick(f.next_check)
        self.assertEqual("b", f.active)
        same = self.event(11, "task_dispatch", "b")
        self.assertFalse(f.accept({**same, "trace_id": "another-evaluation"}))
        self.assertEqual("b", f.active)
        self.assertTrue(f.accept(same))
        self.assertFalse(f.accept(same))
        self.assertIsNone(f.active)
        self.assertEqual(6.0, f.report()["candidates"]["b"]["lead_seconds"])

    def test_missing_or_concurrent_history_falls_back(self):
        for source, capacity, trace, at in [
            ("other", "existing", "evaluation", self.origin),
            ("source", "cold", "evaluation", self.origin),
            ("source", "existing", "training", self.origin),
            ("source", "existing", "evaluation", int(TRAINING_CUTOFF * 10**9)),
        ]:
            with self.subTest(source=source, capacity=capacity, trace=trace, at=at):
                f = Forecast(self.history, self.manifest, source, capacity)
                f.accept({**self.plan, "trace_id": trace, "time_unix_nano": at})
                f.tick(self.origin)
                self.assertTrue(f.refusal)
                self.assertEqual({}, f.offers)

    def test_expired_offer_is_never_proposed_again(self):
        f = Forecast(self.history, self.manifest, "source", "existing")
        f.accept(self.plan)
        f.tick(self.origin)
        f.tick(self.origin + 90 * 10**9)
        f.accept(self.plan)
        f.tick(self.origin + 91 * 10**9)
        self.assertTrue(f.offers["a"]["expired_before_dispatch"])
        self.assertNotEqual("a", f.active)

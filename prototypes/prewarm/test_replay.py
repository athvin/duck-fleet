import copy
import unittest

from replay import POLICIES, dispatch_forecast, replay, training_samples, validate


def chain(startup=20, parent_end=56, fail=False):
    nodes = {"setup": {"parents": []}, "parent": {"parents": ["setup"]},
             "child": {"parents": ["parent"], "shape": "3cpu-4Gi-2Gi", "cpu": 3}}
    events = [
        {"at": 0, "node": "setup", "event": "start"},
        {"at": 12, "node": "setup", "event": "finish"},
        {"at": 12, "node": "parent", "event": "start"},
        {"at": parent_end, "node": "parent", "event": "finish",
         "outcome": "failed" if fail else "success"},
    ]
    if fail:
        events.append({"at": parent_end, "node": "child", "event": "skip"})
    else:
        events.extend([{"at": parent_end, "node": "child", "event": "start", "startup": startup},
                       {"at": parent_end + startup + 2, "node": "child", "event": "finish"}])
    return {"nodes": nodes, "events": events, "threads": 1}


class ReplayTest(unittest.TestCase):
    def setUp(self):
        self.training = training_samples([chain()])

    def estimates(self, trace, cap=3, lease=90):
        validate(trace)
        return {policy: replay(trace, self.training, policy, cap, lease) for policy in POLICIES}

    def test_known_example(self):
        cases = self.estimates(chain())
        for policy, expected in zip(POLICIES, [(56, 76, 0, 20), (0, 20, 36, 0),
                                               (12, 32, 24, 0), (36, 56, 0, 0)]):
            row, = cases[policy]["timeline"]
            self.assertEqual(tuple(row[k] for k in ("worker_start", "ready", "idle", "wait")), expected)

    def test_unknown_outcomes_never_change_the_trigger(self):
        for trace, start, wait in [(chain(startup=32), 36, 12), (chain(parent_end=44), 36, 12),
                                   (chain(parent_end=23), 23, 20)]:
            row, = self.estimates(trace)["just_in_time"]["timeline"]
            self.assertEqual((row["worker_start"], row["wait"]), (start, wait))

    def test_failure_withdraws_or_expires_without_claim(self):
        cases = self.estimates(chain(fail=True), lease=30)
        early, = cases["invocation_start"]["timeline"]
        self.assertEqual((early["release_reason"], early["unclaimed_seconds"]), ("expired", 30))
        just, = cases["just_in_time"]["timeline"]
        self.assertEqual((just["release_reason"], just["unclaimed_seconds"]), ("withdrawn", 20))
        self.assertNotIn("dispatch", just)

    def test_missing_history_and_zero_capacity_fall_back_to_dispatch(self):
        cold = replay(chain(), training_samples([]), "just_in_time", 3, 90)
        self.assertEqual(cold["fraction_without_forecast"], 1)
        for case in [cold, *self.estimates(chain(), cap=0).values()]:
            self.assertEqual((case["peak_speculative_cpu"], case["median_residual_seconds"]), (0, 20))

    def test_fanout_respects_cpu_and_thread_limit(self):
        trace = chain()
        trace["nodes"]["peer"] = copy.deepcopy(trace["nodes"]["child"])
        trace["events"].extend([{"at": 78, "node": "peer", "event": "start", "startup": 20},
                                {"at": 100, "node": "peer", "event": "finish"}])
        validate(trace)
        training = training_samples([trace])
        for policy in POLICIES:
            result = replay(trace, training, policy, 3, 120)
            self.assertLessEqual(result["peak_speculative_cpu"], 3)
            self.assertEqual(result["dispatches"], 2)
        case = replay(trace, training, "just_in_time", 6, 120)
        self.assertEqual([r["worker_start"] for r in case["timeline"]], [36, 58])
        trace["events"][-2]["at"] = 57
        with self.assertRaises(ValueError):
            validate(trace)

    def test_returned_worker_still_has_a_pending_verdict(self):
        nodes = {"parent": {"parents": []}, "other": {"parents": []}, "child": {"parents": ["parent"]}}
        durations = {"parent": [10], "other": [2], "child": [2]}
        before = dispatch_forecast(3, nodes, 1, {"parent": 0}, set(), set(), durations)
        after = dispatch_forecast(3, nodes, 1, {"parent": 0}, set(), set(), durations, {"parent"})
        self.assertEqual((before["other"], before["child"]), (10, 12))
        self.assertEqual((after["other"], after["child"]), (3, 10))

    def test_join_needs_both_parents_and_a_free_thread(self):
        nodes = {"left": {"parents": []}, "right": {"parents": []},
                 "test": {"parents": ["left"]}, "child": {"parents": ["right", "test"]}}
        forecast = dispatch_forecast(0, nodes, 2, {"left": 0, "right": 0}, set(), set(),
                                     {"left": [2], "right": [9], "test": [11], "child": [3]})
        self.assertEqual((forecast["test"], forecast["child"]), (2, 13))


if __name__ == "__main__":
    unittest.main()

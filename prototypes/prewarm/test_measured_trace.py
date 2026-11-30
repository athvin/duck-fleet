import unittest

from measured_trace import trace_run


class MeasuredTraceTest(unittest.TestCase):
    def setUp(self):
        self.capacity = {'ready': True, 'observed_at': '2026-01-01T00:00:00Z'}
        self.case = {
            'state': 'complete', 'project': 'packages', 'threads': 1,
            'schedule': {'invocation': 'fixture', 'announced_unix_nano': 1767225601000000000,
                         'incomplete': {}, 'nodes': {
                'root': {'parents': [], 'warm_candidate': False, 'requested': {},
                         'dispatch_ms': 4, 'run_span_end_ms': 100, 'verdict': 'pass'},
                'leaf': {'parents': ['root'], 'warm_candidate': True,
                         'requested': {'cpu': 1, 'memory': '2Gi'},
                         'dispatch_ms': 100, 'run_span_end_ms': 5000, 'verdict': 'success'}}},
            'compute_history': [{'model': 'leaf', 'scheduled': 'recorded', 'state': 'terminated',
                                 'session': 'session', 'pod': 'pod', 'cpu': 1,
                                 'memory_bytes': 2**31, 'disk_bytes': 2**31,
                                 'startup_seconds': 3, 'dispatch_to_request_ms': 250}]}

    def test_forecast_order_changes_without_moving_observed_events(self):
        forward = trace_run(self.case, self.capacity, False)
        reverse = trace_run(self.case, self.capacity, True)
        self.assertEqual(['leaf', 'root'], list(forward['nodes']))
        self.assertEqual(['root', 'leaf'], list(reverse['nodes']))
        self.assertEqual(forward['events'], reverse['events'])
        self.assertEqual(3, forward['events'][2]['startup'])
        self.assertEqual(250, forward['events'][2]['dispatch_to_request_ms'])
        self.assertEqual('success', forward['events'][1]['outcome'])

    def test_post_dispatch_capacity_observation_is_ineligible(self):
        self.capacity['observed_at'] = '2026-01-01T00:00:02Z'
        with self.assertRaisesRegex(ValueError, 'before announcement'):
            trace_run(self.case, self.capacity, False)

    def test_measured_shape_must_match_the_declared_shape(self):
        self.case['compute_history'][0]['memory_bytes'] = 2**30
        with self.assertRaisesRegex(ValueError, 'differs from the declared'):
            trace_run(self.case, self.capacity, False)

    def test_conflicting_execution_gates_preserve_timestamps(self):
        self.case['schedule']['nodes']['leaf']['dispatch_ms'] = 99
        with self.assertRaisesRegex(ValueError, 'thread or dependency'):
            trace_run(self.case, self.capacity, False)

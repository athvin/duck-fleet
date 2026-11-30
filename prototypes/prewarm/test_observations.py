import json
import unittest

from observations import observe


TRACE = 'a' * 32
ROOT = 'model.project.root'
CHILD = 'model.project.child'
GATE = 'unit_test.project.child.check'


def plan(trace=TRACE):
    def task(index, node, phase, parents):
        return {'index': index, 'type': phase, 'phase': phase, 'nodes': [node],
                'work_node_id': node, 'prerequisites': parents}
    tasks = [task(0, ROOT, 'run', []), task(1, CHILD, 'render', [0]),
             task(2, CHILD, 'run', [1, 4]), task(3, GATE, 'render', [1]), task(4, GATE, 'run', [3])]
    return {'trace_id': trace, 'time_unix_nano': '1000',
            'attributes': {'result_type': 'task_graph', 'content': json.dumps({'tasks': tasks})}}


def dispatch(node, at):
    return {'trace_id': TRACE, 'time_unix_nano': str(at),
            'attributes': {'result_type': 'task_dispatch', 'content': node}}


class ObservationTest(unittest.TestCase):
    def test_worker_end_requires_a_matching_dispatch_and_is_idempotent(self):
        completion = dispatch(ROOT, 3000)
        completion['attributes']['result_type'] = 'task_worker_complete'
        report = observe([plan(), dispatch(ROOT, 2000), completion, completion])
        self.assertEqual(.002, report['nodes'][ROOT]['worker_complete_ms'])
        with self.assertRaisesRegex(ValueError, 'outside its dispatched run'):
            observe([plan(), completion])

    def test_skipped_join_with_failed_unit_test(self):
        verdicts = {ROOT: 'success', GATE: 'error', CHILD: 'skipped'}
        results = {'metadata': {'invocation_id': TRACE},
                   'results': [{'unique_id': node, 'status': status} for node, status in verdicts.items()]}
        ends = [{'trace_id': TRACE, 'record_type': 'SpanEnd', 'event_type': 'dbt.NodeEvaluated',
                 'end_time_unix_nano': str(at), 'attributes': {'unique_id': node,
                 'phase': 'EXECUTION_PHASE_RUN', 'node_outcome': 'NODE_OUTCOME_SUCCESS'}}
                for node, at in [(ROOT, 3000), (GATE, 5000), (CHILD, 6000)]]
        root = dispatch(ROOT, 2000)
        rows = [plan(), root, dispatch(GATE, 4000), *ends, root, plan()]
        report = observe(rows, results=results)
        self.assertEqual(report['incomplete'], {})
        self.assertCountEqual(report['nodes'][CHILD]['parents'], [ROOT, GATE])
        self.assertEqual(report['nodes'][GATE]['parents'], [ROOT])
        self.assertEqual(report['nodes'][GATE]['verdict'], 'error')
        self.assertIsNone(report['nodes'][CHILD]['dispatch_ms'])
        self.assertEqual(report['nodes'][ROOT]['dispatch_ms'], .001)
        with self.assertRaisesRegex(ValueError, 'conflicting'):
            observe([*rows, dispatch(ROOT, 2100)], results=results)

    def test_selection_resources_and_incomplete_traces(self):
        def node(platform, kind='model'):
            return {'resource_type': kind, 'config': {'meta': {'platform': platform}}}
        manifest = {'metadata': {'invocation_id': TRACE},
                    'nodes': {ROOT: node({'cpu': 3, 'memory': '4Gi', 'disk': '2Gi'}),
                              CHILD: node({'cpu': 3, 'group': 'batch'}),
                              'model.project.excluded': node({'cpu': 7})},
                    'unit_tests': {GATE: node({'pool': 'shared'}, 'unit_test')}}
        rows = [plan(), dispatch(ROOT, 2000), plan('b' * 32)]
        with self.assertRaisesRegex(ValueError, 'select a trace'):
            observe(rows)
        report = observe(rows, trace=TRACE, manifest=manifest)
        self.assertEqual({n for n, obs in report['nodes'].items() if obs['warm_candidate']}, {ROOT})
        self.assertEqual(report['nodes'][ROOT]['requested'], {'cpu': 3, 'memory': '4Gi', 'disk': '2Gi'})
        self.assertEqual(set(report['incomplete']), {ROOT, CHILD, GATE})
        manifest['metadata']['invocation_id'] = 'b' * 32
        with self.assertRaisesRegex(ValueError, 'different invocation'):
            observe(rows, trace=TRACE, manifest=manifest)

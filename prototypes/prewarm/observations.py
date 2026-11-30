"""Join a dbt task graph and worker dispatches to the same invocation's artifacts."""
import argparse
from graphlib import TopologicalSorter
import json
from pathlib import Path
import uuid


def execution_gates(tasks):
    indexed = {task['index']: task for task in tasks}
    if len(indexed) != len(tasks):
        raise ValueError('duplicate task index')
    parents = {index: task['prerequisites'] for index, task in indexed.items()}
    if any(parent not in indexed for prerequisites in parents.values() for parent in prerequisites):
        raise ValueError('missing prerequisite task')
    gates = {}
    preceding = {}
    for index in TopologicalSorter(parents).static_order():
        task = indexed[index]
        upstream = {node for parent in parents[index] for node in preceding[parent]}
        if task['type'] == 'run' and task['phase'] == 'run':
            node = task['work_node_id']
            if task['nodes'] != [node] or node in gates or node in upstream:
                raise ValueError(f'ambiguous execution task for {node}')
            gates[node] = sorted(upstream)
            preceding[index] = {node}
        else:
            preceding[index] = upstream
    return gates


def same_invocation(artifact, trace):
    if uuid.UUID(artifact['metadata']['invocation_id']).hex != trace:
        raise ValueError('artifact belongs to a different invocation')


def declaration(node):
    config = node['config']
    platform = (config.get('meta') or {}).get('platform') or {}
    resources = {key: platform[key] for key in ('cpu', 'memory', 'disk') if platform.get(key) is not None}
    candidate = (node['resource_type'] == 'model' and node.get('language', 'sql') == 'sql'
                 and config.get('materialized') != 'ephemeral'
                 and bool(resources) and platform.get('pool') is None and platform.get('group') is None)
    return {'warm_candidate': candidate, 'requested': resources}


def observe(records, *, trace=None, results=None, manifest=None):
    graphs = [r for r in records if r.get('attributes', {}).get('result_type') == 'task_graph']
    traces = {r['trace_id'] for r in graphs}
    if trace is None:
        if not traces:
            raise ValueError('no task graph found, record the invocation with --show taskgraph')
        if len(traces) != 1:
            raise ValueError('multiple task graph invocations, select a trace ID')
        trace = traces.pop()
    else:
        trace = uuid.UUID(trace).hex
    plans = {(int(r['time_unix_nano']), r['attributes']['content']) for r in graphs if r['trace_id'] == trace}
    if len(plans) != 1:
        raise ValueError('expected one distinct plan for the invocation')
    announced, content = plans.pop()
    gates = execution_gates(json.loads(content)['tasks'])
    nodes = {node: {'parents': parents, 'dispatch_ms': None, 'worker_complete_ms': None, 'run_span_end_ms': None, 'verdict': None}
             for node, parents in gates.items()}
    for row in records:
        if row.get('trace_id') != trace:
            continue
        attrs = row.get('attributes') or {}
        if attrs.get('result_type') == 'task_dispatch':
            node, key, at = attrs['content'], 'dispatch_ms', int(row['time_unix_nano'])
        elif attrs.get('result_type') == 'task_worker_complete':
            node, key, at = attrs['content'], 'worker_complete_ms', int(row['time_unix_nano'])
        elif (row.get('record_type') == 'SpanEnd' and row.get('event_type', '').endswith('.NodeEvaluated')
              and attrs.get('phase') == 'EXECUTION_PHASE_RUN'):
            node, key, at = attrs['unique_id'], 'run_span_end_ms', int(row['end_time_unix_nano'])
        else:
            continue
        if node not in nodes or at < announced:
            raise ValueError(f'{node}: observation outside the selected plan')
        elapsed = (at - announced) / 1_000_000
        previous = nodes[node][key]
        if previous is not None and previous != elapsed:
            raise ValueError(f'{node}: conflicting {key} observations')
        nodes[node][key] = elapsed
    if manifest is not None:
        same_invocation(manifest, trace)
        resources = {**manifest['nodes'], **manifest.get('unit_tests', {})}
        for node, observation in nodes.items():
            observation.update(declaration(resources[node]))
    if results is not None:
        same_invocation(results, trace)
        for result in results['results']:
            node = result['unique_id']
            if node in nodes:
                if nodes[node]['verdict'] is not None:
                    raise ValueError(f'{node}: duplicate final verdict')
                nodes[node]['verdict'] = result['status']
    incomplete = {}
    for node, observation in nodes.items():
        start, end, verdict = (observation[key] for key in ('dispatch_ms', 'run_span_end_ms', 'verdict'))
        if start is not None and end is not None and end < start:
            raise ValueError(f'{node}: execution span ended before dispatch')
        completed = observation['worker_complete_ms']
        if completed is not None and (start is None or completed < start or (end is not None and completed > end)):
            raise ValueError(f'{node}: worker completion outside its dispatched run')
        gaps = []
        if verdict is None:
            gaps.append('final verdict unavailable')
        if end is None:
            gaps.append('run span end unavailable')
        if verdict in ('skip', 'skipped') and start is not None:
            gaps.append('skipped node had a dispatch')
        elif verdict is not None and verdict not in ('skip', 'skipped') and start is None:
            gaps.append('dispatch unavailable')
        if gaps:
            incomplete[node] = gaps
    return {'invocation': trace, 'announced_unix_nano': announced, 'nodes': nodes, 'incomplete': incomplete}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('otel', type=Path)
    parser.add_argument('--trace', help='select an invocation from a combined OpenTelemetry file')
    parser.add_argument('--results', type=Path, help='run_results.json from the same invocation')
    parser.add_argument('--manifest', type=Path, help='manifest.json from the same invocation')
    args = parser.parse_args()
    with args.otel.open() as stream:
        events = [json.loads(line) for line in stream if line.strip()]
    report = observe(events, trace=args.trace,
                     results=json.loads(args.results.read_text()) if args.results else None,
                     manifest=json.loads(args.manifest.read_text()) if args.manifest else None)
    print(json.dumps(report, indent=2, allow_nan=False))

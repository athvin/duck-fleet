"""Convert the planned Kind capture to a fixed-dispatch input for replay.py."""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path

from replay import ScheduleConflict, validate


def read(directory, filename):
    return json.loads((directory / filename).read_text())


def trace_run(case, capacity, reverse):
    schedule = case['schedule']
    if case['state'] != 'complete' or schedule['incomplete']:
        raise ValueError('each replay input requires a complete, output-verified invocation')
    announced = datetime.fromtimestamp(schedule['announced_unix_nano'] / 1e9, timezone.utc)
    if capacity['ready'] is not True or datetime.fromisoformat(capacity['observed_at'].replace('Z', '+00:00')) > announced:
        raise ValueError('the Kind node must have been observed ready before announcement')
    started = {}
    for row in case['compute_history']:
        if row['scheduled'] is not None:
            node = row['model']
            if node in started:
                raise ValueError(f'{node}: multiple pod lifetimes')
            started[node] = row
    nodes, events = {}, []
    for node in sorted(schedule['nodes'], reverse=reverse):
        measured = schedule['nodes'][node]
        spec = nodes[node] = {'parents': measured['parents']}
        verdict = measured['verdict']
        end = measured['run_span_end_ms'] / 1000
        if measured['warm_candidate']:
            # These two fixtures only select this shape. The gateway defaults omitted disk to 2 GiB.
            resources = {'disk': '2Gi', **measured['requested']}
            if resources != {'cpu': 1, 'memory': '2Gi', 'disk': '2Gi'}:
                raise ValueError(f'{node}: unsupported declared shape {resources}')
            spec.update(shape='1 CPU / 2 GiB memory / 2 GiB disk', cpu=1)
        if verdict in ('skip', 'skipped'):
            if measured['dispatch_ms'] is not None:
                raise ValueError(f'{node}: skipped node dispatched')
            events.append({'at': end, 'node': node, 'event': 'skip'})
            continue
        if verdict not in ('success', 'pass', 'error', 'fail'):
            raise ValueError(f'{node}: unsupported dbt verdict {verdict}')
        start = {'at': measured['dispatch_ms'] / 1000, 'node': node, 'event': 'start'}
        if measured['warm_candidate']:
            row = started.pop(node, None)
            if row is None:
                raise ValueError(f'{node}: missing started isolated worker')
            if (row['state'] != 'terminated' or not row['pod'] or not row['session'] or
                    tuple(int(row[k]) for k in ('cpu', 'memory_bytes', 'disk_bytes')) != (1, 2**31, 2**31)):
                raise ValueError(f'{node}: measured pod differs from the declared isolated shape')
            # Only scoring reads the observed startup and dispatch-to-request interval.
            start.update(startup=row['startup_seconds'], dispatch_to_request_ms=row['dispatch_to_request_ms'])
        events.append(start)
        if measured.get('worker_complete_ms') is not None:
            events.append({'at': measured['worker_complete_ms'] / 1000, 'node': node, 'event': 'worker_complete'})
        events.append({'at': end, 'node': node, 'event': 'finish',
                       'outcome': 'success' if verdict in ('success', 'pass') else verdict})
    if started:
        raise ValueError(f'unexpected started isolated workers for {sorted(started)}')
    # Preserve measured times. A completion frees its dbt thread for a simultaneous dispatch.
    event_order = {'worker_complete': 0, 'finish': 1, 'skip': 1, 'start': 2}
    events.sort(key=lambda event: (event['at'], event_order[event['event']], event['node']))
    run = {'id': schedule['invocation'], 'workload': case['project'], 'threads': case['threads'],
           'capacity': 'single Kind node ready before trial', 'announced_at': announced.isoformat(),
           'nodes': nodes, 'events': events}
    validate(run)
    return run


def convert(directory, reverse=False):
    # A combined capture also records pilot qualification builds. Those workloads
    # have their own references and are outside the registered replay cohorts.
    plan = [row for row in read(directory, 'plan.json') if row[0] != 'qualification']
    expected = [[cohort, project, threads] for cohort in ('training', 'evaluation')
                for project in ('retail', 'packages') for threads in (1, 4)]
    if plan != expected:
        raise ValueError('capture plan does not match the registered training and evaluation cohorts')
    result = {'speculative_cpu': 2, 'lease_seconds': 90, 'training': [], 'evaluation': [], 'rejected': [],
              'tie_order': 'reverse node ID' if reverse else 'node ID',
              'dbt_build': read(directory, 'dbt-build.json')}
    capacity = read(directory, 'node-before-trial.json')
    for cohort, project, threads in plan:
        case = read(directory, f'{cohort}-{project}-{threads}.json')
        if [case['cohort'], case['project'], case['threads']] != [cohort, project, threads]:
            raise ValueError('case metadata disagrees with the capture plan')
        try:
            result[cohort].append(trace_run(case, capacity, reverse))
        except ScheduleConflict as error:
            result['rejected'].append({'cohort': cohort, 'project': project, 'threads': threads,
                                       'id': case['schedule']['invocation'], 'reason': str(error)})
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path)
    parser.add_argument('--reverse', action='store_true', help='reverse node-ID tie order for sensitivity')
    args = parser.parse_args()
    print(json.dumps(convert(args.capture, args.reverse), indent=2, allow_nan=False))

"""Four balanced comparisons on fresh tables using the disposable reader gateway."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime
import os
import time
import uuid

from gateway_probe import Gateway, READERS, control, object_paths, query, request, session, traffic, wait_for_counts
from queue_cases import wait_state


OLD = (800000, 399850660889)
NEW = (900000, 449831323874)


def aggregate(client, sid, table, expected, worker):
    qid, rows = query(client, sid, f'SELECT count(*) AS n, sum(units) AS units FROM {table}')
    consumed = time.perf_counter()
    detail = request(client, 'GET', '/v1/queries/' + qid)
    if rows != [{'n': expected[0], 'units': expected[1]}] or detail['worker_id'] != worker or detail['session_id'] != sid:
        raise ValueError(f'{table}: unexpected rows, worker or session')
    queued, selected = (datetime.fromisoformat(detail[k].replace('Z', '+00:00'))
                        for k in ('queued_at', 'selected_at'))
    return consumed, {'worker': worker, 'session': sid, 'query': qid, 'count': expected[0],
                      'sum': expected[1], 'queue_ms': (selected - queued).total_seconds() * 1000}


def compare_arm(operator, reader, writer, schema, block, policy, report):
    a, b = READERS
    labels = {name: f'{schema}.{block}.{name}' if policy == 'hint' else None for name in ('sales', 'inventory')}
    tables = {name: f'{name}_{block}_{policy}' for name in labels}
    for table in tables.values():
        query(operator, writer, f'CREATE TABLE {schema}.{table} AS SELECT i AS id, '
              '(hash(i)%1000000)::BIGINT AS units FROM range(800000) AS src(i)')
    wait_for_counts(operator, {a: 0, b: 0})
    with session(reader, 'small-reader') as on_a:
        aggregate(reader, on_a, f'{schema}.{tables["inventory"]}', OLD, a)
        wait_for_counts(operator, {a: 1, b: 0})
        with session(reader, 'small-reader', labels['sales']) as on_b:
            aggregate(reader, on_b, f'{schema}.{tables["sales"]}', OLD, b)
    wait_for_counts(operator, {a: 0, b: 0})
    with session(reader, 'small-reader', labels['inventory']) as on_a:
        aggregate(reader, on_a, f'{schema}.{tables["inventory"]}', OLD, a)
    query(operator, writer, f'INSERT INTO {schema}.{tables["sales"]} SELECT i, (hash(i)%1000000)::BIGINT '
          'FROM range(800000,900000) AS src(i)')
    paths = {name: object_paths(operator, writer, schema, table) for name, table in tables.items()}
    started = time.perf_counter()
    for name in ('sales', 'inventory', 'sales', 'inventory'):
        wait_for_counts(operator, {a: 0, b: 0})
        before = traffic(paths[name])
        begin = time.perf_counter()
        with session(reader, 'small-reader', labels[name]) as sid:
            opened = time.perf_counter()
            expected = NEW if name == 'sales' else OLD
            worker = b if name == 'sales' and policy == 'hint' else a
            consumed, row = aggregate(reader, sid, f'{schema}.{tables[name]}', expected, worker)
        delta = traffic(paths[name]) - before
        report['scans'].append(dict(row, table=name, gets=delta['GET'], bytes=delta['bytes'],
                                    open_ms=1000*(opened-begin), open_to_result_ms=1000*(consumed-begin)))
    report['observation_wall_seconds'] = time.perf_counter() - started
    return f'{schema}.{tables["sales"]}', labels['sales']


def hold_for_placement(client, sid, qid):
    # The worker-status harness uses the same streaming aggregate. Bound its
    # execution even if the observer exits before its explicit cancellation.
    body = {'request_id': qid, 'sql': 'select sum(range % 7) from range(1000000000000)',
            'timeout_seconds': 20}
    try:
        with client.request('POST', f'/v1/sessions/{sid}/queries', body) as response:
            response.read()
    except RuntimeError:
        # The observer verifies this exact request's terminal status after cancellation.
        pass


def busy_and_restart(operator, reader, reader_token, table, label):
    a, b = READERS
    busy = Gateway(os.environ['DUCKFLEET_READERS_URL'], reader_token)
    try:
        wait_for_counts(operator, {a: 0, b: 0})
        with ExitStack() as stack:
            with session(reader, 'small-reader'):
                wait_for_counts(operator, {a: 1, b: 0})
                busy_sid = stack.enter_context(session(busy, 'small-reader', label))
            wait_for_counts(operator, {a: 0, b: 1})
            busy_query = str(uuid.uuid4())
            with ThreadPoolExecutor(max_workers=1) as executor:
                work = executor.submit(hold_for_placement, busy, busy_sid, busy_query)
                try:
                    wait_state(reader, busy_query, 'executing')
                    deadline = time.monotonic() + 10
                    while time.monotonic() < deadline:
                        workers = request(operator, 'GET', '/v1/workers')['workers']
                        if any(w.get('worker_id') == b and w.get('active_queries', 0) > 0 for w in workers):
                            break
                        if work.done():
                            raise ValueError('holder ended before reader published active pressure')
                        time.sleep(.1)
                    else:
                        raise ValueError('no active query was observed on the preferred reader')
                    with session(reader, 'small-reader', label) as other:
                        _, bypass = aggregate(reader, other, table, NEW, a)
                finally:
                    request(reader, 'POST', '/v1/requests/' + busy_query + '/cancel')
                work.result()
                final = wait_state(reader, busy_query, 'terminal')
                if final['status'] != 'canceled':
                    raise ValueError('holder ended before the fallback finished')
        # Record B as the last successful destination again before restarting it.
        with session(reader, 'small-reader'):
            wait_for_counts(operator, {a: 1, b: 0})
            with session(reader, 'small-reader', label) as sid:
                aggregate(reader, sid, table, NEW, b)
        old = wait_for_counts(operator, {a: 0, b: 0})
        control('restart')
        new = wait_for_counts(operator, {a: 0, b: 0}, old[b])
        with session(reader, 'small-reader', label) as sid:
            _, restarted = aggregate(reader, sid, table, NEW, a)
        return {'busy_query': busy_query, 'busy_worker': b, 'busy_terminal_status': final['status'], 'when_busy': bypass,
                'before_restart': old, 'after_restart': new, 'after_restart_open': restarted}
    finally:
        busy.http.close()


def run_pairs(operator, reader, reader_token, writer, schema, proof, save):
    arms = proof['hint_comparison'] = []
    for block in range(4):
        order = ('control', 'hint') if block % 2 == 0 else ('hint', 'control')
        for policy in order:
            arm = {'block': block, 'policy': policy, 'scans': []}
            arms.append(arm)
            save()
            try:
                table, label = compare_arm(operator, reader, writer, schema, block, policy, arm)
            finally:
                save()
            if policy == 'hint':
                last_treatment = table, label
    proof['reader_controls'] = busy_and_restart(operator, reader, reader_token, *last_treatment)
    save()

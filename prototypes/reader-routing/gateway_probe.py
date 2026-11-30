"""Measure object reads through fresh sessions on two disposable Compose readers."""
import argparse
from collections import Counter
from contextlib import ExitStack, contextmanager
from datetime import datetime
import json
import os
from pathlib import Path
import re
import sys
import time
from urllib.parse import unquote, urlsplit
import uuid

import pyarrow.ipc

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'docs/client-timing'))
from direct import Gateway

READERS = ('small-reader', 'small-reader-b')
ACCESS = re.compile(r'"(GET|HEAD) (\S+) HTTP/[\d.]+" (?:200|206|304) (\d+)')
GRANT = {'mode': 'persistent', 'pool': 'small-reader', 'cpu': 1,
         'memory_bytes': 2**30, 'disk_bytes': 2 * 2**30}


def request(client, method, path, body=None):
    with client.request(method, path, body) as response:
        return json.load(response)


def query(client, session, sql):
    query_id = str(uuid.uuid4())
    body = {'request_id': query_id, 'sql': sql, 'parameters': [], 'context': {}}
    with client.request('POST', f'/v1/sessions/{session}/queries', body) as response:
        result = pyarrow.ipc.open_stream(response.read()).read_all().to_pylist()
    return query_id, result


@contextmanager
def session(client, pool, workload=None):
    context = {'connection_name': 'reader-cache-trial'}
    if workload is not None:
        context['reader_workload'] = workload
    opened = request(client, 'POST', '/v1/sessions', {'compute': {'pool': pool}, 'context': context})
    sid = opened['session_id']
    try:
        expected = 'reader' if pool == 'small-reader' else 'writer'
        if opened['placement']['authority'] != expected:
            raise ValueError(f'{pool}: unexpected session authority')
        yield sid
    finally:
        client.close(sid)


def control(action):
    directory = Path(os.environ['DUCKFLEET_READER_CONTROL'])
    with (directory / 'request').open('w') as command:
        print(action, file=command)
    with (directory / 'reply').open() as reply:
        if reply.readline().strip() != 'ok':
            raise RuntimeError(f'disposable Compose {action} operation failed')
    return directory


def traffic(paths):
    logs = (control('traffic') / 'access.log').read_text()
    result = Counter()
    for method, target, size in ACCESS.findall(logs):
        if unquote(urlsplit(target).path) in paths:
            result[method] += 1
            if method == 'GET':
                result['bytes'] += int(size)
    return result


def object_paths(writer, sid, schema, table="sales"):
    _, files = query(writer, sid, f"SELECT data_file FROM ducklake_list_files('lake', '{table}', schema => '{schema}')")
    paths = set()
    for row in files:
        uri = urlsplit(row['data_file'])
        if uri.scheme != 's3' or not uri.netloc or not uri.path.endswith('.parquet'):
            raise ValueError('expected a Parquet object in the disposable DuckLake')
        paths.add('/' + uri.netloc + unquote(uri.path))
    if not paths:
        raise ValueError('fixture has no physical files')
    return paths


def wait_for_counts(operator, counts, previous_boot=None):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        fleet = request(operator, 'GET', '/v1/workers')
        members = {w['worker_id']: w for w in fleet['workers']
                   if w.get('worker_id') in READERS and w.get('ready') and not w.get('draining')}
        writer_ready = any(w.get('pool') == 'small' and w.get('ready') for w in fleet['workers'])
        if writer_ready and set(members) == set(READERS) and all(members[k].get('open_sessions') == v for k, v in counts.items()):
            boots = {k: (v.get('boot_id') or v.get('worker_boot_id')) for k, v in members.items()}
            if all(boots.values()) and (previous_boot is None or boots[READERS[1]] != previous_boot):
                return boots
        time.sleep(.3)
    raise RuntimeError(f'readers did not reach the expected open-session counts {counts}')


def exercise(output):
    operator = Gateway(os.environ['DUCKFLEET_READERS_URL'], os.environ['DUCKFLEET_TOKEN'])
    principal = 'reader-traffic-' + uuid.uuid4().hex[:16]
    schema = 'reader_traffic_' + uuid.uuid4().hex
    table = schema + '.sales'
    proof = {'state': 'started', 'scans': []}
    try:
        with ExitStack() as cleanup:
            key = request(operator, 'POST', '/v1/credentials', {'principal': principal, 'expires_seconds': 1800})
            def revoke():
                with operator.request('DELETE', '/v1/credentials/' + key['credential_id']) as response:
                    response.read()
            cleanup.callback(revoke)
            policy = {'roles': ['viewer'], 'permissions': [], 'disabled': False, 'compute': [GRANT]}
            with operator.request('PUT', '/v1/principals/' + principal + '/policy', policy) as response:
                response.read()
            reader = Gateway(os.environ['DUCKFLEET_READERS_URL'], key['token'])
            cleanup.callback(reader.http.close)
            boots = wait_for_counts(operator, dict.fromkeys(READERS, 0))
            writer = cleanup.enter_context(session(operator, 'small'))
            query(operator, writer, f'CREATE SCHEMA {schema}')
            cleanup.callback(query, operator, writer, f'DROP SCHEMA {schema} CASCADE')
            query(operator, writer, f'CREATE TABLE {table} AS SELECT i AS id, (hash(i)%1000000)::BIGINT AS units '
                                    'FROM range(800000) AS src(i)')
            old, new = (800000, 399850660889), (900000, 449831323874)
            paths = object_paths(operator, writer, schema)
            proof['initial_boot_ids'] = boots

            def scan(sid, label, expected_worker, expected):
                before = traffic(paths)
                began = time.perf_counter()
                qid, rows = query(reader, sid, f'SELECT count(*) AS n, sum(units) AS units FROM {table}')
                elapsed = (time.perf_counter() - began) * 1000
                delta = traffic(paths) - before
                detail = request(reader, 'GET', '/v1/queries/' + qid)
                if (rows != [{'n': expected[0], 'units': expected[1]}] or detail['worker_id'] != expected_worker or
                        detail.get('session_id') != sid):
                    raise ValueError(f'{label}: worker, session or snapshot result differed')
                queued, selected = (datetime.fromisoformat(detail[k].replace('Z', '+00:00'))
                                    for k in ('queued_at', 'selected_at'))
                proof['scans'].append({'label': label, 'worker': expected_worker, 'session': sid, 'query': qid,
                                       'rows': expected[0], 'sum': expected[1], 'gets': delta['GET'],
                                       'heads': delta['HEAD'], 'bytes': delta['bytes'], 'query_ms': elapsed,
                                       'queue_ms': (selected - queued).total_seconds() * 1000})
                output.write_text(json.dumps(proof, indent=2) + '\n')

            a, b = READERS
            with session(reader, 'small-reader') as prime:
                scan(prime, 'cold first reader', a, old)
            wait_for_counts(operator, {a: 0, b: 0})
            with session(reader, 'small-reader') as active:
                scan(active, 'new session on warm reader', a, old)
                query(reader, active, 'BEGIN')
                scan(active, 'pin original snapshot', a, old)
                wait_for_counts(operator, {a: 1, b: 0})
                with session(reader, 'small-reader') as other:
                    scan(other, 'cold second reader', b, old)
                query(operator, writer, f'INSERT INTO {table} SELECT i, (hash(i)%1000000)::BIGINT '
                                        'FROM range(800000,900000) AS src(i)')
                paths = object_paths(operator, writer, schema)
                scan(active, 'pinned snapshot after commit', a, old)
                wait_for_counts(operator, {a: 1, b: 0})
                with session(reader, 'small-reader') as other:
                    scan(other, 'second reader sees commit', b, new)
                query(reader, active, 'COMMIT')
                scan(active, 'first reader sees commit', a, new)
            wait_for_counts(operator, {a: 0, b: 0})
            with session(reader, 'small-reader') as hold:
                scan(hold, 'new session sees current snapshot', a, new)
                wait_for_counts(operator, {a: 1, b: 0})
                control('restart')
                proof['final_boot_ids'] = wait_for_counts(operator, {a: 1, b: 0}, boots[b])
                with session(reader, 'small-reader') as restarted:
                    scan(restarted, 'new session on restarted second reader', b, new)
            wait_for_counts(operator, {a: 0, b: 0})
            if proof['scans'][0]['gets'] < 1 or proof['scans'][0]['bytes'] < 1:
                raise ValueError('the origin did not observe the initial file scan')
            if os.environ.get('DUCKFLEET_TRIAL_READER_HINTS') == 'true':
                study = os.environ.get('DUCKFLEET_READER_STUDY', 'placement')
                def save():
                    output.write_text(json.dumps(proof, indent=2) + '\n')
                if study in ('placement', 'both'):
                    from hint_pairs import run_pairs
                    run_pairs(operator, reader, key['token'], writer, schema, proof, save)
                if study in ('interference', 'both'):
                    from interference import run
                    run(operator, reader, writer, schema, proof, save)
        proof['state'] = 'complete'
        output.write_text(json.dumps(proof, indent=2) + '\n')
    finally:
        operator.http.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('output', type=Path)
    args = parser.parse_args()
    exercise(args.output)

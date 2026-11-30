"""Race a durable withdrawal or dispatch against an already healthy isolated worker in Kind."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from threading import Barrier
import time
from uuid import UUID, uuid4

from kubernetes import client, config
import psycopg

import claim_store as store
from dispatch_gate import CONTEXT, NAMESPACE, QUERY_FIELDS, dispatch, open_child, ready_container, scoped, terminal
from session_handoff import Gateway, history, require, sql


def now():
    return datetime.now(timezone.utc)


def transition(action, *args, **kwargs):
    # Each actor commits independently, including a caller recovering after a lost response.
    with psycopg.connect() as db:
        return action(db, *args, **kwargs)


def resolve(api, operator, url, directory, withdraw):
    key, first, second = uuid4(), uuid4(), uuid4()
    principal = 'fence-' + key.hex[:12]
    scope = store.Scope(NAMESPACE, principal, str(uuid4()), 'model.gated_child', str(uuid4()), 1, 2**31, 2**31, 'analyst')
    since = now() - timedelta(seconds=2)
    shape = {'mode': 'isolated', 'pool': None, 'cpu': scope.cpu, 'memory_bytes': scope.memory_bytes,
             'disk_bytes': scope.disk_bytes}
    case = 'cancel-first' if withdraw else 'dispatch-recovery'
    with ExitStack() as cleanup:
        token, _ = scoped(cleanup, operator, 'fence', shape, principal=principal)
        opener = Gateway(url, token)
        cleanup.callback(opener.http.close)
        with psycopg.connect() as db:
            db.execute('INSERT INTO warm_authority VALUES (%s,%s,%s,%s,%s,%s)',
                       (scope.namespace, scope.principal, scope.authority, scope.cpu, scope.memory_bytes, scope.disk_bytes))
            require(store.prepare(db, key, scope, now()) and store.begin_create(db, key, now()), 'missing reservation')
        with ThreadPoolExecutor(max_workers=3) as pool:
            pending = pool.submit(open_child, opener, scope.invocation)
            allocation, uid = ready_container(operator, scope.invocation, since)
            pod = allocation['pod_name']
            require(not pending.done() and allocation['session_id'] is None, 'physical preparation opened a session')
            require(not history(operator, 'query_history', QUERY_FIELDS, 'accepted_at', scope.invocation, since),
                    'physical preparation ran SQL')
            require(transition(store.observe_pod, key, UUID(uid), True, now()), 'failed to record healthy worker')
            record = {'case': case, 'invocation': scope.invocation, 'reservation': str(key), 'uid': uid,
                      'pod': pod, 'pre_dispatch_history': allocation}
            start = time.monotonic()
            if withdraw:
                require(transition(store.withdraw, key, now(), 'invocation_cancelled'), 'could not withdraw interest')
                require(not transition(store.prepare, key, scope, now()), 'late plan resurrected a cancelled attempt')
            # A fresh process can map a claim to the physical gate only after the transaction commits.
            barrier = Barrier(2, timeout=10)

            def competing_claim(dispatch_id):
                barrier.wait()
                return transition(store.claim, key, scope, dispatch_id, now())

            contenders = (first, second)
            racing = [pool.submit(competing_claim, candidate) for candidate in contenders]
            claims = [future.result(timeout=15) for future in racing]
            record['racing_claims'] = claims
            if withdraw:
                require(claims == ['refused', 'refused'], 'late dispatch ignored the committed withdrawal')
                api.delete_namespaced_pod(pod, NAMESPACE, body=client.V1DeleteOptions(
                    grace_period_seconds=0, preconditions=client.V1Preconditions(uid=uid)))
            else:
                require(sorted(claims) == ['ready', 'refused'], 'expected one winning dispatch')
                winner = contenders[claims.index('ready')]
                require(not transition(store.withdraw, key, now(), 'late_withdrawal'), 'a late withdrawal displaced the owner')
                require(transition(store.claim, key, scope, winner, now()) == 'ready', 'winner could not recover after commit')
                dispatch(pod, uid)
            status, response = pending.result(timeout=65)
        record['open_http'] = status
        if withdraw:
            require(status >= 400 and not response.get('session_id'), 'withdrawn worker returned a user session')
            expected_session, count = None, 0
        else:
            require(status in (200, 201) and response['placement']['worker_id'] == pod, 'winner did not obtain its worker')
            expected_session, count = response['session_id'], 1
            try:
                require(sql(opener, expected_session, 'SELECT 42::bigint AS answer') == [{'answer': 42}], 'wrong SQL result')
            finally:
                opener.close(expected_session)
            require(transition(store.end_dispatch, key, winner, now(), 'completed'), 'winning dispatch could not retire')
        ended = terminal(operator, scope.invocation, since)
        require(ended['session_id'] == expected_session and ended['pod_name'] == pod, 'history diverged from the claim')
        queries = history(operator, 'query_history', QUERY_FIELDS, 'accepted_at', scope.invocation, since)
        require(len(queries) == count and all(q['status'] == 'succeeded' and q['session_id'] == expected_session
                for q in queries), 'SQL crossed the dispatch or session boundary')
        deadline = time.monotonic() + 15
        while api.list_namespaced_pod(NAMESPACE, field_selector='metadata.name=' + pod).items:
            if time.monotonic() >= deadline:
                raise RuntimeError('physical pod remained after terminal history')
            time.sleep(0.2)
        require(transition(store.confirm_removed, key, now(), absent=True), 'owner never released physical hold')
        record.update(terminal_history=ended, model_statements=count, remaining_pods=0,
                      terminal_observed_seconds=round(time.monotonic() - start, 3))
        (directory / ('fenced-' + case + '.json')).write_text(json.dumps(record, indent=2) + '\n')


if __name__ == '__main__':
    config.load_kube_config(context=CONTEXT, config_file=os.environ['KUBECONFIG'])
    with psycopg.connect() as db:
        db.execute(store.SCHEMA)
    observer = Gateway(os.environ['DUCKFLEET_URL'], os.environ.pop('DUCKFLEET_TOKEN'))
    try:
        for withdraw in (True, False):
            resolve(client.CoreV1Api(), observer, os.environ['DUCKFLEET_URL'], Path(sys.argv[1]), withdraw)
    finally:
        observer.http.close()

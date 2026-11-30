"""Observe durable cancellation, early and competing claims, and actual lease expiry on isolated workers."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sys
from threading import Barrier
import time
from uuid import UUID, uuid4

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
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


def resolve(api, operator, url, directory, case):
    key, first, second = uuid4(), uuid4(), uuid4()
    principal = 'fence-' + key.hex[:12]
    scope = store.Scope(NAMESPACE, principal, str(uuid4()), 'model.gated_child', str(uuid4()), 1, 2**31, 2**31, 'analyst')
    since = now() - timedelta(seconds=2)
    shape = {'mode': 'isolated', 'pool': None, 'cpu': scope.cpu, 'memory_bytes': scope.memory_bytes,
             'disk_bytes': scope.disk_bytes}
    must_refuse = case in ('cancel-first', 'lease-expiry')
    with ExitStack() as cleanup:
        token, _ = scoped(cleanup, operator, 'fence', shape, principal=principal)
        opener = Gateway(url, token)
        cleanup.callback(opener.http.close)
        with psycopg.connect() as db:
            db.execute('INSERT INTO warm_authority VALUES (%s,%s,%s,%s,%s,%s)',
                       (scope.namespace, scope.principal, scope.authority, scope.cpu, scope.memory_bytes, scope.disk_bytes))
            started_reservation = now()
            require(store.prepare(db, key, scope, started_reservation) and store.begin_create(db, key, now()), 'missing reservation')
        with ThreadPoolExecutor(max_workers=3) as pool:
            if case == 'early-claim':
                # The create owner has committed. The physical Pod does not yet exist.
                require(transition(store.claim, key, scope, first, now()) == 'waiting', 'early dispatch lost its reservation')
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
            mismatches = [replace(scope, invocation=str(uuid4())), replace(scope, principal=principal + '-other'),
                          replace(scope, cpu=2), replace(scope, authority='writer')]
            for untrusted in mismatches:
                require(transition(store.claim, key, untrusted, uuid4(), now()) == 'refused', 'incompatible claim succeeded')
            record['incompatible_refusals'] = len(mismatches)
            if case == 'cancel-first':
                require(transition(store.withdraw, key, now(), 'invocation_cancelled'), 'could not withdraw interest')
            if case == 'lease-expiry':
                expiry = started_reservation + store.LEASE
                time.sleep(max(0.0, (expiry - now()).total_seconds()))
                require(not pending.done(), 'normal open timed out before the speculative lease')
                require(transition(store.expire, now()) == [(key,)], 'expired lease did not fence this worker')
                operator.http.close()  # Reconnect the idle observer after the real lease interval.
                record['lease_seconds'] = store.LEASE.total_seconds()
                record['observed_expiry_age_seconds'] = (now() - started_reservation).total_seconds()
            if must_refuse:
                require(not transition(store.prepare, key, scope, now()), 'late plan resurrected a fenced attempt')
            # A fresh process can map a claim to the physical gate only after the transaction commits.
            barrier = Barrier(2, timeout=10)

            def competing_claim(dispatch_id):
                barrier.wait()
                return transition(store.claim, key, scope, dispatch_id, now())

            contenders = (first, second)
            racing = [pool.submit(competing_claim, candidate) for candidate in contenders]
            claims = [future.result(timeout=15) for future in racing]
            record['racing_claims'] = claims
            if must_refuse:
                require(claims == ['refused', 'refused'], 'late dispatch ignored the committed withdrawal')
                if case == 'cancel-first':
                    # The API must reject a stale cleanup command. Only the persisted
                    # owner for this exact UID can then issue the legitimate retry.
                    try:
                        api.delete_namespaced_pod(pod, NAMESPACE, body=client.V1DeleteOptions(
                            grace_period_seconds=0, preconditions=client.V1Preconditions(uid=str(uuid4()))))
                    except ApiException as error:
                        require(error.status == 409, 'unexpected status for the stale delete')
                        record['rejected_delete_http'] = error.status
                    else:
                        raise RuntimeError('Kubernetes accepted a stale physical identity')
                    observed = api.read_namespaced_pod(pod, NAMESPACE)
                    with psycopg.connect() as db:
                        stored_uid, held = db.execute('SELECT pod_uid, removed_at IS NULL FROM warm_reservation WHERE id=%s',
                                                      (key,)).fetchone()
                        require(held and str(stored_uid) == observed.metadata.uid == uid
                                and not observed.metadata.deletion_timestamp,
                                'rejected cleanup lost the hold or changed physical ownership')
                        require(not store.confirm_removed(db, key, now(), absent=False), 'released after rejected delete')
                    record['held_after_rejected_delete'] = True
                api.delete_namespaced_pod(pod, NAMESPACE, body=client.V1DeleteOptions(
                    grace_period_seconds=0, preconditions=client.V1Preconditions(uid=uid)))
            else:
                require(sorted(claims) == ['ready', 'refused'], 'expected one winning dispatch')
                winner = contenders[claims.index('ready')]
                if case == 'early-claim':
                    require(winner == first, 'an arriving competitor replaced the early owner')
                require(not transition(store.withdraw, key, now(), 'late_withdrawal'), 'a late withdrawal displaced the owner')
                require(transition(store.claim, key, scope, winner, now()) == 'ready', 'winner could not recover after commit')
                dispatch(pod, uid)
            status, response = pending.result(timeout=65)
        record['open_http'] = status
        if must_refuse:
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
        require(not transition(store.confirm_removed, key, now(), absent=True), 'capacity was released twice')
        record.update(terminal_history=ended, model_statements=count, remaining_pods=0,
                      terminal_observed_seconds=round(time.monotonic() - start, 3))
        record['reconciled_seconds_from_reservation'] = (now() - started_reservation).total_seconds()
        require(record['reconciled_seconds_from_reservation'] <= 120, 'fixture exceeded the 120-second reconciliation bound')
        (directory / ('fenced-' + case + '.json')).write_text(json.dumps(record, indent=2) + '\n')
        return record


if __name__ == '__main__':
    config.load_kube_config(context=CONTEXT, config_file=os.environ['KUBECONFIG'])
    with psycopg.connect() as db:
        db.execute(store.SCHEMA)
    observer = Gateway(os.environ['DUCKFLEET_URL'], os.environ.pop('DUCKFLEET_TOKEN'))
    try:
        directory = Path(sys.argv[1])
        cases = [resolve(client.CoreV1Api(), observer, os.environ['DUCKFLEET_URL'], directory, case)
                 for case in ('cancel-first', 'dispatch-recovery', 'early-claim', 'lease-expiry')]
        with psycopg.connect() as db:
            total, live = db.execute('SELECT count(*), count(*) FILTER (WHERE removed_at IS NULL) FROM warm_reservation').fetchone()
        claimed = [c['terminal_history']['session_id'] for c in cases if c['terminal_history']['session_id']]
        require(total == 4 and live == 0 and len(set(claimed)) == len(claimed) == 2, 'reservations or sessions did not reconcile')
        summary = {'reservations': total, 'remaining_holds': live, 'distinct_workers': len({c['uid'] for c in cases}),
                   'distinct_model_sessions': len(claimed), 'accepted_statements': sum(c['model_statements'] for c in cases),
                   'remaining_workers': sum(c['remaining_pods'] for c in cases), 'results': [c['case'] for c in cases]}
        require(summary['distinct_workers'] == 4 and summary['accepted_statements'] == 2, 'worker or SQL identities diverged')
        (directory / 'fenced-summary.json').write_text(json.dumps(summary, indent=2) + '\n')
    finally:
        observer.http.close()

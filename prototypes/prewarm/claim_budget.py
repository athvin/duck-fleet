"""Bound outstanding reservations in the disposable PostgreSQL prewarming experiment."""
from dataclasses import asdict, dataclass

from psycopg.types.json import Jsonb

import claim_store as store


SCHEMA = """
CREATE TABLE warm_budget (
    namespace text PRIMARY KEY,
    max_workers integer NOT NULL CHECK (max_workers > 0),
    max_cpu integer NOT NULL CHECK (max_cpu > 0),
    max_memory bigint NOT NULL CHECK (max_memory > 0),
    invocation_workers integer NOT NULL CHECK (invocation_workers > 0),
    invocation_cpu integer NOT NULL CHECK (invocation_cpu > 0),
    invocation_memory bigint NOT NULL CHECK (invocation_memory > 0)
);
"""


@dataclass(frozen=True)
class Limits:
    workers: int
    cpu: int
    memory: int


def usage(db, namespace, principal=None, invocation=None):
    row = db.execute("""SELECT count(*),coalesce(sum((scope->>'cpu')::int),0),
                               coalesce(sum((scope->>'memory_bytes')::bigint),0)
                        FROM warm_reservation WHERE scope->>'namespace'=%s AND removed_at IS NULL
                        AND (%s::text IS NULL OR (scope->>'principal'=%s AND scope->>'invocation'=%s))""",
                     (namespace, principal, principal, invocation)).fetchone()
    return Limits(*map(int, row))


def fits(used, cap, scope):
    return (used.workers + 1 <= cap.workers and used.cpu + scope.cpu <= cap.cpu
            and used.memory + scope.memory_bytes <= cap.memory)


def prepare(db, key, scope, now):
    if min(scope.cpu, scope.memory_bytes, scope.disk_bytes) <= 0 or not store.authorized(db, scope):
        return "refused"
    # One deployment's policy row orders admissions across different gateways,
    # principals and invocations. Reconciliation releases only confirmed holds.
    row = db.execute("""SELECT max_workers,max_cpu,max_memory,invocation_workers,invocation_cpu,invocation_memory
                        FROM warm_budget WHERE namespace=%s FOR UPDATE""", (scope.namespace,)).fetchone()
    if row is None:
        return "no_policy"
    old = db.execute("""SELECT scope=%s AND fenced_at IS NULL AND expires_at>%s FROM warm_reservation
                        WHERE id=%s""", (Jsonb(asdict(scope)), now, key)).fetchone()
    if old is not None:
        return "already_reserved" if old[0] else "refused"
    if not fits(usage(db, scope.namespace, scope.principal, scope.invocation), Limits(*row[3:]), scope):
        return "invocation_limit"
    if not fits(usage(db, scope.namespace), Limits(*row[:3]), scope):
        return "deployment_limit"
    return "reserved" if store.prepare(db, key, scope, now) else "refused"

"""Disposable PostgreSQL experiment for the ownership of an unclaimed warm worker.

Each operation runs in its caller's transaction. The fixture supplies a clock
and validates the caller scope before changing the row. No DuckFleet schema or
HTTP endpoint uses these tables.
"""
from dataclasses import asdict, dataclass
from datetime import timedelta

from psycopg.types.json import Jsonb


LEASE = timedelta(seconds=90)
CREATE_GRACE = timedelta(seconds=15)


@dataclass(frozen=True)
class Scope:
    namespace: str
    principal: str
    invocation: str
    model: str
    attempt: str
    cpu: int
    memory_bytes: int
    disk_bytes: int
    authority: str


SCHEMA = """
CREATE TABLE warm_authority (
    namespace text NOT NULL, principal text NOT NULL, authority text NOT NULL,
    cpu integer NOT NULL, memory_bytes bigint NOT NULL, disk_bytes bigint NOT NULL,
    PRIMARY KEY (namespace, principal, authority)
);
CREATE TABLE warm_reservation (
    id uuid PRIMARY KEY, scope jsonb NOT NULL, expires_at timestamptz NOT NULL,
    create_until timestamptz, pod_uid uuid, ready_at timestamptz,
    dispatch_id uuid UNIQUE, admitted_at timestamptz, fenced_at timestamptz, reason text, removed_at timestamptz,
    CHECK ((fenced_at IS NULL) = (reason IS NULL)),
    CHECK (removed_at IS NULL OR fenced_at IS NOT NULL),
    CHECK (ready_at IS NULL OR pod_uid IS NOT NULL),
    CHECK (admitted_at IS NULL OR (ready_at IS NOT NULL AND dispatch_id IS NOT NULL))
);
CREATE UNIQUE INDEX warm_attempt ON warm_reservation
    ((scope->>'namespace'), (scope->>'principal'), (scope->>'invocation'), (scope->>'model'), (scope->>'attempt'));
"""


def authorized(db, scope):
    # Fixture policies mirror the three size ceilings and execution authority.
    # Lock the policy row through claim so concurrent withdrawal has an order.
    return db.execute("""
        SELECT 1 FROM warm_authority WHERE namespace=%s AND principal=%s AND authority=%s
        AND cpu >= %s AND memory_bytes >= %s AND disk_bytes >= %s FOR SHARE
        """, (scope.namespace, scope.principal, scope.authority, scope.cpu, scope.memory_bytes,
              scope.disk_bytes)).fetchone() is not None


def prepare(db, reservation, scope, now):
    if not authorized(db, scope):
        return False
    saved = Jsonb(asdict(scope))
    db.execute("""INSERT INTO warm_reservation (id,scope,expires_at)
                  VALUES (%s,%s,%s) ON CONFLICT DO NOTHING""", (reservation, saved, now + LEASE))
    return db.execute("""SELECT 1 FROM warm_reservation WHERE id=%s AND scope=%s
                         AND expires_at>%s AND fenced_at IS NULL FOR UPDATE""",
                      (reservation, saved, now)).fetchone() is not None


def begin_create(db, reservation, now):
    # Only this winner may send CREATE. The backend pod name is derived from id.
    # A restarted client observes the object by name before issuing cleanup.
    return db.execute("""UPDATE warm_reservation SET create_until=%s WHERE id=%s
                         AND create_until IS NULL AND pod_uid IS NULL AND fenced_at IS NULL
                         AND expires_at>%s RETURNING id""",
                      (now + CREATE_GRACE, reservation, now)).fetchone() is not None


def observe_pod(db, reservation, pod_uid, ready, now):
    return db.execute("""UPDATE warm_reservation SET pod_uid=%s,
                         ready_at=CASE WHEN %s THEN coalesce(ready_at,%s) ELSE ready_at END
                         WHERE id=%s AND create_until IS NOT NULL AND removed_at IS NULL
                         AND (pod_uid IS NULL OR pod_uid=%s) RETURNING id""",
                      (pod_uid, ready, now, reservation, pod_uid)).fetchone() is not None


def claim(db, reservation, scope, dispatch, now):
    if not authorized(db, scope):
        return "refused"
    db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", (str(dispatch),))
    other = db.execute("SELECT id FROM warm_reservation WHERE dispatch_id=%s", (dispatch,)).fetchone()
    if other and other[0] != reservation:
        return "refused"
    row = db.execute("""SELECT dispatch_id,ready_at,expires_at,admitted_at FROM warm_reservation
                        WHERE id=%s AND scope=%s AND fenced_at IS NULL FOR UPDATE""",
                     (reservation, Jsonb(asdict(scope)))).fetchone()
    if not row or (row[0] is not None and row[0] != dispatch):
        return "refused"
    # A live, ready claim owns the pod until the actual session closes.
    # Pending claims, including retries from a lost client, still have a deadline.
    if row[2] <= now and not (row[0] == dispatch and row[3] is not None):
        return "refused"
    db.execute("""UPDATE warm_reservation SET dispatch_id=%s,
                  admitted_at=CASE WHEN ready_at IS NOT NULL THEN coalesce(admitted_at,%s) END
                  WHERE id=%s""", (dispatch, now, reservation))
    return "ready" if row[1] is not None else "waiting"


def withdraw(db, reservation, now, reason):
    # A speculative withdrawal cannot retire a pod already committed to dispatch.
    return db.execute("""UPDATE warm_reservation SET fenced_at=%s,reason=%s
                         WHERE id=%s AND fenced_at IS NULL AND dispatch_id IS NULL RETURNING id""",
                      (now, reason, reservation)).fetchone() is not None


def expire(db, now):
    return db.execute("""UPDATE warm_reservation SET fenced_at=%s,reason='expired'
                         WHERE expires_at<=%s AND fenced_at IS NULL
                         AND admitted_at IS NULL RETURNING id""", (now, now)).fetchall()


def end_dispatch(db, reservation, dispatch, now, reason):
    return db.execute("""UPDATE warm_reservation SET fenced_at=%s,reason=%s
                         WHERE id=%s AND dispatch_id=%s AND fenced_at IS NULL RETURNING id""",
                      (now, reason, reservation, dispatch)).fetchone() is not None


def confirm_removed(db, reservation, now, *, absent):
    # A failed delete, timeout, forbidden GET or a live pod supplies no absence
    # confirmation. An ambiguous CREATE must first finish its observation window.
    if not absent:
        return False
    return db.execute("""UPDATE warm_reservation SET removed_at=%s
                         WHERE id=%s AND removed_at IS NULL AND fenced_at IS NOT NULL
                         AND (create_until IS NULL OR create_until<=%s OR pod_uid IS NOT NULL)
                         RETURNING id""", (now, reservation, now)).fetchone() is not None

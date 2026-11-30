"""Run the ownership races in an isolated schema on a disposable PostgreSQL database."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timezone
import json
from pathlib import Path
from threading import Barrier
from uuid import uuid4

import psycopg
from psycopg import sql

import claim_store as store


def require(condition, explanation):
    if not condition:
        raise RuntimeError(explanation)


def trial(connect):
    base = datetime(2026, 1, 1, tzinfo=timezone.utc)
    principal = "trial-analyst"
    scope = store.Scope("fixture", principal, str(uuid4()), "model.child", str(uuid4()),
                        1, 2**31, 2**31, "reader")
    counts = {"duplicate_claim_races": 0, "withdrawal_races": 0, "withdrawal_wins": 0,
              "dispatch_wins": 0, "incompatible_refusals": 0, "confirmed_removals": 0}

    def call(f, *args, **kwargs):
        with connect() as db:
            return f(db, *args, **kwargs)

    def race(first, second):
        barrier = Barrier(2, timeout=10)
        def run(action):
            with connect() as db:
                barrier.wait()
                return action(db)
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(run, action) for action in (first, second)]
            return [f.result() for f in futures]

    def prepare():
        key = uuid4()
        local = replace(scope, attempt=str(uuid4()))
        require(call(store.prepare, key, local, base), "prepare failed")
        require(call(store.prepare, key, local, base), "prepare retry lost its binding")
        require(call(store.begin_create, key, base), "missing create owner")
        require(not call(store.begin_create, key, base), "duplicate create owner")
        return key, local

    def finish(key, now):
        require(not call(store.confirm_removed, key, now, absent=False), "unconfirmed deletion released capacity")
        require(call(store.confirm_removed, key, now, absent=True), "confirmed absence did not release capacity")
        require(not call(store.confirm_removed, key, now, absent=True), "capacity released twice")
        counts["confirmed_removals"] += 1

    with connect() as db:
        db.execute(store.SCHEMA)
        db.execute("INSERT INTO warm_authority VALUES (%s,%s,%s,1,%s,%s)",
                   (scope.namespace, principal, scope.authority, scope.memory_bytes, scope.disk_bytes))

    # Every call has its own connection. Dispatch and reconciliation must recover
    # their prior state from PostgreSQL after closing the previous connection.
    key, model = prepare()
    require(not call(store.prepare, uuid4(), replace(model, disk_bytes=1024), base),
            "one logical attempt prepared two shapes")
    dispatch, uid = uuid4(), uuid4()
    require(call(store.claim, key, model, dispatch, base) == "waiting", "claim during startup was lost")
    require(call(store.observe_pod, key, uid, True, base), "readiness observation was lost")
    require(not call(store.observe_pod, key, uuid4(), True, base), "a replacement pod was adopted")
    require(call(store.claim, key, model, dispatch, base) == "ready", "the original claim did not become ready")
    other, other_model = prepare()
    require(call(store.claim, other, other_model, dispatch, base) == "refused", "one dispatch bound two reservations")
    require(call(store.withdraw, other, base, "duplicate_dispatch"), "unused reservation could not retire")
    finish(other, base + store.CREATE_GRACE)
    for changed in (replace(model, namespace="other"), replace(model, principal="other"),
                    replace(model, invocation=str(uuid4())), replace(model, model="model.other"),
                    replace(model, attempt=str(uuid4())), replace(model, cpu=2),
                    replace(model, memory_bytes=1024), replace(model, disk_bytes=1024),
                    replace(model, authority="writer")):
        require(call(store.claim, key, changed, dispatch, base) == "refused", "incompatible owner claimed the pod")
        counts["incompatible_refusals"] += 1
    with connect() as db:
        db.execute("DELETE FROM warm_authority WHERE principal=%s", (principal,))
    require(call(store.claim, key, model, dispatch, base) == "refused", "revoked caller recovered a claim")
    with connect() as db:
        db.execute("INSERT INTO warm_authority VALUES (%s,%s,%s,1,%s,%s)",
                   (scope.namespace, principal, scope.authority, scope.memory_bytes, scope.disk_bytes))
    require(call(store.end_dispatch, key, dispatch, base, "closed"), "dispatch did not surrender its pod")
    finish(key, base)

    for _ in range(20):
        key, model = prepare()
        require(call(store.observe_pod, key, uuid4(), True, base), "worker readiness absent")
        left, right = uuid4(), uuid4()
        wins = race(lambda db: store.claim(db, key, model, left, base),
                    lambda db: store.claim(db, key, model, right, base))
        require(sorted(wins) == ["ready", "refused"], "two dispatches owned the same pod")
        winner = (left, right)[wins.index("ready")]
        require(call(store.claim, key, model, winner, base) == "ready", "ambiguous reply lost the winning claim")
        require(call(store.end_dispatch, key, winner, base, "closed"), "missing winner")
        finish(key, base)
        counts["duplicate_claim_races"] += 1

        key, model = prepare()
        dispatch = uuid4()
        require(call(store.observe_pod, key, uuid4(), True, base), "worker readiness absent")
        claim, retired = race(lambda db: store.claim(db, key, model, dispatch, base),
                              lambda db: store.withdraw(db, key, base, "cancelled"))
        require((claim, retired) in (("ready", False), ("refused", True)), "claim and withdrawal disagreed")
        if claim == "ready":
            counts["dispatch_wins"] += 1
            require(call(store.end_dispatch, key, dispatch, base, "closed"), "live dispatch could not close")
        else:
            counts["withdrawal_wins"] += 1
        finish(key, base)
        counts["withdrawal_races"] += 1

    key, model = prepare()
    require(call(store.withdraw, key, base, "lost_create_reply"), "failed to fence ambiguous create")
    require(not call(store.confirm_removed, key, base, absent=True), "released during create grace")
    finish(key, base + store.CREATE_GRACE)
    key, model = prepare()
    dispatch = uuid4()
    require(call(store.claim, key, model, dispatch, base) == "waiting", "lost the pending dispatch")
    expiry = base + store.LEASE
    require(call(store.observe_pod, key, uuid4(), True, expiry), "missing late readiness")
    require(call(store.claim, key, model, dispatch, expiry) == "refused", "late observation revived expired dispatch")
    require(call(store.expire, expiry) == [(key,)], "lost-client reservation survived its deadline")
    finish(key, expiry)
    with connect() as db:
        total, held = db.execute("SELECT count(*), count(*) FILTER (WHERE removed_at IS NULL) FROM warm_reservation").fetchone()
    require(total == counts["confirmed_removals"] and held == 0, "reservation counts did not reconcile")
    return {**counts, "reservations": total, "remaining_holds": held}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--kind-context", help="repeat one race in the disposable Kubernetes fixture")
    parser.add_argument("--budget", action="store_true", help="exercise bounded concurrent admissions")
    args = parser.parse_args()
    schema = sql.Identifier("warm_trial_" + uuid4().hex)
    with psycopg.connect(autocommit=True) as owner:
        owner.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            @contextmanager
            def connect():
                with psycopg.connect() as db:
                    db.execute(sql.SQL("SET LOCAL search_path TO {}, pg_catalog").format(schema))
                    yield db
            result = trial(connect)
            if args.budget:
                from claim_budget_trial import trial as budget_trial
                result["budget"] = budget_trial(connect)
            if args.kind_context:
                from claim_kind import trial as kind_trial
                result["kubernetes"] = [kind_trial(connect, args.kind_context, mode)
                                        for mode in ("claim-first", "withdraw-first", "race")]
                if args.budget:
                    from claim_priority import trial as priority_trial
                    result["priority"] = priority_trial(connect, args.kind_context)
            args.output.write_text(json.dumps(result, indent=2) + "\n")
            print(json.dumps(result))
        finally:
            owner.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


if __name__ == "__main__":
    main()

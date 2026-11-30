"""Exercise per-invocation and deployment resource limits with concurrent admissions."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from datetime import datetime, timezone
from threading import Barrier
from uuid import uuid4

import claim_budget as budget
import claim_store as store
from claim_trial import require


GIB = 2**30


def trial(connect):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    namespace = "bounded-fixture"
    scope = store.Scope(namespace, "runner", str(uuid4()), "model.a", str(uuid4()), 1, 2*GIB, 2*GIB, "reader")
    with connect() as db:
        db.execute(budget.SCHEMA)
        db.execute("INSERT INTO warm_authority VALUES (%s,%s,%s,4,%s,%s)",
                   (namespace, scope.principal, scope.authority, 8*GIB, scope.disk_bytes))
        db.execute("INSERT INTO warm_budget VALUES (%s,2,2,%s,1,1,%s)", (namespace, 4*GIB, 2*GIB))

    def call(f, *args, **kwargs):
        with connect() as db:
            return f(db, *args, **kwargs)

    def retire(key):
        require(call(store.withdraw, key, now, "test_withdrawal"), "failed to fence reservation")
        require(call(store.confirm_removed, key, now, absent=True), "failed to confirm unused reservation")

    def prepare(key, scope):
        return call(budget.prepare, key, scope, now)

    seed = uuid4()
    require(prepare(seed, scope) == "reserved", "seed reservation failed")
    require(prepare(seed, scope) == "already_reserved", "duplicate charged a second time")
    require(prepare(uuid4(), replace(scope, attempt=str(uuid4()))) == "invocation_limit",
            "invocation count exceeded its limit")
    require(prepare(uuid4(), replace(scope, invocation=str(uuid4()), cpu=3)) == "invocation_limit",
            "single invocation exceeded its CPU limit")
    require(prepare(uuid4(), replace(scope, invocation=str(uuid4()), memory_bytes=4*GIB)) == "invocation_limit",
            "single invocation exceeded its memory limit")
    races = 20
    peak = None
    for _ in range(races):
        gate = Barrier(2, timeout=10)
        candidates = [(uuid4(), replace(scope, invocation=str(uuid4()), attempt=str(uuid4()))) for i in range(2)]

        def try_slot(pair):
            with connect() as db:
                gate.wait()
                return budget.prepare(db, *pair, now)

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(try_slot, candidates))
        require(sorted(outcomes) == ["deployment_limit", "reserved"], "the last slot had multiple winners")
        winner = candidates[outcomes.index("reserved")][0]
        peak = call(budget.usage, namespace)
        require(peak == budget.Limits(2, 2, 4*GIB), "deployment resource limits were exceeded")
        require(call(store.withdraw, winner, now, "lost_interest"), "winner failed to fence")
        require(not call(store.confirm_removed, winner, now, absent=False), "failed cleanup released a slot")
        require(prepare(*candidates[outcomes.index("deployment_limit")]) == "deployment_limit",
                "capacity became available before disappearance")
        require(call(store.confirm_removed, winner, now, absent=True), "confirmed removal did not release")
    retire(seed)
    # Only one held worker, with a larger policy allowing three workers. Each
    # rejection below must therefore arise from its specific resource ceiling.
    with connect() as db:
        db.execute("UPDATE warm_budget SET max_workers=3,invocation_cpu=4,invocation_memory=%s WHERE namespace=%s",
                   (8*GIB, namespace))
    seed = uuid4()
    require(prepare(seed, scope) == "refused", "retired attempt acquired another physical worker")
    scope = replace(scope, attempt=str(uuid4()))
    require(prepare(seed, scope) == "reserved", "resource fixture seed failed")
    for field, size in (("cpu", 3), ("memory_bytes", 4*GIB)):
        other = replace(scope, invocation=str(uuid4()), attempt=str(uuid4()), **{field: size})
        require(prepare(uuid4(), other) == "deployment_limit", f"deployment exceeded {field}")
    retire(seed)
    require(call(budget.usage, namespace) == budget.Limits(0, 0, 0), "final resource hold leaked")
    return {"last_slot_races": races, "peak": asdict(peak), "max_workers": 2, "max_cpu": 2,
            "max_memory_bytes": 4*GIB, "invocation_cap": {"workers": 1, "cpu": 1, "memory_bytes": 2*GIB},
            "retiring_slots_reused_early": 0, "final": asdict(call(budget.usage, namespace))}

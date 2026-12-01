"""Check physical pod settings and the original transaction and latency endpoints."""
import json
import sys
from pathlib import Path


def check(directory):
    observations = [json.loads(line) for line in (directory / "observed-pods.jsonl").read_text().splitlines()]
    pods = {pod["uid"]: pod for pod in observations if pod.get("node")}
    result = []
    seen = set()
    node_names = set()
    for arm in ("stock", "faster"):
        for mode, name in (("ordinary", "ordinary"), ("prepared", "unclaimed"), ("prepared", "claimed")):
            stem = name if mode == "ordinary" else "priority-transaction-" + name
            data = json.loads((directory / arm / mode / (stem + ".json")).read_text())
            uids = {data["holder_uid"], data["runnable_uid"]}
            assert len(uids) == 2 and not seen & uids
            seen |= uids
            for uid in uids:
                pod = pods[uid]
                node_names.add(pod["node"])
                period, threshold = (5, 120) if arm == "stock" else (1, 600)
                assert (pod["startup"]["periodSeconds"], pod["startup"]["failureThreshold"]) == (period, threshold)
                assert all(pod[field]["httpGet"]["path"] == "/healthz" for field in ("startup","readiness","liveness"))
                assert pod["readiness"]["periodSeconds"] == 3 and pod["liveness"]["periodSeconds"] == 10
                assert [g["conditionType"] for g in pod["gates"]] == (["trial.duckfleet.dev/Dispatched"] if mode == "prepared" else [])
            queries = data["holder_queries"] + data["runnable_queries"]
            assert len(queries) == len({q["request_id"] for q in queries}) == (1 if name == "unclaimed" else 8)
            assert all(q["status"] == "succeeded" for q in queries)
            assert data["runnable_rows"] == ([] if name == "unclaimed" else [{"n":41},{"n":83}])
            assert data["remaining_isolated_pods"] == 0 and data["handoff_limit_seconds"] == 15
            elapsed = data["demand_to_open_seconds"] if name == "unclaimed" else data["release_to_open_seconds"]
            assert data["within_bound"] == (elapsed <= 15.0)
            result.append({"arm":arm,"case":name,"seconds":elapsed,"within_bound":data["within_bound"],
                           "query_count":len(queries)})
    assert len(seen) == 12 and len(node_names) == 1, (seen, node_names)
    return result


if __name__ == "__main__":
    directory = Path(sys.argv[1])
    summary = json.dumps(check(directory), indent=2) + "\n"
    (directory / "summary.json").write_text(summary)
    print(summary)

"""Measure idle gateway container CPU on the disposable client-timing Kind cluster."""
import datetime as dt
import json
import os
import subprocess
import time

CONTEXT = "kind-duckfleet-timing"
NAMESPACE = "duckfleet-dev"


def kubectl(*args):
    result = subprocess.run(["kubectl", "--context", CONTEXT, *args],
                            check=True, text=True, stdout=subprocess.PIPE)
    return json.loads(result.stdout)


def sample():
    items = kubectl("get", "pods", "-n", NAMESPACE, "-l", "app=duckfleet-gateway", "-o", "json")["items"]
    gateways = {}
    for pod in items:
        status = next(c for c in pod["status"]["containerStatuses"] if c["name"] == "gateway")
        if not status["ready"] or pod["metadata"].get("deletionTimestamp"):
            raise ValueError(f"gateway is not ready: {pod['metadata']['name']}")
        spec = next(c for c in pod["spec"]["containers"] if c["name"] == "gateway")
        gateways[pod["metadata"]["uid"]] = dict(name=pod["metadata"]["name"], node=pod["spec"]["nodeName"],
                                                container=status["containerID"], limit=spec["resources"]["limits"]["cpu"])
    if not gateways:
        raise ValueError("no ready gateways")
    for node in sorted({p["node"] for p in gateways.values()}):
        summary = kubectl("get", "--raw", f"/api/v1/nodes/{node}/proxy/stats/summary")
        for pod in summary["pods"]:
            gateway = gateways.get(pod["podRef"]["uid"])
            if gateway:
                cpu = next(c["cpu"] for c in pod["containers"] if c["name"] == "gateway")
                gateway.update(time=cpu["time"], usage_core_ns=cpu["usageCoreNanoSeconds"])
    if any("time" not in gateway for gateway in gateways.values()):
        raise ValueError("missing cumulative gateway CPU sample")
    return gateways


def results(first, last):
    if first.keys() != last.keys():
        raise ValueError("gateway pods changed during measurement")
    observations = []
    for uid, start in first.items():
        end = last[uid]
        if start["container"] != end["container"] or start["limit"] != end["limit"]:
            raise ValueError("gateway restarted or CPU limit changed")
        times = [dt.datetime.fromisoformat(s["time"].replace("Z", "+00:00")) for s in (start, end)]
        seconds = (times[1] - times[0]).total_seconds()
        core_ns = end["usage_core_ns"] - start["usage_core_ns"]
        if seconds < 15 or core_ns < 0:
            raise ValueError("insufficient interval or counter reset")
        limit = end["limit"]
        limit_m = float(limit[:-1]) if limit.endswith("m") else float(limit) * 1000
        cpu_m = core_ns / seconds / 1e6
        observations.append(dict(pod=start["name"], uid=uid, limit_m=limit_m, seconds=seconds,
                                 start=start, end=end, mean_m=round(cpu_m, 3),
                                 percent_of_limit=round(100 * cpu_m / limit_m, 2)))
    return observations


if __name__ == "__main__":
    # Let the installed release settle before taking the first cumulative sample.
    time.sleep(30)
    first = sample()
    time.sleep(45)
    print(json.dumps({"revision": os.environ.get("GITHUB_SHA"), "gateways": results(first, sample())}, indent=2))

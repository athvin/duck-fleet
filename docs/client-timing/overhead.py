"""Compare traced and baseline callers sharing the same worker and time window."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
from threading import Barrier
import time
from types import SimpleNamespace

from direct import history, milliseconds, run_caller


def compare(output, requests, blocks, callers):
    output.mkdir()
    for block in range(blocks):
        start_gate = Barrier(callers)
        def run(caller):
            traced = (caller + block) % 2 == 0
            opts = SimpleNamespace(callers=callers, requests=requests, workload="lookup", sessions="reused",
                                   compute={}, trace=traced, setup_delay_ms=0, consume_delay_ms=0)
            start_gate.wait(timeout=15)
            return traced, run_caller(opts, caller)
        start = time.perf_counter_ns()
        with ThreadPoolExecutor(callers) as pool:
            batches = list(pool.map(run, range(callers)))
        wall = milliseconds(start, time.perf_counter_ns())
        # Retrieve both arms after every client has finished, outside the timing window.
        history([row for _, rows in batches for row in rows])
        for traced in (False, True):
            rows = [row for flag, batch in batches if flag == traced for row in batch]
            report = {"workload": "lookup", "sessions": "reused", "callers": callers, "trace": traced,
                      "wall_ms_including_closes": wall, "shared_window": block, "requests": rows}
            path = output / f"block-{block}-{'traced' if traced else 'baseline'}.json"
            path.write_text(json.dumps(report, indent=2) + "\n")
        if any(row["status"] != "complete" or row.get("close_error") for _, batch in batches for row in batch):
            raise RuntimeError(f"block {block} contains a partial request")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new directory for the raw reports")
    parser.add_argument("--requests", type=int, default=36, help="requests per caller in each block")
    parser.add_argument("--blocks", type=int, default=8)
    parser.add_argument("--callers", type=int, default=4)
    args = parser.parse_args()
    if min(args.requests, args.blocks, args.callers) < 2 or args.callers % 2 or args.blocks % 2:
        parser.error("use at least two requests and even caller and block counts of at least two")
    compare(args.output, args.requests, args.blocks, args.callers)

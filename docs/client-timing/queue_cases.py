"""Record queue, cancellation and HTTP disconnect cases on a disposable single-worker pool."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import socket
import time
from types import SimpleNamespace
import uuid

from direct import Gateway, history, run_caller

POOL = {"mode": "persistent", "pool": "small"}


def gateway():
    return Gateway(os.environ["DUCKFLEET_URL"], os.environ["DUCKFLEET_TOKEN"])


def control(client, method, request, suffix=""):
    with client.request(method, "/v1/requests/" + request + suffix) as response:
        return json.load(response)


def wait_state(client, request, state):
    deadline = time.monotonic() + 4
    while time.monotonic() < deadline:
        try:
            detail = control(client, "GET", request)
            if detail["state"] == state:
                return detail
        except RuntimeError as error:
            if not str(error).endswith("HTTP 404"):
                raise
        time.sleep(.01)
    raise RuntimeError(f"{request} did not reach {state} on the selected worker")


def hold_worker(client, session, request):
    body = {"request_id": request, "sql": "select sum(range % 7) from range(1000000000)",
            "timeout_seconds": 7}
    try:
        with client.request("POST", f"/v1/sessions/{session}/queries", body) as response:
            response.read()
    except RuntimeError:
        # A deliberately canceled holder returns a non-success HTTP status.
        # The controller checks its terminal state separately.
        pass


def measure_case(mode, delay_ms):
    observer, holder, target = gateway(), gateway(), gateway()
    held = measured = None
    holding_id, measured_id = str(uuid.uuid4()), str(uuid.uuid4())
    options = SimpleNamespace(requests=1, callers=1, workload="lookup", compute=POOL,
                              trace=True, sessions="reused", setup_delay_ms=0, consume_delay_ms=0)
    try:
        held = holder.open(POOL)
        measured = target.open(POOL)
        with ThreadPoolExecutor(2) as threads:
            holding = threads.submit(hold_worker, holder, held, holding_id)
            wait_state(observer, holding_id, "executing")
            try:
                read = threads.submit(run_caller, options, 0, client=target,
                                      make_id=lambda: measured_id, opened_session=measured)
                wait_state(observer, measured_id, "queued")
                time.sleep(delay_ms / 1000)
                if mode == "cancel":
                    control(observer, "POST", measured_id, "/cancel")
                if mode == "disconnect":
                    target.http.sock.shutdown(socket.SHUT_RDWR)
            finally:
                control(observer, "POST", holding_id, "/cancel")
            records = read.result(timeout=10)
            holding.result(timeout=10)
            if wait_state(observer, holding_id, "terminal")["status"] != "canceled":
                raise RuntimeError("the fixture holder finished before its planned cancellation")
        history(records)
        row = records[0]
        if mode == "queue":
            if row["status"] != "complete" or (row.get("queue_ms") or 0) < delay_ms * .9:
                raise RuntimeError("the read did not complete after the injected queue delay")
        elif row["status"] != "partial" or (mode == "cancel" and row.get("outcome") != "canceled"):
            raise RuntimeError("the interrupted request did not produce the expected partial report")
        return {"case": mode, "request": row}
    finally:
        try:
            # The probe closes its session on the normal path. Use a separate
            # connection to finish cleanup after an early failure or disconnect.
            for session in (measured, held):
                if session:
                    try:
                        observer.close(session)
                    except RuntimeError as error:
                        if not str(error).endswith("HTTP 404"):
                            raise
        finally:
            for client in (observer, holder, target):
                client.http.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--queue-delay-ms", type=int, default=150)
    args = parser.parse_args()
    if not 1 <= args.queue_delay_ms <= 2000:
        parser.error("use a queue delay between 1 and 2000 ms within the holder's deadline")
    with args.output.open("x") as output:
        for name in ("queue", "cancel", "disconnect"):
            output.write(json.dumps(measure_case(name, args.queue_delay_ms)) + "\n")
            output.flush()

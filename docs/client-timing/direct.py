"""Measure read-only requests using the DuckFleet HTTP and Arrow protocol."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import http.client
import io
import json
import os
from pathlib import Path
import time
import urllib.parse
import uuid

import pyarrow.ipc


def milliseconds(start, finish):
    return (finish - start) / 1_000_000


class ArrowBody(io.RawIOBase):
    """Replay the first measured byte, then read only what Arrow requests."""

    def __init__(self, first, response):
        self.first = first
        self.response = response
        self.byte_count = 0

    def readable(self):
        return True

    def read(self, size=-1):
        if size == 0:
            return b""
        first, self.first = self.first, b""
        remaining = -1 if size < 0 else size - len(first)
        data = first + self.response.read(remaining)
        self.byte_count += len(data)
        return data


class Gateway:
    def __init__(self, url, token):
        target = urllib.parse.urlsplit(url)
        if target.scheme not in {"https", "http"} or not target.hostname:
            raise ValueError("DUCKFLEET_URL must be an HTTP or HTTPS endpoint")
        connection = http.client.HTTPSConnection if target.scheme == "https" else http.client.HTTPConnection
        self.http = connection(target.hostname, target.port, timeout=125)
        self.prefix = target.path.rstrip("/")
        self.headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json",
                        "User-Agent": "duckfleet-timing/1"}

    def request(self, method, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        self.http.request(method, self.prefix + path, data, self.headers)
        response = self.http.getresponse()
        if response.status >= 300:
            response.read()
            raise RuntimeError(f"{method} {path} returned HTTP {response.status}")
        return response

    def open(self, compute):
        with self.request("POST", "/v1/sessions", {"context": {"connection_name": "client-timing"},
                                                   "compute": compute}) as response:
            return json.load(response)["session_id"]

    def close(self, session):
        with self.request("DELETE", f"/v1/sessions/{session}") as response:
            if not json.load(response)["closed"]:
                raise RuntimeError("gateway did not confirm session close")


def close_session(client, session, record):
    start = time.perf_counter_ns()
    try:
        client.close(session)
    except (OSError, http.client.HTTPException, ValueError, RuntimeError) as error:
        record["close_error"] = str(error)
        client.http.close()
    finally:
        record["close_ms"] = milliseconds(start, time.perf_counter_ns())


def run_caller(options, caller, *, client=None, make_id=uuid.uuid4, opened_session=None):
    """Measure requests and close any session supplied by the caller."""
    if client is None:
        client = Gateway(os.environ["DUCKFLEET_URL"], os.environ["DUCKFLEET_TOKEN"])
    session = opened_session
    records = []
    interval_ns = getattr(options, "interval_ms", 0) * 1_000_000
    next_start = None
    try:
        for i in range(options.requests):
            if next_start is not None:
                remaining = next_start - time.perf_counter_ns()
                if remaining > 0:
                    time.sleep(remaining / 1_000_000_000)
            key = (i * options.callers + caller) % 4096
            is_control = options.workload == "aggregate"
            sql = ("select sum(i) from range(10000000) t(i)" if is_control else
                   "select i from range(4096) t(i) where i = ?")
            expected = 49_999_995_000_000 if is_control else key
            request_id = str(make_id())
            record = {"request_id": request_id, "caller": caller, "sequence": i,
                      "session_opened": session is None, "last_observed": "start"}
            records.append(record)
            start = time.perf_counter_ns()
            if interval_ns:
                if next_start is None:
                    next_start = start
                record["arrival_lag_ms"] = milliseconds(next_start, start)
                next_start += interval_ns
            try:
                if session is None:
                    if options.setup_delay_ms:
                        time.sleep(options.setup_delay_ms / 1000)
                    session = client.open(options.compute)
                record["session_id"] = session
                if options.trace:
                    opened = time.perf_counter_ns()
                    # Account for the tiny local dispatch interval even when reusing a session.
                    record["setup_ms"] = milliseconds(start, opened)
                    record["open_ms"] = record["setup_ms"] if record["session_opened"] else 0
                record["last_observed"] = "session_ready"
                body = {"request_id": request_id, "sql": sql, "parameters": [] if is_control else [key]}
                record["last_observed"] = "submitting_query"
                with client.request("POST", f"/v1/sessions/{session}/queries", body) as response:
                    record["last_observed"] = "response_headers"
                    first = response.read(1)
                    if not first:
                        raise ValueError("empty Arrow response")
                    record["last_observed"] = "first_byte"
                    if options.trace:
                        first_at = time.perf_counter_ns()
                        record["submit_to_first_byte_ms"] = milliseconds(opened, first_at)
                    with ArrowBody(first, response) as stream, pyarrow.ipc.open_stream(stream) as reader:
                        first_batch = reader.read_next_batch()
                        if first_batch.num_rows != 1 or first_batch.column(0)[0].as_py() != expected:
                            raise ValueError("query returned an unexpected first batch")
                        record["last_observed"] = "first_result"
                        if options.trace:
                            usable = time.perf_counter_ns()
                            record["first_result_ms"] = milliseconds(start, usable)
                            record["first_byte_to_first_result_ms"] = milliseconds(first_at, usable)
                        if options.consume_delay_ms:
                            time.sleep(options.consume_delay_ms / 1000)
                        if any(batch.num_rows for batch in reader):
                            raise ValueError("query returned unexpected additional rows")
                        if stream.read(1):
                            raise ValueError("unexpected data after the Arrow stream")
                finish = time.perf_counter_ns()
                if options.trace:
                    record["first_result_to_finish_ms"] = milliseconds(usable, finish)
                record.update(status="complete", last_observed="result_checked", bytes=stream.byte_count)
            except (OSError, http.client.HTTPException, ValueError, RuntimeError, StopIteration) as error:
                finish = time.perf_counter_ns()
                record.update(status="partial", error=str(error))
            record["client_ms"] = milliseconds(start, finish)
            if session is not None and (options.sessions == "fresh" or record["status"] == "partial"):
                close_session(client, session, record)
                session = None
    finally:
        try:
            if session is not None:
                close_session(client, session, records[-1])
        finally:
            client.http.close()
    return records


def history(records):
    client = Gateway(os.environ["DUCKFLEET_URL"], os.environ["DUCKFLEET_TOKEN"])
    try:
        for row in records:
            try:
                with client.request("GET", "/v1/queries/" + row["request_id"]) as response:
                    detail = json.load(response)
            except (OSError, http.client.HTTPException, ValueError, RuntimeError) as error:
                row["history_error"] = str(error)
                continue
            def span(a, b):
                if not detail.get(a) or not detail.get(b):
                    return None
                elapsed = dt.datetime.fromisoformat(detail[b]) - dt.datetime.fromisoformat(detail[a])
                return elapsed.total_seconds() * 1000
            row["worker_id"] = detail.get("worker_id")
            row["outcome"] = detail.get("status")
            row["server_ms"] = span("accepted_at", "finished_at")
            row["queue_ms"] = span("queued_at", "selected_at")
            row["preparation_ms"] = span("selected_at", "engine_started_at")
            row["execution_ms"] = span("engine_started_at", "finished_at")
            latency = (detail.get("metrics") or {}).get("latency")
            row["engine_ms"] = latency * 1000 if isinstance(latency, (int, float)) else None
    finally:
        client.http.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--requests", type=int, default=50, help="requests per caller")
    parser.add_argument("--interval-ms", type=int, default=0,
                        help="schedule request starts this many milliseconds apart per caller")
    parser.add_argument("--callers", type=int, default=1)
    parser.add_argument("--sessions", choices=["fresh", "reused"], required=True)
    parser.add_argument("--workload", choices=["lookup", "aggregate"], default="lookup")
    parser.add_argument("--compute", type=json.loads, default={})
    parser.add_argument("--setup-delay-ms", type=int, default=0, help="pause before each session open")
    parser.add_argument("--consume-delay-ms", type=int, default=0, help="pause after reading the first result")
    parser.add_argument("--trace", action="store_true")
    parser.add_argument("--history", action="store_true", help="retrieve server history even for a baseline run")
    parser.add_argument("--output", type=Path, required=True)
    options = parser.parse_args()
    if min(options.setup_delay_ms, options.consume_delay_ms) < 0:
        parser.error("experiment delays must be nonnegative")
    if min(options.requests, options.callers) < 1:
        parser.error("--requests and --callers must be positive")
    if options.interval_ms < 0:
        parser.error("--interval-ms must be nonnegative")
    started_at = dt.datetime.now(dt.timezone.utc).isoformat()
    run_start = time.perf_counter_ns()
    with ThreadPoolExecutor(options.callers) as pool:
        batches = list(pool.map(lambda caller: run_caller(options, caller), range(options.callers)))
    wall = milliseconds(run_start, time.perf_counter_ns())
    records = [row for batch in batches for row in batch]
    finished_at = dt.datetime.now(dt.timezone.utc).isoformat()
    completed = sum(row["status"] == "complete" for row in records)
    if options.trace or options.history:
        history(records)
    report = {"workload": options.workload, "sessions": options.sessions, "callers": options.callers,
              "interval_ms": options.interval_ms,
              "trace": options.trace, "wall_ms_including_closes": wall,
              "started_at": started_at, "finished_at": finished_at,
              "sessions_opened": sum(bool(row.get("session_id")) and row["session_opened"] for row in records),
              "successful_requests_per_second": completed * 1000 / wall,
              "sum_client_ms": sum(row["client_ms"] for row in records), "requests": records}
    options.output.write_text(json.dumps(report, indent=2) + "\n")
    if any(row["status"] != "complete" or "close_error" in row for row in records):
        raise SystemExit("partial requests recorded in " + str(options.output))


if __name__ == "__main__":
    main()

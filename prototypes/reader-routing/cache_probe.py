"""Count HTTP data reads across DuckLake readers, transactions and a committed append."""
import argparse
from collections import Counter
from contextlib import ExitStack, closing, contextmanager
from email.utils import formatdate
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from threading import Lock, Thread
from time import time
from urllib.parse import unquote, urlsplit

import duckdb


class ParquetOrigin(ThreadingHTTPServer):
    """Expose only the immutable Parquet files produced by the fixture's writer."""

    def __init__(self):
        self.lock = Lock()
        self.files = {}
        self.traffic = Counter()
        super().__init__(('127.0.0.1', 0), ParquetHandler)

    def publish(self, directory):
        with self.lock:
            for path in directory.rglob('*.parquet'):
                key = '/lake/' + path.relative_to(directory).as_posix()
                if key in self.files:
                    continue
                data = path.read_bytes()
                self.files[key] = (data, sha256(data).hexdigest(), formatdate(time(), usegmt=True))

    def snapshot(self):
        with self.lock:
            return self.traffic.copy()


class ParquetHandler(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *args):
        pass

    def do_HEAD(self):
        self.serve_file(False)

    def do_GET(self):
        self.serve_file(True)

    def serve_file(self, body):
        origin = self.server
        with origin.lock:
            entry = origin.files.get(unquote(urlsplit(self.path).path))
        if entry is None:
            self.send_error(404)
            return
        data, etag, modified = entry
        first, last = 0, len(data) - 1
        requested = self.headers.get('Range')
        if requested is not None:
            match = re.fullmatch(r'bytes=(\d+)-(\d*)', requested)
            if not match:
                self.send_error(416)
                return
            first = int(match[1])
            if match[2]:
                last = min(last, int(match[2]))
            if first > last:
                self.send_error(416)
                return
        self.send_response(206 if requested else 200)
        self.send_header('Accept-Ranges', 'bytes')
        self.send_header('Content-Type', 'application/octet-stream')
        self.send_header('Content-Length', str(last - first + 1))
        self.send_header('ETag', f'"{etag}"')
        self.send_header('Last-Modified', modified)
        if requested:
            self.send_header('Content-Range', f'bytes {first}-{last}/{len(data)}')
        # Let the client sample counters after the final response bytes were sent.
        with origin.lock:
            self.end_headers()
            if body:
                self.wfile.write(memoryview(data)[first:last + 1])
                origin.traffic['payload_bytes'] += last - first + 1
            origin.traffic[self.command] += 1


@contextmanager
def running_origin():
    with ParquetOrigin() as origin:
        thread = Thread(target=origin.serve_forever, daemon=True)
        thread.start()
        try:
            yield origin
        finally:
            origin.shutdown()
            thread.join()


def run_trial():
    with TemporaryDirectory() as tmp, running_origin() as origin, ExitStack() as engines:
        directory = Path(tmp)
        data = directory / 'data'
        catalog = f"ducklake:sqlite:{directory / 'snapshots.sqlite'}"
        url = f'http://127.0.0.1:{origin.server_port}/lake/'
        writer = engines.enter_context(duckdb.connect())
        writer.execute('SET threads = 1')
        writer.execute(f"ATTACH '{catalog}' AS lake (DATA_PATH '{data}', META_JOURNAL_MODE 'WAL')")
        writer.execute('CREATE TABLE lake.sales AS SELECT i AS id, (hash(i) % 1000000)::BIGINT AS units '
                       'FROM range(800000) AS src(i)')
        sql = 'SELECT count(*), sum(units) FROM lake.sales'
        before_commit = writer.execute(sql).fetchone()
        origin.publish(data)
        observations = []

        def reader():
            connection = engines.enter_context(duckdb.connect())
            connection.execute('SET threads = 1')
            connection.execute(f"ATTACH '{catalog}' AS lake (READ_ONLY, DATA_PATH '{url}', OVERRIDE_DATA_PATH true)")
            return connection

        def scan(cursor, label, expected):
            before = origin.snapshot()
            result = cursor.execute(sql).fetchone()
            traffic = origin.snapshot() - before
            if result != expected:
                raise ValueError(f'{label}: expected {expected}, received {result}')
            observations.append({'scan': label, 'rows': result[0], 'sum': result[1],
                                 'gets': traffic['GET'], 'heads': traffic['HEAD'],
                                 'payload_bytes': traffic['payload_bytes']})

        def new_session(connection, label, expected):
            with closing(connection.cursor()) as cursor:
                scan(cursor, label, expected)

        first, second = reader(), reader()
        new_session(first, 'first reader cold', before_commit)
        new_session(first, 'fresh cursor on warm reader', before_commit)
        new_session(second, 'second reader cold', before_commit)
        with closing(first.cursor()) as snapshot:
            snapshot.execute('BEGIN')
            scan(snapshot, 'open snapshot before commit', before_commit)
            writer.execute('INSERT INTO lake.sales SELECT i, (hash(i) % 1000000)::BIGINT '
                           'FROM range(800000, 900000) AS src(i)')
            after_commit = writer.execute(sql).fetchone()
            if after_commit[0] != before_commit[0] + 100000 or after_commit[1] <= before_commit[1]:
                raise ValueError('the committed append did not produce the expected change')
            origin.publish(data)
            scan(snapshot, 'pinned snapshot after commit', before_commit)
            new_session(second, 'other reader after commit', after_commit)
            snapshot.execute('COMMIT')
        new_session(first, 'first reader after ending its snapshot', after_commit)
        new_session(first, 'repeat on the new snapshot', after_commit)
        new_session(reader(), 'empty reader on the new snapshot', after_commit)
        return observations


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--trials', type=int, default=3)
    args = parser.parse_args()
    if args.trials < 1:
        parser.error('--trials must be positive')
    print(json.dumps({'duckdb_version': duckdb.__version__,
                      'trials': [run_trial() for _ in range(args.trials)]}, indent=2))

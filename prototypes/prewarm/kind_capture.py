"""Capture selected dbt work, actual dispatch and on-demand pod lifetimes on disposable Kind."""
import argparse
import csv
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

from evaluation_projects import expected, write_project
from observations import observe
from session_handoff import require, sql

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'docs/client-timing'))
from direct import Gateway

PROJECTS = {'retail': 'examples/retail-demo', 'packages': 'compat/dbt-packages'}
SELECTION = {'retail': ['+daily_revenue', '+customer_ltv'], 'packages': ['+orders_by_day', '+region_spend']}
OUTPUTS = {'retail': {'daily_revenue': 'revenue', 'customer_ltv': 'lifetime_value'},
           'packages': {'orders_by_day': 'revenue'}}
HISTORY = '''SELECT model_id, pod_name, session_id, requested_at, started_at, ready_at, ended_at,
    requested_cpu, requested_memory_bytes, requested_disk_bytes, state, instance_type, node_newly_added
    FROM duckfleet_system.compute_history WHERE requested_at >= $1 AND requested_at < $2
    AND invocation_id = $3 ORDER BY requested_at'''
COLUMNS = 'model pod session requested scheduled ready ended cpu memory_bytes disk_bytes state instance_type node_newly_added'.split()


def dbt(project, token, *args):
    env = {**os.environ, 'DUCKFLEET_TOKEN': token, 'DBT_SEND_ANONYMOUS_USAGE_STATS': 'false'}
    command = ['dbt', '--profiles-dir', '.', *args]
    proc = subprocess.run(command, cwd=project, env=env, text=True, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, timeout=480)
    if proc.returncode:
        message = '\n'.join(proc.stdout.splitlines()[-22:]).replace(token, '[credential]')
        raise RuntimeError(f'dbt {args[0]} exited {proc.returncode}\n{message}')


def fixture(work, name, schema):
    project = work / 'project'
    shutil.copytree(ROOT / PROJECTS[name], project,
                    ignore=shutil.ignore_patterns('target', 'logs', 'dbt_packages'))
    (project / 'profiles.yml').write_text('''duckfleet:
  target: trial
  outputs:
    trial:
      type: duckfleet
      endpoint: "{{ env_var('DUCKFLEET_URL') }}"
      token: "{{ env_var('DUCKFLEET_TOKEN') }}"
      database: lake
      schema: ''' + schema + '\n      threads: 4\n')
    # Keep the checked-in SQL and source data. Only the two retail leaves change placement.
    if name == 'retail':
        for model in OUTPUTS[name]:
            path = project / 'models/marts' / (model + '.sql')
            path.write_text("{{ config(meta={'platform': {'cpu': 1, 'memory': '2Gi', 'disk': '2Gi'}}) }}\n" + path.read_text())
    with (project / 'seeds/orders.csv').open(newline='') as stream:
        orders = [r for r in csv.DictReader(stream) if name != 'retail' or r['status'] == 'completed']
    total_cents = int(sum(Decimal(r['amount']) for r in orders) * 100)
    macros = project / 'macros'
    macros.mkdir(exist_ok=True)
    checks = []
    for table, amount in OUTPUTS[name].items():
        sql = f'select sum(orders)::bigint as n, round(sum({amount}) * 100)::bigint as cents from {schema}.{table}'
        checks.append("{% set r=run_query('" + sql + "') %}\n"
                      + '{% if r.rows[0][0] != ' + str(len(orders)) + ' or r.rows[0][1] != ' + str(total_cents)
                      + " %}{{ exceptions.raise_compiler_error('incorrect totals for " + table + "') }}{% endif %}")
    (macros / 'prewarm_trial.sql').write_text('{% macro check_prewarm_trial() %}\n' + '\n'.join(checks)
        + '\n{% endmacro %}\n{% macro drop_prewarm_trial() %}'
        + "{% do run_query('drop schema if exists " + schema + " cascade') %}{% endmacro %}\n")
    return project


def pod_observations(gateway, invocation, since, candidates):
    deadline = time.monotonic() + 90
    while True:
        until = datetime.now(timezone.utc) + timedelta(seconds=2)
        with gateway.request('POST', '/v1/system/query', {
            'sql': HISTORY, 'parameters': [since.isoformat(), until.isoformat(), invocation]
        }) as response:
            rows = [dict(zip(COLUMNS, row, strict=True)) for row in json.load(response)['rows']]
        started = [r for r in rows if r['scheduled'] is not None]
        if ({r['model'] for r in started} >= candidates and all(r['ended'] is not None for r in rows)):
            break
        if time.monotonic() >= deadline:
            raise RuntimeError(f'{invocation}: incomplete compute history for {sorted(candidates)}')
        time.sleep(2)
    for model in candidates:
        matching = [r for r in started if r['model'] == model]
        if len(matching) != 1:
            raise ValueError(f'{model}: expected exactly one on-demand worker')
        row = matching[0]
        if (row['state'] != 'terminated' or not row['session'] or not row['ready'] or
            tuple(int(row[k]) for k in ('cpu', 'memory_bytes', 'disk_bytes')) != (1, 2 * 2**30, 2 * 2**30)):
            raise ValueError(f'{model}: unexpected worker shape or terminal state')
        row['startup_seconds'] = (datetime.fromisoformat(row['ready']) - datetime.fromisoformat(row['requested'])).total_seconds()
        if row['startup_seconds'] < 0:
            raise ValueError(f'{model}: negative pod startup duration')
    return rows


def run_case(directory, cohort, name, threads, token):
    schema = 'warm_trial_' + uuid.uuid4().hex
    evidence = directory / f'{cohort}-{name}-{threads}.json'
    output = {'cohort': cohort, 'project': name, 'threads': threads, 'state': 'started'}
    evidence.write_text(json.dumps(output, indent=2) + '\n')
    with tempfile.TemporaryDirectory() as tmp:
        project = fixture(Path(tmp), name, schema)
        client = Gateway(os.environ['DUCKFLEET_URL'], token)
        try:
            if name == 'packages':
                dbt(project, token, 'deps')
            dbt(project, token, 'seed')
            since = datetime.now(timezone.utc) - timedelta(seconds=2)
            started = time.perf_counter()
            dbt(project, token, 'build', '--select', *SELECTION[name], '--exclude', 'resource_type:seed',
                '--threads', str(threads), '--vars', '{sized_test_platform: {}}',
                '--otel-file-name', 'schedule.jsonl', '--show', 'taskgraph', 'taskdispatch')
            build_seconds = time.perf_counter() - started
            manifest = json.loads((project / 'target/manifest.json').read_text())
            results = json.loads((project / 'target/run_results.json').read_text())
            with (project / 'logs/schedule.jsonl').open() as stream:
                measured = observe([json.loads(line) for line in stream if line.strip()], manifest=manifest, results=results)
            output.update(schedule=measured, build_seconds=build_seconds)
            evidence.write_text(json.dumps(output, indent=2) + '\n')
            candidates = {node for node, state in measured['nodes'].items() if state['warm_candidate']}
            if (measured['incomplete'] or any(n['worker_complete_ms'] is None for n in measured['nodes'].values()) or
                {n.rsplit('.', 1)[-1] for n in candidates} != set(OUTPUTS[name]) or
                any(n['verdict'] not in ('success', 'pass') for n in measured['nodes'].values())):
                raise ValueError(f'{name}: selected graph, dispatch or dbt verdict did not match the fixture')
            invocation = results['metadata']['invocation_id']
            rows = pod_observations(client, invocation, since, candidates)
            output['compute_history'] = rows
            for row in rows:
                node = row['model']
                if node in candidates and row['scheduled'] is not None:
                    requested_ms = datetime.fromisoformat(row['requested']).timestamp() * 1000
                    dispatched_ms = measured['announced_unix_nano'] / 1_000_000 + measured['nodes'][node]['dispatch_ms']
                    row['dispatch_to_request_ms'] = round(requested_ms - dispatched_ms, 3)
            evidence.write_text(json.dumps(output, indent=2) + '\n')
            dbt(project, token, 'run-operation', 'check_prewarm_trial')
            output.update(verified_outputs=sorted(OUTPUTS[name]), state='outputs_verified')
            evidence.write_text(json.dumps(output, indent=2) + '\n')
        finally:
            client.http.close()
            dbt(project, token, 'run-operation', 'drop_prewarm_trial')
        output['state'] = 'complete'
        evidence.write_text(json.dumps(output, indent=2) + '\n')
        print(f'{cohort} {name} at {threads} threads verified {len(candidates)} isolated models', flush=True)


def qualify(directory, name, threads, token, url, *, live_forecast=False):
    schema = "prewarm_eval_" + uuid.uuid4().hex
    record = {
        "study": "on-demand fixture qualification",
        "project": name,
        "threads": threads,
        "schema": schema,
        "state": "started",
    }
    output = directory / f"qualification-{name}-{threads}.json"
    client = Gateway(url, token)
    try:
        with tempfile.TemporaryDirectory() as tmp:
            project = Path(tmp)
            record["project_sha256"] = write_project(project, name, schema)
            output.write_text(json.dumps(record, indent=2) + "\n")
            since = datetime.now(timezone.utc) - timedelta(seconds=2)
            args = ("build", "--threads", str(threads), "--otel-file-name", "schedule.jsonl",
                    "--show", "taskgraph", "taskdispatch")
            if live_forecast:
                from live_forecast import observe_build
                host = json.loads((directory / "node-before-trial.json").read_text())
                capacity = "single Kind node ready before trial" if (
                    host["ready"] and datetime.fromisoformat(host["observed_at"].replace("Z", "+00:00")) <= datetime.now(timezone.utc)
                ) else "unknown"
                elapsed, prediction = observe_build(dbt, project, token, args, name, threads, record["project_sha256"], capacity)
                record["forecast"] = prediction
            else:
                begin = time.monotonic()
                dbt(project, token, *args)
                elapsed = time.monotonic() - begin
            record["build_seconds"] = round(elapsed, 3)
            manifest = json.loads((project / "target/manifest.json").read_text())
            results = json.loads((project / "target/run_results.json").read_text())
            with (project / "logs/schedule.jsonl").open() as stream:
                schedule = observe(
                    [json.loads(line) for line in stream if line.strip()], manifest=manifest, results=results
                )
            record.update(invocation=results["metadata"]["invocation_id"], schedule=schedule)
            output.write_text(json.dumps(record, indent=2) + "\n")
            candidates = {node for node, data in schedule["nodes"].items() if data["warm_candidate"]}
            require(
                {node.rsplit(".", 1)[-1] for node in candidates}
                == ({"orders_daily", "orders_result"} if name == "orders" else {f"branch_{i}" for i in range(8)})
                and not schedule["incomplete"]
                and all(n["worker_complete_ms"] is not None for n in schedule["nodes"].values()),
                "incomplete fixture schedule",
            )
            require(all(r["status"] == "success" for r in results["results"]), "a dbt node failed")
            if live_forecast:
                require(prediction["invocation"] == schedule["invocation"] and not prediction["fallback"]
                        and set(prediction["candidates"]) == candidates,
                        "live forecast did not match the final invocation and candidates")
                for node, result in prediction["candidates"].items():
                    delta_ms = (result["actual_dispatch_ns"] - schedule["announced_unix_nano"]) / 1e6
                    require(abs(delta_ms - schedule["nodes"][node]["dispatch_ms"]) < 1e-6,
                            "live observer missed the actual dispatch")

            pods = pod_observations(client, record["invocation"], since, candidates)
            record["pods"] = pods
            output.write_text(json.dumps(record, indent=2) + "\n")
            placed = [r for r in pods if r["scheduled"] is not None]
            require(
                len(placed)
                == len(candidates)
                == len({r["pod"] for r in placed})
                == len({r["session"] for r in placed}),
                "fixture produced extra workers or sessions",
            )
            sid = client.open({"mode": "persistent", "pool": "small"})
            try:
                rows = sql(client, sid, f'SELECT * FROM "{schema}"."{name}_result" ORDER BY segment')
                require(rows == expected(name), "fixture checksum differs from independently generated input")
            finally:
                client.close(sid)
            record.update(
                checked_rows=rows,
                input_rows=sum(r["n"] for r in rows),
            )
    finally:
        try:
            sid = client.open({"mode": "persistent", "pool": "small"})
            try:
                sql(client, sid, f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            finally:
                client.close(sid)
        finally:
            client.http.close()
    record["state"] = "qualified"
    output.write_text(json.dumps(record, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    parser.add_argument('--study', choices=['replay-baseline', 'evaluation-fixtures', 'prospective-forecast', 'both'], default='replay-baseline')
    args = parser.parse_args()
    directory = args.directory
    directory.mkdir(parents=True, exist_ok=True)
    plan = [(cohort, name, threads) for cohort in ('training', 'evaluation') for name in PROJECTS for threads in (1, 4)]
    if args.study in ('evaluation-fixtures', 'prospective-forecast'):
        plan = []
    if args.study in ('evaluation-fixtures', 'prospective-forecast', 'both'):
        plan.extend([('qualification', 'orders', 1), ('qualification', 'sensors', 1), ('qualification', 'sensors', 4)])
    (directory / 'plan.json').write_text(json.dumps(plan, indent=2) + '\n')
    token = os.environ.pop('DUCKFLEET_TOKEN')
    operator = Gateway(os.environ['DUCKFLEET_URL'], token)
    principal = 'prewarm-kind-' + uuid.uuid4().hex[:12]
    try:
        with operator.request('POST', '/v1/credentials', {'principal': principal, 'expires_seconds': 3600}) as response:
            credential = json.load(response)
        try:
            grants = [{'mode': 'persistent', 'pool': 'small', 'cpu': 1, 'memory_bytes': 2**30, 'disk_bytes': 2 * 2**30},
                      {'mode': 'isolated', 'pool': None, 'cpu': 1, 'memory_bytes': 2 * 2**30, 'disk_bytes': 2 * 2**30}]
            with operator.request('PUT', f'/v1/principals/{principal}/policy',
                                  {'roles': ['analyst'], 'permissions': [], 'disabled': False, 'compute': grants}) as response:
                response.read()
            operator.http.close()
            for cohort, name, threads in plan:
                if cohort == 'qualification':
                    qualify(directory, name, threads, credential['token'], os.environ['DUCKFLEET_URL'],
                            live_forecast=args.study in ('prospective-forecast', 'both'))
                else:
                    run_case(directory, cohort, name, threads, credential['token'])
        finally:
            with operator.request('DELETE', '/v1/credentials/' + credential['credential_id']) as response:
                response.read()
    finally:
        operator.http.close()


if __name__ == '__main__':
    main()

"""Generate two independent prewarming workloads and calculate their expected results."""

import hashlib

TABLE = "{{ config(materialized='table') }}\n"
ISOLATED = "{{ config(materialized='table', meta={'platform': {'cpu': 1, 'memory':'2Gi', 'disk':'2Gi'}}) }}\n"


def projects(name):
    if name == "orders":
        return {
            "orders_input": TABLE
            + "select i as id, (i*5+2)%31 as segment, (i*7919+17)%100000+1 as cents from range(1,20001) t(i)",
            "orders_daily": ISOLATED
            + "select segment, count(*)::bigint as n, sum(cents)::bigint as total, sum(id*cents)::bigint as checksum from {{ ref('orders_input') }} group by segment",
            "orders_result": ISOLATED
            + "select segment,n,total,checksum,sum(total) over (order by segment rows unbounded preceding)::bigint as running_total from {{ ref('orders_daily') }}",
        }
    if name != "sensors":
        raise ValueError(f"unknown evaluation project {name}")
    models = {
        "sensor_events": TABLE
        + "select i as id, (i*13+3)%8 as segment, (i*71+23)%4096 as reading from range(1,65537) t(i)"
    }
    for segment in range(8):
        models[f"branch_{segment}"] = ISOLATED + (
            "select segment, count(*)::bigint as n, sum(reading)::bigint as total, sum(id*reading)::bigint as checksum "
            + "from {{ ref('sensor_events') }} where segment="
            + str(segment)
            + " group by segment"
        )
    models["sensors_result"] = TABLE + "\nunion all\n".join(
        "select * from {{ ref('branch_" + str(segment) + "') }}" for segment in range(8)
    )
    return models


def expected(name):
    groups = {}
    count = 20000 if name == "orders" else 65536
    for i in range(1, count + 1):
        if name == "orders":
            segment, value = (i * 5 + 2) % 31, (i * 7919 + 17) % 100000 + 1
        else:
            segment, value = (i * 13 + 3) % 8, (i * 71 + 23) % 4096
        row = groups.setdefault(segment, {"segment": segment, "n": 0, "total": 0, "checksum": 0})
        row["n"] += 1
        row["total"] += value
        row["checksum"] += i * value
    rows = [groups[k] for k in sorted(groups)]
    if name == "orders":
        running_total = 0
        for row in rows:
            running_total += row["total"]
            row["running_total"] = running_total
    return rows


def write_project(path, name, schema):
    models = projects(name)
    files = {
        "dbt_project.yml": f"name: evaluation_{name}\nversion: '1.0'\nconfig-version: 2\nprofile: evaluation\n"
    }
    files.update({f"models/{model}.sql": query + "\n" for model, query in models.items()})
    (path / "models").mkdir()
    digest = hashlib.sha256()
    for filename, content in sorted(files.items()):
        digest.update(filename.encode() + b"\0" + content.encode() + b"\0")
        (path / filename).write_text(content)
    (path / "profiles.yml").write_text(
        """evaluation:
  target: trial
  outputs:
    trial:
      type: duckfleet
      endpoint: "{{ env_var('DUCKFLEET_URL') }}"
      token: "{{ env_var('DUCKFLEET_TOKEN') }}"
      database: lake
      schema: """
        + schema
        + "\n      threads: 4\n"
    )
    return digest.hexdigest()

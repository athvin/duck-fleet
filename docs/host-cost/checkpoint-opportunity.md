# Opportunity for interrupted DuckLake aggregations

**Decision, 2026-12-01 UTC. Stop at the baseline. The authorized incremental cloud spend for this pilot is $0.** Codex owns the product and operations decision for this study under the project owner's delegation. The measured EKS workloads contain no eligible submissions. Fleet-wide eligible paid spend and the frequency of eligible interruptions are unknown. This evidence supports neither building the hosted recovery path nor starting a paid treatment. [The Nov 3–30 cohort](#observed-cohort-nov-330-2026-utc) found zero observed isolated warehouse job submissions and no qualifying SQL among 81 pod allocation requests in the readable history and leaves the decision unchanged.

## What actually ran

All the following samples come from development workloads with known inputs. Each row has its own denominator.

| Sample | Admission result | Size, duration and interruptions |
| --- | --- | --- |
| Private er-dev dbt fan-out, Nov 30 at 10:29–10:37 UTC | 0/16 completed isolated models. Their 80 actual statements comprise 16 table creations from SELECT, 32 other DDL statements and 32 transaction controls. The model body itself groups a channel string and sums a decimal. | 30M source rows, four possible channel keys, 56.90–446.27 s per model. All 16 succeeded. Another capacity request failed before placement. Source file bytes were unavailable. |
| Three six-minute er-dev cost windows, Nov 29 between 07:37 and 07:57 UTC | 0/9 session statements in six isolated worker sessions. Four computed a scalar checksum over 90M generated integers, two used its closed form, and three intentionally failed a cast. Each lacks a grouped DuckLake source. | 0.698–1.158 s caller time per statement, zero infrastructure interruptions. The generated range requires no input object. The original faster-expression overflow occurred before its six-minute window. |
| Compose query history, Nov 30 at 23:11–23:18 UTC | 0/173 actual persistent session statements. The fork rejected all captured SQL shapes. | 157 succeeded, 5 canceled, 4 failed, 6 refused and 1 interrupted. Acceptance to finish ranged from 0.016 to 66.026 s. Group cardinality and input object sizes for this mixed sample are unknown. |
| Published dbt demo with the EKS-pinned client on Kind | 0/39 available compiled statements across 42 node results. A seed and two unit tests lacked compiled SQL in this artifact. Compiled model text precedes adapter materialization. | 40 nodes in the fresh build and 2 in the incremental build. The 30M-row verification took 351.37 s end to end. This fixed-host sample supplies no EC2 charge. |
| Isolated asynchronous warehouse API check on Kind | 0/1 accepted logical job. It selected a bound decimal parameter and a BIGINT NULL without scanning a table. The server verified the result and refused a repeated submission of the same job ID. | One output row. The artifact records a pass, without a per-job duration or a priced host. |

The er-dev query, compute and usage joins identify all 16 model sessions and distinguish the pre-placement failure. Their reservation meter totaled 36,282 micro-USD. That is a development rate-card amount. The host window required to convert it into an EC2 cost was unavailable. [EKS artifact](https://github.com/athvin/duck-fleet/actions/runs/46389696495/artifacts/15370620427) · [Generated SQL and accounting joins](https://github.com/athvin/duck-fleet/blob/9de457bbbc02f9b2bb70f23a70eed63c68ca88de/server/src/harness/accounting_trial.rs)

The Compose interruption was a scalar aggregate over a generated range. It spent 2.029 s from acceptance to terminal status and the engine recorded 2.001 s elapsed. Its workload is ineligible. There is no matching paid-host interval or durable input cursor, so dollars lost and replayed groups are unknown. The Kind hard-eviction example is an interrupted INSERT, also ineligible. The request stayed terminal and its duplicate did not change the row count. [Compose history](https://github.com/athvin/duck-fleet/actions/runs/46533442506/artifacts/15435185903) · [Kind artifact](https://github.com/athvin/duck-fleet/actions/runs/46533442506/artifacts/15434944708) · [Async job and duplicate check](https://github.com/athvin/duck-fleet/blob/ba07a3a072ca4ef9c6077365f6bd863b7a9b4ba8/server/src/harness/jobs.rs) · [Published demo artifact](https://github.com/athvin/duck-fleet-demo-dbt/actions/runs/46546332709/artifacts/15439382804)

## Paid-host denominator

| Nov 29 sample | Whole host window, micro-USD | Allocated to the measured workers | Included failed allocation | Unattributed |
| --- | ---: | ---: | ---: | ---: |
| Shared | 17,280.44 | 250.40 | 68.44 | 17,030.03 |
| Burst | 29,708.77 | 1,073.33 | 312.89 | 28,635.45 |
| Faster | 17,279.93 | 241.83 | 80.47 | 17,038.10 |
| Total, rounded after summing | 64,269.14 | 1,565.56 | 461.80 | 62,703.58 |

The host estimate uses Linux on-demand us-east-2 list rates effective Nov 1. It excludes EBS, network, cluster fees and discounts. The existing host stayed online in each window. The faster expression released worker time earlier. The burst added a second host for 2.073 minutes in EC2, versus 2.158 minutes in Kubernetes. The host-time reconciliation passed its 5% tolerance. A matching final invoice was unavailable. [Raw windows, pricing and coverage](README.md#aws-measurements)

**Eligible share of the priced work attributed to these six workers was 0%** (0 of 1,565.56 micro-USD). Those workers account for 2.436% of the modeled host cost. The remaining 97.564% includes other reservations and unused capacity in unknown proportions. Its eligible share cannot be inferred. Even with zero checkpoint overhead, the largest amount recoverable from the nine known statements is $0. Positive checkpoint overhead can only reduce their net savings. The sample cannot support a fleet spend percentage or a break-even interruption rate.

## Admission replay

The script parses archived text without executing it. It passes the original SELECT text and its referenced relation to the fork's exact admission function. A shape match in historical text requires independent proof of the catalog, snapshot, column types and one-thread plan. Missing SQL and parse errors remain visible. A separate local DuckLake fixture binds the controls on DuckDB 2.0.1. Its accepted table had two BIGINT columns, 4,096 rows, 18 groups including NULL and 15,351 compressed Parquet bytes in the recorded run. A CTE-free average, join, write and lookalike with an INTEGER measure all failed admission. [Pinned fork contract](https://github.com/athvin/duckdb-query-checkpoint/blob/959463e086/tools/query_checkpoint/checkpoint.py#L242)

From the Fleet repository root, the following commands replay the same public artifacts. They require Git, GitHub CLI, curl and uv.

```sh
sample=$(mktemp -d)
curl -fsSL https://raw.githubusercontent.com/athvin/duckdb-query-checkpoint/959463e086df6b9e2141e4b9c42c0de9a6ec71a8/tools/query_checkpoint/checkpoint.py -o "$sample/checkpoint.py"
gh run download 46533442506 -R athvin/duck-fleet -n duckfleet-local-harness-core -D "$sample/core"
gh run download 46389696495 -R athvin/duck-fleet -n duckfleet-aws-evidence -D "$sample/eks"
gh run download 46546332709 -R athvin/duck-fleet-demo-dbt -n published-default -D "$sample/demo"
uv run --no-project --python 3.12 --with duckdb==2.0.1 python \
  prototypes/query-recovery/opportunity.py "$sample/checkpoint.py" \
  --history "$sample/core/query-history.json" --job-detail "$sample/core/jobs-long.json" \
  --eks-fanout "$sample/eks/fan-accounting.json" \
  --dbt-results "$sample"/demo/verify/*/fresh/run_results.json "$sample"/demo/verify/*/incremental/run_results.json
for arm in shared burst faster; do
  bash scripts/ops.sh report-host-cost "docs/host-cost/observations/aws-$arm.json"
done
```

## Deployment evidence

The er-dev warehouse attaches PostgreSQL-backed DuckLake and stores objects under `s3://`. Its Auto Mode deployment checks the existing `gp3` class uses `ebs.csi.eks.amazonaws.com`. All 16 fan-out placements reported `m6a.xlarge`, an AMD x86-64 host, and none reported a new node. The committed pool allows on-demand hosts and consolidates after a minute empty. The burst record confirms an empty host eventually terminated. The actual node disruption reason, notice, SIGTERM timing, volume AZs and replacement attachment times were unavailable. The same facts for production require production records. [AWS deployment checks](../../scripts/aws/deploy.sh) · [Worker attachment](../../server/src/worker.rs) · [NodePool](../../infra/kubernetes/boundary/eks/30-nodepool.yaml) · [AWS M6a hardware](https://aws.amazon.com/ec2/instance-types/m6a/)

A future disposable pool must match the observed catalog, URI scheme, worker architecture and effective EBS class. Record the bound PV's zone and a compatible spare host in that zone before measuring recovery. Record the effective binding mode, pod and node drain budgets and provider events. The fork's current fixture uses a DuckDB catalog and local files. [EKS volume configuration](https://docs.aws.amazon.com/eks/latest/userguide/create-storage-class.html) · [Fork's DuckLake coverage](https://github.com/athvin/duckdb-query-checkpoint/blob/959463e086/tools/query_checkpoint/README.md#run-on-ducklake)

## Frozen decision criteria

Identify asynchronous jobs from the submitting warehouse's accepted receipts and the same principal's durable request details. The public query-history schema carries request and retry IDs, placement and SQL visibility. The durable detail adds `work_kind`. In the Compose replay, one receipt marked `job` matched exactly one history record on its request ID. Both recorded a cancellation on persistent compute after about 66 seconds. The 173-row history above already includes it. Keep missing receipts, undelivered responses, refusals before pod placement and unknown bindings visible when assessing coverage. [System schema](../system-schema-v1.json) · [Job lifecycle](../jobs.md)

1. **Opportunity cohort.** Use all logical isolated warehouse jobs accepted in the 28 complete UTC days from Nov 3 through Nov 30, including failures and retries. Use the warehouse's authorized read-only query and compute history, admission-time catalog bindings, EC2 host intervals through scale-down, provider interruption events and finalized in-scope charges. Join by request, attempt, pod and host in the same window. Export aggregate buckets and unmatched counts. Count each logical job once and retain all its attempts in cost. No representative joined extract was available at this decision.
2. **Bound the opportunity first.** Count only eligible, attributable work. Bound savings using removable paid host time, avoided replay and the price difference for eligible capacity, then subtract observable pin, retention, recovery and fallback costs. Prevent double counting of replay already included in host time. If the best plausible case cannot beat the economic gate, stop. Unattributed spend remains an explicit unknown.
3. **Matched comparison if reopened.** Use ordinary on-demand, Spot with full retry, and Spot with checkpoint/resume plus on-demand fallback. Match the snapshot, typed results, concurrency, worker size and work offered. Stratify by stock wall time (up to 60 s or over 60 s), and separately report a high-cardinality boundary stratum (at least 3M keys). Assign boundary cases to that stratum first. Counterbalance policy order over 24 matched blocks per stratum, retaining every failure. Include no-loss blocks, single losses early/mid/late in the scan and repeat loss. Freeze the mix from measured fleet history before treatment and report each condition separately. A frequency unsupported by fleet records cannot justify a fleet-wide saving.
4. **Recovery and economics.** Allow at most eight row groups replayed per loss, including a partially read group, and at most 180 s from node loss to the first newly decoded group on the replacement. Require zero incorrect or duplicate logical results. All-in cost per successful eligible job must fall at least 15% relative to the cheapest control meeting the same service targets, with p95 end-to-end completion at most 110% of that control. Calculate cost from all attempts through scale-down, including storage, object requests, pinning, fallback and idle host time. If uncertainty crosses either gate, record an inconclusive result.

The current $0 cap permits offline analysis of existing records. Any future nonzero cap needs an updated, recorded decision before treatment. [Board opportunity ticket](https://github.com/users/athvin/projects/3/views/1?pane=issue&itemId=324014933)

## Observed cohort, Nov 3–30 2026 UTC

Recorded 2026-12-02 UTC. **The stop decision stands.** The only readable deployment history contains no eligible statement, so the largest recoverable paid amount it supports is $0 before checkpoint overhead. The history covers 13% of the frozen window for one of two deployments and contains no customer workload. It does not satisfy criterion 1 and supports no fleet figure.

### Coverage

| Deployment | Read | Retained history |
| --- | --- | --- |
| `duckfleet-demo` | Operator listener through a port-forward. Six keyset pages of query history, durable request detail for every isolated statement, and compute history through system SQL. | Namespace created Nov 27 08:13 UTC. History IDs 1–2,867 are contiguous. Retention is 0 days (keep everything) and its last run pruned 0 rows. Statements were accepted from Nov 27 08:16:31 to Nov 29 08:59:09 UTC, in 12 distinct UTC hours. Nothing was recorded on Nov 30. |
| `duckfleet-dev` | Not read. The deployment is suspended: its gateway, workers and PostgreSQL have zero replicas. The history is at rest on the us-east-2c volume. Reading it requires a resume, which is a write. Another trial resumed it briefly on Dec 2, and it was suspended again before this study could read it. | Namespace created Nov 10 21:44 UTC, so it cannot cover Nov 3–10 either. |

**Covered window: `duckfleet-demo` from Nov 27 08:13 UTC to Dec 1 00:00 UTC, 3.66 of 28 days.** Every submission came from the `bootstrap-admin` or `demo-analyst` development principal. The cohort includes the 16-model invocation `01a225c8-e953-7090-85bf-9ae6a4b3ef16` of Nov 29 05:31 UTC and the eight checksum workers of the Nov 29 priced windows (six measured, two in the overflow attempt). Those windows ran in this namespace. Nothing below is extrapolated to the 28 days or to the fleet.

### Admission replay, warehouse submissions and pod allocations

Observed rows come from the gateway's history. Synthetic rows come from the local DuckLake fixture in `opportunity.py`.

| Measure | Result |
| --- | --- |
| Synthetic controls | Unchanged. The BIGINT count-and-sum fixture is eligible. The wrong measure type, CTE-free average, join and write are rejected. 4,096 rows, 18 keys including NULL, 15,351 Parquet bytes. |
| Observed statements | 0/2,867 eligible: 420 isolated, 2,447 persistent. No SQL text was unavailable or unparsable by the fork's parser. |
| Isolated pod allocation requests | 81 requested, 79 placed. Of the placed pods, 77 ran statements and two ran none. Two requests were refused before placement. Sixty-eight requests carried a dbt model ID. |
| Isolated warehouse job submissions | All 420 isolated statement details identify interactive work. The observed count of asynchronous warehouse submissions is zero. Their eligible percentage is undefined. The report joins durable request detail by attempt ID and counts distinct logical IDs so retries of a submission count once. Only attempts recorded in the selected window contribute. |
| Allocated cost | The 79 placed pods account for 46,044–80,168 micro-USD. The range uses worker-ready-to-retirement and request-to-retirement. None of the observed statements met the SQL shape. Pods without statements are counted separately. The sample provides no allocated cost per successful warehouse job. |
| Failed attempts | Eight allocations contain a failed statement: nine isolated failures (eight `sql_error`, one `out_of_temp_disk`). Their 1,552–3,260 micro-USD remain in the total. Eleven persistent statements also failed. |
| Duration | Placed allocation wall time was 11.8–320.8 s, median 30.6 s and p95 78.9 s. Each had 0–8 statements, median five. Isolated engine time totaled 160.0 s, with a median of 5.5 ms per statement, p95 1.67 s and maximum 28.4 s. |
| Input size | Isolated statements scanned 0–30.0M rows (median 0, p95 1.875M) and read 0–712 MB (p95 339 MB), 13.8 GB in total. |
| Key cardinality | Undefined. No statement contained an eligible grouped aggregate. No isolated statement returned more than one row. |
| Interruption frequency | 0/2,867 statements canceled, interrupted, timed out or lost. 0/79 placed pods failed. |

| Rejected statement shape | Isolated | Persistent |
| --- | ---: | ---: |
| Transaction control | 132 | 609 |
| CREATE, ALTER or DROP | 207 | 307 |
| INSERT, DELETE or MERGE | 2 | 32 |
| SELECT from a table function | 53 | 1,076 |
| SELECT from a subquery | 7 | 179 |
| SELECT without FROM | 8 | 11 |
| SHOW or DESCRIBE | 0 | 36 |
| SELECT from one table, wrong shape | 11 | 196 |
| Multiple statements | 0 | 1 |

The fork admits a SELECT only. As a heuristic upper bound, the script also unwraps each CREATE query body and submits it to the same admission function. The 40 isolated bodies yield 0 matches: 18 single-table queries of the wrong shape, 11 joins and 11 without FROM. The other 31 CREATE statements had no query body. Of the 41 persistent bodies, 30 yield 0 matches and the heuristic could not parse the other 11.

### Paid-host denominator

All 81 compute-history rows come from the `worker_lifecycle` source, so none records a node, instance type or scheduling time. The script lists each allocation's possible hosts by time: every DuckFleet pool host alive between its request and retirement. CloudTrail supplies the pool's hosts, and the CUR supplies their price. Each DuckFleet pool host from Oct 25 to Dec 1 was an on-demand m6a, which has one price per vCPU and per GiB at every size. Therefore the README's half-CPU, half-memory allocation is exact even though 58 placed allocations had 2–10 possible hosts. The allocation costs 21,600 micro-USD per requested vCPU-hour plus 5,400 per GiB-hour.

The November CUR is final. All 178,499 lines carry an invoice ID, and each unblended DuckFleet pool charge equals its public on-demand cost. The DuckFleet pool's first host launched on Nov 19 at 08:52 UTC. Before then, DuckFleet pods shared other pools and the CUR cannot separate them.

| CUR scope | Hosts | EC2 | Auto Mode management | Other lines |
| --- | ---: | ---: | ---: | ---: |
| DuckFleet pool, Nov 19–30 | 177 | 17,544,792.07 | 2,105,778.29 | 208,338.77 |
| Covered window, from Nov 27 08:00 UTC | 109 | 16,599,623.67 | 1,992,336.20 | 171,717.52 |

The cohort's allocation is 0.25–0.43% of the covered window's EC2 and management charges. One continuously running host accounts for 91% of its EC2 charge. The remainder covers the demo's standing gateway, PostgreSQL and persistent worker, the `duckfleet-dev` harness deployments and idle capacity, in unknown proportions.

### Host reconciliation

All amounts are in micro-USD from finalized CUR lines. Each line is apportioned evenly across the portion of its hour during which the instance existed. Each launch, termination and pool tag comes from CloudTrail. Each of the pool's 177 terminated hosts from Oct 25 to Dec 1 was terminated by `AWSServiceRoleForAmazonEKS`.

| Host | Paid | Recorded work | Result |
| --- | --- | --- | --- |
| `i-0d63e88f87e7f59ad`, m6a.4xlarge, us-east-2a. Launched Nov 28 00:02:21 and terminated 00:05:27 UTC. | 0.050833 h (183.0 s) at $0.6912/h: 35,135.77 EC2 + 4,216.09 management = 39,351.86 | It was the only pool host large enough for the three 14 vCPU/56 GiB pods that ran on it in turn. Two pods executed nothing and one executed one 371 ms statement. A 64 vCPU request was refused between them without placement. | Allocation is 7,044.76–13,047.90, or 20–37% of the EC2 line. The statement's engine time is 62.33. The host stayed up 83 s after the last retirement. No interruption occurred. |
| `i-0de2dfcec1a061f2a`, m6a.xlarge, us-east-2a. Launched Nov 27 08:14:30 UTC and still running. Nov 29 21:00–22:00 UTC. | 1.0 h: 172,800 EC2 + 20,740 management = 193,540 | No statement or pod request was recorded. No other pool host was alive. `duckfleet-dev` could not run its PostgreSQL volume on this host because the volume is in us-east-2c. No AWS harness run was deploying: the previous one ended at 19:57 UTC, and the next two, at 22:23, failed before deployment. | Idle. The full amount paid for standing capacity. In November this host billed 87.7575 h: 15,164,496 EC2 + 1,820,091 management. The demo recorded statements or pod requests in 12 of those hours. |
| `i-0de2dfcec1a061f2a` during the Nov 29 07:00 UTC hour | 1.0 h: 172,800 EC2 + 20,740 management | This was the only pool xlarge alive during that hour. It is therefore the existing host in all three priced windows. | Time apportionment reproduces each window's modeled host cost to 0.01 micro-USD because the unblended rate equals the list rate. Auto Mode management adds 2,074.05 per window, 12.0% outside the model's boundary. |
| `i-010d7338ff2def39d`, m6a.2xlarge, us-east-2a. Launched Nov 29 07:44:01 and terminated 07:46:03 UTC. | 0.033056 h (119.0 s): 11,424.15 EC2 + 1,370.83 management | The burst arm's additional host. Kubernetes recorded 129.5 s and EC2 instance states 124.4 s. | The model priced 12,428.35 from the Kubernetes interval, 8.8% high. With the billed line the burst window is 28,704.56 EC2 versus 29,708.77 modeled, −3.38%. That is within the README's 5% charge tolerance. Management raises it to 32,149.44. The measured workers' 1,073.33, including 312.89 failed, is 3.7% of the billed window. |

The covered window contains no interrupted job, so no interruption can be tied to a paid interval. The only recorded interruption remains the ineligible, unpriced Compose query above. The idle hour and the 4xlarge show that paid capacity without SQL is common in this sample. Eligible paid work is still 0, so faster recovery has nothing to save here.

### Reproduce

The commands are read-only against Kubernetes and AWS: a port-forward, Secret, CloudTrail lookups and one S3 object read. The CloudTrail lookups take several minutes. The export holds tenant SQL, so keep its directory private and delete it afterwards. The `report` output contains aggregates and IDs only.

```sh
sample=$(mktemp -d); chmod 700 "$sample"
cohort() { uv run --no-project --python 3.12 --with duckdb==2.0.1 python prototypes/query-recovery/cohort.py "$@"; }
(umask 077; kubectl --context er-dev-admin -n duckfleet-demo get secret duckfleet-dev \
  -o jsonpath='{.data.DUCKFLEET_TOKEN}' | base64 -d > "$sample/token")
kubectl --context er-dev-admin -n duckfleet-demo port-forward --address 127.0.0.1 svc/server 18480:8080 &
forward=$!; sleep 3
cohort export --url http://127.0.0.1:18480 --token-file "$sample/token" --out "$sample/demo"
kill "$forward"; rm "$sample/token"
for event in RunInstances TerminateInstances; do
  AWS_PROFILE=er-platform aws cloudtrail lookup-events --region us-east-2 --output json \
    --lookup-attributes AttributeKey=EventName,AttributeValue=$event \
    --start-time 2026-10-25T00:00:00Z --end-time 2026-12-01T06:00:00Z > "$sample/$event.json"
done
export_arn=$(AWS_PROFILE=er-platform aws bcm-data-exports list-exports --region us-east-1 \
  --query "Exports[?ExportName=='er-cur2'].ExportArn" --output text)
read -r bucket prefix <<< "$(AWS_PROFILE=er-platform aws bcm-data-exports get-export --region us-east-1 \
  --export-arn "$export_arn" --query 'Export.DestinationConfigurations.S3Destination.[S3Bucket,S3Prefix]' --output text)"
AWS_PROFILE=er-platform aws s3api get-object --region us-east-2 --bucket "$bucket" \
  --key "$prefix/er-cur2/data/BILLING_PERIOD=2026-11/er-cur2-00001.snappy.parquet" "$sample/cur.parquet"
curl -fsSL https://raw.githubusercontent.com/athvin/duckdb-query-checkpoint/959463e086df6b9e2141e4b9c42c0de9a6ec71a8/tools/query_checkpoint/checkpoint.py -o "$sample/checkpoint.py"
cohort report "$sample/checkpoint.py" --sample "$sample/demo" --cur "$sample/cur.parquet" \
  --cloudtrail "$sample/RunInstances.json" "$sample/TerminateInstances.json" \
  --host-window i-0d63e88f87e7f59ad,2026-11-28T00:02:21Z,2026-11-28T00:05:27Z \
  --host-window i-0de2dfcec1a061f2a,2026-11-29T21:00:00Z,2026-11-29T22:00:00Z \
  --host-window i-0de2dfcec1a061f2a,2026-11-29T07:37:53.889847Z,2026-11-29T07:43:53.898941Z \
  --host-window i-0de2dfcec1a061f2a,2026-11-29T07:43:53.900425Z,2026-11-29T07:49:53.909051Z \
  --host-window i-0de2dfcec1a061f2a,2026-11-29T07:50:32.804189Z,2026-11-29T07:56:32.802731Z \
  --host-window i-010d7338ff2def39d,2026-11-29T07:43:53.900425Z,2026-11-29T07:49:53.909051Z
cohort report "$sample/checkpoint.py" --sample "$sample/demo" --cur "$sample/cur.parquet" \
  --cloudtrail "$sample/RunInstances.json" "$sample/TerminateInstances.json" --from 2026-11-27T08:13:27Z
```

The CUR export overwrites its November object if AWS later applies refunds, credits or support fees. The figures above use the object delivered on Dec 2 at 02:23 UTC. To include `duckfleet-dev`, read its history while a harness deployment is running, or after an operator resumes it, and repeat the export through that namespace's port-forward.

### Card criteria after this cohort

1. Synthetic fixtures and an observed replay now report job share, paid share, duration, input size and interruption frequency. The criterion remains open. The observed sample covers 13% of the window for one deployment, contains no customer submission, and has no defined key cardinality.
2. A shared host, an idle hour and an idle short-lived host are reconciled against the finalized CUR, with failed attempts retained. The savings bound is $0, and the stop decision is published. The criterion remains open because the covered history contains no interrupted job to reconcile.
3. There is no production deployment. `duckfleet-dev` and `duckfleet-demo` on `er-dev` are the only DuckFleet deployments. On Dec 2 `er-dev` had no other DuckFleet namespace, and `er-prod` had no DuckFleet namespace or node pool. CloudTrail from Oct 25 to Dec 1 shows no DuckFleet pool host launched in `er-prod`. The production facts are therefore the `er-dev` facts in [Deployment evidence](#deployment-evidence) and the card: a PostgreSQL-backed DuckLake catalog, `s3://` objects, amd64 m6a hosts under EKS Auto Mode, the `gp3` class with `ebs.csi.eks.amazonaws.com` and WaitForFirstConsumer, PostgreSQL volumes in us-east-2a for the demo and us-east-2c for dev, and termination by `AWSServiceRoleForAmazonEKS` for all 177 pool hosts terminated in that window. Disruption reasons and SIGTERM timing remain unrecorded.

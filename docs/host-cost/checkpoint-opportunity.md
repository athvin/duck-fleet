# Opportunity for interrupted DuckLake aggregations

**Decision, 2026-12-01 UTC. Stop at the baseline. The authorized incremental cloud spend for this pilot is $0.** Codex owns the product and operations decision for this study under the project owner's delegation. The measured EKS workloads contain no eligible submissions. Fleet-wide eligible paid spend and the frequency of eligible interruptions are unknown. This evidence supports neither building the hosted recovery path nor starting a paid treatment.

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

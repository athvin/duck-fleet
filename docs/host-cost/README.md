# Reconcile worker allocations with host uptime

Run the operator report against observations from the same deployment and time
window. It runs offline. This example uses a recorded single-host trial.

```sh
bash scripts/ops.sh report-host-cost docs/host-cost/observations/single-host-shared.json
```

## Prepare the observation file

Use offset-bearing RFC 3339 timestamps. Each interval includes its start and
excludes its end. A completion is counted in the window in which its attempt
ended. The report clips intervals at the window boundaries. Keep the observation
window open through scale-down, including any time after the last worker exits.

| Field | What to record |
| --- | --- |
| `window` | `from` and `until`. Use equal-length windows for comparative trials. |
| `cost_boundary` | Host population, charged resources and exclusions. |
| `host_source`, `placement_source` | How the host and worker intervals were observed. |
| `host_coverage_complete`, `placement_coverage_complete` | Whether the evidence covers all relevant host and worker reservations within the boundary. |
| `hosts[]` | Stable instance or machine ID, `host_type`, window, CPU capacity, memory in bytes, and optional `hourly_micros`. Split an interval at a capacity or price change. Repeated, overlapping intervals for the same machine are rejected. |
| `placements[]` | Unique `attempt`, logical `workload`, `host`, allocation window, requested `cpu` and `memory_bytes`, and `outcome` of `succeeded`, `failed` or `unfinished`. A null host or workload records missing attribution. |
| `currency`, `price_source` | Three-letter currency and rate basis, such as a dated provider estimate or operator price. Omit the rate when a price is unknown. A rate of zero explicitly prices the host at zero. |
| `reference` | Independent source, matching window and cost boundary, optional `host_minutes_by_type`, and optional finalized compute charge in millionths of the specified currency. |

For Kubernetes, map the pod's scheduled node to its provider instance ID. Take
pod sizes, timestamps and model or invocation labels from compute history. Use
the scheduler and node inventory to add other reservations, including system
pods when those are in scope. For an unlabelled reservation, supply a null
workload. On a single host, use the machine's uptime and process or container
reservation intervals. A worker-only cost estimate cannot supply host uptime.

## Read the results

The report splits host time at each change in placement. It allocates CPU and
memory in proportion to requested capacity. When total requests exceed a
resource's capacity, it prorates that resource and records the excess in
`oversubscribed_cpu_seconds` or `oversubscribed_gib_seconds`. It assigns half
the host price by CPU share and half by memory share. These fractions attribute cost according to reserved capacity. Workloads, idle capacity
and unattributed capacity sum to the observed host total in each dimension.

Unused capacity counts as idle when all placements are known. Incomplete
placement coverage moves the remainder to unattributed. Placements that cannot
be matched to a host are listed with their uncovered duration and resource
requests. A missing price leaves `cost_micros` null. `known_cost_micros` reports
the priced portion. `failed_attempt_capacity` is a subset of a workload's
allocation. Its cost contributes to `allocated_cost_per_success_micros` so
retries count toward the cost of completed work. The whole-window cost per
success includes idle and unattributed host capacity. A zero-completion window
retains the spend and has a null per-success ratio.

The reference comparison reports the difference for every host type. A
`reconciled_charge` of true requires complete host coverage, every type's
host-minutes within 5%, and an independent finalized in-scope charge within 5%
of the total. Missing billing data leaves the report usable for resource
accounting and the charge unreconciled.

## Single-host measurements

On 2026-11-29 UTC two concurrent DuckDB processes each evaluated the checksum
of 90 million integers. Both returned 4,319,999,770. One additional attempt
failed a type conversion in each window. The first run gave each process one
thread and 1 GiB. The second gave each three threads and 1 GiB. The third used
one thread and a closed-form expression for the same checksum. Each window
lasted 15 seconds on one eight-logical-CPU, 24 GiB Apple host. The assigned
resources are DuckDB settings. Other processes on the machine are unmeasured.

| Run | Host-minutes | Allocated CPU-seconds | Completed | Failed |
| --- | ---: | ---: | ---: | ---: |
| Two shared one-thread workers | 0.2501 | 1.171 | 2 | 1 |
| Two shared three-thread workers | 0.2502 | 3.366 | 2 | 1 |
| Faster one-thread query | 0.2501 | 0.181 | 2 | 1 |

The host's boot timestamp was constant throughout. Its observed uptime agreed
with an independent monotonic clock to within 5% in all three windows. The
faster query released worker capacity earlier and used the same 15 seconds of
host uptime. The monetary amount is unknown. The observation files include the
raw interval boundaries used for these figures.

## AWS measurements

Two concurrent isolated workers ran the single-host checksum on the development
EKS deployment in us-east-2. Each arm included two successes and one intentional
conversion error on the first worker before its successful query. Each window
lasted six minutes, including scale-down. The shared and faster arms requested
one vCPU and 1 GiB per worker. The burst requested three vCPUs and 1 GiB each.
An earlier attempt at the faster expression overflowed an integer. Both workers
were closed before starting the recorded window with a BIGINT expression.

| Arm | Host-minutes by type (xlarge / 2xlarge) | Allocated CPU-s / GiB-s | Unattributed CPU-s / GiB-s | Median caller query / open through close (s) |
| --- | ---: | ---: | ---: | ---: |
| Shared | 6.0002 / 0 | 33.39 / 33.39 | 1,406.65 / 5,726.76 | 0.952 / 20.037 |
| Burst | 6.0001 / 2.1577 | 165.13 / 55.04 | 2,310.60 / 9,847.88 | 1.040 / 41.117 |
| Faster | 6.0000 / 0 | 32.24 / 32.24 | 1,407.75 / 5,727.73 | 0.936 / 19.863 |

The price basis was the AWS Price List effective November 1, 2026, for shared
tenancy, on-demand Linux EC2. The m6a.xlarge was $0.1728/hour and the
m6a.2xlarge was $0.3456/hour. The boundary includes the registered DuckFleet
node pool and excludes EBS, network, cluster fees, discounts and other pools.
All sampled DuckFleet hosts and both controlled workers are represented. Other
pods were outside the placement measurement, so unused or shared capacity is
unattributed. All six workers returned the expected checksum. Monetary columns
below are millionths of one USD.

| Arm | Existing DuckFleet worker estimate | Whole host window | Allocated to workers (failed portion) | Whole window per observed success |
| --- | ---: | ---: | ---: | ---: |
| Shared | 494 | 17,280.44 | 250.40 (68.44) | 8,640.22 |
| Burst | 1,683 | 29,708.77 | 1,073.33 (312.89) | 14,854.39 |
| Faster | 501 | 17,279.93 | 241.83 (80.47) | 8,639.97 |

The existing estimate sums the two compute-history entries at the deployment's
`local-dev-1` worker rate. The allocation column applies the host rate and
equal CPU and memory weights. The per-success figure divides the whole host
estimate by the two observed successes and includes the failed attempt.
Deployments with complete placement coverage also get a whole-window ratio
over all successes.

Kubernetes node intervals were checked against EC2 launch times and sampled
instance states for the discovered instances. The existing m6a.xlarge stayed
up in all three windows. In the burst EC2 recorded 2.0729 minutes for the
additional m6a.2xlarge and then reported it terminated. Kubernetes recorded
2.1577 minutes, 4.09% higher. At the same list price, those additional 5.09
seconds explain a difference of 489 millionths of a dollar. Polls were spaced
three seconds plus request time. Very short-lived instances between node polls
could escape both series. The per-type differences met the 5% host-time target.
A matching finalized EC2 charge was unavailable, so all three reports return
`reconciled_charge: false`. The faster expression reduced worker execution
from 239–247 ms to 6–9 ms while the baseline host stayed online for the full
six minutes.

The three `observations/aws-*.json` files contain the intervals, rates and EC2
reference used to generate the host columns. Run the same operator command
against each file to inspect per-workload results and coverage.

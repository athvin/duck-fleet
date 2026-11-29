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

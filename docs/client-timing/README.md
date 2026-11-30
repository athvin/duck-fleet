# Measure DuckFleet request latency

Use `direct.py` with a DuckFleet analyst token and an HTTP or HTTPS endpoint. The probe verifies the Arrow result of a parameterized lookup or an aggregation. Each request carries a UUID that also identifies its server history row. The local stopwatch starts before session setup and stops after it verifies the end of the Arrow stream. Session close and the subsequent history reads have separate accounting.

The client needs Python and PyArrow. The recorded run used PyArrow 25.0.1. From the repository root, with `DUCKFLEET_URL` and `DUCKFLEET_TOKEN` set, run

```sh
python3 docs/client-timing/direct.py --sessions reused --requests 50 --callers 4 --workload lookup --trace --output run.json
python3 docs/client-timing/report.py --reused-only run.json
```

Use `--sessions fresh` to open a session per request and `--workload aggregate` for the 10-million-integer sum. `--compute '{"mode":"persistent","pool":"small"}'` selects a named pool. A permitted isolated compute request can use the same option. To measure the overhead of client timestamps, run matched traced and untraced arms with `--history` on both. This retrieves the server detail after the workload in both arms. Alternate the arm order between runs. Pass multiple JSON files from the same scenario to the reporter to pool their individual observations.

## Read a report

The four non-overlapping client intervals cover setup, submission until the first payload byte, the first byte until the first usable Arrow record batch, and consumption through the end of the stream. A reused session has zero opening cost. The reported phase medians and p95s are computed separately so their sums can differ from wall-time percentiles. Client durations use a monotonic clock. Server durations use pairs of timestamps from the server.

The submission interval includes the server queue, preparation and execution. The server spans and engine profile help explain it and must be kept separate from the four client intervals. The difference between first-byte latency and the recorded server span includes network and unobserved handoff time. Overlapping server execution and delivery can produce a negative difference. The raw rows retain that value. Across concurrent callers, aggregate request work can exceed wall time.

A report retains partial requests and their last observed client phase. Missing server timestamps are counted separately from client errors. A canceled or disconnected HTTP request can have a different terminal server outcome. Use the shared request ID to examine both observations.

When comparing session lifetimes at the same offered load, set `--interval-ms`
to the same positive interval in both arms. Each caller schedules its requests
from the first start on its own monotonic clock. A late caller records its
`arrival_lag_ms` and continues on the original schedule. The per-request
`client_ms` clock still starts when the caller begins work. Add the arrival lag
to measure from the scheduled start. The summary reports p50 and p95 arrival
lag so a missed schedule is visible. Without `--interval-ms`, the caller starts
the next request as soon as the preceding request and any close finish.

Choose `matched-lookups` when dispatching the disposable client timing
workflow for a persistent-worker comparison. Each session policy runs first in two of
the four paired blocks. Each arm sends 16 single-caller lookups per
block at the selected four- or eight-second interval. The artifact retains all 128 requests,
their scheduled arrival lag and the identity of the worker that served them.

## Single-host measurements

These measurements used a native DuckFleet gateway and persistent small worker at revision `20de8cf`, PostgreSQL and a local DuckLake catalog on an eight-core Apple M2. The client used loopback. Four paired blocks alternated ordering, using 20 requests per caller in a reused session. The table excludes the opening request of each session for the warm comparisons. The host was also running a separate ingest benchmark.

| Warm lookup | Requests per arm | Baseline p50 / p95 | Traced p50 / p95 |
| --- | ---: | ---: | ---: |
| One caller | 76 | 16.38 / 17.34 ms | 16.30 / 18.03 ms |
| Four callers | 304 | 39.17 / 43.08 ms | 39.26 / 52.53 ms |

All 380 traced warm lookups had complete client and server observations and reconciled within the experiment tolerance. In the four-caller traced runs the pooled selected request work was 12.57 s over 4.54 s of run wall time, including the extra opening requests and closes. The 9.45 ms increase in four-caller p95 exceeded the 5 ms investigation threshold. In all four traced blocks, the request at the client p95 spent 25–42 ms in the server queue. The original untraced arm collected client elapsed time only.

A second run collected server history in both arms after each block. Across 1,120 warm reads per arm at four callers, client p95 was 147.64 ms for baseline and 530.86 ms for tracing. Server p95 was 131.73 ms and 499.32 ms respectively. Since the two arms ran at different times and the server spans moved with the client measurements, we repeated the comparison in shared time windows.

In each of eight shared windows, two callers collected phase timestamps and two collected baseline times. Their assignments reversed in the next window. Each arm contributed 560 warm reads. The host also had compiler processes consuming CPU. Client p95 was 800.81 ms for baseline and 805.13 ms for tracing. The 4.32 ms difference was below the predefined investigation threshold. Median client time was 600.97 ms and 600.58 ms respectively. All 560 traced rows reconciled. These measurements isolate the comparison on this loaded host. They leave deployment-wide overhead open.

Run `python3 docs/client-timing/overhead.py --output paired` for the shared-window comparison, then pass `paired/*-baseline.json` and `paired/*-traced.json` to separate invocations of `report.py --reused-only`. Both arms share the same run wall time. [Full per-phase measurements](single-host.json)

| Separate traced workload | Callers | Requests | Client p95 |
| --- | ---: | ---: | ---: |
| Fresh-session lookup | 1 | 25 | 37.98 ms |
| Fresh-session lookup | 4 | 100 | 84.68 ms |
| Reused-session aggregation, including first request | 1 | 25 | 27.02 ms |
| Reused-session aggregation, including first requests | 4 | 100 | 103.58 ms |

The setup and consumption controls each used 15 fresh-session lookups with an injected 150 ms pause. Setup p95 was 177.67 ms for the setup control. Consumption p95 was 155.07 ms for the consumption control. Use `--setup-delay-ms 150` or `--consume-delay-ms 150` with `--trace` to repeat them. A separate read held the worker until another request reached the engine queue. Releasing the holder allowed the submitted read to finish with 564.13 ms of recorded queue time. Canceling a queued read returned a partial client report and a canceled server outcome. Closing the client socket while a second read was queued returned a partial client report and a refused server outcome. Both clients last observed submission. Run `python3 docs/client-timing/queue_cases.py --output cases.jsonl` on a disposable single-worker small pool to repeat the three cases.

The **Disposable client timing** workflow runs a direct-client trial in a
disposable Kind cluster. It measures lookups and aggregations on
persistent and isolated workers, with one and two callers opening fresh or
reused sessions. Each caller makes three checked requests per combination.
The workflow artifact contains the raw request records and
`summary.json` under the run's directory, including the reused-session measurements after
the opening request. The client connects through the runner's loopback
port-forward, so these times include that forwarding path.

In the [first Kind run](https://github.com/athvin/duck-fleet/actions/runs/46387595572),
all 72 requests returned the expected result and reconciled to caller elapsed time
within the larger of 50 ms or 5%. Across the four fresh-session conditions in each
mode, median setup was 1.75–2.91 s on persistent workers and 8.03–9.46 s on
isolated workers. After the first request on each reused session, median lookup
wall time with one caller was 197 ms on persistent and 223 ms on isolated
compute. Each of those last two medians has just two observations. The
[raw results and per-condition summaries](https://github.com/athvin/duck-fleet/actions/runs/46387595572/artifacts/15362186482)
include sample counts and p95s. The cross-client experiment still needs dbt
phase measurements and blinded reviewer scores.

## Blinded diagnosis

On a disposable single-worker small pool, run
`python3 docs/client-timing/review.py generate review`. It executes ten fresh
measurements with a randomly ordered delay in session setup, the worker queue
or result consumption. The extra client clock readings and history refer to
the same request in both reports. A queue interval sits inside the client’s
submit-to-first-byte interval. Adding them would count that time twice.

Give a reviewer `baseline.csv` and a copy of `answers.csv`. Ask which phase
accounts for most of each caller’s delay. Enter `setup`, `queue`,
`consumption`, or `unknown`. Collect the completed baseline answers before
giving the same reviewer `instrumented.csv` and a fresh answers file. Keep
`private/key.json` with the experiment operator. It contains the seed,
injections, and request IDs needed to audit the cases.

Score each submission with
`python3 docs/client-timing/review.py score review/private/key.json answers.csv`.
Record both scores, the reviewer count, client and deployment. The proposed
instrumented gate is at least nine correct diagnoses out of ten. This packet
exercises the direct HTTP/Arrow client on the deployment where it is generated.

### dbt transport timing

Dispatch the **Disposable client timing** workflow with study `dbt-transport`.
The workflow verifies a Linux dbt build from the pinned experimental fork
revision, then uses an expiring analyst credential in the disposable cluster.
If the default artifact expires, supply a new build run from that same revision.

Each invocation runs two lookup and two aggregation models on each of the small
persistent pool and isolated workers. Each model checks three single-row results
in one session. The first read includes any lazy setup inside the macro call.
The other two reuse the session. The two invocations use one and four dbt
threads. The artifact records the dbt process wall time, summed model spans,
summed in-worker execution time, and summed query intervals separately. Concurrent spans can overlap.

Each request includes the parent process's monotonic stopwatch around dbt log
markers, client-local cumulative times to headers, first body, first decoded
batch and consumption, and the exact gateway request and session IDs. The
reconciliation check compares the stopwatch with query time plus any session
open inside the bracket and any synchronous close of the previous session on
the same handoff. The per-model open time is counted once. The incoming model
ID ties each handoff to the worker that incurred it. Times from
dbt's log events help locate gaps before and after the transport operations.
The execute envelope, worker dispatch and first HTTP open attempt are recorded
separately. The isolated pod request and dbt first open attempt use different process
clocks on the same Kind host.

### Short reads inside dbt models

Run `dbt_short_reads.py OUTPUT_DIRECTORY` with the experimental dbt binary
on `PATH` and an analyst's `DUCKFLEET_URL` and `DUCKFLEET_TOKEN`. Use a
disposable gateway with one persistent small worker, a writable trial schema
and visibility into the analyst's own history. The script creates a unique
schema per invocation and removes it after the checks. The output directory
must be new. To regenerate the summary from eight saved invocations, pass
`--summarize-only`.

Each of four paired blocks runs one and four dbt threads in alternating order.
Fourteen models execute a lookup. Fourteen other models sum a repeating integer
sequence over 40 million rows. Each model checks three results on its own
session. The first call can close the preceding session on a reused dbt thread
and open the new one. The two later calls reuse the model's session.

| Native gateway, caller median / p95 in ms | First read (56) | Later read (112) |
| --- | ---: | ---: |
| One thread, lookup | 367 / 398 | 40 / 49 |
| Four threads, lookup | 388 / 655 | 92 / 235 |
| One thread, aggregate | 423 / 563 | 95 / 127 |
| Four threads, aggregate | 624 / 856 | 282 / 425 |

All 672 requests on one worker generation reconciled to the independent
stopwatch. On one thread the median close before a fresh lookup was 282 ms.
At four threads the median queue time for a reused lookup rose from 6 to 58 ms.
The median full invocation took 16.85 s at one thread and 8.99 s at four.
The timed dbt processes occupied 1.13 and 0.60 minutes on the local host across
their four invocations. These are observation windows on a shared development
machine. The comparison preserves separate model transactions. [Per-block results](dbt-short-read-native.json)

### Match dbt SELECT arrivals across worker revisions

Start the two disposable local gateways described in the idle-close comparison workflow. Set
`DUCKFLEET_CONTROL_URL` and `DUCKFLEET_CANDIDATE_URL` to their loopback HTTP addresses and
supply their shared fixture bootstrap secret through `DUCKFLEET_TOKEN`. Place the experimental
dbt binary from the recorded revision on `PATH`. Each gateway gets its own expiring analyst.
Run the driver using Python with PyArrow 25.0.1.

```sh
python3 docs/client-timing/idle_close_paced.py /tmp/duckfleet-paced-comparison
```

Four paired blocks alternate revision order and thread order. Each dbt invocation runs fourteen
models with three verified lookups each. The loopback forwarder schedules model SELECTs every
600 ms at one thread and every 250 ms at four. It forwards session opens, closes and metadata
requests immediately. Each measured request retains its caller bracket, slot, actual send time
and intentional hold. The summary reports unadjusted caller time, caller time less that hold,
and the time from the scheduled send to the caller's result. A p95 send lag above 50 ms makes
the matched-rate interpretation inconclusive for that cell.

The [first native comparison](idle-close-paced-native.json) and
[repeat](idle-close-paced-native-repeat.json) both recorded 336 verified reads per revision.
They agreed on faster first reads. The pooled p95 for subsequent four-thread reads changed
from 61 to 56 ms in the first comparison and from 55 to 59 ms in the repeat. The repeat crossed
the study's 5% regression threshold.

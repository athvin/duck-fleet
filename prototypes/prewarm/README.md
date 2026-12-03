# Isolated-worker readiness replay

Run all four preparation policies against the same dbt dispatches. The included
trace is the [experiment’s worked example](https://github.com/users/athvin/projects/3/views/2?pane=issue&itemId=321947624).
Its durations are fixture values.

```sh
python3 prototypes/prewarm/replay.py prototypes/prewarm/example.json
python3 -m unittest discover -s prototypes/prewarm
```

| Policy | Worker starts (s) | Ready (s) | Estimated idle before use (worker-s) | Residual wait (s) |
| --- | ---: | ---: | ---: | ---: |
| On demand | 56 | 76 | 0 | 20 |
| Invocation start | 0 | 20 | 36 | 0 |
| First selected dependency starts | 12 | 32 | 24 | 0 |
| Just in time | 36 | 56 | 0 | 0 |

## Trace input

Times are seconds since plan announcement. Supply the actual selected nodes in
scheduler tie-break order, including persistent work and gating tests, and their
selected execution dependencies. An isolated candidate has a positive CPU
request and a shape identifying CPU, memory and disk. Omit the shape for work
ineligible for speculation, including members of a shared-pod lease.

Record a start at actual execution dispatch, a finish at completion, or a skip
when dbt withdraws work. A failed or cancelled execution has a finish with an
`outcome` other than `success`. Skipped nodes have no dispatch. At each isolated
dispatch record the observed on-demand startup delay in seconds. The estimator
can use this field only from the training traces. During evaluation it is used
to score readiness after choosing a preparation time. Identify capacity as warm
or cold from an observation, and use a separate class for unknown capacity.

Train on finished invocations before the first evaluation announcement. Match
workload, selected graph, thread count and capacity class. The just-in-time
policy uses the median previous startup of the same shape. It predicts dispatch
by scheduling the remaining graph on the available threads, using historical
node durations and observed starts and completions. Missing prerequisite
durations or a running node beyond its expected completion leave the occupied
thread’s release time unknown. Without a usable forecast, dbt dispatch starts
the worker on demand.

## Interpretation

The CPU cap applies to unclaimed speculative workers. A runnable dispatch
releases its speculative slot and has immediate access to its ordinary
on-demand path in this model. A speculative worker that reaches its lease
deadline expires once. A later dispatch then starts a fresh worker. A failed
upstream gate withdraws outstanding interest in descendants. Read each
model’s preparation, release reason, ready time and dispatch in the output
timeline. The summaries include median and p95 residual wait, idle worker-seconds
by shape, unclaimed worker-seconds, peak speculative CPU and the fraction of
preparations claimed.

The replay holds baseline dispatch times fixed and scores the same observed
startup duration for each treatment. It cannot estimate a changed critical path,
real host spend or contention caused by starting an extra worker. A cost or
full-build claim requires the matched live experiment.

### Existing demo artifacts

The [one-thread Kind build](https://github.com/athvin/duck-fleet-demo-dbt/actions/runs/46359650043)
reports overlapping node timing envelopes for six roots. Its two unit tests
also appear in the manifest as depending on the models they test, while dbt
runs each unit test before its model. Capture the resolved execution gates and
the dispatch following the dbt thread-pool wait before using these runs for
policy selection. The statically parsed manifest and `run_results.json` alone
cannot supply those two observations.

## Inspect a measured dbt schedule

Run the standalone DuckFleet dbt fork with `--otel-file-name schedule.jsonl
--show taskgraph taskdispatch`. Save `manifest.json` and `run_results.json`
from that invocation before another dbt command replaces them. The worker-side
dispatch diagnostic is available from [dbt PR 23](https://github.com/athvin/dbt/pull/23).

```sh
python3 prototypes/prewarm/observations.py logs/schedule.jsonl \
  --manifest target/manifest.json --results target/run_results.json
```

The output shows each selected node, the execution gates resolved through its
render tasks, the actual dispatch time, the blocking worker's completion when available,
and the end of its run span. Times are
milliseconds since dbt announced the graph. The supplied run results provide
the verdict, including failed unit tests. A unit test can finish its run span
successfully and still fail its assertion. Identical observations are counted
once. Use `--trace` to select an invocation if several share an event file.

Supplying the manifest also records the resource fields declared by selected
nodes. An isolated SQL model with its own resource declaration can be a warm
candidate. Persistent pools and shared groups have separate placement rules.
Actual worker shape, pod startup and the capacity available at decision time
require deployment observations. On cancellation, pass only artifacts written
by that invocation. `incomplete` identifies missing outcomes and timing.

## Collect on-demand pod observations

The `Disposable dbt dispatch observations` workflow provisions one Kind cluster
and runs the repository's retail and package-compatibility projects. It runs
both workloads at one and four threads for training, then repeats the same four
conditions for evaluation. Each invocation starts with fresh seeded tables.
The retail trial gives its two terminal aggregates a one-CPU, 2 GiB memory and
2 GiB disk request. The package project already declares an isolated daily
aggregate. The trial checks order counts and revenue against the source CSVs.

The `kind-dbt-dispatch-observations` artifact records the plan before executing
it, the dbt build revision, and whether the single Kind node was ready before
the experiment. Each invocation records its selected gates, dispatch times,
dbt verdicts, physical pod IDs, requested resources, lifecycle timestamps and
startup durations. Only an invocation that passed its output checks and schema
cleanup is marked complete. Use these traces for the on-demand baseline on an
existing host. Cold capacity, early preparation and paid host time require
separate observations.

The workflow downloads the pinned fork revision from an artifact-only run of
`duckfleet-release.yml`. If the artifact expires, supply another build of that
revision. When upgrading the diagnostic, update the build and source pins
together. The workflow verifies the source and archive checksum before use.

### Qualify the independent pilot projects

Choose `evaluation-fixtures` when dispatching the workflow to build the orders
chain at one thread and the eight-branch sensor project at one and four threads.
Each build uses a fresh schema and ordinary on-demand placement. The
`qualification-*.json` records include the project source hash, selected tasks,
dispatches, terminal allocations, sessions and checked output rows. The orders
check covers all 31 groups from 20,000 input rows, including each running total.
The sensor check covers all eight groups from 65,536 rows. Both compare counts,
sums and weighted checksums against a separate Python calculation. Collect
paired on-demand and prepared builds separately for the full-build comparison.

The first three qualification builds supply the [frozen pilot training inputs](observations/pilot-training-46456992112.json).
To reproduce them, download the [qualification capture](https://github.com/athvin/duck-fleet/actions/runs/46456992112/artifacts/15399225948)
and run `python3 prototypes/prewarm/pilot_training.py capture`. The helper checks
the results and dispatch order and records the source hashes. Median successful
startup was 5.976 s for the orders chain, 5.687 s for serial sensor branches
and 6.834 s for four-thread sensor branches. The four-thread run also recorded
21 failed allocations that never reached a scheduled worker or a user session.
The existing-host estimates apply only to a matching project, selected graph
and thread count. A different capacity class needs its own training observations.

Select `prospective-forecast` to observe the just-in-time policy during three
fresh on-demand builds. The observer reads dbt events as they are written and
uses the frozen training durations. Each recommendation has a receipt timestamp
that can be compared with the model's actual later dispatch. The observer tracks
one outstanding recommendation per invocation and expires it after 90 seconds.
The resulting `forecast` entry records recommendations and lead times. Actual
placement, physical cleanup, build latency effects and cost belong to the
paired-worker trial.

### Replay a completed capture

Download the `kind-dbt-dispatch-observations` artifact to a directory and run
both node-ID tie orders against the same actual dispatches.

```sh
python3 prototypes/prewarm/measured_trace.py capture > trace.json
python3 prototypes/prewarm/replay.py trace.json > policies.jsonl
python3 prototypes/prewarm/measured_trace.py capture --reverse > reverse.json
python3 prototypes/prewarm/replay.py reverse.json > reverse-policies.jsonl
```

The frozen evaluation uses two speculative CPUs and a 90-second lease. Each
held-out build has one earlier training build of the same workload, graph,
thread count and known capacity. The forecast assumes node-ID order when
several tasks can run. Reversing the order shows sensitivity to that
assumption. If observed thread or dependency intervals conflict, the converter
records the invocation ID and reason under `rejected`. No timestamps are
shifted. The replay only scores eligible held-out invocations and matches
them against eligible training runs. Eligibility uses declared resources and the node readiness check
performed before the trial. Actual pod lifetimes score the held-out policies. The current capture requires
a worker completion for every successful dispatch. A worker completion frees
its thread for another task. The later run end and dbt verdict govern admission
of dependents. Until the worker completion arrives, the forecast conservatively
reserves that thread through the historical dispatch-to-run-end duration.
Earlier captures retain their original span-only validation and exclusions.

The residual is estimated time waiting for worker startup on the recorded
dispatch schedule. Each isolated start event also includes the observed time
from dbt dispatch to the gateway's pod request in milliseconds. Adding that
interval to observed requested-to-ready time yields actual dispatch-to-ready
latency. Forecasts about build duration or paid host time require a live trial.

## Provider scale-out on EKS

`eks_provider.py`, `eks_watch.py` and `eks_report.py` run the spending cases
against real EKS Auto Mode provisioning on a temporary trial NodePool and
reconcile them with CloudTrail and list prices. The registered protocol,
interrupted results and raw evidence are in [`eks-provider/`](eks-provider/README.md).

# Persistent pool sleep and wake trial

Evaluate development and batch pools on the same workload with a one-worker
floor and with opt-in idle suspension. Keep the gateway reachable for both
policies. These targets were recorded before collecting sleep measurements.

| Workload | First result after idle, p95 | Completion target |
| --- | ---: | ---: |
| An overnight batch after eight idle hours | 90 s | At least 99% |
| A developer issuing bursts during the day | 20 s | At least 99% |

The first-result clock starts at the caller's session-open request. It ends
when the caller has received and verified the checksum. Count failures and
deadline expirations in the completion denominator. With fewer than 100
trials a single failure misses the completion target. Report the number of
observations and cold wakes with each percentile.

Match the worker shape, dataset, credentials, concurrency and offered load.
Run the floor and sleep policies on both dedicated and shared compute hosts.
For the shared-host control, leave other workloads running across the idle
window. Count host lifetimes from provider observations through scale-down
and reconciliation. Report host-minutes, cost per completed workload and
unobserved intervals alongside pod lifetimes. A reduction in allocated
pod-minutes can justify a capacity claim on a shared host. A cost-saving
claim requires a reduction in observed paid host time at the configured rate.

Collect the number of simultaneous waiters, physical wakes, refused requests,
capacity errors and successful statements. Test an already open session,
an uncommitted transaction, queued work, caller cancellation, the wake
deadline, and a gateway restart. With an unauthorized caller the worker
replica count must stay zero. With simultaneous authorized callers one worker
starts, each successful caller gets its own session, and each accepted
statement has one durable result.

The main Kind job runs the same two callers against the interactive pool
twice. It first waits for a ready worker with a one-worker floor. It then
enables idle suspension and waits for the pool to scale to zero. Each caller
opens a session, immediately submits its query and checks the result. The
`duckfleet-pool-floor.log` and `duckfleet-pool-wake.log` artifacts contain
`POOL_TRIAL_STARTED` with the planned caller count and `POOL_FIRST_RESULTS`
with each checksum outcome and each successful caller's elapsed milliseconds,
session, request and worker ID. The pair elapsed time measures how long both
callers took. A failed job can leave a start record without results.

These short-idle observations use a shared Kind node. The overnight cohort
requires an eight-hour idle interval and provider observations through
scale-down for the host-cost comparison.

## Enabling idle suspension in the development trial

The chart accepts `autoscaling.<pool>.min_workers: 0` for a named persistent
pool. Set `max_workers` to at least one and keep the first worker within the
pool's CPU and memory limits. A positive floor retains its existing behavior.
The gateway applies the same grant checks and session limit to a cold open as
to a warm one. It requests one replica of the first worker deployment when
all of that pool's deployments have zero desired replicas. A Kubernetes
resource-version check coordinates simultaneous gateways. If Kubernetes
already wants one replica, a caller can use the remaining wake interval for
gateway discovery to see it. This includes a gateway that has just restarted.

`wake_timeout_seconds` bounds readiness waiting from 1 to 300 seconds and
defaults to 60. A canceled or expired waiter releases its gateway permit.
A worker already requested can serve another waiter and otherwise ages out
under the pool's idle and scale-down cooldowns. The gateway forwards the
open after a worker is ready and the grant has been checked again. Before
scale-down the worker checks its live sessions on the thread that owns their
transactions, fences new opens and acknowledges the drain.

## Interrupted wakes on disposable Kind

The Disposable pool wake recovery workflow runs a one-slot gateway and a pool
bounded at one worker, one CPU and 1 GiB. An unsatisfied node selector holds
the worker pending. The client observes a second open hitting the session
limit, drops a waiting connection, and waits for a separate open to reach
its configured 30-second deadline. After each terminal outcome a caller on
the ready pool must obtain the slot and return 42.

The workflow then initiates a normal gateway rollout during another pending
open. It records the original caller's outcome and both gateway pod UIDs.
Once a fresh client can reach the replacement gateway, the test admits the
pending worker to the node and checks its UID. It submits an insert twice
with the same request ID, checks the duplicate refusal, counts exactly one
inserted row and waits for the pool to return to zero. The artifact includes the observed
session events, statement IDs and replica transitions. Run this study with
the `Disposable pool wake recovery` workflow on GitHub Actions.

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

## Paid host windows on EKS

Registered 2026-12-03 before the first burst. Results follow in a separate
section.

The cluster is `er-dev` (EKS Auto Mode, us-east-2) and the namespace is
`duckfleet-dev`. The release runs the optimized runtime image from `dfd6190`
(worker `sha256:92866fe4…`, dbt `sha256:9f3e0cab…`); all four arms share it.
The gateway, PostgreSQL and the default `small` worker stay on one m6a.xlarge,
the **shared host**, which those pods keep up throughout.

Four matched pools run concurrently, each with one 1 CPU, 1 GiB, 2 GiB-disk
worker:

| Pool | Policy | Host |
| --- | --- | --- |
| `dfloor` | one-worker floor | its own node on the temporary `duckfleet-pool-sleep-trial` NodePool |
| `dsleep` | sleep to zero | its own node on the same NodePool |
| `sfloor` | one-worker floor | the shared host |
| `ssleep` | sleep to zero | the shared host |

Helm renders one placement for every pod, so `eks_hosts.py place` patches
each pool's worker Deployment after the deploy: the dedicated pools select the
trial NodePool and repel each other with required pod anti-affinity, and the
shared pools select the shared host by name. The trial NodePool copies the
`duckfleet` NodePool's requirements and NodeClass, adds its own taint and has an
8 CPU limit with `WhenEmpty` consolidation after 1 minute.

Every pool uses `max_workers` 1, `idle_seconds` 60, `scale_down_cooldown_seconds`
60, `scale_up_cooldown_seconds` 0 and `wake_timeout_seconds` 300. The floor
pools use `min_workers` 1 and the sleep pools 0.

**Schedule.** After every floor worker is ready and both sleep pools are at
zero, each pool waits **30 minutes idle**, then receives a burst of two
concurrent callers, then three more bursts 8 minutes apart. Bursts are offset by
0, 90, 180 and 270 s per pool so that no two workers start together (#371).
Each caller opens a session, runs `SELECT 21 * 2` or `SELECT 6 * 7` and must
verify 42. Each arm's window is the 60 minutes from its own start.

**Targets.** A first cold wake after the 30-minute idle, including any node
provisioning, is held to the overnight target: 90 s p95 to the verified first
result, with at least 99% completion. A single failure therefore misses the
completion target.

**Measurements.** NodeClaims, Nodes, Pods and Events come from the Kubernetes
watch, and EC2 lifetimes from CloudTrail `RunInstances` and
`TerminateInstances`. Hosts are priced at the AWS list price effective
2026-11-01 (on-demand EC2, the Auto Mode fee and gp3 for the 80 GiB node
volume). For each arm: host-minutes through scale-down, cost, worker
pod-minutes, wakes, first-result p50 and p95 with N, completion, failures, and
watch gaps longer than 5 minutes.

**Decision rule.** A cost-saving claim needs a reduction in observed paid host
time on the dedicated host. On the shared host, a reduction in allocated
pod-minutes supports only a capacity claim. Any overnight figure is a labelled
linear model of the measured per-minute host cost, not an observation.

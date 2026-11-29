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

## Enabling idle suspension in the development trial

The chart accepts `autoscaling.<pool>.min_workers: 0` for a named persistent
pool. Set `max_workers` to at least one and keep the first worker within the
pool's CPU and memory limits. A positive floor retains its existing behavior.
The gateway applies the same grant checks and session limit to a cold open as
to a warm one. It requests one replica of the first worker deployment when
all of that pool's deployments have zero desired replicas. A Kubernetes
resource-version check coordinates simultaneous gateways.

`wake_timeout_seconds` bounds readiness waiting from 1 to 300 seconds and
defaults to 60. A canceled or expired waiter releases its gateway permit.
A worker already requested can serve another waiter and otherwise ages out
under the pool's idle and scale-down cooldowns. The gateway forwards the
open after a worker is ready and the grant has been checked again. Before
scale-down the worker checks its live sessions on the thread that owns their
transactions, fences new opens and acknowledges the drain.

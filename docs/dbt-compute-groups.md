# Shared isolated compute for one dbt invocation

Proposed design for operator agreement before implementation. A project can put
a group on a directory of tests with one inherited dbt config entry.

```yaml
vars:
  duckfleet_compute_groups:
    mart_checks: {cpu: 2, memory: 2Gi, disk: 4Gi}
data_tests:
  my_project:
    marts:
      +meta: {platform: {group: mart_checks}}
```

The adapter resolves each group's declared size before opening a session.
A node can require fewer resources. An unknown group or a member that needs
more CPU, memory or disk than the declaration fails before work is dispatched.
The gateway authorizes the declared size for each member and enforces the size
of an existing group lease. A new invocation starts a new group.

The gateway keys the physical allocation by authenticated namespace, stable
principal, dbt invocation ID and group name. The latter two values label work.
The gateway owns the pod UID, lease generation and authorized owner. It admits
one live member session per group. Other members queue with the configured
queue deadline. Each member opens a fresh DuckDB connection, so its transaction
state, hooks, cancellation, statement history and result ownership stay local
to that node. Readers and writers follow the existing authority rules.

One allocation emits one compute history row and one reserved-time event.
Retained membership rows associate model, invocation, member session and tags
with the allocation. Each node keeps its own statement events and engine-time
charges. A cost report can apportion group time between members or label idle
time. Summing member statement rows must never recreate the pod charge.

Normal invocation teardown releases the group explicitly. A live adapter renews
its invocation lease every 20 seconds. After 60 seconds without renewal, the
gateway fences the expired generation, cancels any abandoned session and requests
pod deletion. Reuse during an invocation can keep a pod idle for at most 60
seconds after its last member closes. When a later member arrives after expiry,
it starts a new allocation. The reaper retries deletion until absence is
confirmed and meters through that confirmation. Kubernetes termination delays
remain visible in compute history.

Ungrouped nodes keep their existing placement behavior. Acceptance includes
concurrent acquisition, client cancellation, stale renewals after teardown,
gateway restart, and a killed dbt process. The live comparison runs the same
selected tests with and without the group and records pod starts, client wall
time, per-node history and the group's total reservation.

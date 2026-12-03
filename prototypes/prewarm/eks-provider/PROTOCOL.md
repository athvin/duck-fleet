# Provider scale-out protocol for isolated-worker prewarming

Registered 2026-12-02 before any treatment arm ran. The results are recorded
separately in `README.md`. A change to any limit below after the first arm is a
deviation and is reported as one.

## Question

The Kind and fixed-host trials verified admission, claim, withdrawal and
scheduler placement. They could not observe a provider adding or removing a
host. This trial asks four questions on EKS Auto Mode:

1. Does the spare-capacity policy ever cause a host to be provisioned, including
   when fit is uncertain or headroom disappears? Does it change node lifetime?
2. Do outstanding warm workers, requested CPU and memory and warm lifetime stay
   within the declared limits under concurrent requests and retries?
3. When a parent is about to free a suitable node, does warming the child start
   an extra host, and does the child leave the critical path earlier?
4. Do the observed admissions, refusals, expiries and host lifetimes reconcile?

## Deployment

- Cluster `er-dev`, us-east-2, namespace `duckfleet-dev`, release `duckfleet`.
- Release source `ba07a3a072ca4ef9c6077365f6bd863b7a9b4ba8` (no chart, script
  or server change between it and the trial branch base). Worker image
  `duckfleet-dev/worker@sha256:df24abf6a8a8f5ef29c4f810f1c1321b9cca916bd7785c16412ff0c9c8070da8`,
  dbt image `duckfleet-dev/dbt@sha256:73996147f669ef9b0a97d48b5cda778474ef91c37b39d4d76e99158ab46bf8ee`.
- Temporary NodePool `duckfleet-prewarm-trial` (`nodepool.yaml`): the
  `duckfleet` NodePool's requirements, disruption and NodeClass, a distinct
  `duckfleet.io/prewarm-trial=true:NoSchedule` taint, a `duckfleet.io/prewarm-trial`
  node label and a 16 CPU limit. Only the trial release tolerates the taint.
- The chart renders one `nodeSelector` and one toleration list for every pod in
  the release, and `duckfleet-ops check-chart` asserts that isolated and
  persistent workers agree. The placement overlay (`placement-values.yaml`)
  therefore moves the whole duckfleet-dev release to the trial pool. The node
  that receives the gateway, PostgreSQL and persistent worker is recorded as the
  **core node**. It is cordoned before the first arm so that no isolated pod can
  use it, and its lifetime is reported as trial overhead, not as an arm cost.
- Nothing is scheduled on the shared `duckfleet` NodePool or in
  `duckfleet-demo`.

## Workload

Every worker is a real DuckFleet isolated session opened through the gateway's
private listener: 1 CPU, 2 GiB memory, 2 GiB disk, with requests equal to
limits. A model runs `SELECT 42::bigint` on its session and must return 42.
Parents and children carry dbt invocation and node IDs in the session context.
Fixture probes in case P use pause containers with the same requests.

## Policies

**On demand (control).** A worker is requested only when its model dispatches.

**Spare capacity.** A warm request is admitted only when the trial pool's
inventory is verifiable and one existing node fits the whole worker:

- every trial node is Ready, initialized, schedulable, not deleting and not
  carrying a Karpenter disruption taint, and the cordoned core node is excluded;
- no trial NodeClaim is still launching and no pod in the namespace is waiting
  for a node;
- free CPU, memory, ephemeral storage and pod count on that node, after every
  non-terminal pod's requests, cover the worker, and the namespace quota covers it.

The policy reads the inventory, reserves in the admission store, then reads it
again. It opens the warm session only if the same node UID still fits.
Otherwise it withdraws the reservation and records the reason. A warm pod later
observed unschedulable is withdrawn at once and counted as a policy breach.

**Bounded scale-out.** A warm request is admitted whenever the admission limits
allow it, whether or not a node exists. Provisioning is the provider's choice.

Both speculative policies use `claim_budget.prepare` against a disposable local
PostgreSQL. A retry reuses the reservation key and scope.

## Predeclared limits

| Limit | Value |
| --- | --- |
| Per invocation, outstanding warm workers | 1 |
| Per invocation, requested warm CPU | 1 |
| Per invocation, requested warm memory | 2 GiB |
| Deployment, outstanding warm workers | 2 |
| Deployment, requested warm CPU | 2 |
| Deployment, requested warm memory | 4 GiB |
| Warm lease, admission to fence if unclaimed | 90 s |
| Unclaimed warm lifetime, admission to confirmed pod absence | 120 s |
| Runnable handoff when a warm holds the namespace quota | 15 s |
| Provider ceiling (NodePool `limits.cpu`, core node included) | 16 CPU |
| Trial incremental spend | stop new arms at an estimated $10; owner cap $15 |

An exceeded admission or lifetime limit is a **policy-limit breach**. A billed
host interval that disagrees with the Kubernetes interval by more than 5% or
60 s is a **provider billing deviation**. The two are reported separately.

## Cases

Arms of a pair run back to back in alternating order. Each arm starts with no
trial node other than the core node and ends when every other trial node has
been deleted, or after 10 minutes. Host time is measured over that window.

- **A2 idle node, claimed.** A session opens and closes, leaving an empty node.
  Five seconds later a warm request arrives. The child dispatches at 75 s, after
  the 60 s empty-node consolidation delay. Control and spare capacity, 2 pairs.
- **A2u idle node, unclaimed.** As A2, but the child never dispatches. The warm
  expires. Control and spare capacity, 1 pair.
- **A4 headroom lost.** As A2, but between the policy's two reads a competing
  runnable session takes the idle node. The child dispatches at 40 s. Control
  and spare capacity, 1 pair.
- **A5 uncertain fit.** A runnable session is waiting for a new node when the
  warm request arrives. The child dispatches when that session closes. Control
  and spare capacity, 1 pair.
- **P provisioning probes.** On a node already full, three pause pods request
  one worker shape: pinned with `matchFields` `metadata.name`, pinned with
  `kubernetes.io/hostname` node affinity, and unpinned. Each is observed for 90
  s for a NodeClaim. The unpinned pod is the positive control.
- **B concurrent bounded requests.** Three invocations each submit warm requests
  for two models, and every request is retried once with the same key, all
  released by one barrier. The first admitted invocation dispatches both models
  at 60 s, its unadmitted model on demand. The other admitted warm is never
  claimed. Control and bounded scale-out, 2 pairs.
- **C parent about to free a node.** A parent session occupies the only node so
  that the child cannot fit. The parent runs 100 s and the child dispatches when
  the parent closes. The warm request arrives 30 s or 75 s before the parent
  ends. Arms: control, spare capacity and bounded scale-out at 30 s, 2 sets;
  control and bounded scale-out at 75 s, 2 pairs. The child holds its session
  20 s after its first statement.

Amended before the first registered arm: the late lead was 90 s. A warm
admitted 90 s before the parent closes reaches its 90 s lease as the child
dispatches, so it would expire by construction. One control-only functional
check of the harness (case A5, excluded from the analysis) then measured a cold
open of 32 s and a session close of 6.9 s. The child dispatches when the
parent's close returns, so the late lead is 75 s, leaving about 8 s of lease
after dispatch.

## Measurements

The harness watches NodeClaims, Nodes, Pods and Events through the Kubernetes
API, independently of DuckFleet's report, and stores every change with its
receipt time. EC2 `RunInstances` and `TerminateInstances` from CloudTrail
supply the provider interval for each instance. Prices come from the AWS Price
List effective 2026-11-01: on-demand Linux EC2, the EKS Auto Mode management
fee per instance type and gp3 storage for the 80 GiB node volume. Each arm is
also written as a `report-host-cost` observation file.

For each arm: admission outcomes and reasons, outstanding warm workers, CPU and
memory, pending time, unused warm worker-seconds, cleanup times, nodes created,
instance types, host-seconds, cost, and the child's start relative to dispatch.

## Decision rules

Spare capacity meets its criterion only if no NodeClaim is attributable to a
warm pod in any spare arm and every decline carries a recorded reason. Bounded
scale-out meets its criterion only if no limit in the table is exceeded in any
arm. The counterexample records the policy decision, the extra host-seconds
through scale-down and the child's start against its paired control.

The trial is not powered for the plan's cost-first gate. The gate is reported
as met only if every matched build improves by at least 15% with arm cost at or
below its control. A cost increase means retain on demand. Otherwise it is
inconclusive.

## Second window, registered 2026-12-02 before its first arm

The first window stopped after 14 registered arms. The second window changes
the following before any of its arms runs.

- **Image.** The release is repinned to `main`'s optimized runtime image from
  the AWS lane run for `dfd619066aff14852b0bfeeada5f18b822898573`: worker
  `duckfleet-dev/worker@sha256:92866fe4ac6ab234b6a9a5833dae1ff332a13e7f01431432843f22a81e7ec4aa`,
  dbt `duckfleet-dev/dbt@sha256:9f3e0cabb67d4a3d7980bce118c90b2e01d1c3d62e485d8caf4f93c92fd514c3`.
  The chart, scripts and server source are unchanged from `ba07a3a`; #368
  changed only the image build. The completed spare-capacity arms and probes
  stand on `ba07a3a`. Every new comparison is within one image, so case B is
  rerun in full (both policies, 2 pairs) rather than adding controls to the
  first window's bounded arms.
- **Harness.** A preparation whose open fails is withdrawn at once. A child
  whose claim is lost falls back with runnable priority. A runnable handoff
  over 15 s is recorded as a policy-limit breach by the harness.
- **Worker failure first.** Before the registered arms, isolated sessions are
  opened in simultaneous pairs on a fresh node, with every trial pod's log
  streamed from creation, until the exit-code-1 failure seen twice in the first
  window recurs or 8 pairs pass. These diagnostic pairs are excluded from the
  analysis.
- **Arms.** B: control and bounded, 2 pairs in alternating order. C30: control,
  spare capacity and bounded, 2 sets. C75: control and bounded, 2 pairs. A5w,
  the launching-node follow-up to A5: control and spare capacity, 1 pair. All
  limits and decision rules above are unchanged.

Added before the second window's first registered arm: the first diagnostic
pair reproduced the worker failure on the optimized image and its log named
the cause, a serialization failure on the DuckLake data-inlining option when
two writers start together (#371). The diagnostic stops there. Ordinary
on-demand opens now retry an HTTP 503 up to twice, as dbt does, and record each
retry. Warm preparations are not retried.

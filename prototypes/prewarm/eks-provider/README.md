# Prewarming under real EKS Auto Mode provisioning

The provider-scaling trial for the [spending and runnable-priority
criteria](https://github.com/users/athvin/projects/3/views/2?pane=issue&itemId=321947632).
It ran on 2–3 December 2026 on the shared `er-dev` cluster in us-east-2, in the
`duckfleet-dev` namespace, against a temporary `duckfleet-prewarm-trial`
NodePool. The [protocol](PROTOCOL.md) was committed and pushed before the first
registered arm (originally `a338886`, `79f2831` and `0f0a006`; rebased onto
`main` as `afc796e` and its two successors with unchanged author dates). Its
second-window amendment was committed before that window's first arm.

The trial ran in two windows.

- **Window 1, release `ba07a3a`.** 14 of 25 registered arms ran before the
  private port-forward was lost at 06:53 UTC. A merge to `main` then ran the
  AWS lane, which redeployed and suspended duckfleet-dev.
- **Window 2, `main`'s optimized image (`dfd6190`).** Case B was rerun in
  full, and the counterexample and launching-node arms ran: 16 registered arms.
  Every comparison stays within one image. The spare-capacity arms and probes
  stand on `ba07a3a`.

## Outcome by criterion

| Criterion | Verdict | Basis |
| --- | --- | --- |
| Spare capacity never provisions for a warm request | **Met** | 8 spare arms over 6 conditions, 0 NodeClaims for a warm pod, every decline reasoned |
| Bounded scale-out stays within the declared limits | **Met in window 2**; one window-1 breach recorded | Admission, CPU, memory and lifetime limits held in 4/4 bounded arms; the handoff breach came from a harness defect fixed before window 2 |
| Parent about to free a node | **Demonstrated** | 4 bounded arms: 3 extra hosts (+100 to +148 EC2 s each), 1 refused by the account's vCPU quota; the child left the critical path 1.9–7.0 s earlier in 3 and 7.6 s later in 1 |
| Reconcile admissions, refusals, expiries and hosts | **Met** | 16 reservations and 32 refusals reconcile; 41 instances match CloudTrail with no billing deviation |
| Plan card cost-first gate | **Retain on demand** | No matched build improved 15%; bounded scale-out raised host cost in every C and B pair |

## Deployment and attribution

Each window deployed with `scripts/aws/deploy.sh` and
[`placement-values.yaml`](placement-values.yaml). The chart renders one
placement for the whole release, so the gateway, PostgreSQL and the persistent
worker also moved to the trial pool. Karpenter put them on an m6a.xlarge (the
**core node**), which was cordoned before the first arm so no isolated pod could
use it. Every other trial node was launched for an isolated DuckFleet session
or a probe pod. Nothing was scheduled on the `duckfleet` NodePool or in
`duckfleet-demo`.

Every worker is a real isolated session opened through the gateway's private
listener with 1 CPU, 2 GiB memory and 2 GiB disk. Each model runs
`SELECT 42::bigint` and must return 42. Admission used `claim_budget.prepare`
against a disposable local PostgreSQL. `eks_watch.py` recorded every NodeClaim,
Node, Pod and Event from the Kubernetes API, independently of DuckFleet's own
history. In window 2 it also streamed each trial pod's log.

Across 20 window-1 sessions that triggered a new node, the median time from
session request to open was 36.4 s (32.2–48.6 s): NodeClaim to initialized
node in about 17 s, then the image pull and the worker's startup probe.
Sessions on an existing node opened in a median 11.2 s.

## Worker startup race (#371)

Two writer workers that start at the same moment race on
`CALL ducklake_set_option('lake', 'data_inlining_row_limit', 0)`, which every
writer runs during startup (`server/src/worker.rs`). PostgreSQL aborts the
second writer's transaction, the worker exits with code 1, and the gateway
answers HTTP 503 `not_placeable`. The log of the window-2 diagnostic pair
named the cause:

```
Error: disabling data inlining: Invalid Error: Failed to insert config option in DuckLake: Failed to execute query: ERROR:  could not serialize access due to concurrent update
```

One worker of a simultaneous pair on a fresh node failed in 5 of 8 such pairs
across both images and both policies. No worker that started alone failed. The
race is not specific to prewarming. Window 2 retried an ordinary 503 open up to
twice, as dbt does, and withdrew a failed preparation at once. Filed as
[#371](https://github.com/athvin/duck-fleet/issues/371) and tracked in
[#372](https://github.com/athvin/duck-fleet/issues/372), which records the same
failure during a duckfleet-demo fan-out.

## Spare capacity (window 1 and A5w)

| Case | Arm | Decision | Nodes | EC2 host-s | Child start after dispatch |
| --- | --- | --- | ---: | ---: | ---: |
| A2 idle node, claimed | control 1 / 2 | on demand | 2 / 2 | 257.0 / 253.0 | 38.403 / 36.184 s |
| | spare 1 / 2 | admitted on the idle node | 1 / 1 | 221.0 / 228.0 | 1.491 / 1.227 s |
| A2u idle node, unclaimed | control | on demand | 1 | 119.0 | — |
| | spare | admitted, expired unclaimed | 1 | 227.0 | — |
| A4 headroom lost | control | on demand | 2 | 324.0 | 38.537 s |
| | spare | declined: headroom lost before creation | 2 | 328.0 | 37.660 s |
| A5 empty pool | control | on demand | 1 | 167.0 | 11.345 s |
| | spare | declined: no single existing node fits | 1 | 184.0 | 11.034 s |
| A5w node launching (window 2) | control | on demand | 1 | 157.0 | 6.440 s |
| | spare | declined: capacity in flight, NodeClaim not initialized | 1 | 161.0 | 7.154 s |
| C30 parent holds the node (window 2) | spare 1 / 2 | declined: no single existing node fits | 1 / 1 | 249.0 / 245.0 | 7.073 / 7.103 s |

No spare arm launched a node for a warm pod. Auto Mode's `Nominated` events tie
each NodeClaim to the pending pod it was launched for, and none named a warm
pod. Every decline carries a recorded reason. In A4 the first read found 1,780
millicores free on the idle node. A competing runnable session then bound to
it, the second read found 780 millicores and the reservation was withdrawn
before any create. In A5w the decision waited until Auto Mode's NodeClaim for
the runnable pod existed, and the uninitialized claim made the fit unverifiable.

Node count and lifetime both need the paired control. When a claimed warm held
an idle node (A2), the control's idle node was consolidated after its 60 s
delay and the child needed a second node, so spare capacity used one node
instead of two, 25–36 fewer EC2 host-seconds, and the child started 35–37 s
sooner. When nothing claimed the warm (A2u), the same node lived 108 EC2
seconds longer (227 s against 119 s, about $0.003) with no benefit.

### Provisioning probes

On a node already full, three pause pods asked for one worker shape and were
each observed for 90 s.

| Pin | NodeClaims | Auto Mode's reason |
| --- | ---: | --- |
| `matchFields` `metadata.name` | 0 | `node selector term with matchFields is not supported` |
| `kubernetes.io/hostname` affinity | 0 | `using label kubernetes.io/hostname is not allowed` |
| Unpinned (positive control) | 1, after 1.9 s | `Pod should schedule on: nodeclaim/…` |

The two-read check leaves a short window between the second read and the bind.
A speculative pod pinned to the verified node by either method cannot cause
Auto Mode to provision, so that race ends in an unschedulable pod the policy
withdraws. The gateway's pod template has no per-request placement today, so a
spare-capacity implementation needs one.

## Bounded scale-out (window 2)

Three invocations each requested warm workers for two models, and every request
was retried once with the same key. One barrier released all 12 admissions.

| | B-1 control | B-1 bounded | B-2 bounded | B-2 control |
| --- | --- | --- | --- | --- |
| Admission outcomes | — | 2 reserved, 2 already reserved, 4 invocation limit, 4 deployment limit | same | — |
| Peak outstanding in the store | 0 | 2 workers, 2 CPU, 4 GiB | 2 workers, 2 CPU, 4 GiB | 0 |
| New hosts | 1 m6a.xlarge | 1 m6a.xlarge, nominated for both warms | 1 m6a.xlarge, nominated for both warms | 1 m6a.xlarge |
| Warm ready after admission | — | 30.5 s; the other exited (#371) | 28.7 s, 30.0 s | — |
| Claimed model, start after dispatch | 33.237 s | 2.242 s | 0.250 s | 32.158 s |
| Other model, start after dispatch | 44.424 s (one #371 retry) | 8.955 s | 11.038 s, after withdrawing the unclaimed warm | 32.913 s |
| Unclaimed warm, admission to absence | — | 38.3 s (failed, withdrawn) | 61.9 s (withdrawn for runnable work) | — |
| EC2 host-s | 145.0 | 166.0 | 171.0 | 131.0 |

The per-invocation and deployment limits held exactly in both arms, as they did
in window 1's two bounded arms. Every unclaimed warm was gone within the 120 s
lifetime limit, and the runnable model that withdrew a warm started 11.0 s after
dispatch, inside the 15 s handoff limit. Speculation added 21 and 40 EC2
host-seconds over the matched control, about $0.001–0.002, and moved the claimed
model's start 31–32 s earlier. The deployment limit (4 GiB) plus one runnable
model (2 GiB) exceeds the 5.75 GiB the namespace quota leaves after the
release's pods, so speculation competes with runnable work at the quota and the
withdrawal path is required.

**Window-1 breach.** In window 1's B-2 bounded arm the dispatcher's own warm
had failed (#371). The harness reopened on demand without withdrawing the other
invocation's unclaimed warm, and the open waited 49.35 s, past the 15 s
handoff limit. That defect was fixed before window 2: a failed preparation is
withdrawn at once and a lost claim falls back with runnable priority.

## Parent about to free a node (window 2)

A parent session holds the only node a child could use. The parent runs 100 s
and the child dispatches when its close returns. The warm request arrives 30 s
or 75 s before the parent ends.

| Lead | Set | Arm | Decision | Hosts | EC2 host-s | Extra vs control | Child start after dispatch | Build |
| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 30 s | 1 | control | on demand | 1 | 253.0 | — | 7.089 s | 170.723 s |
| | | spare | declined: no node fits | 1 | 249.0 | −4.0 | 7.073 s | 168.789 s |
| | | bounded | admitted, new node | 2 | 372.0 | **+119.0** | **14.682 s** | 174.916 s |
| 30 s | 2 | control | on demand | 1 | 253.0 | — | 7.212 s | 169.622 s |
| | | spare | declined: no node fits | 1 | 245.0 | −8.0 | 7.103 s | 167.184 s |
| | | bounded | admitted, new node | 2 | 353.0 | **+100.0** | 4.464 s | 163.305 s |
| 75 s | 1 | control | on demand | 1 | 239.0 | — | 6.938 s | 166.792 s |
| | | bounded | admitted, node refused by provider | 1 | 248.0 | +9.0 | 5.073 s | 165.816 s |
| 75 s | 2 | control | on demand | 1 | 246.0 | — | 7.223 s | 167.783 s |
| | | bounded | admitted, new node | 2 | 394.0 | **+148.0** | 0.189 s | 162.924 s |

The counterexample occurs. With the parent's node full, spare capacity declined
every time and the child reused the parent's freed node 7.1 s after dispatch.
Bounded scale-out admitted every time and Auto Mode started a second host in 3
of 4 arms, adding 100–148 EC2 host-seconds through scale-down (about
$0.003–0.004 each, a 40–60% increase on the build's host cost). In C30-1 the
new host's worker was ready only 14.3 s after dispatch, so the child started
7.6 s later than on demand. In C30-2 and C75-2 the child started 2.7 and 7.0 s
earlier. In C75-1 the provider refused the new host with `VcpuLimitExceeded`:
the shared account was at its 64-vCPU on-demand quota. The warm then bound to
the parent's freed node, and the child started 1.9 s earlier at 9 extra
host-seconds. The whole build changed by −3.7% to +2.5%.

The policy decision a bounded implementation needs is therefore provider-aware:
when a compatible node is due to free before a cold node would be ready, the
speculation should decline, or it buys a host for a result the parent's node
would have delivered seconds later.

## Reconciliation

| | Window 1 | Window 2 |
| --- | ---: | ---: |
| Reservations, all confirmed removed | 8 | 8 |
| Claimed and ended | 3 | 6 |
| Expired | 3 | 0 |
| Withdrawn: headroom lost / runnable work / failed open | 1 / 1 / 0 | 0 / 1 / 1 |
| Invocation-limit / deployment-limit refusals | 8 / 8 | 8 / 8 |
| Retries answered `already_reserved` | 4 | 4 |
| Trial instances with CloudTrail launch and terminate | 21 | 20 |
| Kubernetes minus EC2 interval per host | 18.0–29.4 s | 17.3–30.3 s |
| Provider refusals (no instance launched) | 0 | 1 (`VcpuLimitExceeded`) |
| Policy-limit breaches | 1 (handoff) | 0 |
| Provider billing deviations (60 s or 5%) | 0 | 0 |

No arm finished with an outstanding hold or an isolated pod. The NodeClaim
exists 2–3 s before `RunInstances` and is removed after the instance's
shutdown, so the Kubernetes interval is the longer one. The stricter 5%
host-minute gate in `report-host-cost` fails on every arm, by 8–18%, because
these hosts lived two to six minutes. No finalized charge is available yet.

## Spend

At list price (AWS Price List effective 2026-11-01: on-demand EC2, the EKS
Auto Mode fee and gp3 for the 80 GiB node volume), priced on EC2 intervals:

| Item | Host time | Cost |
| --- | ---: | ---: |
| Window 1 arm and probe instances (17 m6a.large, 3 m6a.xlarge) | 3,385 s | $0.113 |
| Window 1 core node, m6a.xlarge | 7,239 s | $0.407 |
| Window 2 arm and diagnostic instances | 3,904 s | $0.134 |
| Window 2 core node, deploy to the last arm | 4,365 s | $0.245 |
| **Total incremental** | | **$0.90** |

The release's PostgreSQL volume, cluster fee and network are outside the
boundary. The window-2 core node then served as the shared host of the
pool-sleep trial, which reports its own time.

## Plan card cost-first gate

Retain on demand. The rule needs every matched build to improve by at least
15% at a cost no higher than its control. The counterexample builds moved by
−3.7% to +2.5% while bounded scale-out raised host cost in every pair. In case B
it moved the claimed model 31–32 s earlier at 14–31% more host time. Spare
capacity on a node that was already idle (A2) was both faster and cheaper, but
only when the warm was claimed; unclaimed (A2u) it doubled that node's
lifetime. Fix #372 (cause in #371) before any speculative policy is enabled.

## Reproduce

```sh
kubectl apply -f prototypes/prewarm/eks-provider/nodepool.yaml
DUCKFLEET_CLUSTER=er-dev DUCKFLEET_NAMESPACE=duckfleet-dev \
  DUCKFLEET_KUBE_CONTEXT=<context> KUBE_CONTEXT=<context> \
  DUCKFLEET_PLACEMENT_VALUES=prototypes/prewarm/eks-provider/placement-values.yaml \
  bash scripts/aws/deploy.sh
kubectl cordon <core node>
python3 prototypes/prewarm/eks_watch.py run/watch.jsonl --context <context> --logs-dir run/logs &
# PG* variables name a disposable PostgreSQL; the token file is mode 0600.
python3 prototypes/prewarm/eks_provider.py run/arms "$(paste -sd, prototypes/prewarm/eks-provider/evidence/window2/schedule.txt)" \
  --token-file <operator token> --core-node <core node> --context <context>
python3 prototypes/prewarm/eks_report.py collect-trail run
python3 prototypes/prewarm/eks_report.py summarize run out
python3 prototypes/prewarm/eks_report.py tables out/summary.json
bash scripts/ops.sh report-host-cost out/observations/<arm>.json
```

`evidence/` holds window 1 and `evidence/window2/` window 2: every arm record,
the Kubernetes watch log (gzip, authorization errors removed), the CloudTrail
capture, the final admission store, `summary.json`, one `report-host-cost`
observation per arm, and the diagnostic pair's failed-worker log.

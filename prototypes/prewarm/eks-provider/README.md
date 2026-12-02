# Prewarming under real EKS Auto Mode provisioning (interrupted)

The first provider-scaling trial for the [spending and runnable-priority
criteria](https://github.com/users/athvin/projects/3/views/2?pane=issue&itemId=321947632).
It ran on 2 December 2026 on the shared `er-dev` cluster in us-east-2, in the
`duckfleet-dev` namespace, against a temporary `duckfleet-prewarm-trial`
NodePool. The [protocol](PROTOCOL.md), with every limit and case, was
committed and pushed before the first registered arm (originally `a338886`,
`79f2831` and `0f0a006`; rebased onto `main` as `afc796e` and its two
successors with unchanged author dates).

**Status: 14 of 25 registered arms completed, plus one control-only functional
check.** The run stopped in arm 15 (B-2 control). The private port-forward to
the gateway was lost before that arm's dispatch at 06:53:51, so it placed no pod,
and the harness exited at 07:03:29. The watch log has no records from 07:07 to
14:10 UTC, while the operator machine was evidently asleep. A merge to `main`
then ran the AWS lane, which redeployed duckfleet-dev at 07:44:47 and suspended
it at 07:53:44. The counterexample (cases C30 and C75), the second B control
and the in-flight uncertain-fit follow-up did not run. The spending card's
counterexample box therefore has no evidence here.

## Outcome by criterion

| Criterion | Verdict | Basis |
| --- | --- | --- |
| Spare capacity never provisions for a warm request | Met for 4 of 5 conditions | 5 spare arms, 0 NodeClaims nominated for a warm pod; the in-flight uncertain fit was not exercised |
| Bounded scale-out stays within the declared limits | Inconclusive | Admission and lifetime limits held in 2/2 arms; one runnable-handoff breach; neither matched control completed |
| Parent about to free a node | Not run | Cases C30 and C75 were never reached |
| Reconcile admissions, refusals, expiries and hosts | Met for the completed arms | 8 reservations and 16 refusals reconcile; 21 instances match CloudTrail with no billing deviation |

## Deployment and attribution

The pinned release `ba07a3a` (worker `sha256:df24abf6…`, dbt
`sha256:73996147…`) was deployed with `scripts/aws/deploy.sh` and
[`placement-values.yaml`](placement-values.yaml). The chart renders one
placement for the whole release, so the gateway, PostgreSQL and the persistent
worker also moved to the trial pool. Karpenter put them on an m6a.xlarge (the
**core node**, `i-0a357a6d267ad644c`), which was cordoned before the first arm
so no isolated pod could use it. Every other trial node was launched for an
isolated DuckFleet session or a probe pod. Nothing was scheduled on the
`duckfleet` NodePool or in `duckfleet-demo`.

Every worker is a real isolated session opened through the gateway's private
listener with 1 CPU, 2 GiB memory and 2 GiB disk. Each model runs
`SELECT 42::bigint` and must return 42. Admission used `claim_budget.prepare`
against a disposable local PostgreSQL. `eks_watch.py` recorded every NodeClaim,
Node, Pod and Event change from the Kubernetes API, independently of
DuckFleet's own history.

The provider was fast. Across 20 sessions that triggered a new node, the median
time from session request to open was 36.4 s (32.2–48.6 s): NodeClaim to
initialized node in about 17 s, then a 2.6 s image pull and the worker's
startup probe. The 11 sessions on an existing node opened in a median 11.2 s.

## Spare capacity

| Case | Arm | Decision | Nodes | EC2 host-s | Child start after dispatch |
| --- | --- | --- | ---: | ---: | ---: |
| A2 idle node, claimed | control 1 / 2 | on demand | 2 / 2 | 257.0 / 253.0 | 38.403 / 36.184 s |
| | spare 1 / 2 | admitted on the idle node | 1 / 1 | 221.0 / 228.0 | 1.491 / 1.227 s |
| A2u idle node, unclaimed | control | on demand | 1 | 119.0 | — |
| | spare | admitted, expired unclaimed | 1 | 227.0 | — |
| A4 headroom lost | control | on demand | 2 | 324.0 | 38.537 s |
| | spare | declined: headroom lost before creation | 2 | 328.0 | 37.660 s |
| A5 runnable opening | control | on demand | 1 | 167.0 | 11.345 s |
| | spare | declined: no single existing node fits | 1 | 184.0 | 11.034 s |

No spare arm launched a node for a warm pod. Auto Mode's `Nominated` events tie
each NodeClaim to the pending pod it was launched for, and none named a warm
pod. Both declines carry a recorded reason. In A4 the first read found 1,780
millicores free on the idle node. A competing runnable session then bound to
it, the second read found 780 millicores and the reservation was withdrawn
before any create.

Node count and lifetime both need the paired control. On an idle node the
warm worker kept the node alive. When the child claimed it (A2), the control's
idle node was consolidated after its 60 s delay and the child needed a second
node, so the spare arm used one node instead of two, 25–36 fewer EC2
host-seconds, and the child started 35–37 s sooner. When nothing claimed it
(A2u), the same node lived 108 EC2 seconds longer (227 s against 119 s, about
$0.003) with no benefit. The warm worker was ready 10.8–12.7 s after
admission, expired at the 90 s lease and was gone 95.9 s after admission,
inside the 120 s limit.

**Not exercised.** A5 was meant to decide while a NodeClaim was launching. The
decision at 3 s came before Auto Mode created it, so A5 tested an empty pool
instead. The harness now has an unregistered `A5w` case that decides only once
the NodeClaim exists.

### Provisioning probes

On a node already full, three pause pods asked for one worker shape and were
each observed for 90 s.

| Pin | NodeClaims | Auto Mode's reason |
| --- | ---: | --- |
| `matchFields` `metadata.name` | 0 | `node selector term with matchFields is not supported` |
| `kubernetes.io/hostname` affinity | 0 | `using label kubernetes.io/hostname is not allowed` |
| Unpinned (positive control) | 1, after 1.9 s | `Pod should schedule on: nodeclaim/…` |

The two-read check leaves a short window between the second read and the
scheduler's bind. A speculative pod pinned to the verified node by either
method cannot cause Auto Mode to provision, so the race can end only in an
unschedulable pod that the policy withdraws. The gateway's pod template has no
per-request placement today, so a spare-capacity implementation would need
one.

## Bounded scale-out

Three invocations each requested warm workers for two models, and every
request was retried once with the same key. One barrier released all 12
admissions within 21–25 ms.

| | B-1 bounded | B-2 bounded |
| --- | --- | --- |
| Admission outcomes | 2 reserved, 2 already reserved, 4 invocation limit, 4 deployment limit | same |
| Peak outstanding in the store | 2 workers, 2 CPU, 4 GiB | 2 workers, 2 CPU, 4 GiB |
| Peak unclaimed warm pods | 2 | 2 |
| New hosts | one m6a.xlarge, nominated for both warm pods | one m6a.xlarge, nominated for both warm pods |
| Warm ready after admission | 34.3 s, 33.1 s | 32.2 s; the other worker exited with code 1 |
| Claimed warm, child start after dispatch | 1.693 s | lost: the warm had failed |
| Unclaimed warm, admission to absence | 68.2 s (withdrawn for runnable work) | 96.0 s (expired); 90.7 s (failed, then expired) |
| Unadmitted model, dispatch to open | 14.40 s after withdrawing the other warm | 11.46 s |
| Lost-claim model, dispatch to open | — | **49.35 s** |
| EC2 host-s | 176.0 | 206.0 |

Per-invocation and deployment limits held in both arms, and every unclaimed
warm was gone within the 120 s lifetime limit. The deployment limit (4 GiB)
plus one runnable model (2 GiB) exceeds the 5.75 GiB the namespace quota leaves
after the release's own pods, so speculation competes with runnable work at the
quota. In B-1 the runnable model withdrew the other invocation's unclaimed warm
and opened 14.40 s after dispatch, inside the 15 s handoff limit.

**Policy-limit breach.** In B-2 the dispatcher's own warm had failed before
dispatch. Its claim was lost, and the harness reopened on demand without
withdrawing the other invocation's unclaimed warm, which still held the quota.
The open waited 49.35 s, until that warm expired. The failed warm's reservation
also stayed charged until the lease ended. This exceeded the registered 15 s
handoff limit. Both defects are fixed in `eks_provider.py` after the run: a
failed preparation is withdrawn at once, a lost claim falls back with runnable
priority, and a handoff over 15 s is recorded as a breach. The recorded B-2 arm
used the earlier code.

**Missing controls.** B-1 control failed: one of its two on-demand children
exited with code 1 before it was ready (HTTP 503 `not_placeable`). Its host
time, one m6a.xlarge for 118 EC2 s, is recorded but the build did not succeed.
B-2 control never placed a pod. The speculative host cost cannot be stated
against a matched control.

### Worker failures

Two of the 6 isolated workers that started as a simultaneous pair on a fresh
m6a.xlarge exited with code 1 about 30 s after starting, one in a control arm
and one in a bounded arm. None of the 27 workers started alone failed. The
gateway's attempt to keep the log was refused (403), and the cluster's Fluent
Bit DaemonSet does not tolerate the trial taint, so the logs are gone. The
pods were `duckfleet-session-2a7ed8d0-d06b-418f-a2d0-29c388a91628` and
`duckfleet-session-cec78f7f-17dd-41e3-a556-be9006bbc5e7`. The failure is not
specific to prewarming, and it blocks a positive recommendation until explained.

## Reconciliation

The admission store held 8 reservations at the end, all confirmed removed: 3
ended after a claimed child, 3 expired (one after a failed open), 1 withdrawn
when headroom was lost and 1 withdrawn for runnable work. The two bounded
arms recorded 8 invocation-limit and 8 deployment-limit refusals and 4 retries
answered `already_reserved`. No arm finished with an outstanding hold or an
isolated pod.

Each of the 21 trial instances has a CloudTrail `RunInstances` and
`TerminateInstances` event from Auto Mode. The Kubernetes interval (NodeClaim
creation to deletion) exceeded the EC2 interval by 18.0–29.4 s on every host:
the NodeClaim exists about 2–3 s before launch and is removed after the
instance's shutdown. The registered rule (60 s or 5%) finds **no provider
billing deviation**. The stricter 5% host-minute gate in `report-host-cost`
fails on every arm, by 8.0–18.0%, because these hosts lived only two to six
minutes. No finalized charge is available yet, so `reconciled_charge` is
false.

| Breach type | Count |
| --- | ---: |
| Policy limit (runnable handoff, B-2 bounded) | 1 |
| Admission or lifetime limit | 0 |
| Provider billing deviation | 0 |

## Spend

At list price (AWS Price List effective 2026-11-01: on-demand EC2, the EKS
Auto Mode fee and gp3 for the 80 GiB node volume), priced on EC2 intervals:

| Item | Host time | Cost |
| --- | ---: | ---: |
| 20 arm and probe instances (17 m6a.large, 3 m6a.xlarge) | 3,385 s | $0.113 |
| Core node, m6a.xlarge, 05:45:32–07:46:11 | 7,239 s | $0.407 |
| **Total incremental** | | **$0.52** |

About 53 minutes of the core node's time fell after the last arm, until the
lane's redeploy emptied it. The release's existing PostgreSQL volume, cluster
fee and network are outside the boundary.

## Plan card cost-first gate

Inconclusive. The registered rule needs every matched build to improve by at
least 15% at a cost no higher than its control. Only spare capacity on an idle
node (A2) produced both a faster child and lower host time, and only when the
warm was claimed. The bounded arms have no matched control, the counterexample
was not run and two workers failed. Keep on demand as the default.

## Finishing the trial

Run the remaining arms (B-1 and B-2 controls, C30 × 6, C75 × 4, A5w × 2) after
explaining the paired-start worker failure, from a fresh deployment and during
a window with no merges to `main`, which triggers the AWS lane. The trial was
registered against `ba07a3a`. Since then `main` has shipped a new runtime image
(#368), so decide whether to repin before resuming.

## Reproduce

```sh
kubectl --context er-dev-admin apply -f prototypes/prewarm/eks-provider/nodepool.yaml
DUCKFLEET_CLUSTER=er-dev DUCKFLEET_NAMESPACE=duckfleet-dev \
  DUCKFLEET_KUBE_CONTEXT=er-dev-admin KUBE_CONTEXT=er-dev-admin \
  DUCKFLEET_PLACEMENT_VALUES=prototypes/prewarm/eks-provider/placement-values.yaml \
  bash scripts/aws/deploy.sh
kubectl --context er-dev-admin cordon <core node>
python3 prototypes/prewarm/eks_watch.py run/watch.jsonl &
# PG* variables name a disposable PostgreSQL; the token file is mode 0600.
python3 prototypes/prewarm/eks_provider.py run/arms "$(cat prototypes/prewarm/eks-provider/evidence/schedule.txt | paste -sd, -)" \
  --token-file <operator token> --core-node <core node>
python3 prototypes/prewarm/eks_report.py collect-trail run
python3 prototypes/prewarm/eks_report.py summarize run out
python3 prototypes/prewarm/eks_report.py tables out/summary.json
bash scripts/ops.sh report-host-cost out/observations/<arm>.json
```

`evidence/` holds every arm record, the Kubernetes watch log (authorization
errors removed, gzip), the termination watch started at 06:47, the CloudTrail
capture, the final admission store, `summary.json` and one `report-host-cost`
observation per arm.

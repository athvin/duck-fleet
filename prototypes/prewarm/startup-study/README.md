# Startup probes and the one-slot runnable handoff

Four independent standard Linux runners each compare a five-second kubelet startup probe with a one-second interval on the same fixed Kind node. Both arms keep the 600-second startup failure budget, the same health handler, three-second readiness probe, ten-second liveness probe and 630-second pod termination grace. Only isolated worker startup probes change. No application image or provider capacity changes between arms.

Samples 1 and 3 run stock first. Samples 2 and 4 run the shorter interval first. Samples 1 and 2 exercise the ordinary holder first within each arm. Samples 3 and 4 exercise the prepared holders first. All 24 cases retain the original one-slot quota and 15-second endpoint. For an unclaimed holder, timing starts when runnable demand is submitted. For an active transaction, it starts when commit is acknowledged. Both end when the observer receives the queued open result. The original observer also records the caller clock, rolled-back and committed rows, distinct query IDs, physical pod UIDs and teardown.

Report every arm and the largest delay in each case. Passing this fixture requires every candidate case to meet 15 seconds and all transaction, identity, resource and teardown checks to pass. A miss is a trial result. Preserve all four samples and any setup failures. These hosts cannot establish an EKS latency guarantee or a provider cost change.

## Results on December 1, 2026

| Runner | Ordinary, stock / one second | Unclaimed, stock / one second | Claimed, stock / one second |
| --- | ---: | ---: | ---: |
| [Runner 1](https://github.com/athvin/duck-fleet/actions/runs/46741509465/artifacts/15538652901) | 12.263 / 7.164 | 11.613 / 7.787 | 14.112 / 9.467 |
| [Runner 2](https://github.com/athvin/duck-fleet/actions/runs/46741509465/artifacts/15537718175) | 12.934 / 10.134 | 10.701 / 7.239 | 13.710 / 10.757 |
| [Runner 3](https://github.com/athvin/duck-fleet/actions/runs/46741509465/artifacts/15539625902) | 12.187 / 7.122 | 10.871 / 8.089 | 15.215 / 9.327 |
| [Runner 4](https://github.com/athvin/duck-fleet/actions/runs/46741509465/artifacts/15538542889) | 10.045 / 6.956 | 11.015 / 8.283 | 14.338 / 9.223 |

All times are seconds. The shorter interval met the 15-second limit in all 12 cases. Its worst observed handoff was 10.757 s after a claimed holder committed. The stock arm met the limit in 11 of 12 cases and reached 15.215 s in the same class. All 12 within-runner comparisons favored the shorter interval. Median paired reductions were 4.077 s for ordinary holders, 3.122 s for unclaimed preparations and 4.880 s for claimed preparations.

Compute history records worker start and readiness separately. In the claimed cases the median of this interval fell from 8.0 s to 4.5 s. The probe change preserved the active transaction in all 16 ordinary and claimed cases. Each next caller saw exactly 41 and 83 after commit, and the rolled-back 99 stayed absent. The eight unclaimed holders ran no SQL. Across both arms, 136 distinct request IDs settled successfully, 48 distinct physical isolated workers participated and all 24 cases ended with zero isolated pods.

Use the one-second startup interval with 600 allowed startup failures for the one-slot experiment. Readiness and liveness retain their original cadences. The shorter interval permits up to one startup health check per second while a worker is starting. These four fixed hosts establish the observed handoffs for this configuration. A paid autoscaling trial is still required to assess spare host lifetime, extra capacity and billed cost. [Per-case measurements](results.json) · [Exact trial revision](https://github.com/athvin/duck-fleet/tree/42f6a45c0bbb23dc6fefc922ab93ee8b21b82875/prototypes/prewarm/startup-study) · [Original stock measurements](https://github.com/athvin/duck-fleet/pull/363#issuecomment-7296864684)

//! Deterministic bounded persistent-pool scaling decisions, separate from Kubernetes effects.
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct PoolPolicy {
    pub min_workers: u16,
    pub max_workers: u16,
    pub max_cpu: u16,
    pub max_memory_bytes: u64,
    pub queue_wait_target_ms: u64,
    pub scale_up_cooldown_seconds: u64,
    pub scale_down_cooldown_seconds: u64,
    pub idle_seconds: u64,
    pub paused: bool,
    pub wake_timeout_seconds: u64,
}

impl Default for PoolPolicy {
    fn default() -> Self {
        Self {
            min_workers: 1,
            max_workers: 2,
            max_cpu: 4,
            max_memory_bytes: 8 << 30,
            queue_wait_target_ms: 5_000,
            scale_up_cooldown_seconds: 30,
            scale_down_cooldown_seconds: 300,
            idle_seconds: 300,
            paused: false,
            wake_timeout_seconds: 60,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Observation {
    pub workers: u16,
    pub cpu: u16,
    pub memory_bytes: u64,
    pub oldest_queued_ms: u64,
    pub active: bool,
    pub seconds_since_scale: u64,
    pub seconds_idle: u64,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Decision {
    Hold(&'static str),
    ScaleUp(u16, &'static str),
    ScaleDown(u16, &'static str),
}

pub(crate) fn decide(policy: &PoolPolicy, observed: Observation) -> Decision {
    if observed.workers < policy.min_workers {
        return Decision::ScaleUp(policy.min_workers, "minimum_capacity");
    }
    if policy.paused {
        return Decision::Hold("operator_paused");
    }
    let additional = observed.workers.saturating_add(1);
    let within = additional <= policy.max_workers
        && observed.cpu <= policy.max_cpu
        && observed.memory_bytes <= policy.max_memory_bytes;
    if observed.oldest_queued_ms > 0
        && observed.oldest_queued_ms >= policy.queue_wait_target_ms
        && observed.seconds_since_scale >= policy.scale_up_cooldown_seconds
    {
        if within {
            return Decision::ScaleUp(additional, "queue_wait_target_exceeded");
        }
        return Decision::Hold("resource_ceiling");
    }
    if observed.workers > policy.min_workers
        && !observed.active
        && observed.seconds_idle >= policy.idle_seconds
        && observed.seconds_since_scale >= policy.scale_down_cooldown_seconds
    {
        return Decision::ScaleDown(observed.workers - 1, "idle_cooldown_elapsed");
    }
    Decision::Hold("stable_or_cooldown")
}

pub(crate) struct Controller {
    kube: crate::kube::Kube,
    pools: std::collections::BTreeMap<String, (PoolPolicy, tokio::sync::Mutex<()>)>,
}

impl Controller {
    pub(crate) fn configured() -> anyhow::Result<Option<std::sync::Arc<Self>>> {
        let source = std::env::var("DUCKFLEET_AUTOSCALING_JSON").unwrap_or_else(|_| "{}".into());
        let policies: std::collections::BTreeMap<String, PoolPolicy> =
            serde_json::from_str(&source)?;
        if policies.is_empty() {
            return Ok(None);
        }
        for (name, policy) in &policies {
            anyhow::ensure!(
                (1..=300).contains(&policy.wake_timeout_seconds),
                "pool {name} wake_timeout_seconds must be between 1 and 300"
            );
        }
        Ok(Some(std::sync::Arc::new(Self {
            kube: crate::kube::Kube::from_service_account()?,
            pools: policies
                .into_iter()
                .map(|(name, policy)| (name, (policy, tokio::sync::Mutex::new(()))))
                .collect(),
        })))
    }

    pub(crate) fn wake_timeout(
        &self,
        name: &str,
        pool: &crate::pools::Pool,
    ) -> Option<std::time::Duration> {
        let (policy, _) = self.pools.get(name)?;
        (policy.min_workers == 0
            && !policy.paused
            && policy.max_workers > 0
            && valid_envelope(policy, pool))
        .then(|| std::time::Duration::from_secs(policy.wake_timeout_seconds))
    }

    /// Wake the first deployment only when its siblings consume no replicas.
    /// A resource-version precondition collapses concurrent gateways onto one wake.
    pub(crate) async fn wake(&self, name: &str, pool: &crate::pools::Pool) -> anyhow::Result<bool> {
        let (_, lock) = &self.pools[name];
        let _one_wake = lock.lock().await;
        let first = deployment_name(name, 0);
        let deployment = self.kube.deployment(&first).await?;
        let replicas = deployment["spec"]["replicas"].as_u64();
        if replicas == Some(1) {
            // Kubernetes can report availability before this gateway discovers
            // the worker. Join the bounded readiness wait without another scale.
            return Ok(true);
        }
        if replicas != Some(0) {
            return Ok(false);
        }
        for index in 1..pool.endpoints.len() {
            let sibling = self
                .kube
                .deployment(&deployment_name(name, index as u16))
                .await?;
            if sibling["spec"]["replicas"].as_u64() != Some(0) {
                return Ok(false);
            }
        }
        let version = deployment["metadata"]["resourceVersion"]
            .as_str()
            .ok_or_else(|| anyhow::anyhow!("worker deployment has no resource version"))?;
        if self.kube.scale_deployment(&first, 1, version).await? {
            tracing::info!(
                pool = name,
                deployment = first,
                "authorized session woke a sleeping pool"
            );
        } else {
            // Re-read after a conflict instead of overwriting another controller.
            let latest = self.kube.deployment(&first).await?;
            return Ok(latest["spec"]["replicas"].as_u64() == Some(1));
        }
        Ok(true)
    }
}

fn valid_envelope(policy: &PoolPolicy, pool: &crate::pools::Pool) -> bool {
    policy.min_workers <= policy.max_workers
        && usize::from(policy.max_workers) <= pool.endpoints.len()
        && policy.max_cpu >= pool.resources.cpu
        && policy.max_memory_bytes >= pool.resources.memory_bytes
}

pub(crate) fn spawn(
    app: crate::gateway::Gateway,
    token: std::sync::Arc<str>,
) -> anyhow::Result<Option<tokio::task::JoinHandle<()>>> {
    let Some(controller) = app.autoscaling.clone() else {
        return Ok(None);
    };
    Ok(Some(tokio::spawn(async move {
        struct PoolObservation {
            workers: u16,
            last_scale: std::time::Instant,
            idle_since: std::time::Instant,
        }
        let mut transitions = std::collections::BTreeMap::new();
        let client = reqwest::Client::new();
        loop {
            let registry = app.registry();
            let fleet = app.fleet_snapshot(&registry).await;
            for (pool_name, (policy, _)) in &controller.pools {
                let Some(pool) = registry.pools.get(pool_name) else {
                    tracing::warn!(pool = pool_name, "autoscaling pool is not configured");
                    continue;
                };
                if !valid_envelope(policy, pool) {
                    tracing::error!(
                        pool = pool_name,
                        "autoscaling policy exceeds the configured worker envelope"
                    );
                    continue;
                }
                let reported: Vec<_> = fleet
                    .reported
                    .iter()
                    .filter(|worker| worker["pool"].as_str() == Some(pool_name.as_str()))
                    .collect();
                let observed_workers = reported.len() as u16;
                let active = reported.iter().any(|worker| {
                    worker["active_queries"].as_u64().unwrap_or(0) > 0
                        || worker["open_sessions"].as_u64().unwrap_or(0) > 0
                        || worker["queued_queries"].as_u64().unwrap_or(0) > 0
                });
                let oldest = reported
                    .iter()
                    .filter_map(|worker| worker["oldest_queued_ms"].as_u64())
                    .max()
                    .unwrap_or(0);
                let now = std::time::Instant::now();
                let last = transitions
                    .entry(pool_name.clone())
                    .or_insert(PoolObservation {
                        workers: observed_workers,
                        last_scale: now,
                        idle_since: now,
                    });
                // A wake can be issued by any gateway. Start the idle window
                // when this controller first sees the new worker ready.
                let just_started = observed_workers > last.workers;
                if just_started {
                    last.last_scale = now;
                }
                if active || just_started {
                    last.idle_since = now;
                }
                last.workers = observed_workers;
                let decision = decide(
                    policy,
                    Observation {
                        workers: observed_workers,
                        cpu: pool
                            .resources
                            .cpu
                            .saturating_mul(observed_workers.saturating_add(1)),
                        memory_bytes: pool
                            .resources
                            .memory_bytes
                            .saturating_mul(u64::from(observed_workers.saturating_add(1))),
                        oldest_queued_ms: oldest,
                        active,
                        seconds_since_scale: last.last_scale.elapsed().as_secs(),
                        seconds_idle: last.idle_since.elapsed().as_secs(),
                    },
                );
                let scaling_down = matches!(&decision, Decision::ScaleDown(_, _));
                if scaling_down && just_started {
                    continue;
                }
                let (desired, reason) = match decision {
                    Decision::Hold(reason) => {
                        tracing::info!(
                            pool = pool_name,
                            workers = observed_workers,
                            reason,
                            "autoscaling decision"
                        );
                        continue;
                    }
                    Decision::ScaleUp(desired, reason) | Decision::ScaleDown(desired, reason) => {
                        (desired, reason)
                    }
                };
                let index = if scaling_down {
                    desired
                } else {
                    desired.saturating_sub(1)
                };
                let name = deployment_name(pool_name, index);
                let deployment = match controller.kube.deployment(&name).await {
                    Ok(deployment) => deployment,
                    Err(error) => {
                        tracing::error!(
                            pool = pool_name,
                            deployment = name,
                            error = format!("{error:#}"),
                            "autoscaling observation failed"
                        );
                        continue;
                    }
                };
                let current = deployment["spec"]["replicas"].as_u64().unwrap_or(0) as u16;
                if !transition_is_current(
                    current,
                    observed_workers,
                    desired,
                    scaling_down,
                    pool.endpoints.len() as u16,
                ) {
                    tracing::warn!(
                        pool = pool_name,
                        current,
                        observed = observed_workers,
                        desired,
                        "stale autoscaling observation retained"
                    );
                    continue;
                }
                let Some(version) = deployment["metadata"]["resourceVersion"].as_str() else {
                    tracing::warn!(deployment = name, "missing deployment resource version");
                    continue;
                };
                if scaling_down {
                    let endpoint = format!("http://{name}:8080/v1/drain-if-idle");
                    match client.post(endpoint).bearer_auth(&token).send().await {
                        Ok(response) if response.status().is_success() => {}
                        _ => {
                            tracing::warn!(
                                pool = pool_name,
                                deployment = name,
                                "scale-down drain was not acknowledged"
                            );
                            continue;
                        }
                    }
                }
                let replicas = if scaling_down { 0 } else { 1 };
                match controller
                    .kube
                    .scale_deployment(&name, replicas, version)
                    .await
                {
                    Ok(false) => continue,
                    Ok(true) => {
                        last.last_scale = std::time::Instant::now();
                        tracing::info!(
                            pool = pool_name,
                            deployment = name,
                            desired,
                            reason,
                            "autoscaling capacity changed"
                        );
                    }
                    Err(error) => tracing::error!(
                        pool = pool_name,
                        deployment = name,
                        desired,
                        error = format!("{error:#}"),
                        "autoscaling provisioning failed"
                    ),
                }
            }
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        }
    })))
}

fn transition_is_current(
    current: u16,
    observed: u16,
    desired: u16,
    scaling_down: bool,
    endpoints: u16,
) -> bool {
    let expected_workers = if scaling_down {
        desired + 1
    } else {
        desired - 1
    };
    let expected_replicas = u16::from(scaling_down);
    let starting_standby =
        !scaling_down && desired > 1 && current == 0 && observed <= expected_workers;
    desired <= endpoints
        && (starting_standby || (current == expected_replicas && observed == expected_workers))
}

fn deployment_name(pool: &str, index: u16) -> String {
    if pool == "small" {
        if index == 0 {
            "worker-small".into()
        } else {
            format!("worker-small-{index}")
        }
    } else {
        format!("worker-pool-{pool}-{index}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn observation() -> Observation {
        Observation {
            workers: 1,
            cpu: 1,
            memory_bytes: 1 << 30,
            oldest_queued_ms: 10_000,
            active: true,
            seconds_since_scale: 400,
            seconds_idle: 0,
        }
    }

    #[tokio::test]
    async fn simultaneous_gateways_share_one_physical_wake_and_respect_the_floor() {
        use axum::{
            Json, Router,
            extract::State,
            http::StatusCode,
            routing::{get, patch},
        };
        use serde_json::{Value, json};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };

        let starts = Arc::new(AtomicUsize::new(0));
        let path = "/apis/apps/v1/namespaces/test/deployments/worker-pool-trial-0";
        let router = Router::new().route(path, get(|State(starts): State<Arc<AtomicUsize>>| async move {
            let count = starts.load(Ordering::SeqCst);
            Json(json!({"metadata":{"resourceVersion":(count+1).to_string()},"spec":{"replicas":count},"status":{"availableReplicas":count}}))
        })).route(&format!("{path}/scale"),patch(|State(starts): State<Arc<AtomicUsize>>, Json(body): Json<Value>| async move {
            assert_eq!(body,json!({"spec":{"replicas":1},"metadata":{"resourceVersion":"1"}}));
            if starts.compare_exchange(0,1,Ordering::SeqCst,Ordering::SeqCst).is_ok() {
                StatusCode::OK
            } else { StatusCode::CONFLICT }
        })).with_state(starts.clone());
        let api = crate::kube::test_support::FakeKube::serve(router).await;
        let registry = crate::pools::PoolRegistry::from_json(&json!({
            "default_pool":"trial","pools":{"trial":{"cpu":1,"memory":"1Gi","disk":"2Gi","endpoints":["http://trial:8080"]}}
        }).to_string()).unwrap();
        let pool = &registry.pools["trial"];
        let mut gateways = Vec::new();
        for _ in 0..8 {
            let controller = Controller {
                kube: api.kube.clone(),
                pools: [(
                    "trial".to_owned(),
                    (
                        PoolPolicy {
                            min_workers: 0,
                            max_workers: 1,
                            ..PoolPolicy::default()
                        },
                        tokio::sync::Mutex::new(()),
                    ),
                )]
                .into(),
            };
            let pool = pool.clone();
            gateways.push(tokio::spawn(async move {
                assert!(controller.wake_timeout("trial", &pool).is_some());
                controller.wake("trial", &pool).await.unwrap()
            }));
        }
        for gateway in gateways {
            assert!(gateway.await.unwrap());
        }
        assert_eq!(starts.load(Ordering::SeqCst), 1);

        let mut controller = Controller {
            kube: api.kube.clone(),
            pools: [(
                "trial".to_owned(),
                (
                    PoolPolicy {
                        min_workers: 0,
                        max_workers: 1,
                        ..PoolPolicy::default()
                    },
                    tokio::sync::Mutex::new(()),
                ),
            )]
            .into(),
        };
        // A replacement gateway can see the deployment ready before its first
        // successful worker discovery. Joining the existing wake must not rescale.
        assert!(controller.wake_timeout("trial", pool).is_some());
        assert!(controller.wake("trial", pool).await.unwrap());
        assert_eq!(starts.load(Ordering::SeqCst), 1);
        for policy in [
            PoolPolicy {
                min_workers: 1,
                max_workers: 1,
                ..PoolPolicy::default()
            },
            PoolPolicy {
                min_workers: 0,
                max_workers: 1,
                paused: true,
                ..PoolPolicy::default()
            },
            PoolPolicy {
                min_workers: 0,
                max_workers: 1,
                max_cpu: 0,
                ..PoolPolicy::default()
            },
        ] {
            controller.pools.get_mut("trial").unwrap().0 = policy;
            assert!(controller.wake_timeout("trial", pool).is_none());
        }
    }

    #[test]
    fn queue_pressure_is_bounded_by_workers_resources_and_cooldowns() {
        let policy = PoolPolicy::default();
        assert_eq!(
            decide(&policy, observation()),
            Decision::ScaleUp(2, "queue_wait_target_exceeded")
        );
        assert_eq!(
            decide(
                &policy,
                Observation {
                    workers: 2,
                    ..observation()
                }
            ),
            Decision::Hold("resource_ceiling")
        );
        assert_eq!(
            decide(
                &policy,
                Observation {
                    seconds_since_scale: 1,
                    ..observation()
                }
            ),
            Decision::Hold("stable_or_cooldown")
        );
        assert_eq!(
            decide(
                &policy,
                Observation {
                    cpu: 5,
                    ..observation()
                }
            ),
            Decision::Hold("resource_ceiling")
        );
    }

    #[test]
    fn an_empty_queue_does_not_satisfy_a_zero_wait_target() {
        let policy = PoolPolicy {
            queue_wait_target_ms: 0,
            ..PoolPolicy::default()
        };
        assert_eq!(
            decide(
                &policy,
                Observation {
                    oldest_queued_ms: 0,
                    ..observation()
                }
            ),
            Decision::Hold("stable_or_cooldown")
        );
    }

    #[test]
    fn scale_down_requires_idle_windows_and_preserves_the_minimum() {
        let policy = PoolPolicy::default();
        let mut observed = observation();
        observed.workers = 2;
        observed.active = false;
        observed.oldest_queued_ms = 0;
        assert_eq!(
            decide(&policy, observed.clone()),
            Decision::Hold("stable_or_cooldown")
        );
        observed.seconds_idle = 400;
        assert_eq!(
            decide(&policy, observed.clone()),
            Decision::ScaleDown(1, "idle_cooldown_elapsed")
        );
        observed.workers = 1;
        assert_eq!(
            decide(&policy, observed),
            Decision::Hold("stable_or_cooldown")
        );
    }

    #[test]
    fn a_zero_replica_standby_can_start_but_partial_transitions_wait() {
        assert!(transition_is_current(0, 0, 2, false, 2));
        assert!(!transition_is_current(1, 1, 2, false, 2));
        assert!(!transition_is_current(1, 0, 2, false, 2));
        assert!(transition_is_current(0, 1, 2, false, 2));
        assert!(!transition_is_current(0, 2, 2, false, 2));
        assert!(transition_is_current(1, 2, 1, true, 2));
        assert!(!transition_is_current(2, 2, 1, true, 2));
        assert!(!transition_is_current(0, 0, 1, true, 2));
        assert!(!transition_is_current(0, 0, 3, false, 2));
    }

    #[test]
    fn pause_never_removes_minimum_capacity() {
        let policy = PoolPolicy {
            paused: true,
            ..PoolPolicy::default()
        };
        let mut observed = observation();
        observed.workers = 0;
        assert_eq!(
            decide(&policy, observed.clone()),
            Decision::ScaleUp(1, "minimum_capacity")
        );
        observed.workers = 2;
        observed.active = false;
        observed.seconds_idle = 999;
        assert_eq!(decide(&policy, observed), Decision::Hold("operator_paused"));
    }
}

//! On-demand compute: one pod per session, sized to the request, removed afterwards.
//!
//! The pod is the ordinary worker image. It is not a new kind of process — it reads
//! its own cgroup and refuses to start if it did not get the resources it was
//! declared with, exactly as a persistent worker does, so a pod that was rewritten
//! between the chart and the kubelet fails loudly instead of serving the wrong size
//! and billing as the size that was asked for.
//!
//! Removal does not rest on this code behaving well. A leaked pod is a leaked bill,
//! so there are four independent layers, and only the first is in the happy path:
//!
//! 1. the gateway deletes the pod when the session ends, however it ends;
//! 2. the pod is owned by the gateway's own pod, so losing the gateway has the
//!    garbage collector cascade the deletion;
//! 3. `activeDeadlineSeconds` has the kubelet stop it even if both of those fail;
//! 4. startup and retirement cleanup confirm absence before recovering durable work.
use crate::{
    ApiError,
    compute::{Authority, Resources},
    compute_history::Observation,
    failure,
    kube::Kube,
};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    time::{Duration, Instant},
};

/// Marks every pod this module creates, so a sweep can find them without inferring
/// anything from names. Matches the label the chart puts on the template.
const LABEL: &str = "duckfleet-compute=isolated";
/// Session pods are named from this, and a pod's worker identity is its own name.
/// The prefix is what lets a sweep tell an isolated reservation from a persistent
/// worker's, whose funds are recovered by the worker itself when it restarts.
pub(crate) const PREFIX: &str = "duckfleet-session-";

/// The template environment values the gateway replaces per session. Named here so a
/// template that stops carrying one fails at startup rather than running a pod that
/// claims another session's identity or a size nobody asked for.
const PATCHED: [&str; 4] = [
    "DUCKFLEET_WORKER_ID",
    "DUCKFLEET_WORKER_CPU",
    "DUCKFLEET_WORKER_MEMORY",
    "DUCKFLEET_WORKER_DISK",
];

pub(crate) struct Isolation {
    kube: Kube,
    template: Value,
    owner: Value,
    ready: Duration,
    /// How long a session pod may sit Unschedulable before that is taken as terminal.
    ///
    /// A property of the cluster's provisioning model, so it is configured rather than
    /// guessed. On a fixed-node cluster (kind) a pod is either placeable at once or
    /// never, so Unschedulable is a verdict and this is left at zero — the gateway
    /// refuses immediately, naming the shortfall. On one that adds nodes on demand (EKS
    /// Auto Mode / Karpenter) the same condition is routine for the seconds between a
    /// pod's creation and a new node joining, so the deploy sets this generously: the
    /// gateway waits a new node out instead of deleting the pod before Karpenter can
    /// provision for it, which is why no isolated session ever placed there
    /// (duck-fleet#90).
    provisioning: Duration,
    /// How long a create refused by the namespace quota is retried before the refusal
    /// is relayed.
    ///
    /// Its own knob, not `provisioning`: that one is a property of the cluster's node
    /// model and is deliberately zero on fixed nodes, while quota occupancy is
    /// transient on every cluster — a closed session's pod counts against `count/pods`
    /// for as long as it is Terminating, so back-to-back isolated opens routinely hit
    /// a quota that clears within the pod's termination grace (duck-fleet#94). The
    /// default covers that grace. A refusal no emptiness could cure — the request
    /// alone exceeds the limit — is never waited on.
    quota_wait: Duration,
    /// The largest size one node can allocate to a session pod, when the deploy
    /// knows it (#214). A request above it is refused before a pod is created:
    /// otherwise it sits Unschedulable for the whole provisioning grace on a
    /// cluster that adds nodes, waiting for an instance that does not exist.
    ceiling: Ceiling,
}

/// Per-dimension maximums for one session pod; `None` is unbounded.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Ceiling {
    pub cpu: Option<u16>,
    pub memory_bytes: Option<u64>,
}

impl Ceiling {
    pub(crate) fn from_env() -> anyhow::Result<Self> {
        let cpu = match std::env::var("DUCKFLEET_ISOLATED_MAX_CPU") {
            Ok(text) if !text.trim().is_empty() => {
                Some(text.trim().parse::<u16>().map_err(|_| {
                    anyhow::anyhow!("DUCKFLEET_ISOLATED_MAX_CPU {text:?} must be a whole number")
                })?)
            }
            _ => None,
        }
        .filter(|cpu| *cpu > 0);
        let memory_bytes = match std::env::var("DUCKFLEET_ISOLATED_MAX_MEMORY") {
            Ok(text) if !text.trim().is_empty() => {
                Some(crate::compute::parse_quantity(text.trim()).ok_or_else(|| {
                    anyhow::anyhow!(
                        "DUCKFLEET_ISOLATED_MAX_MEMORY {text:?} must be a binary quantity such as 240Gi"
                    )
                })?)
            }
            _ => None,
        };
        Ok(Self { cpu, memory_bytes })
    }

    /// Refuses a size no node can allocate, naming both the request and the
    /// ceiling, before anything is created.
    pub(crate) fn admit(&self, wanted: Resources) -> Result<(), ApiError> {
        let gib = |bytes: u64| bytes as f64 / f64::from(1u32 << 30);
        let cpu_over = self.cpu.is_some_and(|max| wanted.cpu > max);
        let memory_over = self
            .memory_bytes
            .is_some_and(|max| wanted.memory_bytes > max);
        if !cpu_over && !memory_over {
            return Ok(());
        }
        let largest = match (self.cpu, self.memory_bytes) {
            (Some(cpu), Some(memory)) => format!("{cpu} CPU / {:.0}Gi", gib(memory)),
            (Some(cpu), None) => format!("{cpu} CPU"),
            (None, Some(memory)) => format!("{:.0}Gi of memory", gib(memory)),
            (None, None) => unreachable!("an unbounded ceiling admits everything"),
        };
        Err(ApiError::new(
            failure::NOT_PLACEABLE,
            format!(
                "this session asks for {} CPU / {:.0}Gi, more than the largest node this cluster \
                 provisions can allocate ({largest}). Ask for a smaller size; no pod was created, \
                 no statement ran, and the request was not downgraded to a shared worker",
                wanted.cpu,
                gib(wanted.memory_bytes)
            ),
        ))
    }
}

/// A running session pod.
pub(crate) struct Pod {
    pub name: String,
    pub endpoint: String,
}

pub(crate) struct JobPod {
    pub pod: Pod,
    pub uid: String,
}

pub(crate) struct SweepResult {
    pub confirmed_absent: Vec<String>,
    /// Includes labeled orphans with no reservation or queued work yet.
    pub pending: Vec<String>,
}

const STOP_WAIT: Duration = Duration::from_secs(5);
const SWEEP_WAIT: Duration = Duration::from_secs(15);

async fn confirm_stopped(kube: &Kube, name: &str, wait: Duration) -> bool {
    match kube.delete_pod_confirmed(name, wait).await {
        Ok(true) => true,
        Ok(false) => {
            tracing::warn!(
                pod = name,
                "session pod termination is unconfirmed; retaining durable permits and holds"
            );
            false
        }
        Err(error) => {
            tracing::warn!(
                pod = name,
                error = format!("{error:#}"),
                "could not confirm session pod termination; retaining durable permits and holds"
            );
            false
        }
    }
}

impl Isolation {
    /// `Ok(None)` when this deployment is not wired for isolated compute, which is
    /// what the chart renders unless it is explicitly enabled.
    ///
    /// Being wired for it is not the same as being permitted: the grant lives outside
    /// the release, so `permitted` below is what settles whether this can actually
    /// create pods. See #39.
    pub fn configure() -> anyhow::Result<Option<Self>> {
        let Ok(path) = std::env::var("DUCKFLEET_ISOLATED_POD") else {
            return Ok(None);
        };
        let template: Value = serde_json::from_slice(
            &std::fs::read(&path)
                .map_err(|e| anyhow::anyhow!("reading the isolated pod template {path}: {e}"))?,
        )
        .map_err(|e| anyhow::anyhow!("the isolated pod template {path} is not valid JSON: {e}"))?;
        // Validated once here rather than per request: a template this code cannot
        // patch is a packaging mistake, and discovering it on the first session would
        // report it to a caller as though they had asked for something impossible.
        patchable(&template)?;
        let owner = match (
            std::env::var("DUCKFLEET_POD_NAME"),
            std::env::var("DUCKFLEET_POD_UID"),
        ) {
            (Ok(name), Ok(uid)) if !name.is_empty() && !uid.is_empty() => owner(&name, &uid),
            // Refused rather than run without. A gateway with no owner reference
            // leaves its pods to the deadline when it dies, which is half an hour of
            // compute that nobody is watching and every caller is paying for.
            _ => anyhow::bail!(
                "isolated compute needs DUCKFLEET_POD_NAME and DUCKFLEET_POD_UID so session \
                 pods are owned by this gateway and removed along with it"
            ),
        };
        Ok(Some(Self {
            kube: Kube::from_service_account()?,
            template,
            owner,
            ready: env_seconds("DUCKFLEET_ISOLATED_READY_SECONDS", 120)?,
            provisioning: env_seconds("DUCKFLEET_ISOLATED_PROVISIONING_SECONDS", 0)?,
            quota_wait: env_seconds("DUCKFLEET_ISOLATED_QUOTA_WAIT_SECONDS", 90)?,
            ceiling: Ceiling::from_env()?,
        }))
    }

    pub fn admit_group(&self, resources: Resources) -> Result<(), ApiError> {
        self.ceiling.admit(resources)
    }
    pub fn queue_wait(&self) -> Duration {
        self.quota_wait
    }
    pub fn gateway_owner(&self) -> (&str, &str) {
        (
            self.owner["name"].as_str().expect("validated gateway pod"),
            self.owner["uid"].as_str().expect("validated gateway UID"),
        )
    }

    /// Absence or a different immutable UID proves the recorded owner is gone.
    /// Transport errors leave its sessions alone for the next reconciliation.
    pub async fn owner_gone(&self, name: &str, uid: &str) -> bool {
        match self.kube.pod(name).await {
            Ok(None) => true,
            Ok(Some(pod)) => pod["metadata"]["uid"]
                .as_str()
                .is_some_and(|current| current != uid),
            Err(_) => false,
        }
    }

    /// Whether the cluster permits what this deployment is configured to do.
    ///
    /// The Role that allows pod creation is applied by an operator with cluster
    /// admin, separately from the release, because the deploy identity cannot create
    /// Roles and `scripts/aws/check-access.sh` fails the deploy if it ever can. So a
    /// chart value records an intention and this is the only statement of fact.
    ///
    /// Checked at startup rather than per session: a caller asking for isolation
    /// should be refused up front with a reason, not have a statement fail once a pod
    /// could not be created.
    pub async fn permitted(&self) -> anyhow::Result<()> {
        self.kube.assert_pod_grant().await
    }

    /// Creates a pod and waits for it to be ready, or removes it and says why.
    ///
    /// No path here falls back to a persistent worker. A caller asking for isolation
    /// is asking for a guarantee, and quietly serving it from shared compute would
    /// void that guarantee while looking like success.
    pub async fn start<
        F: Future<Output = Result<(), ApiError>> + Send,
        C: Future<Output = Result<(), ApiError>> + Send,
    >(
        &self,
        wanted: Resources,
        lifecycle_id: uuid::Uuid,
        authority: Authority,
        group_generation: Option<uuid::Uuid>,
        creation: impl Fn(Option<String>) -> C + Send + Sync,
        observe: impl Fn(Observation) -> F + Send,
    ) -> Result<Pod, ApiError> {
        self.ceiling.admit(wanted)?;
        let name = format!("{PREFIX}{lifecycle_id}");
        let spec = specify_with_authority(
            &self.template,
            &self.owner,
            &name,
            wanted,
            authority,
            group_generation,
        )
        .map_err(|error| {
            tracing::error!(%error, "could not build a session pod from the template");
            ApiError::internal()
        })?;
        let pod = self
            .create_waiting_out_quota(&spec, || creation(None))
            .await?;
        let uid = pod["metadata"]["uid"]
            .as_str()
            .ok_or_else(ApiError::internal)?;
        creation(Some(uid.to_owned())).await?;
        // The gateway handles every start failure through confirmed retirement.
        let endpoint = self.await_ready(&name, uid, observe).await?;
        Ok(Pod { name, endpoint })
    }

    /// The caller journals this deterministic name before entering. A retry
    /// adopts only that exact job pod; a previously observed UID is never replaced.
    pub async fn start_job<F: Future<Output = Result<(), ApiError>> + Send>(
        &self,
        wanted: Resources,
        name: &str,
        expected_uid: Option<&str>,
        runtime_seconds: u64,
        observe: impl Fn(Observation) -> F + Send,
    ) -> Result<JobPod, ApiError> {
        self.ceiling.admit(wanted)?;
        if self.template["spec"]["activeDeadlineSeconds"]
            .as_u64()
            .is_none_or(|lifetime| runtime_seconds.saturating_add(30) > lifetime)
        {
            return Err(ApiError::new(
                failure::JOB_PREPARE_REFUSED,
                "job execution allowance plus 30 seconds completion time exceeds the operator's isolated pod lifetime",
            ));
        }
        if !name.starts_with(PREFIX)
            || name.len() > 63
            || !name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err(ApiError::bad("invalid job pod identity"));
        }
        let existing = self
            .kube
            .pod(name)
            .await
            .map_err(|_| ApiError::internal())?;
        if existing.is_none() {
            if expected_uid.is_some() {
                return Err(ApiError::new(
                    failure::JOB_UNAVAILABLE,
                    "the bound job pod is absent",
                ));
            }
            let mut spec = specify(&self.template, &self.owner, name, wanted)
                .map_err(|_| ApiError::internal())?;
            spec["metadata"]["labels"]["duckfleet-job"] = json!(name);
            // Durable job ownership lives in PostgreSQL. Gateway replacement
            // must not garbage-collect an accepted job's engine process.
            if let Some(metadata) = spec["metadata"].as_object_mut() {
                metadata.remove("ownerReferences");
            }
            // A lost CREATE acknowledgement is reconciled by this name on the
            // next attempt. Never switch names after an ambiguous network call.
            self.create_waiting_out_quota(&spec, || async { Ok(()) })
                .await?;
        }
        let pod = self
            .kube
            .pod(name)
            .await
            .map_err(|_| ApiError::internal())?
            .ok_or_else(ApiError::internal)?;
        let uid = pod["metadata"]["uid"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(ApiError::internal)?;
        if pod["metadata"]["labels"]["duckfleet-job"] != name
            || expected_uid.is_some_and(|expected| expected != uid)
        {
            return Err(ApiError::new(
                failure::JOB_UNAVAILABLE,
                "job pod identity does not match its durable binding",
            ));
        }
        let uid = uid.to_owned();
        let endpoint = self.await_ready(name, &uid, observe).await?;
        Ok(JobPod {
            pod: Pod {
                name: name.into(),
                endpoint,
            },
            uid,
        })
    }

    pub async fn stop_job_confirmed(&self, name: &str, uid: Option<&str>) -> bool {
        tokio::time::timeout(STOP_WAIT, async {
            if matches!(self.job_pod_present(name, uid).await, Ok(false)) {
                return true;
            }
            let deleted = match uid {
                Some(uid) => self.kube.delete_pod_uid(name, uid).await,
                None => self.kube.delete_pod(name).await,
            };
            if deleted.is_err() {
                return false;
            }
            loop {
                match self.job_pod_present(name, uid).await {
                    Ok(false) => return true,
                    Ok(true) => tokio::time::sleep(Duration::from_millis(100)).await,
                    Err(_) => return false,
                }
            }
        })
        .await
        .unwrap_or(false)
    }

    pub async fn job_pod_present(&self, name: &str, uid: Option<&str>) -> Result<bool, ApiError> {
        let pod = self
            .kube
            .pod(name)
            .await
            .map_err(|_| ApiError::internal())?;
        Ok(pod.is_some_and(|pod| uid.is_none_or(|expected| pod["metadata"]["uid"] == expected)))
    }

    /// Creates the pod, retrying a quota refusal the cluster can cure by itself.
    ///
    /// A closed session's pod still counts against the namespace quota while it is
    /// Terminating, so back-to-back isolated opens hit a full quota that clears
    /// within the pod's termination grace (duck-fleet#94). That is the cluster
    /// needing a moment to make room — the same shape as the provisioning grace
    /// (#93), absorbed server-side so every client benefits. A refusal no emptiness
    /// could cure is relayed at once: `quota_never_fits` proves the request alone
    /// exceeds the limit, and waiting on it would only delay the honest answer.
    async fn create_waiting_out_quota<F: Future<Output = Result<(), ApiError>> + Send>(
        &self,
        spec: &serde_json::Value,
        before_attempt: impl Fn() -> F + Send,
    ) -> Result<serde_json::Value, ApiError> {
        const POLL: Duration = Duration::from_secs(2);
        let started = Instant::now();
        // The ready budget bounds everything, as it does for the provisioning grace.
        let deadline = started + self.quota_wait.min(self.ready);
        loop {
            before_attempt().await?;
            let error = match self.kube.create_pod(spec).await {
                Ok(pod) => return Ok(pod),
                Err(error) => error,
            };
            let transient_quota = crate::kube::quota_message(&error)
                .is_some_and(|message| !crate::kube::quota_never_fits(message));
            if transient_quota && Instant::now() + POLL <= deadline {
                tokio::time::sleep(POLL).await;
                continue;
            }
            tracing::error!(
                error = format!("{error:#}"),
                "creating a session pod failed"
            );
            return Err(if crate::kube::declined(&error) {
                // The API server refused before the pod existed — the namespace quota
                // or an admission webhook — so this provably left nothing behind and a
                // smaller request may succeed. Same answer as an unschedulable pod,
                // reached without creating one, and carrying the refusal's own words so
                // the ceiling that was hit is named rather than guessed.
                let waited = match started.elapsed().as_secs() {
                    0 => String::new(),
                    seconds => format!("; waited {seconds}s for the namespace quota to free"),
                };
                ApiError::new(
                    failure::NOT_PLACEABLE,
                    format!(
                        "this session could not be placed: {error:#}{waited}. No statement \
                         ran and the request was not downgraded to a shared worker"
                    ),
                )
            } else {
                // Deliberately not NOT_PLACEABLE: a call that timed out may still have
                // created a pod, so this cannot promise the request left nothing behind.
                ApiError::new(
                    failure::UNAVAILABLE,
                    format!("could not create a pod for this session; no statement ran: {error:#}"),
                )
            });
        }
    }

    async fn await_ready<F: Future<Output = Result<(), ApiError>> + Send>(
        &self,
        name: &str,
        uid: &str,
        observe: impl Fn(Observation) -> F + Send,
    ) -> Result<String, ApiError> {
        let mut previous = Observation::default();
        let deadline = Instant::now() + self.ready;
        // The grace never outlasts the ready budget: a shorter budget bounds everything.
        let provisioning = Instant::now() + self.provisioning.min(self.ready);
        loop {
            let pod = self
                .kube
                .pod(name)
                .await
                .map_err(|error| {
                    tracing::warn!(error = format!("{error:#}"), "reading a session pod failed");
                    ApiError::internal()
                })?
                .ok_or_else(|| {
                    ApiError::new(
                        failure::NOT_PLACEABLE,
                        "the session pod disappeared before it was ready; no statement ran",
                    )
                })?;
            if pod["metadata"]["uid"] != uid {
                return Err(ApiError::new(
                    failure::SESSION_LOST,
                    "isolated pod was replaced before readiness",
                ));
            }
            let mut event = pod_observation(&pod);
            if event.node == previous.node {
                event.node_created.clone_from(&previous.node_created);
                event.instance_type.clone_from(&previous.instance_type);
            } else if let Some(node_name) = &event.node {
                // Node metadata is optional on installations with namespace-only RBAC.
                if let Ok(Ok(node)) =
                    tokio::time::timeout(Duration::from_secs(2), self.kube.node(node_name)).await
                {
                    event.node_created = node["metadata"]["creationTimestamp"]
                        .as_str()
                        .map(str::to_owned);
                    event.instance_type =
                        node["metadata"]["labels"]["node.kubernetes.io/instance-type"]
                            .as_str()
                            .map(str::to_owned);
                }
            }
            if event != previous {
                observe(event.clone()).await?;
                previous = event;
            }
            // Checked before readiness: a pod that cannot be placed will never become
            // ready, and waiting out the full budget would turn a definite answer into
            // a timeout the caller cannot distinguish from a slow cluster. But an
            // Unschedulable condition is only terminal once a node has not been
            // nominated for the pod and the autoscaler has had time to act — until
            // then a new node may still be on its way (see PROVISIONING_GRACE).
            if let Some(reason) = terminally_unplaceable(&pod, Instant::now() >= provisioning) {
                return Err(ApiError::new(
                    failure::NOT_PLACEABLE,
                    format!(
                        "no node can run a pod with cpu={}, memory={}: {reason}. No statement \
                         ran and the request was not downgraded to a shared worker",
                        quantity(&pod, "cpu"),
                        quantity(&pod, "memory"),
                    ),
                ));
            }
            let phase = pod["status"]["phase"].as_str().unwrap_or("");
            if phase == "Failed" || phase == "Succeeded" {
                let terminated = termination(&pod);
                let exit = terminated
                    .map_or_else(|| "the kubelet recorded no exit".to_owned(), exit_summary);
                // The kubelet's copy of the log tail (FallbackToLogsOnError in the
                // chart) outlives the pod and needs no pods/log grant. Operators
                // only: it is the worker's own output, not an answer for the caller.
                let tail = terminated
                    .and_then(|t| t["message"].as_str())
                    .unwrap_or_default();
                match self.kube.pod_log(name).await {
                    Ok(log) => tracing::error!(
                        pod = name,
                        exit,
                        tail,
                        %log,
                        "session pod stopped before readiness"
                    ),
                    Err(error) => tracing::error!(
                        pod = name,
                        exit,
                        tail,
                        log_error = format!("{error:#}"),
                        "session pod stopped before readiness"
                    ),
                }
                return Err(ApiError::new(
                    failure::NOT_PLACEABLE,
                    format!(
                        "the session pod stopped before it was ready ({phase}); no statement \
                         ran: {exit}"
                    ),
                ));
            }
            if ready(&pod)
                && let Some(address) = pod["status"]["podIP"].as_str()
                && !address.is_empty()
            {
                return Ok(format!("http://{address}:8080"));
            }
            if Instant::now() >= deadline {
                return Err(ApiError::new(
                    failure::NOT_PLACEABLE,
                    format!(
                        "the session pod was not ready within {}s; no statement ran",
                        self.ready.as_secs()
                    ),
                ));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// Resolve the ready address of the bound pod. Group sessions also require
    /// the immutable UID obtained from Kubernetes at creation.
    pub async fn endpoint(&self, name: &str, uid: Option<&str>) -> Result<String, ApiError> {
        let pod = self
            .kube
            .pod(name)
            .await
            .map_err(|_| ApiError::internal())?
            .filter(|p| ready(p) && uid.is_none_or(|id| p["metadata"]["uid"] == id))
            .ok_or_else(|| ApiError::new(failure::SESSION_LOST, "owning pod is not ready"))?;
        let address = pod["status"]["podIP"]
            .as_str()
            .filter(|address| !address.is_empty())
            .ok_or_else(|| ApiError::new(failure::SESSION_LOST, "owning pod has no endpoint"))?;
        Ok(format!("http://{address}:8080"))
    }

    pub async fn stop_confirmed(&self, name: &str) -> bool {
        confirm_stopped(&self.kube, name, STOP_WAIT).await
    }

    /// Removes session pods left behind by a previous gateway.
    ///
    /// Input comes from durable work, including unreserved queued queries. Merge
    /// it with labeled pods so a failed cleanup before admission can be retried.
    /// Only confirmed_absent may release permits/funds; pending remains retired.
    pub async fn sweep_excluding(
        &self,
        orphaned: &[String],
        jobs: &BTreeSet<String>,
        live: &BTreeSet<String>,
    ) -> SweepResult {
        self.sweep_filtered(orphaned, STOP_WAIT, SWEEP_WAIT, jobs, live, true)
            .await
    }

    pub async fn sweep_expired(
        &self,
        orphaned: &[String],
        jobs: &BTreeSet<String>,
        live: &BTreeSet<String>,
    ) -> SweepResult {
        self.sweep_filtered(orphaned, STOP_WAIT, SWEEP_WAIT, jobs, live, false)
            .await
    }

    async fn sweep_filtered(
        &self,
        orphaned: &[String],
        stop_wait: Duration,
        sweep_wait: Duration,
        jobs: &BTreeSet<String>,
        live: &BTreeSet<String>,
        include_labelled: bool,
    ) -> SweepResult {
        let deadline = tokio::time::Instant::now() + sweep_wait;
        let mut names: BTreeSet<String> = orphaned.iter().cloned().collect();
        // Only expired ownership is orphaned. A live sibling gateway may still hold
        // the route when high availability is enabled; the durable lease selects it.
        if include_labelled {
            match tokio::time::timeout(stop_wait.min(sweep_wait), self.kube.pods_labelled(LABEL))
                .await
            {
                Ok(Ok(pods)) => {
                    let mut owner_gone = std::collections::BTreeMap::new();
                    for pod in &pods {
                        if let Some(reference) = pod["metadata"]["ownerReferences"]
                            .as_array()
                            .and_then(|owners| owners.iter().find(|owner| owner["kind"] == "Pod"))
                            && let (Some(owner), Some(uid)) =
                                (reference["name"].as_str(), reference["uid"].as_str())
                            && uid != self.gateway_owner().1
                        {
                            let gone = match owner_gone.get(uid) {
                                Some(gone) => *gone,
                                None => {
                                    let gone = tokio::time::timeout_at(
                                        deadline,
                                        self.owner_gone(owner, uid),
                                    )
                                    .await
                                    .unwrap_or(false);
                                    owner_gone.insert(uid, gone);
                                    gone
                                }
                            };
                            if !gone {
                                continue;
                            }
                        }
                        if let Some(name) = pod["metadata"]["name"].as_str() {
                            names.insert(name.to_owned());
                        }
                    }
                }
                Ok(Err(error)) => tracing::error!(
                    error = format!("{error:#}"),
                    "could not list session pods to sweep"
                ),
                Err(_) => tracing::warn!("timed out listing session pods to sweep"),
            }
        }
        names.retain(|name| !jobs.contains(name) && !live.contains(name));
        let mut pending = names.clone();
        let mut remaining = names.into_iter();
        let mut checks = tokio::task::JoinSet::new();
        let mut confirmed_absent = Vec::new();
        loop {
            while checks.len() < 4 && tokio::time::Instant::now() < deadline {
                let Some(name) = remaining.next() else { break };
                let kube = self.kube.clone();
                checks.spawn(async move {
                    let confirmed = confirm_stopped(&kube, &name, stop_wait).await;
                    (name, confirmed)
                });
            }
            match tokio::time::timeout_at(deadline, checks.join_next()).await {
                Ok(Some(Ok((name, true)))) => {
                    pending.remove(&name);
                    confirmed_absent.push(name);
                }
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => break,
            }
        }
        // Dropping the set aborts unfinished API requests; none grants death proof.
        confirmed_absent.sort();
        SweepResult {
            confirmed_absent,
            pending: pending.into_iter().collect(),
        }
    }
}

/// A duration from an environment variable: `default` seconds when unset, but a
/// hard error when set to something that is not a number.
///
/// Silently falling back on an unparseable value is how a typo in
/// PROVISIONING_SECONDS would quietly restore the zero-grace behaviour that kept
/// every isolated session from placing on EKS (#90) — with no log line to find it
/// by. A gateway that was handed a nonsense budget refuses to start instead, the
/// same way a worker refuses a cgroup it cannot read.
fn env_seconds(name: &str, default: u64) -> anyhow::Result<Duration> {
    match std::env::var(name) {
        Err(_) => Ok(Duration::from_secs(default)),
        Ok(value) => {
            let seconds = value.parse::<u64>().map_err(|_| {
                anyhow::anyhow!("{name} must be a whole number of seconds, not {value:?}")
            })?;
            Ok(Duration::from_secs(seconds))
        }
    }
}

fn owner(name: &str, uid: &str) -> Value {
    json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "name": name,
        "uid": uid,
        // Owns the pod for garbage collection only. Claiming to be its controller
        // would have Kubernetes expect this process to reconcile it.
        "controller": false,
        "blockOwnerDeletion": false,
    })
}

/// Builds the pod for one session from the chart's template.
///
/// A free function so the tests exercise the same code the gateway runs rather than
/// a copy of it.
fn specify(
    template: &Value,
    owner: &Value,
    name: &str,
    wanted: Resources,
) -> anyhow::Result<Value> {
    specify_with_authority(template, owner, name, wanted, Authority::Writer, None)
}

fn specify_with_authority(
    template: &Value,
    owner: &Value,
    name: &str,
    wanted: Resources,
    authority: Authority,
    group_generation: Option<uuid::Uuid>,
) -> anyhow::Result<Value> {
    patchable(template)?;
    let mut pod = template.clone();
    pod["metadata"]["name"] = json!(name);
    pod["metadata"]["ownerReferences"] = json!([owner]);
    let declared = [
        (PATCHED[0], name.to_owned()),
        (PATCHED[1], wanted.cpu.to_string()),
        (PATCHED[2], wanted.memory()),
        (PATCHED[3], wanted.disk()),
    ];
    if authority == Authority::Reader {
        pod["spec"]["serviceAccountName"] = json!("duckfleet-reader");
    }
    let environment = pod["spec"]["containers"][0]["env"]
        .as_array_mut()
        .ok_or_else(|| anyhow::anyhow!("no container environment"))?;
    for entry in environment.iter_mut() {
        for (variable, value) in &declared {
            if entry["name"] == json!(variable) {
                entry["value"] = json!(value);
            }
        }
        if entry["name"] == json!("DUCKFLEET_AUTHORITY") {
            entry["value"] = json!(authority.name());
        }
    }
    if authority == Authority::Reader {
        let mut catalog = None;
        environment.retain(|entry| {
            let name = entry["name"].as_str().unwrap_or_default();
            if name == "CATALOG_DSN" {
                catalog = entry.get("valueFrom").cloned();
                return false;
            }
            !name.starts_with("DUCKFLEET_RESULT_")
        });
        let value_from = catalog.ok_or_else(|| anyhow::anyhow!("no catalog secret to scope"))?;
        environment.push(json!({
            "name": "CATALOG_READER_DSN",
            "valueFrom": value_from,
        }));
        if let Some(secret) = environment
            .iter_mut()
            .find(|entry| entry["name"] == json!("CATALOG_READER_DSN"))
        {
            secret["valueFrom"]["secretKeyRef"]["key"] = json!("CATALOG_READER_DSN");
        }
    }
    environment.retain(|entry| entry["name"] != "DUCKFLEET_GROUP_GENERATION");
    if let Some(generation) = group_generation {
        environment.push(json!({"name":"DUCKFLEET_GROUP_GENERATION","value":generation}));
    }
    environment.push(json!({"name":"DUCKFLEET_LIFECYCLE_ID","value":name}));
    // cpu, memory and disk are all sized per session; requests equal limits because a
    // dedicated pod has no neighbour to borrow headroom from. Anything else the
    // release asked for is left exactly as it was rendered.
    let quantities = &mut pod["spec"]["containers"][0]["resources"];
    for side in ["requests", "limits"] {
        quantities[side]["cpu"] = json!(wanted.cpu.to_string());
        quantities[side]["memory"] = json!(wanted.memory());
        quantities[side]["ephemeral-storage"] = json!(wanted.disk());
    }
    // The spill volume holds the same disk the pod was sized for, since that is where
    // a query spills; its cap must track the ephemeral-storage limit above or the two
    // would disagree about how much disk the session actually has.
    if let Some(volumes) = pod["spec"]["volumes"].as_array_mut() {
        for volume in volumes.iter_mut() {
            if volume["name"] == json!("tmp") {
                volume["emptyDir"]["sizeLimit"] = json!(wanted.disk());
            }
        }
    }
    Ok(pod)
}

/// Rejects a template the gateway could not safely fill in. The container is
/// addressed positionally because the chart renders exactly one; a template of a
/// different shape is a packaging mistake and is refused rather than guessed at.
fn patchable(template: &Value) -> anyhow::Result<()> {
    let container = &template["spec"]["containers"][0];
    let environment = container["env"].as_array().ok_or_else(|| {
        anyhow::anyhow!("the isolated pod template declares no container environment")
    })?;
    for name in PATCHED {
        anyhow::ensure!(
            environment.iter().any(|e| e["name"] == json!(name)),
            "the isolated pod template declares no {name}; the gateway could not give a \
             session pod its identity or tell it what size it was meant to be"
        );
    }
    anyhow::ensure!(
        container["resources"]["requests"].is_object()
            && container["resources"]["limits"].is_object(),
        "the isolated pod template declares no resource requests and limits to size"
    );
    Ok(())
}

fn pod_observation(pod: &Value) -> Observation {
    let transition = |condition: &str| {
        conditions(pod)
            .find(|c| c["type"] == condition && c["status"] == "True")
            .and_then(|c| c["lastTransitionTime"].as_str())
            .map(str::to_owned)
    };
    Observation {
        created: pod["metadata"]["creationTimestamp"]
            .as_str()
            .map(str::to_owned),
        started: transition("PodScheduled"),
        ready: transition("Ready"),
        node: pod["spec"]["nodeName"].as_str().map(str::to_owned),
        ..Default::default()
    }
}

/// How the worker container ended, as the kubelet recorded it. A session pod runs
/// with restartPolicy Never, so its exit is `state.terminated`; `lastState` holds
/// one only after a restart and is `{}` otherwise, which is all the gateway used to
/// report (#372).
fn termination(pod: &Value) -> Option<&Value> {
    let status = &pod["status"]["containerStatuses"][0];
    [
        &status["state"]["terminated"],
        &status["lastState"]["terminated"],
    ]
    .into_iter()
    .find(|terminated| terminated.is_object())
}

/// `the worker exited with code 1 (Error) at 2026-12-03T00:00:52Z`: what tells a
/// startup error from `OOMKilled`. Recorded on the compute-history row and returned
/// to the caller, so it carries the kubelet's fields but none of the worker's log.
fn exit_summary(terminated: &Value) -> String {
    let mut summary = match terminated["exitCode"].as_i64() {
        Some(code) => format!("the worker exited with code {code}"),
        None => "the worker exited".to_owned(),
    };
    if let Some(reason) = terminated["reason"].as_str().filter(|r| !r.is_empty()) {
        summary = format!("{summary} ({reason})");
    }
    if let Some(signal) = terminated["signal"].as_i64().filter(|s| *s != 0) {
        summary = format!("{summary} on signal {signal}");
    }
    if let Some(finished) = terminated["finishedAt"].as_str() {
        summary = format!("{summary} at {finished}");
    }
    summary
}

/// True once the kubelet reports the readiness probe passing, which for this image
/// means the catalog is attached and the engine will answer.
fn ready(pod: &Value) -> bool {
    conditions(pod).any(|c| c["type"] == json!("Ready") && c["status"] == json!("True"))
}

/// The scheduler's own explanation, which names the shortfall. Reusing its message
/// rather than composing one is what makes an unplaceable size actionable.
fn unschedulable(pod: &Value) -> Option<String> {
    conditions(pod)
        .find(|c| {
            c["type"] == json!("PodScheduled")
                && c["status"] == json!("False")
                && c["reason"] == json!("Unschedulable")
        })
        .map(|c| {
            c["message"]
                .as_str()
                .unwrap_or("no reason given")
                .to_owned()
        })
}

/// A node the autoscaler has committed to bringing up for this pod. Its presence is
/// positive evidence that an Unschedulable condition is transient — provisioning is
/// underway — so the pod is waited on however long the ready budget allows, not given
/// up on at the grace boundary.
fn nominated(pod: &Value) -> bool {
    pod["status"]["nominatedNodeName"]
        .as_str()
        .is_some_and(|name| !name.is_empty())
}

/// Whether an Unschedulable pod should be given up on now, carrying the scheduler's
/// reason when so. Transient while a node is being provisioned — one already
/// nominated, or the provisioning grace not yet elapsed — and terminal only once
/// neither holds, which is the difference between a fixed-node cluster and one that
/// adds nodes on demand.
fn terminally_unplaceable(pod: &Value, past_provisioning_grace: bool) -> Option<String> {
    match unschedulable(pod) {
        Some(reason) if past_provisioning_grace && !nominated(pod) => Some(reason),
        _ => None,
    }
}

fn conditions(pod: &Value) -> impl Iterator<Item = &Value> {
    pod["status"]["conditions"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default()
        .iter()
}

fn quantity(pod: &Value, which: &str) -> String {
    pod["spec"]["containers"][0]["resources"]["limits"][which]
        .as_str()
        .unwrap_or("?")
        .to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    const GIB: u64 = 1024 * 1024 * 1024;

    #[tokio::test]
    async fn job_open_reuses_named_uid_and_never_recreates_an_observed_pod() {
        use axum::{
            Json,
            extract::Path,
            http::StatusCode,
            response::IntoResponse,
            routing::{get, post},
        };
        use std::sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        };
        let stored = Arc::new(Mutex::new(None::<Value>));
        let creates = Arc::new(AtomicUsize::new(0));
        let read = stored.clone();
        let write = stored.clone();
        let counted = creates.clone();
        let router = axum::Router::new()
            .route("/api/v1/nodes/test-node",get(|| async {
                Json(json!({"metadata":{"creationTimestamp":"2026-11-29T00:00:03Z",
                    "labels":{"node.kubernetes.io/instance-type":"test.large"}}}))
            }))
            .route("/api/v1/namespaces/test/pods", post(move |Json(mut pod): Json<Value>| {
                let write = write.clone(); let counted = counted.clone();
                async move {
                    counted.fetch_add(1, Ordering::SeqCst);
                    pod["metadata"]["uid"] = json!("observed-job-uid");
                    pod["metadata"]["creationTimestamp"] = json!("2026-11-29T00:00:01Z");
                    pod["spec"]["nodeName"] = json!("test-node");
                    pod["status"] = json!({"podIP":"127.0.0.1","conditions":[
                        {"type":"PodScheduled","status":"True","lastTransitionTime":"2026-11-29T00:00:04Z"},
                        {"type":"Ready","status":"True","lastTransitionTime":"2026-11-29T00:00:08Z"}]});
                    *write.lock().unwrap() = Some(pod.clone());
                    Json(pod)
                }
            }))
            .route("/api/v1/namespaces/test/pods/{name}", get(move |Path(_): Path<String>| {
                let read = read.clone(); async move {
                    match read.lock().unwrap().clone() {
                        Some(pod) => Json(pod).into_response(),
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                }
            }));
        let api = crate::kube::test_support::FakeKube::serve(router).await;
        let isolation = Isolation {
            kube: api.kube.clone(),
            template: template(),
            owner: owner("gateway", "gateway-uid"),
            ready: Duration::from_secs(1),
            provisioning: Duration::ZERO,
            quota_wait: Duration::ZERO,
            ceiling: Ceiling::default(),
        };
        let wanted = Resources {
            cpu: 1,
            memory_bytes: GIB,
            disk_bytes: 2 * GIB,
        };
        let name = "duckfleet-session-test-job";
        let events = Mutex::new(Vec::new());
        let first = isolation
            .start_job(wanted, name, None, 120, |event| {
                events.lock().unwrap().push(event);
                std::future::ready(Ok(()))
            })
            .await
            .unwrap();
        assert_eq!(
            *events.lock().unwrap(),
            [Observation {
                created: Some("2026-11-29T00:00:01Z".into()),
                started: Some("2026-11-29T00:00:04Z".into()),
                ready: Some("2026-11-29T00:00:08Z".into()),
                node: Some("test-node".into()),
                node_created: Some("2026-11-29T00:00:03Z".into()),
                instance_type: Some("test.large".into())
            }]
        );
        assert!(
            stored.lock().unwrap().as_ref().unwrap()["metadata"]
                .get("ownerReferences")
                .is_none()
        );
        let again = isolation
            .start_job(wanted, name, Some(&first.uid), 120, |_| async { Ok(()) })
            .await
            .unwrap();
        assert_eq!(first.uid, again.uid);
        assert_eq!(creates.load(Ordering::SeqCst), 1);
        assert!(
            isolation
                .start_job(wanted, name, Some("another-uid"), 120, |_| async { Ok(()) })
                .await
                .is_err()
        );
        // Cleanup of an old incarnation cannot delete a replacement by name.
        assert!(
            isolation
                .stop_job_confirmed(name, Some("another-uid"))
                .await
        );
        assert!(stored.lock().unwrap().is_some());
        *stored.lock().unwrap() = None;
        assert!(
            isolation
                .start_job(wanted, name, Some(&first.uid), 120, |_| async { Ok(()) })
                .await
                .is_err()
        );
        assert!(
            isolation
                .start_job(wanted, name, None, 1800, |_| async { Ok(()) })
                .await
                .is_err()
        );
        assert_eq!(creates.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn endpoint_uses_the_ready_pod_ip() {
        use axum::{Json, routing::get};
        let router = axum::Router::new().route(
            "/api/v1/namespaces/test/pods/duckfleet-session-route",
            get(|| async {
                Json(json!({"status":{
                    "podIP":"10.42.0.17",
                    "conditions":[{"type":"Ready","status":"True"}]
                }}))
            }),
        );
        let api = crate::kube::test_support::FakeKube::serve(router).await;
        let isolation = Isolation {
            kube: api.kube.clone(),
            template: template(),
            owner: owner("server", "owner"),
            ready: Duration::from_secs(1),
            provisioning: Duration::ZERO,
            quota_wait: Duration::ZERO,
            ceiling: Ceiling::default(),
        };
        assert_eq!(
            isolation
                .endpoint("duckfleet-session-route", None)
                .await
                .unwrap(),
            "http://10.42.0.17:8080"
        );
    }

    #[tokio::test]
    async fn a_pod_that_stops_before_readiness_says_how_it_exited() {
        use axum::{Json, http::StatusCode, routing::get};
        // What the kubelet recorded for a worker that lost the #371 race, with the
        // log refused as it was in duckfleet-dev: the exit must survive both.
        let router = axum::Router::new()
            .route(
                "/api/v1/namespaces/test/pods/duckfleet-session-exit",
                get(|| async {
                    Json(
                        json!({"metadata":{"uid":"exit-uid"},"status":{"phase":"Failed",
                        "containerStatuses":[{"lastState":{},"state":{"terminated":{
                            "exitCode":1,"reason":"Error","finishedAt":"2026-12-03T00:00:52Z",
                            "message":"Error: disabling data inlining: could not serialize access"
                        }}}]}}),
                    )
                }),
            )
            .route(
                "/api/v1/namespaces/test/pods/duckfleet-session-exit/log",
                get(|| async { StatusCode::FORBIDDEN }),
            );
        let api = crate::kube::test_support::FakeKube::serve(router).await;
        let isolation = Isolation {
            kube: api.kube.clone(),
            template: template(),
            owner: owner("server", "owner"),
            ready: Duration::from_secs(1),
            provisioning: Duration::ZERO,
            quota_wait: Duration::ZERO,
            ceiling: Ceiling::default(),
        };
        let error = isolation
            .await_ready("duckfleet-session-exit", "exit-uid", |_| async { Ok(()) })
            .await
            .unwrap_err();
        assert_eq!(error.0.kind, failure::NOT_PLACEABLE.kind);
        // The caller and the history row get the exit, never the worker's own log.
        assert_eq!(
            error.1,
            "the session pod stopped before it was ready (Failed); no statement ran: the \
             worker exited with code 1 (Error) at 2026-12-03T00:00:52Z"
        );
    }

    #[test]
    fn an_exit_is_read_from_the_current_state_before_the_last() {
        let pod = |state: Value, last: Value| json!({"status":{"containerStatuses":[{"state":state,"lastState":last}]}});
        let killed = json!({"terminated":{"exitCode":137,"signal":9,"reason":"OOMKilled",
            "finishedAt":"2026-12-03T01:28:04Z"}});
        assert_eq!(
            termination(&pod(killed.clone(), json!({}))).map(exit_summary),
            Some(
                "the worker exited with code 137 (OOMKilled) on signal 9 at 2026-12-03T01:28:04Z"
                    .into()
            )
        );
        // Restarted and running again: the previous run's exit is the one there is.
        assert_eq!(
            termination(&pod(json!({"running":{}}), killed)).map(exit_summary),
            Some(
                "the worker exited with code 137 (OOMKilled) on signal 9 at 2026-12-03T01:28:04Z"
                    .into()
            )
        );
        assert_eq!(termination(&pod(json!({"waiting":{}}), json!({}))), None);
        assert_eq!(termination(&json!({"status":{}})), None);
        assert_eq!(
            exit_summary(&json!({"exitCode":1})),
            "the worker exited with code 1"
        );
    }

    #[tokio::test]
    async fn sweep_protects_live_siblings_and_retains_unconfirmed_orphans() {
        use axum::{
            Json,
            extract::Path,
            http::StatusCode,
            response::IntoResponse,
            routing::{delete, get},
        };
        let router = axum::Router::new()
            .route(
                "/api/v1/namespaces/test/pods",
                get(|| async {
                    Json(json!({"items":[
                        {"metadata":{"name":"duckfleet-session-label-gone"}},
                        {"metadata":{"name":"duckfleet-session-label-live"}},
                        {"metadata":{"name":"duckfleet-session-sibling-live"}}
                    ]}))
                }),
            )
            .route(
                "/api/v1/namespaces/test/pods/{name}",
                delete(|| async { StatusCode::INTERNAL_SERVER_ERROR }).get(
                    |Path(name): Path<String>| async move {
                        if name.ends_with("gone") {
                            StatusCode::NOT_FOUND.into_response()
                        } else {
                            Json(json!({"metadata":{"deletionTimestamp":"pending"}}))
                                .into_response()
                        }
                    },
                ),
            );
        let api = crate::kube::test_support::FakeKube::serve(router).await;
        let isolation = Isolation {
            kube: api.kube.clone(),
            template: template(),
            owner: owner("server", "owner"),
            ready: Duration::from_secs(1),
            provisioning: Duration::ZERO,
            quota_wait: Duration::ZERO,
            ceiling: Ceiling::default(),
        };
        let result = isolation
            .sweep_filtered(
                &[
                    "duckfleet-session-held-gone".into(),
                    "duckfleet-session-held-gone".into(),
                ],
                Duration::from_millis(100),
                Duration::from_secs(2),
                &BTreeSet::new(),
                &BTreeSet::from(["duckfleet-session-sibling-live".into()]),
                true,
            )
            .await;
        assert_eq!(
            result.confirmed_absent,
            [
                "duckfleet-session-held-gone",
                "duckfleet-session-label-gone"
            ]
        );
        assert_eq!(result.pending, ["duckfleet-session-label-live"]);
        let expired = isolation
            .sweep_expired(&[], &BTreeSet::new(), &BTreeSet::new())
            .await;
        assert!(expired.confirmed_absent.is_empty());
        assert!(expired.pending.is_empty());
    }

    fn template() -> Value {
        json!({
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"labels": {"app": "duckfleet-worker", "duckfleet-compute": "isolated"}},
            "spec": {
                "restartPolicy": "Never",
                "activeDeadlineSeconds": 1800,
                "automountServiceAccountToken": false,
                "containers": [{
                    "name": "worker",
                    "resources": {
                        "requests": {"cpu": "1", "memory": "1Gi", "ephemeral-storage": "2Gi"},
                        "limits": {"cpu": "1", "memory": "1Gi", "ephemeral-storage": "2Gi"},
                    },
                    "env": [
                        {"name": "DUCKFLEET_WORKER_ID", "value": "replaced-per-session"},
                        {"name": "DUCKFLEET_AUTHORITY", "value": "writer"},
                        {"name": "DUCKFLEET_RESULT_ACCESS_KEY", "value": "writer-result-key"},
                        {"name": "DUCKFLEET_WORKER_CPU", "value": "1"},
                        {"name": "DUCKFLEET_WORKER_MEMORY", "value": "1Gi"},
                        {"name": "DUCKFLEET_WORKER_DISK", "value": "2Gi"},
                        {"name": "CATALOG_DSN", "valueFrom": {"secretKeyRef": {"name": "s", "key": "CATALOG_DSN"}}},
                    ],
                }],
                "volumes": [{"name": "tmp", "emptyDir": {"sizeLimit": "2Gi"}}],
            },
        })
    }

    fn specified(wanted: Resources) -> Value {
        specify(
            &template(),
            &owner("server-abc", "11111111-2222-3333-4444-555555555555"),
            "duckfleet-session-abc",
            wanted,
        )
        .expect("the rendered template should be patchable")
    }

    fn environment(pod: &Value) -> std::collections::HashMap<String, String> {
        pod["spec"]["containers"][0]["env"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|e| {
                Some((
                    e["name"].as_str()?.to_owned(),
                    e["value"].as_str()?.to_owned(),
                ))
            })
            .collect()
    }

    /// The ticket's first requirement. Requests below limits would let the scheduler
    /// place a pod the node cannot sustain, which is the opposite of a dedicated
    /// worker, so all three dimensions carry the size that was asked for.
    #[test]
    fn a_session_pod_requests_exactly_what_was_asked_for() {
        let pod = specified(Resources {
            cpu: 4,
            memory_bytes: 8 * GIB,
            disk_bytes: 40 * GIB,
        });
        let quantities = &pod["spec"]["containers"][0]["resources"];
        for side in ["requests", "limits"] {
            assert_eq!(quantities[side]["cpu"], json!("4"), "{side}");
            assert_eq!(quantities[side]["memory"], json!("8Gi"), "{side}");
            assert_eq!(
                quantities[side]["ephemeral-storage"],
                json!("40Gi"),
                "{side}"
            );
        }
    }

    /// Sizes no prestarted worker covers, which is the point of resolving a request to
    /// resources rather than to a name — including the new disk dimension.
    #[test]
    fn any_resolvable_size_can_be_asked_for() {
        for (cpu, memory_bytes, mem_text, disk_bytes, disk_text) in [
            (1, 512 * 1024 * 1024, "512Mi", 2 * GIB, "2Gi"),
            (3, 6 * GIB, "6Gi", 30 * GIB, "30Gi"),
            (16, 64 * GIB, "64Gi", 500 * GIB, "500Gi"),
        ] {
            let pod = specified(Resources {
                cpu,
                memory_bytes,
                disk_bytes,
            });
            let quantities = &pod["spec"]["containers"][0]["resources"];
            assert_eq!(quantities["limits"]["cpu"], json!(cpu.to_string()));
            assert_eq!(quantities["limits"]["memory"], json!(mem_text));
            assert_eq!(quantities["limits"]["ephemeral-storage"], json!(disk_text));
            let env = environment(&pod);
            assert_eq!(env["DUCKFLEET_WORKER_MEMORY"], mem_text);
            assert_eq!(env["DUCKFLEET_WORKER_DISK"], disk_text);
            // The spill volume is sized to the same disk.
            assert_eq!(
                pod["spec"]["volumes"][0]["emptyDir"]["sizeLimit"],
                json!(disk_text)
            );
        }
    }

    /// Disk sizes ephemeral storage and the spill volume together; whatever else the
    /// release asked for survives being sized.
    #[test]
    fn sizing_sets_disk_and_leaves_the_rest_of_the_release_alone() {
        let pod = specified(Resources {
            cpu: 1,
            memory_bytes: GIB,
            disk_bytes: 25 * GIB,
        });
        let quantities = &pod["spec"]["containers"][0]["resources"];
        assert_eq!(quantities["requests"]["ephemeral-storage"], json!("25Gi"));
        assert_eq!(quantities["limits"]["ephemeral-storage"], json!("25Gi"));
        assert_eq!(
            pod["spec"]["volumes"][0]["emptyDir"]["sizeLimit"],
            json!("25Gi")
        );
        assert_eq!(pod["spec"]["restartPolicy"], json!("Never"));
        assert_eq!(pod["spec"]["activeDeadlineSeconds"], json!(1800));
        // An isolated pod runs user SQL and must not inherit the gateway's ability to
        // create more pods.
        assert_eq!(pod["spec"]["automountServiceAccountToken"], json!(false));
        let secret = pod["spec"]["containers"][0]["env"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["name"] == json!("CATALOG_DSN"))
            .expect("the catalog secret should survive patching");
        assert_eq!(
            secret["valueFrom"]["secretKeyRef"]["key"],
            json!("CATALOG_DSN")
        );
    }

    #[test]
    fn reader_pods_receive_only_reader_data_credentials() {
        let pod = specify_with_authority(
            &template(),
            &owner("server-abc", "11111111-2222-3333-4444-555555555555"),
            "duckfleet-session-reader",
            Resources::default(),
            Authority::Reader,
            None,
        )
        .unwrap();
        assert_eq!(pod["spec"]["serviceAccountName"], "duckfleet-reader");
        let env = environment(&pod);
        assert_eq!(env["DUCKFLEET_AUTHORITY"], "reader");
        assert!(!env.contains_key("CATALOG_DSN"));
        assert!(!env.contains_key("DUCKFLEET_RESULT_ACCESS_KEY"));
        let entries = pod["spec"]["containers"][0]["env"].as_array().unwrap();
        assert!(entries.iter().all(|entry| {
            entry["name"]
                .as_str()
                .is_none_or(|name| name != "CATALOG_DSN" && !name.starts_with("DUCKFLEET_RESULT_"))
        }));
        let secret = entries
            .iter()
            .find(|entry| entry["name"] == "CATALOG_READER_DSN")
            .unwrap();
        assert_eq!(
            secret["valueFrom"]["secretKeyRef"]["key"],
            "CATALOG_READER_DSN"
        );
    }

    /// The pod tells the worker the same size the kubelet was asked for, so the
    /// worker's cgroup check has something to disagree with. Identity is the pod
    /// name, because reservation recovery keys on it.
    #[test]
    fn the_pod_declares_its_own_size_and_identity() {
        let pod = specified(Resources {
            cpu: 2,
            memory_bytes: 2 * GIB,
            disk_bytes: 10 * GIB,
        });
        let env = environment(&pod);
        assert_eq!(env["DUCKFLEET_WORKER_ID"], "duckfleet-session-abc");
        let limits = &pod["spec"]["containers"][0]["resources"]["limits"];
        assert_eq!(env["DUCKFLEET_WORKER_CPU"], limits["cpu"].as_str().unwrap());
        assert_eq!(
            env["DUCKFLEET_WORKER_MEMORY"],
            limits["memory"].as_str().unwrap()
        );
        assert_eq!(
            env["DUCKFLEET_WORKER_DISK"],
            limits["ephemeral-storage"].as_str().unwrap()
        );
    }

    /// Identity must also be unique, or two sessions would share a ledger key.
    #[test]
    fn every_session_pod_has_its_own_identity() {
        let template = template();
        let reference = owner("server-abc", "uid");
        let names: std::collections::HashSet<String> = (0..16)
            .map(|_| {
                let name = format!("{PREFIX}{}", uuid::Uuid::new_v4());
                let pod = specify(&template, &reference, &name, Resources::default()).unwrap();
                environment(&pod)["DUCKFLEET_WORKER_ID"].clone()
            })
            .collect();
        assert_eq!(names.len(), 16);
    }

    /// A session pod must be removed along with the gateway that forgot it.
    #[test]
    fn a_session_pod_is_owned_by_the_gateway() {
        let pod = specified(Resources::default());
        let reference = &pod["metadata"]["ownerReferences"][0];
        assert_eq!(reference["kind"], json!("Pod"));
        assert_eq!(reference["name"], json!("server-abc"));
        assert_eq!(
            reference["uid"],
            json!("11111111-2222-3333-4444-555555555555")
        );
        // Garbage collection only: this gateway does not reconcile the pod.
        assert_eq!(reference["controller"], json!(false));
    }

    /// A template the gateway cannot patch is refused rather than filled in with
    /// guesses. Accepting sessions and failing on the first would report a packaging
    /// mistake as a caller's error, and a pod with an unpatched identity would bill
    /// against the literal string in the chart.
    #[test]
    fn a_template_missing_a_patched_declaration_is_refused() {
        assert!(patchable(&template()).is_ok());
        for missing in PATCHED {
            let mut broken = template();
            let kept: Vec<Value> = broken["spec"]["containers"][0]["env"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|e| e["name"] != json!(missing))
                .cloned()
                .collect();
            broken["spec"]["containers"][0]["env"] = json!(kept);
            let error = format!("{:#}", patchable(&broken).unwrap_err());
            assert!(error.contains(missing), "{error}");
            assert!(
                specify(
                    &broken,
                    &owner("g", "u"),
                    "duckfleet-session-x",
                    Resources::default()
                )
                .is_err()
            );
        }
        let mut sizeless = template();
        sizeless["spec"]["containers"][0]["resources"] = json!({});
        assert!(patchable(&sizeless).is_err());
        let mut empty = template();
        empty["spec"]["containers"] = json!([]);
        assert!(patchable(&empty).is_err());
    }

    #[test]
    fn env_seconds_defaults_when_unset_but_refuses_nonsense() {
        let name = format!("DUCKFLEET_TEST_SECONDS_{}", uuid::Uuid::new_v4().simple());
        // Unset: the default stands.
        assert_eq!(env_seconds(&name, 42).unwrap(), Duration::from_secs(42));
        // SAFETY: a uniquely named variable, set and removed around its only reads.
        unsafe { std::env::set_var(&name, "7") };
        assert_eq!(env_seconds(&name, 42).unwrap(), Duration::from_secs(7));
        // A typo fails startup rather than silently restoring the default — which for
        // PROVISIONING_SECONDS would quietly bring back the #90 zero-grace behaviour.
        unsafe { std::env::set_var(&name, "soon") };
        let error = format!("{:#}", env_seconds(&name, 42).unwrap_err());
        unsafe { std::env::remove_var(&name) };
        assert!(error.contains(&name), "{error}");
        assert!(error.contains("soon"), "{error}");
    }

    #[test]
    fn a_size_above_the_node_ceiling_is_refused_before_a_pod_exists() {
        let gib = 1u64 << 30;
        let ceiling = Ceiling {
            cpu: Some(30),
            memory_bytes: Some(240 * gib),
        };
        let at = |cpu, memory| Resources {
            cpu,
            memory_bytes: memory * gib,
            disk_bytes: 10 * gib,
        };
        assert!(ceiling.admit(at(14, 56)).is_ok(), "14 CPU / 56Gi fits");
        assert!(
            ceiling.admit(at(30, 240)).is_ok(),
            "the ceiling itself fits"
        );
        for (cpu, memory) in [(31, 8), (2, 241), (64, 512)] {
            let error = ceiling.admit(at(cpu, memory)).unwrap_err();
            assert_eq!(error.0.kind, "not_placeable");
            assert!(
                error.1.contains("30 CPU / 240Gi")
                    && error.1.contains("smaller size")
                    && !error.1.contains("  "),
                "{}",
                error.1
            );
        }
        assert!(
            Ceiling::default().admit(at(1024, 4096)).is_ok(),
            "no ceiling configured: the scheduler decides"
        );
    }

    #[test]
    fn an_unplaceable_pod_is_reported_with_the_schedulers_reason() {
        let pod = json!({"status": {"conditions": [{
            "type": "PodScheduled", "status": "False", "reason": "Unschedulable",
            "message": "0/1 nodes are available: 1 Insufficient cpu",
        }]}});
        assert_eq!(
            unschedulable(&pod).unwrap(),
            "0/1 nodes are available: 1 Insufficient cpu"
        );
        assert!(!ready(&pod));
    }

    #[test]
    fn an_unschedulable_pod_is_waited_on_while_a_node_is_coming() {
        let pending = json!({"status": {"conditions": [{
            "type": "PodScheduled", "status": "False", "reason": "Unschedulable",
            "message": "0/4 nodes are available: no new claims to deallocate",
        }]}});
        // Within the provisioning grace, Unschedulable is not yet a verdict: a node
        // may still be on its way, and bailing here deletes the pod before the
        // autoscaler can provision for it (duck-fleet#90).
        assert!(terminally_unplaceable(&pending, false).is_none());
        // Once the grace has elapsed with no node nominated, it is terminal.
        assert_eq!(
            terminally_unplaceable(&pending, true).unwrap(),
            "0/4 nodes are available: no new claims to deallocate"
        );
        // A node nominated for the pod is positive evidence provisioning is underway,
        // so it is waited on even past the grace.
        let mut nominated_pod = pending.clone();
        nominated_pod["status"]["nominatedNodeName"] = json!("ip-10-0-1-2.ec2.internal");
        assert!(nominated(&nominated_pod));
        assert!(terminally_unplaceable(&nominated_pod, true).is_none());
        // A pod that is not Unschedulable is never given up on, grace or not.
        let scheduling = json!({"status": {"conditions": [
            {"type": "PodScheduled", "status": "False", "reason": "SchedulerError"},
        ]}});
        assert!(terminally_unplaceable(&scheduling, true).is_none());
        assert!(!nominated(&json!({})));
    }

    #[test]
    fn a_ready_pod_is_distinguished_from_a_merely_scheduled_one() {
        let scheduled = json!({"status": {"conditions": [
            {"type": "PodScheduled", "status": "True"},
            {"type": "Ready", "status": "False"},
        ]}});
        assert!(!ready(&scheduled));
        assert!(unschedulable(&scheduled).is_none());
        let serving = json!({"status": {"conditions": [
            {"type": "PodScheduled", "status": "True"},
            {"type": "Ready", "status": "True"},
        ]}});
        assert!(ready(&serving));
        // A pod with no status yet is neither ready nor refused.
        assert!(!ready(&json!({})));
        assert!(unschedulable(&json!({})).is_none());
    }

    /// Identity carries the prefix a sweep selects on, and stays inside both the 63
    /// characters Kubernetes allows in a name and the worker's own identity limit.
    #[test]
    fn a_session_name_is_selectable_and_legal() {
        let name = format!("{PREFIX}{}", uuid::Uuid::new_v4());
        assert!(name.starts_with(PREFIX));
        assert!(name.len() <= 63, "{} characters", name.len());
        assert!(
            name.chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        );
    }
}

//! Shared validated query input and operator admission policy.
use crate::{ApiError, compute::Mode};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

/// The longest statement any session admits. `duckfleet-ops check-chart` reads this
/// line to keep every pod's termination grace above it.
pub(crate) const MAX_EXECUTION_TIMEOUT: u64 = 600;
/// What a statement on a persistent worker runs for when its request names no
/// timeout.
pub(crate) const DEFAULT_EXECUTION_TIMEOUT: u64 = 30;
/// What the gateway names for a pgwire statement on a persistent worker. pgwire has
/// no way to ask for a timeout, so the gateway has always chosen one.
pub(crate) const PGWIRE_EXECUTION_TIMEOUT: u64 = 60;

/// What a statement that names no `timeout_seconds` runs for, decided by where its
/// session runs and never by anything else in the request.
///
/// A persistent worker is shared, so the default is short: one caller's forgotten
/// statement must not hold a slot other sessions are queued behind. An isolated pod
/// exists for its one session, and the gateway watches that work to completion, so
/// the same omission gets the whole allowance. With the persistent default there, a
/// dbt model that asked for a pod was interrupted 30 seconds into its statement,
/// after the caller had already waited for the pod to start.
///
/// The ceiling is the same for both. What bounds a longer isolated statement is not
/// this function: the result is buffered until the statement ends, so nothing
/// crosses an idle load balancer meanwhile, and the shutdown drain and every pod's
/// termination grace are sized to [`MAX_EXECUTION_TIMEOUT`].
pub(crate) fn default_execution_timeout(mode: Mode) -> u64 {
    match mode {
        Mode::Persistent => DEFAULT_EXECUTION_TIMEOUT,
        Mode::Isolated => MAX_EXECUTION_TIMEOUT,
    }
}

/// The timeout the gateway sends with a pgwire statement: the 60 seconds it always
/// has on a shared worker, and the isolated default on a pod of the connection's own.
pub(crate) fn pgwire_execution_timeout(mode: Mode) -> u64 {
    match mode {
        Mode::Persistent => PGWIRE_EXECUTION_TIMEOUT,
        Mode::Isolated => default_execution_timeout(mode),
    }
}

pub(crate) const DEFAULT_QUEUE_TIMEOUT: u64 = 10;
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Acceptance {
    Accepted,
    NotAccepted,
    Unknown,
}
impl Acceptance {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::NotAccepted => "not_accepted",
            Self::Unknown => "unknown",
        }
    }
}
fn queue_timeout() -> u64 {
    DEFAULT_QUEUE_TIMEOUT
}
fn context() -> Value {
    json!({})
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct QueryRequest {
    #[serde(skip)]
    pub software: crate::statement_software::StatementSoftware,
    pub request_id: Uuid,
    #[serde(default)]
    pub retry_of: Option<Uuid>,
    pub sql: String,
    #[serde(default)]
    pub parameters: Vec<Value>,
    #[serde(default = "context")]
    pub context: Value,
    /// The caller's execution allowance. Absent, it is the session's default
    /// ([`default_execution_timeout`]); [`Self::resolve`] fills it in on the worker,
    /// so everything recorded after admission carries the bound that applied.
    /// Absent stays absent on the wire, and a payload stored by an older release
    /// always carried a number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u64>,
    #[serde(default = "queue_timeout")]
    pub queue_timeout_seconds: u64,
}
impl QueryRequest {
    /// The execution allowance on a session of `mode`: the request's own, or the
    /// session's default when it named none.
    pub fn execution_timeout(&self, mode: Mode) -> u64 {
        self.timeout_seconds
            .unwrap_or_else(|| default_execution_timeout(mode))
    }

    /// The allowance of a request [`Self::resolve`] has already settled. One that
    /// somehow was not is held to the persistent default rather than left unbounded.
    pub fn resolved_timeout(&self) -> u64 {
        self.execution_timeout(Mode::Persistent)
    }

    /// Validates the request and settles its execution allowance for a session of
    /// `mode`, so history, the ledger and the request fingerprint all see the bound
    /// that actually applies rather than the absence of one.
    pub fn resolve(&mut self, mode: Mode) -> Result<(), ApiError> {
        self.validate()?;
        self.timeout_seconds = Some(self.execution_timeout(mode));
        Ok(())
    }

    /// A validated request's queue, execution and response-delivery allowance on a
    /// session of `mode`. Clamp defensively so even a caller that forgot validation
    /// stays bounded.
    pub fn transport_timeout(&self, mode: Mode) -> std::time::Duration {
        std::time::Duration::from_secs(
            (self.execution_timeout(mode).min(MAX_EXECUTION_TIMEOUT)
                + self.queue_timeout_seconds.min(120)
                + 15)
                .max(75),
        )
    }

    pub fn validate(&self) -> Result<(), ApiError> {
        if self.sql.trim().is_empty()
            || self.sql.len() > 262_144
            || self
                .timeout_seconds
                .is_some_and(|seconds| !(1..=MAX_EXECUTION_TIMEOUT).contains(&seconds))
            || !(1..=120).contains(&self.queue_timeout_seconds)
        {
            return Err(ApiError::bad(
                "SQL must contain 1–262144 bytes; execution timeout 1–600 seconds; queue timeout 1–120 seconds",
            ));
        }
        if !self.context.is_object()
            || self.context.to_string().len() > 8192
            || self.parameters.len() > 10_000
            || self
                .parameters
                .iter()
                .any(|p| p.is_array() || p.is_object())
        {
            return Err(ApiError::bad(
                "parameters must be at most 10000 scalar JSON values; context must be an object of at most 8192 bytes",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Protocol {
    Http,
    Pgwire,
    Platform,
    Direct,
}
impl Protocol {
    pub fn name(self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Pgwire => "pgwire",
            Self::Platform => "platform",
            Self::Direct => "direct",
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct AdmissionLimits {
    pub max_queued_queries: u32,
    pub max_running_queries: u32,
    pub max_queued_per_principal: u32,
    pub max_running_per_principal: u32,
}
impl Default for AdmissionLimits {
    fn default() -> Self {
        Self {
            max_queued_queries: 256,
            max_running_queries: 16,
            max_queued_per_principal: 16,
            max_running_per_principal: 16,
        }
    }
}
impl AdmissionLimits {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=65535).contains(&self.max_queued_queries)
                && (1..=1024).contains(&self.max_running_queries)
                && (1..=self.max_queued_queries).contains(&self.max_queued_per_principal)
                && (1..=self.max_running_queries).contains(&self.max_running_per_principal),
            "admission queued limits must be 1–65535, running limits 1–1024, and principal limits cannot exceed pool limits"
        );
        Ok(())
    }
}
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct AdmissionLimitsOverride {
    pub max_queued_queries: Option<u32>,
    pub max_running_queries: Option<u32>,
    pub max_queued_per_principal: Option<u32>,
    pub max_running_per_principal: Option<u32>,
}
impl AdmissionLimitsOverride {
    pub fn resolve(&self, defaults: AdmissionLimits) -> anyhow::Result<AdmissionLimits> {
        let running = self
            .max_running_queries
            .unwrap_or(defaults.max_running_queries);
        let limits = AdmissionLimits {
            max_queued_queries: self
                .max_queued_queries
                .unwrap_or(defaults.max_queued_queries),
            max_running_queries: running,
            max_queued_per_principal: self
                .max_queued_per_principal
                .unwrap_or(defaults.max_queued_per_principal),
            max_running_per_principal: self.max_running_per_principal.unwrap_or(running),
        };
        limits.validate()?;
        Ok(limits)
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct WorkerLimits {
    pub max_queued_queries: u32,
    pub max_queued_bytes: u64,
}
impl WorkerLimits {
    pub fn from_env() -> anyhow::Result<Self> {
        let count = crate::configured_limit("DUCKFLEET_WORKER_MAX_QUEUED_QUERIES", 64, 4096)?;
        let bytes = crate::configured_limit(
            "DUCKFLEET_WORKER_MAX_QUEUED_BYTES",
            16 * 1024 * 1024,
            256 * 1024 * 1024,
        )?;
        anyhow::ensure!(
            bytes >= 1024 * 1024,
            "worker queued bytes must be at least one MiB"
        );
        Ok(Self {
            max_queued_queries: u32::try_from(count)?,
            max_queued_bytes: u64::try_from(bytes)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn execution_and_queue_deadlines_are_independent_and_bounded() {
        let id = Uuid::new_v4();
        let mut request: QueryRequest =
            serde_json::from_value(json!({"request_id":id,"sql":"SELECT 1"})).unwrap();
        assert_eq!(request.queue_timeout_seconds, 10);
        assert_eq!(request.execution_timeout(Mode::Persistent), 30);
        assert_eq!(request.transport_timeout(Mode::Persistent).as_secs(), 75);
        request.queue_timeout_seconds = 120;
        request.timeout_seconds = Some(1);
        assert!(request.validate().is_ok());
        for execution in [61, MAX_EXECUTION_TIMEOUT] {
            request.timeout_seconds = Some(execution);
            assert!(request.validate().is_ok());
            for mode in [Mode::Persistent, Mode::Isolated] {
                assert_eq!(
                    request.transport_timeout(mode).as_secs(),
                    execution + 120 + 15
                );
            }
        }
        for (queue, execution) in [(0, 30), (121, 30), (10, 0), (10, 601)] {
            request.queue_timeout_seconds = queue;
            request.timeout_seconds = Some(execution);
            assert!(request.validate().is_err());
        }
    }

    /// The trap this closes: a dbt model sized onto its own pod sends no
    /// `timeout_seconds`, and was interrupted 30 seconds in, as if it shared a worker.
    #[test]
    fn an_omitted_timeout_resolves_by_where_the_session_runs() {
        let request: QueryRequest =
            serde_json::from_value(json!({"request_id":Uuid::new_v4(),"sql":"SELECT 1"})).unwrap();
        assert_eq!(request.timeout_seconds, None);
        let mut persistent = request.clone();
        persistent.resolve(Mode::Persistent).unwrap();
        assert_eq!(persistent.timeout_seconds, Some(DEFAULT_EXECUTION_TIMEOUT));
        let mut isolated = request.clone();
        isolated.resolve(Mode::Isolated).unwrap();
        assert_eq!(isolated.timeout_seconds, Some(MAX_EXECUTION_TIMEOUT));
        assert_eq!(isolated.resolved_timeout(), MAX_EXECUTION_TIMEOUT);
        // The gateway's wait covers the isolated allowance before the worker has
        // settled it, or it would stop waiting while the statement still runs.
        assert_eq!(
            request.transport_timeout(Mode::Isolated).as_secs(),
            MAX_EXECUTION_TIMEOUT + DEFAULT_QUEUE_TIMEOUT + 15
        );

        // An explicit value is the caller's on either tier, and stays bounded.
        for mode in [Mode::Persistent, Mode::Isolated] {
            let mut explicit = request.clone();
            explicit.timeout_seconds = Some(45);
            explicit.resolve(mode).unwrap();
            assert_eq!(explicit.timeout_seconds, Some(45));
            explicit.timeout_seconds = Some(MAX_EXECUTION_TIMEOUT + 1);
            assert!(explicit.resolve(mode).is_err());
        }
        // Settling is idempotent: a resolved request keeps its bound wherever it
        // is resolved again.
        persistent.resolve(Mode::Isolated).unwrap();
        assert_eq!(persistent.timeout_seconds, Some(DEFAULT_EXECUTION_TIMEOUT));

        assert_eq!(pgwire_execution_timeout(Mode::Persistent), 60);
        assert_eq!(
            pgwire_execution_timeout(Mode::Isolated),
            MAX_EXECUTION_TIMEOUT
        );
    }

    /// The field is optional internally without changing what crosses the wire or
    /// what a queued payload from an older release decodes to.
    #[test]
    fn the_timeout_field_stays_wire_compatible() {
        let id = Uuid::new_v4();
        let omitted: QueryRequest =
            serde_json::from_value(json!({"request_id":id,"sql":"SELECT 1"})).unwrap();
        assert!(
            serde_json::to_value(&omitted)
                .unwrap()
                .get("timeout_seconds")
                .is_none()
        );
        let stored: QueryRequest = serde_json::from_value(
            json!({"request_id":id,"sql":"SELECT 1","timeout_seconds":30,"queue_timeout_seconds":10}),
        )
        .unwrap();
        assert_eq!(stored.timeout_seconds, Some(30));
        assert_eq!(
            serde_json::to_value(&stored).unwrap()["timeout_seconds"],
            json!(30)
        );
    }
    #[test]
    fn principal_running_defaults_follow_pool_without_serializing_one_principal() {
        assert_eq!(AdmissionLimits::default().max_running_per_principal, 16);
        let overrides = AdmissionLimitsOverride {
            max_running_queries: Some(32),
            ..Default::default()
        };
        assert_eq!(
            overrides
                .resolve(AdmissionLimits::default())
                .unwrap()
                .max_running_per_principal,
            32
        );
        let limited = AdmissionLimitsOverride {
            max_running_queries: Some(32),
            max_running_per_principal: Some(1),
            ..Default::default()
        };
        assert_eq!(
            limited
                .resolve(AdmissionLimits::default())
                .unwrap()
                .max_running_per_principal,
            1
        );
        let invalid = AdmissionLimitsOverride {
            max_running_queries: Some(1),
            max_running_per_principal: Some(2),
            ..Default::default()
        };
        assert!(invalid.resolve(AdmissionLimits::default()).is_err());
    }
}

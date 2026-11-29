//! Per-replica protection for the public HTTP listener. Failed credentials never
//! enter the limiter as keys, and IP addresses never become metric labels.
use axum::http::HeaderMap;
use ipnet::IpNet;
use std::{
    collections::{HashMap, VecDeque},
    net::{IpAddr, SocketAddr},
    sync::Mutex,
    time::{Duration, Instant},
};

const WINDOW: Duration = Duration::from_secs(60);
const MAX_FAILURES: u16 = 10;
const MAX_SOURCES: usize = 4096;

struct Window {
    ends: Instant,
    failures: u16,
}

#[derive(Default)]
struct Counts {
    windows: HashMap<IpAddr, Window>,
    expiry_order: VecDeque<(Instant, IpAddr)>,
    overflow: Option<Window>,
    failures: u64,
    throttled: u64,
}

#[derive(Default)]
pub(crate) struct AuthFailures {
    proxies: Vec<IpNet>,
    counts: Mutex<Counts>,
}

impl AuthFailures {
    pub fn configured() -> anyhow::Result<Self> {
        let sources = std::env::var("DUCKFLEET_AUTH_PROXY_CIDRS").unwrap_or_default();
        let proxies = sources
            .split(',')
            .filter(|s| !s.is_empty())
            .map(str::parse)
            .collect::<Result<Vec<IpNet>, _>>()?;
        Ok(Self {
            proxies,
            ..Self::default()
        })
    }

    pub fn source(&self, peer: IpAddr, headers: &HeaderMap) -> IpAddr {
        if self.proxies.iter().any(|network| network.contains(&peer)) {
            // With the ALB's append mode the final value is the client observed
            // by that load balancer. It may include a source port.
            let forwarded = headers
                .get_all("x-forwarded-for")
                .iter()
                .next_back()
                .and_then(|field| field.to_str().ok())
                .and_then(|value| value.rsplit(',').next())
                .map(str::trim);
            if let Some(ip) = forwarded.and_then(|value| {
                value
                    .parse::<IpAddr>()
                    .ok()
                    .or_else(|| value.parse::<SocketAddr>().ok().map(|socket| socket.ip()))
            }) {
                return ip;
            }
        }
        peer
    }

    pub fn retry_after(&self, source: IpAddr, now: Instant) -> Option<u64> {
        let mut counts = self.counts.lock().expect("auth failure counts");
        counts.expire(now);
        let window = counts.windows.get(&source).or_else(|| {
            (counts.windows.len() == MAX_SOURCES)
                .then_some(counts.overflow.as_ref())
                .flatten()
        })?;
        if window.failures < MAX_FAILURES {
            return None;
        }
        let seconds = (window.ends - now)
            .as_secs()
            .saturating_add(1)
            .min(WINDOW.as_secs());
        counts.throttled = counts.throttled.saturating_add(1);
        Some(seconds)
    }

    pub fn refused(&self, source: IpAddr, now: Instant) {
        let mut counts = self.counts.lock().expect("auth failure counts");
        counts.expire(now);
        counts.failures = counts.failures.saturating_add(1);
        let ends = now + WINDOW;
        let window = if let Some(window) = counts.windows.get_mut(&source) {
            window
        } else if counts.windows.len() < MAX_SOURCES {
            counts.expiry_order.push_back((ends, source));
            counts
                .windows
                .entry(source)
                .or_insert(Window { ends, failures: 0 })
        } else {
            counts.overflow.get_or_insert(Window { ends, failures: 0 })
        };
        window.failures = window.failures.saturating_add(1);
        if window.failures == 1 {
            tracing::info!(public_client = %source, "public gateway authentication refused");
        }
        if window.failures == MAX_FAILURES {
            tracing::warn!(public_client = %source, window_seconds = WINDOW.as_secs(),
                "public gateway authentication failure limit reached");
        }
    }

    pub fn report(&self, now: Instant) -> serde_json::Value {
        let (mut sources, failures, throttled, overflow_failures) = {
            let mut counts = self.counts.lock().expect("auth failure counts");
            counts.expire(now);
            let sources = counts
                .windows
                .iter()
                .map(|(ip, w)| (*ip, w.failures, (w.ends - now).as_secs()))
                .collect::<Vec<_>>();
            (
                sources,
                counts.failures,
                counts.throttled,
                counts.overflow.as_ref().map_or(0, |w| w.failures),
            )
        };
        let source_count = sources.len();
        sources.sort_unstable_by_key(|(ip, n, _)| (std::cmp::Reverse(*n), *ip));
        let sources = sources.into_iter().take(100).map(|(ip, failures, seconds)|
            serde_json::json!({"address": ip.to_string(), "failures": failures, "window_remaining_seconds": seconds,
                              "throttled": failures >= MAX_FAILURES})).collect::<Vec<_>>();
        serde_json::json!({"failures_total": failures, "throttled_total": throttled, "active_sources":source_count,
                          "overflow_window_failures":overflow_failures, "sources":sources})
    }

    pub fn metrics(&self) -> String {
        let counts = self.counts.lock().expect("auth failure counts");
        crate::telemetry::counter("duckfleet_public_auth_failures_total", &[], counts.failures)
            + &crate::telemetry::counter(
                "duckfleet_public_auth_throttled_total",
                &[],
                counts.throttled,
            )
    }
}

impl Counts {
    fn expire(&mut self, now: Instant) {
        while self
            .expiry_order
            .front()
            .is_some_and(|(end, _)| *end <= now)
        {
            if let Some((_, ip)) = self.expiry_order.pop_front() {
                self.windows.remove(&ip);
            }
        }
        if self
            .overflow
            .as_ref()
            .is_some_and(|window| window.ends <= now)
        {
            self.overflow = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn refusal_budget_is_bounded_per_source_and_expires() {
        let limiter = AuthFailures::default();
        let now = Instant::now();
        let a = IpAddr::from([192, 0, 2, 1]);
        let b = IpAddr::from([192, 0, 2, 2]);
        for _ in 0..MAX_FAILURES {
            assert_eq!(limiter.retry_after(a, now), None);
            limiter.refused(a, now);
        }
        assert_eq!(limiter.retry_after(a, now), Some(60));
        assert_eq!(limiter.retry_after(b, now), None);
        let report = limiter.report(now);
        assert_eq!(report["sources"][0]["address"], a.to_string());
        assert_eq!(report["sources"][0]["failures"], 10);
        assert_eq!(report["throttled_total"], 1);
        assert_eq!(limiter.retry_after(a, now + WINDOW), None);
        assert!(
            limiter
                .metrics()
                .contains("duckfleet_public_auth_failures_total 10")
        );
    }
    #[test]
    fn only_the_configured_proxy_supplies_the_appended_address() {
        let limiter = AuthFailures {
            proxies: vec!["10.0.0.0/16".parse().unwrap()],
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            "192.0.2.14, 198.51.100.8:443".parse().unwrap(),
        );
        assert_eq!(
            limiter.source(IpAddr::from([10, 0, 0, 22]), &headers),
            IpAddr::from([198, 51, 100, 8])
        );
        assert_eq!(
            limiter.source(IpAddr::from([192, 0, 2, 21]), &headers),
            IpAddr::from([192, 0, 2, 21])
        );
    }
}

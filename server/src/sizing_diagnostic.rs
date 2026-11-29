//! Caller-facing sizing guidance. The ledger keeps the scrubbed engine message.
use crate::authz::Access;
use crate::compute::{Resources, quantity};
use crate::failure::{self, Failure};
use crate::isolated::Ceiling;
use crate::query::Protocol;

pub(crate) struct Session {
    pub size: Resources,
    pub persistent: bool,
    pub dbt: bool,
    pub grouped: bool,
    pub protocol: Protocol,
    pub ceiling: Ceiling,
}

impl Session {
    pub fn message(
        &self,
        kind: Failure,
        raw: &str,
        access: &Access,
        metrics: &str,
    ) -> Option<String> {
        let memory = match kind {
            failure::OUT_OF_MEMORY => true,
            failure::OUT_OF_TEMP_DISK => false,
            _ => return None,
        };
        let key = if memory { "memory" } else { "disk" };
        let resource = if memory { "memory" } else { "temp disk" };
        let size = self.size;
        let measured = engine_usage(raw)
            .or_else(|| {
                let profile: serde_json::Value = serde_json::from_str(metrics).ok()?;
                let metrics = crate::metadata::capture_metrics(&profile);
                let bytes = if memory {
                    metrics.buffer_bytes
                } else {
                    metrics.temp_bytes
                }?;
                Some(format!("profile peak {bytes} bytes"))
            })
            .unwrap_or_else(|| "unavailable from the engine".into());
        let mut lines = vec![
            format!(
                "DuckFleet ran out of {resource}. Session allocation was {} CPU, {} memory, {} disk.",
                size.cpu,
                size.memory(),
                size.disk()
            ),
            format!("Engine {resource} usage was {measured}."),
        ];
        if self.persistent {
            lines.push("This workload needs an isolated session with a larger allocation.".into());
        }
        let policy = access.isolated_size_limit(size, memory);
        lines.extend(self.request(key, memory, policy));
        Some(lines.join("\n"))
    }

    fn request(&self, key: &str, memory: bool, policy: Option<u64>) -> Vec<String> {
        let size = self.size;
        if let Some(max) = self.ceiling.cpu.filter(|n| size.cpu > *n) {
            return vec![format!(
                "An isolated session at {} CPU exceeds the cluster ceiling of {max} CPU.",
                size.cpu
            )];
        }
        if !memory && let Some(max) = self.ceiling.memory_bytes.filter(|n| size.memory_bytes > *n) {
            return vec![format!(
                "An isolated session at {} memory exceeds the cluster ceiling of {}.",
                size.memory(),
                quantity(max)
            )];
        }
        let current = if memory {
            size.memory_bytes
        } else {
            size.disk_bytes
        };
        let proposed = current.saturating_mul(2);
        let mut target = proposed;
        let mut limits = Vec::new();
        if let Some(max) = policy.filter(|n| *n < proposed) {
            target = target.min(max);
            if max == 0 {
                limits.push(format!(
                    "No isolated compute grant covers this CPU and the unchanged {} allocation.",
                    if memory { "disk" } else { "memory" }
                ));
            } else {
                limits.push(format!(
                    "Your isolated {key} policy limit at this shape is {}.",
                    quantity(max)
                ));
            }
        }
        if memory && let Some(max) = self.ceiling.memory_bytes.filter(|n| *n < proposed) {
            target = target.min(max);
            limits.push(format!("The cluster memory ceiling is {}.", quantity(max)));
        }
        target -= target % 1024;
        if target <= current {
            limits.push(
                "Ask an operator to review these limits before requesting a larger session.".into(),
            );
            return limits;
        }
        let value = quantity(target);
        let resized = if memory {
            Resources {
                memory_bytes: target,
                ..size
            }
        } else {
            Resources {
                disk_bytes: target,
                ..size
            }
        };
        limits.push(if self.dbt && self.grouped {
            format!("In dbt, set {key}: {value} on this group's declaration in vars.duckfleet_compute_groups.")
        } else if self.dbt {
            format!("In dbt, set meta.platform.{key} to {value} and remove any persistent pool selection.")
        } else if self.protocol == Protocol::Pgwire {
            format!("On a new connection use PGOPTIONS='-c duckfleet.cpu={} -c duckfleet.memory={} -c duckfleet.disk={}'.",resized.cpu,resized.memory(),resized.disk())
        } else {
            format!("Request a new isolated session with --cpu {} --memory {} --disk {}.",resized.cpu,resized.memory(),resized.disk())
        });
        limits
    }
}

// Only numeric engine counters from the header are suitable for the short response.
fn engine_usage(raw: &str) -> Option<String> {
    let header = raw.lines().next()?;
    let (_, counters) = header.rsplit_once('(')?;
    let (used, limit) = counters
        .trim_end_matches('.')
        .strip_suffix(" used)")?
        .split_once('/')?;
    let valid = |value: &str| {
        let Some((n, unit)) = value.trim().split_once(' ') else {
            return false;
        };
        n.parse::<f64>().is_ok_and(|n| n.is_finite() && n >= 0.0)
            && matches!(
                unit,
                "bytes" | "B" | "KiB" | "MiB" | "GiB" | "TiB" | "KB" | "MB" | "GB" | "TB"
            )
    };
    (valid(used) && valid(limit)).then(|| format!("{} used of {}", used.trim(), limit.trim()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn real_engine_exhaustion_reports_the_binding_resource() -> anyhow::Result<()> {
        let scratch = std::env::temp_dir().join(format!("df-sizing-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&scratch)?;
        let check = || -> anyhow::Result<()> {
            let conn = duckdb::Connection::open_in_memory()?;
            let directory = scratch.to_string_lossy().replace('\'', "''");
            conn.execute_batch(&format!("SET threads=1; SET temp_directory='{directory}'; SET memory_limit='8MiB'; SET max_temp_directory_size='1MiB'"))?;
            let session = Session {
                size: Resources::parse("1", "1Gi", "1Gi").map_err(anyhow::Error::msg)?,
                persistent: true,
                dbt: true,
                grouped: false,
                protocol: Protocol::Http,
                ceiling: Ceiling::default(),
            };
            for (sql, expected, setting) in [
                (
                    "SELECT list(i) FROM range(2000000) t(i)",
                    failure::OUT_OF_MEMORY,
                    "meta.platform.memory",
                ),
                (
                    "CREATE TABLE spill AS SELECT i, hash(i) AS k FROM range(2000000) t(i) ORDER BY k",
                    failure::OUT_OF_TEMP_DISK,
                    "meta.platform.disk",
                ),
            ] {
                let raw = conn.execute_batch(sql).unwrap_err().to_string();
                let kind = failure::classify(&raw, None);
                assert_eq!(kind, expected, "{raw}");
                let reply = session
                    .message(kind, &raw, &Access::bootstrap_for_test(), "{}")
                    .unwrap();
                assert!(
                    reply.contains(setting)
                        && reply.contains("used of")
                        && reply.contains("isolated session"),
                    "{reply}"
                );
                assert!(reply.lines().count() <= 6);
            }
            Ok(())
        }();
        std::fs::remove_dir_all(scratch)?;
        check
    }

    #[test]
    fn retained_spill_failure_gives_measured_usage_and_obeys_limits() {
        let raw = "Out of Memory Error: failed to offload data block of size 96.0 KiB (511.9 MiB/512.0 MiB used).\nThis limit was set by the 'max_temp_directory_size' setting.";
        assert_eq!(
            engine_usage(raw).as_deref(),
            Some("511.9 MiB used of 512.0 MiB")
        );
        assert!(engine_usage("Binder Error: (secret/identifier used)").is_none());
        let session = Session {
            size: Resources::parse("1", "1Gi", "1Gi").unwrap(),
            persistent: false,
            dbt: true,
            grouped: false,
            protocol: Protocol::Http,
            ceiling: Ceiling {
                cpu: Some(2),
                memory_bytes: Some(1536 << 20),
            },
        };
        let disk = session.request("disk", false, Some(2 << 30)).join("\n");
        assert!(disk.contains("meta.platform.disk to 2Gi"));
        let memory = session.request("memory", true, Some(1 << 30)).join("\n");
        assert!(
            memory.contains("policy limit at this shape is 1Gi")
                && memory.contains("cluster memory ceiling is 1536Mi")
                && !memory.contains("set meta.platform")
        );
        let pg = Session {
            dbt: false,
            protocol: Protocol::Pgwire,
            ..session
        };
        assert!(
            pg.request("memory", true, None)
                .last()
                .unwrap()
                .contains("duckfleet.memory=1536Mi")
        );
        assert!(pg.request("disk", false, Some(0))[0].contains("No isolated compute grant"));
    }
}

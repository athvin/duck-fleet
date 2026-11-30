//! Experimental affinity among completely idle, eligible readers.
use super::{ActorKind, Authority, Mode, Placement, TrustedOperation, WorkerInfo};
use crate::authz::Actor;
use serde_json::Value;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use uuid::Uuid;

const CAPACITY: usize = 256;
const AGE: Duration = Duration::from_secs(300);

#[derive(Clone, Hash, Eq, PartialEq)]
pub(super) struct Key {
    namespace: String,
    principal: String,
    pool: String,
    revision: String,
    workload: String,
}

impl Key {
    pub(super) fn from_open(
        actor: &Actor,
        placement: &Placement,
        operation: &TrustedOperation,
        revision: &str,
        context: &Value,
    ) -> Option<Self> {
        if actor.kind != ActorKind::Named
            || placement.mode != Mode::Persistent
            || placement.authority != Authority::Reader
            || !matches!(operation, TrustedOperation::Sql)
        {
            return None;
        }
        let workload = context.get("reader_workload")?.as_str()?;
        if workload.is_empty()
            || workload.len() > 64
            || !workload
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
        {
            return None;
        }
        Some(Self {
            namespace: actor.namespace_id.clone(),
            principal: actor.principal_id.clone()?,
            pool: placement.pool.clone()?,
            revision: revision.to_owned(),
            workload: workload.to_owned(),
        })
    }
}

#[derive(Clone)]
pub(super) struct Destination {
    pub endpoint: String,
    pub boot: Uuid,
}

impl Destination {
    pub(super) fn prefer(&self, candidates: &mut [String], workers: &[WorkerInfo]) {
        let Some(index) = candidates.iter().position(|e| *e == self.endpoint) else {
            return;
        };
        if index != 0
            && workers.iter().any(|w| {
                w.endpoint == self.endpoint
                    && w.ready
                    && w.reader_boot == Some(self.boot)
                    && w.active_queries == 0
                    && w.queued_queries == 0
                    && w.open_sessions == 0
            })
        {
            candidates[..=index].rotate_right(1);
        }
    }
}

#[derive(Default)]
pub(super) struct Cache(HashMap<Key, (Destination, Instant)>);
impl Cache {
    pub(super) fn lookup(&self, key: &Key, now: Instant) -> Option<Destination> {
        let (destination, seen) = self.0.get(key)?;
        (now.duration_since(*seen) < AGE).then(|| destination.clone())
    }
    pub(super) fn remember(&mut self, key: Key, destination: Destination, now: Instant) {
        if self.0.len() == CAPACITY
            && !self.0.contains_key(&key)
            && let Some(expired) = self
                .0
                .iter()
                .min_by_key(|(_, (_, at))| *at)
                .map(|(k, _)| k.clone())
        {
            self.0.remove(&expired);
        }
        self.0.insert(key, (destination, now));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn scope() -> Actor {
        Actor {
            namespace_id: "a".into(),
            principal_id: Some("reader".into()),
            principal: "reader".into(),
            credential_id: None,
            kind: ActorKind::Named,
        }
    }

    #[test]
    fn only_matching_scoped_reader_sql_can_share_an_entry() {
        let actor = scope();
        let placement = Placement {
            authority: Authority::Reader,
            pool: Some("small-reader".into()),
            ..Default::default()
        };
        let context = json!({"reader_workload":"sales"});
        let key = |a: &Actor, p: &Placement, revision| {
            Key::from_open(a, p, &TrustedOperation::Sql, revision, &context)
        };
        let base = key(&actor, &placement, "v1").unwrap();
        assert!(
            Some(&base)
                != key(
                    &Actor {
                        namespace_id: "other".into(),
                        ..scope()
                    },
                    &placement,
                    "v1"
                )
                .as_ref()
        );
        assert!(
            Some(&base)
                != key(
                    &Actor {
                        principal_id: Some("other".into()),
                        ..scope()
                    },
                    &placement,
                    "v1"
                )
                .as_ref()
        );
        assert!(
            Some(&base)
                != key(
                    &actor,
                    &Placement {
                        pool: Some("other".into()),
                        ..placement.clone()
                    },
                    "v1"
                )
                .as_ref()
        );
        assert!(Some(&base) != key(&actor, &placement, "v2").as_ref());
        assert!(
            key(
                &actor,
                &Placement {
                    authority: Authority::Writer,
                    ..placement.clone()
                },
                "v1"
            )
            .is_none()
        );
        assert!(
            key(
                &actor,
                &Placement {
                    mode: Mode::Isolated,
                    ..placement.clone()
                },
                "v1"
            )
            .is_none()
        );
        assert!(
            Key::from_open(
                &actor,
                &placement,
                &TrustedOperation::LakeSnapshots,
                "v1",
                &context
            )
            .is_none()
        );
        for invalid in [
            json!({}),
            json!({"reader_workload":[]}),
            json!({"reader_workload":"a".repeat(65)}),
        ] {
            assert!(
                Key::from_open(&actor, &placement, &TrustedOperation::Sql, "v1", &invalid)
                    .is_none()
            );
        }
    }

    #[test]
    fn idle_matching_boot_can_break_a_tie() {
        let boot = Uuid::new_v4();
        let dest = Destination {
            endpoint: "b".into(),
            boot,
        };
        let eligible = WorkerInfo {
            endpoint: "b".into(),
            ready: true,
            reader_boot: Some(boot),
            cpu: 1,
            memory_bytes: 1 << 30,
            disk_bytes: Some(2 << 30),
            pool: Some("small-reader".into()),
            max_sessions: Some(8),
            open_sessions: 0,
            active_queries: 0,
            queued_queries: 0,
        };
        for (w, wins) in [
            (eligible.clone(), true),
            (
                WorkerInfo {
                    ready: false,
                    ..eligible.clone()
                },
                false,
            ),
            (
                WorkerInfo {
                    active_queries: 1,
                    ..eligible.clone()
                },
                false,
            ),
            (
                WorkerInfo {
                    queued_queries: 1,
                    ..eligible.clone()
                },
                false,
            ),
            (
                WorkerInfo {
                    open_sessions: 1,
                    ..eligible.clone()
                },
                false,
            ),
            (
                WorkerInfo {
                    reader_boot: None,
                    ..eligible.clone()
                },
                false,
            ),
            (
                WorkerInfo {
                    reader_boot: Some(Uuid::new_v4()),
                    ..eligible.clone()
                },
                false,
            ),
        ] {
            let mut endpoints = vec!["a".into(), "b".into(), "c".into()];
            dest.prefer(&mut endpoints, &[w]);
            assert_eq!(endpoints[0] == "b", wins);
            assert_eq!(endpoints[2], "c");
        }
        let mut excluded = vec!["a".into(), "c".into()];
        dest.prefer(&mut excluded, &[eligible]);
        assert_eq!(excluded, ["a", "c"]);
    }

    #[test]
    fn entries_expire_and_recent_observations_survive_eviction() {
        let at = Instant::now();
        let location = Destination {
            endpoint: "a".into(),
            boot: Uuid::new_v4(),
        };
        let key = |i: usize| Key {
            namespace: "ns".into(),
            principal: "who".into(),
            pool: "pool".into(),
            revision: "rev".into(),
            workload: i.to_string(),
        };
        let mut cache = Cache::default();
        for i in 0..=CAPACITY {
            cache.remember(
                key(i),
                location.clone(),
                at + Duration::from_millis(i as u64),
            );
        }
        let latest = at + Duration::from_millis(CAPACITY as u64);
        assert_eq!(cache.0.len(), CAPACITY);
        assert!(cache.lookup(&key(0), latest).is_none());
        assert!(cache.lookup(&key(CAPACITY), latest).is_some());
        assert!(cache.lookup(&key(CAPACITY), latest + AGE).is_none());
    }
}

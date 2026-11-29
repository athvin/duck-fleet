//! Recovery credential shared by the gateway and its independent system-query lane.
use crate::credentials::tokens_match;
use anyhow::{Context, Result, ensure};
use std::{path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::watch;

#[derive(Clone)]
pub(crate) enum BootstrapToken {
    Fixed(Arc<str>),
    Projected(watch::Receiver<Option<Arc<str>>>),
}

impl From<Arc<str>> for BootstrapToken {
    fn from(value: Arc<str>) -> Self {
        Self::Fixed(value)
    }
}

impl From<&str> for BootstrapToken {
    fn from(value: &str) -> Self {
        Self::Fixed(value.into())
    }
}

impl BootstrapToken {
    pub async fn configured(internal: Arc<str>) -> Result<Self> {
        if let Some(path) = std::env::var_os("DUCKFLEET_TOKEN_FILE") {
            return Self::projected(path.into(), internal, Duration::from_secs(1)).await;
        }
        let token =
            std::env::var("DUCKFLEET_TOKEN").context("missing gateway recovery credential")?;
        Self::validate(&token, &internal)?;
        Ok(Self::Fixed(token.into()))
    }

    fn validate(token: &str, internal: &str) -> Result<()> {
        ensure!(
            token.len() >= 16,
            "gateway recovery credential needs at least 16 characters"
        );
        ensure!(
            !tokens_match(token, internal),
            "gateway recovery and internal credentials must differ"
        );
        Ok(())
    }

    async fn projected(path: PathBuf, internal: Arc<str>, interval: Duration) -> Result<Self> {
        // Open by path every time so a Kubernetes Secret's atomic symlink swap is visible.
        let read = move || {
            let path = path.clone();
            let internal = internal.clone();
            async move {
                let value = tokio::fs::read_to_string(path)
                    .await
                    .context("read projected gateway recovery credential")?;
                let value = value.trim_end_matches(['\n', '\r']);
                Self::validate(value, &internal)?;
                Ok::<Arc<str>, anyhow::Error>(value.into())
            }
        };
        let (tx, rx) = watch::channel(Some(read().await?));
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = tx.closed() => break,
                    () = tokio::time::sleep(interval) => {
                        // An unreadable projection revokes recovery access until the
                        // operator repairs it. Issued credentials remain independent.
                        let next = read().await.ok();
                        tx.send_if_modified(|current| {
                            let changed = match (&*current, &next) {
                                (Some(a), Some(b)) => !tokens_match(a, b),
                                (None, None) => false,
                                _ => true,
                            };
                            if changed {
                                tracing::info!(available = next.is_some(), "gateway recovery credential projection changed");
                                *current = next;
                            }
                            changed
                        });
                    }
                }
            }
        });
        Ok(Self::Projected(rx))
    }

    pub fn matches(&self, presented: &str) -> bool {
        match self {
            Self::Fixed(value) => tokens_match(presented, value),
            Self::Projected(rx) => rx
                .borrow()
                .as_deref()
                .is_some_and(|value| tokens_match(presented, value)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn rotation_reaches_all_readers_and_invalid_projections_disable_recovery() {
        let dir = std::env::temp_dir().join(format!("duckfleet-recovery-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&dir).unwrap();
        let path = dir.join("operator");
        let first = "fixture-bootstrap-first";
        let second = "fixture-bootstrap-second";
        let internal = "fixture-internal-only";
        std::fs::write(&path, first).unwrap();
        let token =
            BootstrapToken::projected(path.clone(), internal.into(), Duration::from_millis(5))
                .await
                .unwrap();
        let other = token.clone();
        let BootstrapToken::Projected(mut watch) = token.clone() else {
            unreachable!()
        };
        for (contents, expected) in [
            (second, Some(second)),
            (internal, None),
            (first, Some(first)),
        ] {
            let next = dir.join("replacement");
            std::fs::write(&next, contents).unwrap();
            std::fs::rename(next, &path).unwrap();
            tokio::time::timeout(Duration::from_secs(3), watch.changed())
                .await
                .unwrap()
                .unwrap();
            for reader in [&token, &other] {
                for candidate in [first, second, internal] {
                    assert_eq!(reader.matches(candidate), Some(candidate) == expected);
                }
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
}

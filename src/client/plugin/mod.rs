//! Trusted, statically registered Rust policies. The gateway owns dispatch.
mod registry;
use super::feedback::Observer;
use crate::config::types::{ClientConfig, LoadBalancingConfig, LoadBalancingStrategy};
use crate::models::requests::RequestPayload;
use axum::http::HeaderMap;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc};

pub(crate) struct Selection<'a> {
    pub clients: &'a [ClientConfig],
    pub model: &'a str,
    pub eligible: &'a [usize],
    pub active: Option<&'a HashMap<String, i64>>,
    pub request: Option<&'a (RequestPayload, HeaderMap)>,
}

pub(crate) trait Policy: Send + Sync {
    /// Return an original client index. None keeps the existing first choice.
    fn choose(&self, pool: &Selection<'_>) -> Option<usize>;
    fn observer(&self, _clients: &[ClientConfig], _model: &str) -> Option<Observer> {
        None
    }
}

struct FewestActive;
impl Policy for FewestActive {
    fn choose(&self, pool: &Selection<'_>) -> Option<usize> {
        let counts = pool.active?;
        let first = *pool.eligible.first()?;
        pool.eligible
            .iter()
            .copied()
            .filter(|&i| pool.clients[i].priority == pool.clients[first].priority)
            .min_by_key(|&i| {
                counts
                    .get(&pool.clients[i].name)
                    .copied()
                    .unwrap_or(0)
                    .max(0)
            })
    }
}

#[derive(Serialize, Deserialize, Debug, Clone)]
#[serde(deny_unknown_fields)]
struct Identity {
    name: String,
}

#[derive(Clone, Serialize)]
#[serde(transparent)]
pub struct Settings {
    identity: Identity,
    #[serde(skip)]
    policy: Arc<dyn Policy>,
}
impl std::fmt::Debug for Settings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Plugin").field(&self.identity.name).finish()
    }
}
impl<'de> Deserialize<'de> for Settings {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let identity = Identity::deserialize(d)?;
        let policy: Arc<dyn Policy> = match identity.name.as_str() {
            "fewest_active" => Arc::new(FewestActive),
            name => registry::resolve(name).map_err(serde::de::Error::custom)?,
        };
        Ok(Self { identity, policy })
    }
}
impl Settings {
    pub(crate) fn observer(&self, clients: &[ClientConfig], model: &str) -> Option<Observer> {
        self.policy.observer(clients, model)
    }
}

tokio::task_local! {
    static INPUT: Arc<(RequestPayload,HeaderMap)>;
    static CURRENT: Option<Settings>;
}
pub(crate) async fn scope<F: std::future::Future>(
    request: Arc<(RequestPayload, HeaderMap)>,
    f: F,
) -> F::Output {
    INPUT.scope(request, f).await
}
pub(crate) fn with_policy<T>(cfg: &LoadBalancingConfig, f: impl FnOnce() -> T) -> T {
    if matches!(cfg.strategy, LoadBalancingStrategy::Plugin) {
        CURRENT.sync_scope(cfg.plugin.clone(), f)
    } else if CURRENT.try_with(|_| ()).is_ok() {
        CURRENT.sync_scope(None, f)
    } else {
        f()
    }
}

/// Return a position within the surviving rows, never an unchecked backend.
pub(super) fn promotion(
    clients: &[ClientConfig],
    model: &str,
    active: Option<&HashMap<String, i64>>,
    indices: impl Iterator<Item = usize>,
) -> Option<usize> {
    CURRENT
        .try_with(|settings| {
            let settings = settings.as_ref()?;
            let eligible: Vec<_> = indices.collect();
            if eligible.len() < 2 {
                return None;
            }
            let request = INPUT.try_with(Arc::clone).ok();
            let picked = settings.policy.choose(&Selection {
                clients,
                model,
                eligible: &eligible,
                active,
                request: request.as_deref(),
            })?;
            let pos = eligible.iter().position(|&i| i == picked)?;
            if clients[picked].priority != clients[eligible[0]].priority {
                return None;
            }
            tracing::debug!(
                policy = %settings.identity.name, model, selected = %clients[picked].name,
                changed = pos != 0, "routing plugin selection"
            );
            Some(pos)
        })
        .ok()
        .flatten()
}

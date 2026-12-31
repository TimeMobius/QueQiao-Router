//! 缓存：30min TTL 的进程内结果缓存与统一错误响应构造。

use axum::http::StatusCode;
use once_cell::sync::Lazy;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::{analysis_endpoint::AnalysisAggregate, params::AnalysisParams};

const CACHE_TTL: Duration = Duration::from_secs(30 * 60);
const CACHE_MAX_ENTRIES: usize = 256;
// Bound cached aggregate payloads to an estimated 64 MiB in total.
const ANALYSIS_CACHE_MAX_ENTRIES: usize = 32;
const ANALYSIS_CACHE_MAX_ENTRY_BYTES: usize = 2 * 1024 * 1024;

/// 30min TTL 的进程内结果缓存；键为规范化查询串，插入时清理过期项并设上限。
static CACHE: Lazy<Mutex<HashMap<String, (Instant, Value)>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));

type AnalysisCache = HashMap<String, (Instant, Arc<AnalysisAggregate>)>;
static ANALYSIS_CACHE: Lazy<Mutex<AnalysisCache>> = Lazy::new(|| Mutex::new(HashMap::new()));

pub(super) fn analysis_cache_key(p: &AnalysisParams) -> Option<String> {
    // Keep the original response cache for requests without two explicit bounds.
    p.from?;
    p.to?;
    let mut aggregate_params = p.clone();
    aggregate_params.order_by = None;
    aggregate_params.page = None;
    aggregate_params.page_size = None;
    aggregate_params.top_limit = None;
    aggregate_params.source = None;
    aggregate_params.limit = None;
    serde_json::to_string(&aggregate_params).ok()
}

pub(super) fn analysis_cache_get(key: &str) -> Option<Arc<AnalysisAggregate>> {
    let mut cache = ANALYSIS_CACHE.lock().ok()?;
    let (inserted, value) = cache.get(key)?;
    if inserted.elapsed() >= CACHE_TTL {
        cache.remove(key);
        return None;
    }
    Some(Arc::clone(value))
}

pub(super) fn analysis_cache_put(key: String, value: Arc<AnalysisAggregate>) {
    if key.capacity().saturating_add(value.estimated_size()) > ANALYSIS_CACHE_MAX_ENTRY_BYTES {
        return;
    }
    if let Ok(mut cache) = ANALYSIS_CACHE.lock() {
        cache.retain(|_, (inserted, _)| inserted.elapsed() < CACHE_TTL);
        if cache.len() >= ANALYSIS_CACHE_MAX_ENTRIES && !cache.contains_key(&key) {
            // Evict the oldest entry without dropping other reusable windows.
            if let Some(oldest) = cache.iter().min_by_key(|(_, (t, _))| *t) {
                let oldest = oldest.0.clone();
                cache.remove(&oldest);
            }
        }
        cache.insert(key, (Instant::now(), value));
    }
}

pub(super) fn cache_key(p: &AnalysisParams, kind: &str) -> String {
    format!("{kind}:{}", serde_json::to_string(p).unwrap_or_default())
}

pub(super) fn cache_get(key: &str) -> Option<Value> {
    let mut cache = CACHE.lock().ok()?;
    let expired = cache
        .get(key)
        .map(|(t, _)| t.elapsed() >= CACHE_TTL)
        .unwrap_or(false);
    if expired {
        cache.remove(key);
        return None;
    }
    cache.get(key).map(|(_, v)| v.clone())
}

pub(super) fn cache_put(key: String, value: Value) {
    if let Ok(mut cache) = CACHE.lock() {
        cache.retain(|_, (t, _)| t.elapsed() < CACHE_TTL);
        if cache.len() >= CACHE_MAX_ENTRIES {
            cache.clear();
        }
        cache.insert(key, (Instant::now(), value));
    }
}

pub(super) fn internal<E: std::fmt::Display>(e: E) -> (StatusCode, String) {
    tracing::error!("analysis api error: {e}");
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        "query failed".to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregate_key_requires_both_bounds_and_retains_aggregation_inputs() {
        let fixed = AnalysisParams {
            from: Some(0),
            to: Some(42),
            ..Default::default()
        };
        let key = analysis_cache_key(&fixed).unwrap();
        assert!(analysis_cache_key(&AnalysisParams {
            from: None,
            ..fixed.clone()
        })
        .is_none());
        assert!(analysis_cache_key(&AnalysisParams {
            to: None,
            ..fixed.clone()
        })
        .is_none());
        for changed in [
            AnalysisParams {
                from: Some(1),
                ..fixed.clone()
            },
            AnalysisParams {
                to: Some(43),
                ..fixed.clone()
            },
            AnalysisParams {
                model: Some("m".into()),
                ..fixed.clone()
            },
            AnalysisParams {
                dimension: Some("status".into()),
                ..fixed.clone()
            },
            AnalysisParams {
                interval: Some("hour".into()),
                ..fixed.clone()
            },
        ] {
            assert_ne!(analysis_cache_key(&changed).as_deref(), Some(key.as_str()));
        }
        let view = AnalysisParams {
            page: Some(9),
            page_size: Some(3),
            order_by: Some("tokens".into()),
            top_limit: Some(7),
            source: Some("log".into()),
            limit: Some(2),
            ..fixed.clone()
        };
        assert_eq!(analysis_cache_key(&view).as_deref(), Some(key.as_str()));
        assert_ne!(cache_key(&fixed, "errors"), cache_key(&view, "errors"));
        let dynamic = AnalysisParams { to: None, ..fixed };
        let other_page = AnalysisParams {
            page: Some(2),
            ..dynamic.clone()
        };
        assert_ne!(
            cache_key(&dynamic, "analysis"),
            cache_key(&other_page, "analysis")
        );
    }
}

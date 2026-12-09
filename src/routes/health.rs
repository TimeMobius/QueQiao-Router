use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Serialize;
use std::sync::Arc;

use crate::state::app_state::AppState;

#[derive(Serialize)]
pub struct HealthResponse {
    status: String,
    /// `ok` while the on-disk config is usable; `degraded` when it is not.
    config: String,
    /// `attached` while this process owns the audit database, `standby` while
    /// another instance holds it (requests are served, audit is dropped, a
    /// background task keeps retrying and takes over automatically).
    audit: String,
    /// Config generation currently serving requests.
    #[serde(skip_serializing_if = "is_default")]
    config_generation: u64,
    /// Number of failed config loads since start (read/parse/validate).
    config_failures: u64,
    /// Why the config is unusable, if it is.
    #[serde(skip_serializing_if = "Option::is_none")]
    config_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    config_error_kind: Option<String>,
}

fn is_default(value: &u64) -> bool {
    *value == 0
}

#[derive(Serialize)]
struct ReadyResponse {
    status: &'static str,
    /// `attached` | `standby`
    audit: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    hint: Option<&'static str>,
}

/// Readiness endpoint for orchestrators (Kubernetes Service, external LB).
///
/// 200 **only** while this process owns the audit database. In a multi-replica
/// deployment the Service must route traffic only to pods returning 200 — that
/// is what keeps "who writes the audit database" and "who serves traffic" on
/// the same pod. A standby returns 503 while staying alive (`/health` is still
/// 200), so it is neither restarted nor sent requests.
///
/// Deliberately ignores config health: a broken config is a fleet-wide problem
/// and pulling traffic does not help; `/health` keeps reporting it.
pub async fn ready_check(State(app_state): State<Arc<AppState>>) -> Response {
    if app_state.audit_attached().await {
        return Json(ReadyResponse {
            status: "ready",
            audit: "attached",
            hint: None,
        })
        .into_response();
    }
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(ReadyResponse {
            status: "not-ready",
            audit: "standby",
            hint: Some(
                "another instance holds the audit database; this pod takes over \
                 automatically once that lock is released",
            ),
        }),
    )
        .into_response()
}

/// Health check endpoint.
///
/// Liveness **and** config readiness: a deleted, unreadable, invalid or
/// backend-less config file no longer hides behind a 200. The in-memory
/// `Config` is never cleared on a failed reload (in-flight requests keep
/// working), but `/health` reports 503 so container health checks and
/// dashboards see the problem.
pub async fn health_check(State(app_state): State<Arc<AppState>>) -> Response {
    let health = app_state.config_manager.health().await;
    let audit = if app_state.audit_attached().await {
        "attached"
    } else {
        "standby"
    }
    .to_string();

    if health.ok {
        return Json(HealthResponse {
            status: "ok".to_string(),
            config: "ok".to_string(),
            audit: audit.clone(),
            config_generation: health.generation,
            config_failures: health.failures,
            config_error: None,
            config_error_kind: None,
        })
        .into_response();
    }

    let (kind, message) = health
        .last_error
        .as_ref()
        .map(|error| (error.kind.as_str().to_string(), error.message.clone()))
        .unwrap_or_else(|| ("unknown".to_string(), "config is unusable".to_string()));

    let mut response = (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(HealthResponse {
            status: "degraded".to_string(),
            config: "unusable".to_string(),
            audit,
            config_generation: health.generation,
            config_failures: health.failures,
            config_error: Some(message),
            config_error_kind: Some(kind.clone()),
        }),
    )
        .into_response();
    // Cheap machine-readable signals for probes/dashboards that only look at headers.
    if let Ok(value) = kind.parse() {
        response.headers_mut().insert("x-config-error-kind", value);
    }
    if let Ok(value) = health.failures.to_string().parse() {
        response.headers_mut().insert("x-config-failures", value);
    }
    response
}

use axum::{
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
    Json,
};
use serde::Serialize;
use std::sync::Arc;

use crate::config::config_manager::ConfigHealth;
use crate::db::standby::{AuditReason, AuditStatus};
use crate::state::app_state::AppState;

#[derive(Serialize)]
pub struct HealthResponse {
    status: String,
    /// `ok` while the on-disk config is usable; `degraded` when it is not.
    config: String,
    /// 审计库状态。旧版本这里是一个 `attached` / `standby` 字符串，现在改成
    /// 结构化对象：谁和锁是什么关系、为什么等不到、等了多久。
    audit: AuditHealth,
    /// Config generation currently serving requests.
    #[serde(skip_serializing_if = "is_zero")]
    config_generation: u64,
    /// Number of failed config loads since start (read/parse/validate).
    config_failures: u64,
    /// Why the config is unusable, if it is.
    #[serde(skip_serializing_if = "Option::is_none")]
    config_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    config_error_kind: Option<String>,
}

/// 审计库在 `/health` 里的完整表述。
///
/// `state` 由两个**事实**推导——`AppState` 是否挂着库、写队列是否真的持有库
/// ——而不是单独存一个字段。轮转 `seal` 之后没能 `resume` 回来时，`AppState.db`
/// 仍指向已被 rename 到归档路径的 inode（`Some`），只有 writer 知道真相；把
/// 两者合起来看才能报出 `broken`，否则会继续假装 `attached`。
#[derive(Debug, Serialize)]
pub struct AuditHealth {
    /// `attached`：本进程持锁且在写；`standby`：等锁或等修库；
    /// `broken`：曾经挂载过，现在写队列已经丢了库（典型是轮转失败）。
    state: &'static str,
    /// 本进程与库**文件锁**的关系：`this_process` / `another_process` /
    /// `unknown`。turso 只回一句 "File is locked by another process"，拿不到
    /// 持锁者的 PID / 主机名，所以这里只能表达「有没有冲突」。
    lock: &'static str,
    /// 不在 `attached` 时的原因：`lock_held` / `file_missing` / `init_failed` /
    /// `rotation_failed`。前两个会自愈，后两个必须人动手。
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
    /// 后台重试次数（自上次可用以来）。
    #[serde(skip_serializing_if = "is_zero")]
    attempts: u64,
    /// 后台重试间隔（`AUDIT_DB_RETRY_SEC`）。
    retry_seconds: u64,
    /// 已经不可用多久了（秒）；`attached` 时省略。
    #[serde(skip_serializing_if = "Option::is_none")]
    for_seconds: Option<u64>,
    /// 写队列当前是否持有库（轮转 seal 之后、resume 之前为 `false`）。
    writer_attached: bool,
    /// 最后一次失败原因（原样来自 turso，可能带库文件路径）。
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// Health check endpoint.
///
/// Liveness **and** config readiness: a deleted, unreadable, invalid or
/// backend-less config file no longer hides behind a 200. The in-memory
/// `Config` is never cleared on a failed reload (in-flight requests keep
/// working), but `/health` reports 503 so container health checks and
/// dashboards see the problem.
///
/// 审计库的状态只进 body、不改状态码：`standby` 是正常的冷备形态，
/// `broken` 需要人处理，两者都不该触发重启或摘流。
pub async fn health_check(State(app_state): State<Arc<AppState>>) -> Response {
    let health = app_state.config_manager.health().await;
    let audit = audit_health(
        app_state.audit_attached().await,
        app_state.audit_writer.holds_store(),
        &app_state.audit_status_snapshot().await,
    );
    health_response(&health, audit)
}

/// 把「库是否挂载」「写队列是否持有库」「standby 快照」三个输入映射成响应。
fn audit_health(db_attached: bool, writer_attached: bool, status: &AuditStatus) -> AuditHealth {
    let state = match (db_attached, writer_attached) {
        (false, _) => "standby",
        (true, false) => "broken",
        (true, true) => "attached",
    };
    let attached = state == "attached";
    AuditHealth {
        state,
        lock: if attached {
            "this_process"
        } else {
            status.lock.as_str()
        },
        reason: if attached {
            None
        } else {
            Some(
                status
                    .reason
                    .unwrap_or(if state == "broken" {
                        AuditReason::RotationFailed
                    } else {
                        AuditReason::InitFailed
                    })
                    .as_str(),
            )
        },
        attempts: if attached { 0 } else { status.attempts },
        retry_seconds: status.retry_seconds,
        for_seconds: if attached {
            None
        } else {
            status.since.map(|since| since.elapsed().as_secs())
        },
        writer_attached,
        last_error: if attached {
            None
        } else {
            status.last_error.clone()
        },
    }
}

/// 组装响应。拆成纯函数是为了让状态码 / 头 / 字段的组合能被单测覆盖。
fn health_response(health: &ConfigHealth, audit: AuditHealth) -> Response {
    let (kind, message) = match health.last_error.as_ref() {
        Some(error) => (
            Some(error.kind.as_str().to_string()),
            Some(error.message.clone()),
        ),
        None => (None, None),
    };

    let body = HealthResponse {
        status: if health.ok { "ok" } else { "degraded" }.to_string(),
        config: if health.ok { "ok" } else { "unusable" }.to_string(),
        audit,
        config_generation: health.generation,
        config_failures: health.failures,
        config_error: message,
        config_error_kind: kind.clone(),
    };
    let status_code = if health.ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    let mut response = (status_code, Json(body)).into_response();

    // 仅在降级时附带机器可读的信号（与旧行为一致：正常响应不带这些头）。
    if !health.ok {
        if let Some(kind) = kind {
            if let Ok(value) = kind.parse() {
                response.headers_mut().insert("x-config-error-kind", value);
            }
        }
        if let Ok(value) = health.failures.to_string().parse() {
            response.headers_mut().insert("x-config-failures", value);
        }
    }
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::standby::LockOwner;
    use std::time::Instant;

    fn standby_status(reason: AuditReason, attempts: u64) -> AuditStatus {
        AuditStatus {
            lock: LockOwner::AnotherProcess,
            reason: Some(reason),
            attempts,
            retry_seconds: 5,
            since: Some(Instant::now()),
            last_error: Some("File is locked by another process".to_string()),
        }
    }

    #[test]
    fn standby_reports_lock_owner_and_reason() {
        let view = audit_health(false, false, &standby_status(AuditReason::LockHeld, 42));
        assert_eq!(view.state, "standby");
        assert_eq!(view.lock, "another_process");
        assert_eq!(view.reason, Some("lock_held"));
        assert_eq!(view.attempts, 42);
        assert!(!view.writer_attached);

        let json = serde_json::to_value(&view).unwrap();
        assert_eq!(json["state"], "standby");
        assert_eq!(json["lock"], "another_process");
        assert_eq!(json["reason"], "lock_held");
        assert_eq!(json["retry_seconds"], 5);
    }

    #[test]
    fn broken_is_derived_when_the_writer_lost_its_store() {
        // 轮转：db 仍指向归档 inode，写队列已经 seal —— 必须报 broken，
        // 否则这个节点会一直假装在写审计。
        let view = audit_health(true, false, &AuditStatus::default());
        assert_eq!(view.state, "broken");
        assert_eq!(view.reason, Some("rotation_failed"));
        assert!(!view.writer_attached);
    }

    #[test]
    fn attached_hides_standby_details() {
        // 快照里残留的 standby 字段不能污染 attached 响应。
        let view = audit_health(true, true, &standby_status(AuditReason::LockHeld, 42));
        assert_eq!(view.state, "attached");
        assert_eq!(view.lock, "this_process");
        assert!(view.reason.is_none());
        assert!(view.for_seconds.is_none());
        assert!(view.last_error.is_none());

        let json = serde_json::to_value(&view).unwrap();
        assert!(json.get("reason").is_none());
        assert!(json.get("attempts").is_none());
        assert!(json.get("for_seconds").is_none());
        assert!(json.get("last_error").is_none());
        assert_eq!(json["writer_attached"], true);
    }

    #[test]
    fn init_failure_is_distinct_from_lock_contention() {
        let status = AuditStatus {
            lock: LockOwner::Unknown,
            reason: Some(AuditReason::InitFailed),
            attempts: 7,
            retry_seconds: 5,
            since: Some(Instant::now()),
            last_error: Some("database schema v9 is newer than this binary (v8)".to_string()),
        };
        let view = audit_health(false, false, &status);
        assert_eq!(view.reason, Some("init_failed"));
        assert_eq!(view.lock, "unknown");
        assert_eq!(view.attempts, 7);
    }

    fn config_health(ok: bool) -> ConfigHealth {
        ConfigHealth {
            ok,
            last_error: (!ok).then(|| crate::config::config_manager::ConfigError {
                kind: crate::config::config_manager::ConfigErrorKind::Parse,
                message: "mapping values are not allowed".to_string(),
            }),
            failures: if ok { 3 } else { 4 },
            last_applied: None,
            generation: 7,
        }
    }

    #[test]
    fn status_code_still_tracks_only_the_config_file() {
        let ok = health_response(
            &config_health(true),
            audit_health(true, true, &AuditStatus::default()),
        );
        assert_eq!(ok.status(), StatusCode::OK);

        let degraded = health_response(
            &config_health(false),
            audit_health(true, true, &AuditStatus::default()),
        );
        assert_eq!(degraded.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            degraded.headers().get("x-config-error-kind").unwrap(),
            "parse"
        );
    }
}

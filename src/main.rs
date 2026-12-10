use axum::middleware as axum_middleware;
use mimalloc::MiMalloc;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;

use queqiao_router::{client, config, db, middleware, routes, schedule, state};

use client::client_manager::ClientManager;
use db::writer::{AuditWriter, WriterConfig};
use db::{check_and_rotate, init_db, init_rotation_state};
use state::app_state::AppState;

#[cfg(feature = "check-api-auth")]
mod check_api_auth {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../Check_API/auth-lib/src/lib.rs"
    ));
}

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

/// 是否允许在审计库被其他实例持有时以 standby 模式启动。
///
/// 默认关闭：单实例部署里「库被锁」通常意味着误启动了第二个进程，直接失败
/// 比静默降级更安全。多副本 VIP 部署显式设置 `AUDIT_DB_STANDBY=1`。
fn audit_standby_enabled() -> bool {
    std::env::var("AUDIT_DB_STANDBY").ok().is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

/// 优雅关闭的默认总时限（秒）。停止信号到达后开始计时，到期无论
/// 优雅关闭进行到哪一步，直接强制退出进程。
///
/// 取 8s 是为了小于 Docker 默认的 10s `stop-timeout`：应用先于 docker
/// 的 SIGKILL 兜底自行退出，日志里能看到明确的强制退出记录。
const DEFAULT_SHUTDOWN_DEADLINE_SECS: u64 = 8;

/// 解析 `SHUTDOWN_DEADLINE_SECS` 的取值：`0` 关闭看门狗，非法值回退默认。
fn parse_shutdown_deadline(raw: &str) -> Option<u64> {
    match raw.trim().parse::<u64>() {
        Ok(0) => None,
        Ok(value) => Some(value),
        Err(_) => Some(DEFAULT_SHUTDOWN_DEADLINE_SECS),
    }
}

/// 关闭看门狗时限。`None` 表示禁用（`SHUTDOWN_DEADLINE_SECS=0`）。
fn shutdown_deadline_secs() -> Option<u64> {
    match std::env::var("SHUTDOWN_DEADLINE_SECS") {
        Ok(raw) => {
            let parsed = parse_shutdown_deadline(&raw);
            if parsed.is_none() && raw.trim() != "0" {
                tracing::warn!(value = %raw, "SHUTDOWN_DEADLINE_SECS is not a valid number; using default");
            }
            parsed
        }
        Err(_) => Some(DEFAULT_SHUTDOWN_DEADLINE_SECS),
    }
}

/// 等待进程停止信号（SIGTERM / SIGINT）。
///
/// 用显式 `signal()` 注册：每次调用创建独立监听器，因此可以在 axum
/// 优雅关闭与关闭超时看门狗两处同时等待同一信号，互不抢占。
/// （旧实现注册失败时分支会立即完成，等于"信号一注册失败就触发关闭"，
/// 这里改为永不触发，进程继续服务，由 docker 的 SIGKILL 兜底。）
#[cfg(unix)]
async fn wait_for_stop_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = match signal(SignalKind::terminate()) {
        Ok(signal) => signal,
        Err(error) => {
            tracing::error!(%error, "cannot register SIGTERM listener; stop signal disabled");
            std::future::pending::<()>().await;
            return;
        }
    };
    let mut interrupt = match signal(SignalKind::interrupt()) {
        Ok(signal) => signal,
        Err(error) => {
            tracing::error!(%error, "cannot register SIGINT listener; stop signal disabled");
            std::future::pending::<()>().await;
            return;
        }
    };
    tokio::select! {
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
    }
}

#[cfg(not(unix))]
async fn wait_for_stop_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

fn main() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(128)
        .enable_all()
        .build()
        .unwrap();

    runtime.block_on(async {
        if std::env::args().any(|arg| arg == "--migrate-db" || arg == "--verify-db") {
            if let Err(error) = db::migrate::run_cli().await {
                eprintln!("database migration failed: {error}");
                std::process::exit(1);
            }
            return;
        }

        // Initialize tracing
        // 配置自定义的日志系统 (File + Console)
        let log_config = queqiao_router::logging::LogConfig::default();
        let _guards = queqiao_router::logging::init_logging(log_config);
        println!("Logging system initialized.");

        // Load configuration
        let config_manager = config::config_manager::ConfigManager::new("config/config.yaml")
            .await
            .expect("Failed to load configuration");
        println!("Configuration loaded successfully.");

        let config_manager = Arc::new(config_manager);

        // Initialize client manager (built once at startup; connection-pool
        // settings are read from the loaded config and require a restart to change)
        let config = config_manager.get_config().await;
        let client_manager = Arc::new(ClientManager::new(config.connection_pool));

        // 审计库是「单写者」资源：turso 本地引擎在 open 时对库文件加跨进程
        // 排他锁。多副本部署时只有拿到锁的那台能落审计，其余节点按
        // `AUDIT_DB_STANDBY=1` 进入 standby：不退出、照常对外服务，审计记录
        // 丢弃，后台持续重试并自动接管（见 `db::standby`）。
        // 抢锁失败的「为什么」要一路带到 `/health`：standby 循环要过一个
        // `AUDIT_DB_RETRY_SEC` 才会发布状态，这中间的窗口不能是盲区。
        let mut audit_startup_failure: Option<(
            db::standby::LockOwner,
            db::standby::AuditReason,
            String,
        )> = None;
        let db = match init_db().await {
            Ok(db) => Some(db),
            Err(error) if audit_standby_enabled() => {
                let lock_contention = error.is_lock_contention();
                let (lock, reason) = if lock_contention {
                    (
                        db::standby::LockOwner::AnotherProcess,
                        db::standby::AuditReason::LockHeld,
                    )
                } else {
                    (
                        db::standby::LockOwner::Unknown,
                        db::standby::AuditReason::InitFailed,
                    )
                };
                if lock_contention {
                    tracing::warn!(
                        %error,
                        "audit database is held by another instance; starting in standby mode"
                    );
                    println!(
                        "Audit database is locked by another instance: serving in standby mode."
                    );
                } else {
                    tracing::error!(
                        %error,
                        "cannot open the audit database; starting in standby mode and retrying"
                    );
                    println!("Audit database unavailable: serving in standby mode.");
                }
                audit_startup_failure = Some((lock, reason, error.to_string()));
                None
            }
            Err(error) => panic!("Failed to initialize audit database: {error}"),
        };
        let audit_writer = match db.clone() {
            Some(store) => AuditWriter::start(store, WriterConfig::default())
                .await
                .expect("Failed to start audit writer"),
            None => AuditWriter::start_unattached(WriterConfig::default()),
        };
        println!("Audit database and writer initialized.");

        let app_state = Arc::new(AppState::new(
            config_manager,
            client_manager,
            db,
            audit_writer,
        ));
        println!("Application state constructed.");

        if let Some((lock, reason, message)) = audit_startup_failure {
            app_state
                .note_audit_unavailable(lock, reason, 1, Some(message))
                .await;
        }

        init_rotation_state(&app_state).await;

        // standby 节点：后台等锁释放并接管（锁本身就是选主原语）。
        if !app_state.audit_attached().await {
            db::standby::spawn_attach(app_state.clone());
        }

        // 启动时后台预热 active 分片的派生汇总；未完成前查询自动回退到扫描路径。
        // 重 IO 交给 db-maintenance 专用线程，避免卡住请求所在的 worker。
        {
            let state = app_state.clone();
            app_state.db_maintenance.submit(Box::pin(async move {
                let limits = maintenance_limits(&state).await;
                if let Some(store) = state.active_db().await {
                    db::warm_active_rollup_with_limits(&store, limits).await;
                }
            }));
        }

        // ============================================================================
        // 启动独立 Metrics Worker 线程
        // ============================================================================
        use queqiao_router::metrics::{middleware as metrics_middleware, worker};

        let (metrics_sender, metrics_receiver) = worker::create_metrics_channel();
        metrics_middleware::set_metrics_sender(metrics_sender.clone());
        println!("Metrics channel created.");

        // 启动独立的 metrics worker 任务
        tokio::spawn(async move {
            worker::start_metrics_worker(metrics_receiver).await;
        });
        println!("Metrics worker started.");

        // 实时面板采样器（每 2s 采样一次 Prometheus proto，供 /dashboard/api/live）
        queqiao_router::metrics::live::start_sampler();
        println!("Live metrics sampler started.");

        // Add a small delay to ensure the database is fully initialized on disk
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;

        // Background task for database rotation
        let rotation_state = app_state.clone();
        let rotation_interval: u64 = std::env::var("DB_ROTATION_CHECK_INTERVAL_SEC")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(60);

        tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(tokio::time::Duration::from_secs(rotation_interval));
            loop {
                interval.tick().await;
                check_and_rotate(&rotation_state).await;
            }
        });

        // FTS 维护：默认每天本地凌晨执行一次（`DB_FTS_OPTIMIZE_AT`，`off` 关闭）。
        // 显式设置 `DB_FTS_OPTIMIZE_INTERVAL_SEC` 时沿用旧的固定间隔语义（0 关闭）。
        let optimize_interval = std::env::var("DB_FTS_OPTIMIZE_INTERVAL_SEC")
            .ok()
            .and_then(|v| v.parse::<u64>().ok());
        if optimize_interval.is_none() {
            {
                let optimize_state = app_state.clone();
                tokio::spawn(async move {
                    // 每轮重新解析时刻：配置热重载改成别的时间（或 off）后，
                    // 下一个周期就按新值调度，无需重启进程。
                    let mut logged: Option<String> = None;
                    loop {
                        let spec = maintenance_spec(&optimize_state, "DB_FTS_OPTIMIZE_AT").await;
                        let Some((hour, minute)) = schedule::parse_hhmm(&spec) else {
                            if logged.as_deref() != Some(spec.as_str()) {
                                tracing::info!(value = %spec, "FTS optimize disabled");
                                logged = Some(spec);
                            }
                            // 关闭时定期回看配置，支持热重载重新开启。
                            tokio::time::sleep(std::time::Duration::from_secs(300)).await;
                            continue;
                        };
                        if logged.as_deref() != Some(spec.as_str()) {
                            tracing::info!(hour, minute, at = %spec, "FTS optimize scheduled nightly in local time");
                            logged = Some(spec);
                        }
                        let now = chrono::Local::now().timestamp_millis();
                        let Some(next) = schedule::next_daily_after(now, hour, minute) else {
                            tracing::warn!("cannot compute the next FTS optimize slot");
                            tokio::time::sleep(std::time::Duration::from_secs(300)).await;
                            continue;
                        };
                        let wait_ms = u64::try_from(next - now).unwrap_or(0);
                        tokio::time::sleep(std::time::Duration::from_millis(wait_ms)).await;
                        // OPTIMIZE INDEX 是重 IO：提交给 db-maintenance 专用线程，
                        // 锁的获取与释放也一并在该线程上完成。
                        let state = optimize_state.clone();
                        optimize_state.db_maintenance.submit(Box::pin(async move {
                            let _lock = state.db_rotation_lock.lock().await;
                            optimize_fts_once(&state).await;
                        }));
                    }
                });
            }
        } else if let Some(seconds) = optimize_interval.filter(|value| *value > 0) {
            let optimize_state = app_state.clone();
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(std::time::Duration::from_secs(seconds));
                interval.tick().await;
                loop {
                    interval.tick().await;
                    let state = optimize_state.clone();
                    optimize_state.db_maintenance.submit(Box::pin(async move {
                        let _lock = state.db_rotation_lock.lock().await;
                        optimize_fts_once(&state).await;
                    }));
                }
            });
        }

        // 分析预聚合：默认每天本地凌晨（`ANALYSIS_ROLLUP_AT`，`off` 关闭）增量补齐
        // active 分片；与 FTS 优化共用 db_rotation_lock，避免同时读写审计库。
        if db::rollup_enabled() {
            {
                let rollup_state = app_state.clone();
                tokio::spawn(async move {
                    let mut logged: Option<String> = None;
                    loop {
                        let spec = maintenance_spec(&rollup_state, "ANALYSIS_ROLLUP_AT").await;
                        let Some((hour, minute)) = schedule::parse_hhmm(&spec) else {
                            if logged.as_deref() != Some(spec.as_str()) {
                                tracing::info!(value = %spec, "active rollup build disabled");
                                logged = Some(spec);
                            }
                            tokio::time::sleep(std::time::Duration::from_secs(300)).await;
                            continue;
                        };
                        if logged.as_deref() != Some(spec.as_str()) {
                            tracing::info!(
                                hour,
                                minute,
                                at = %spec,
                                "active rollup build scheduled nightly in local time"
                            );
                            logged = Some(spec);
                        }
                        let now = chrono::Local::now().timestamp_millis();
                        let Some(next) = schedule::next_daily_after(now, hour, minute) else {
                            tracing::warn!("cannot compute the next active rollup build slot");
                            tokio::time::sleep(std::time::Duration::from_secs(300)).await;
                            continue;
                        };
                        let wait_ms = u64::try_from(next - now).unwrap_or(0);
                        tokio::time::sleep(std::time::Duration::from_millis(wait_ms)).await;
                        // rollup 扫描与汇总写是重 IO：提交给 db-maintenance 专用
                        // 线程，避免拖垮请求所在的 worker；与 FTS 优化共用
                        // db_rotation_lock，锁在该线程上获取与释放。
                        let state = rollup_state.clone();
                        rollup_state.db_maintenance.submit(Box::pin(async move {
                            let _lock = state.db_rotation_lock.lock().await;
                            let limits = maintenance_limits(&state).await;
                            if let Some(store) = state.active_db().await {
                                db::warm_active_rollup_with_limits(&store, limits).await;
                            }
                            tracing::info!("nightly active rollup build finished");
                        }));
                    }
                });
            }
        }

        let app =
            routes::create_router(app_state.clone()).layer(axum_middleware::from_fn_with_state(
                app_state.clone(),
                middleware::access_log::access_log_middleware,
            )); // Access Log 最外层

        // ============================================================================
        // 可选：Check_API 认证 + Token 追踪插件
        // 编译时通过 --features check-api-auth 启用
        // 无 feature 时以下代码被编译器移除，零性能影响
        // ============================================================================
        #[cfg(feature = "check-api-auth")]
        let app = check_api_auth::add_auth_to_router(app);

        // Run our app with hyper, listening globally on port 8000 or SERVER_PORT env var
        let port = std::env::var("SERVER_PORT")
            .unwrap_or_else(|_| "8000".to_string())
            .parse()
            .expect("SERVER_PORT must be a number");
        // Listen on IPv6 "any" address (::), which generally also supports IPv4 (dual-stack)
        let addr = SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 0], port));
        let listener = TcpListener::bind(addr).await.unwrap();
        println!("listening on {}", addr);
        tracing::info!("listening on {}", addr);
        let shutdown_state = app_state.clone();
        // 关闭看门狗：停止信号到达后开始计时，到期强制退出。
        // axum 优雅关闭要等所有在途连接结束（LLM 流式响应可能长达数分钟），
        // audit writer 的关闭也可能卡在缓慢 I/O 上；没有兜底时，直接对进程
        // 发信号（不经 `docker stop` 的 SIGKILL 升级）会永远停不掉。
        if let Some(deadline_secs) = shutdown_deadline_secs() {
            tokio::spawn(async move {
                wait_for_stop_signal().await;
                tracing::warn!(
                    deadline_secs,
                    "stop signal received; will force exit if graceful shutdown exceeds deadline"
                );
                tokio::time::sleep(std::time::Duration::from_secs(deadline_secs)).await;
                tracing::error!(
                    deadline_secs,
                    "graceful shutdown exceeded deadline; forcing exit"
                );
                std::process::exit(1);
            });
        }
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(wait_for_stop_signal())
        .await
        .unwrap();
        shutdown_state.audit_writer.shutdown().await;
    });
}

/// 解析每日维护时刻。
///
/// 优先级：专属环境变量（兼容既有部署，如 `ANALYSIS_ROLLUP_AT=off`）>
/// 配置项 `maintenance.at` > 默认 `04:00`。返回 `None` 表示关闭。
/// 每次调用都重新读配置，因此热重载改时间/关闭都能在下一个周期生效。
async fn maintenance_spec(state: &Arc<AppState>, env_key: &str) -> String {
    if let Ok(value) = std::env::var(env_key) {
        return value;
    }
    state
        .config_manager
        .get_config_guard()
        .await
        .maintenance
        .at
        .clone()
}

/// 当前配置的单轮维护限额（分块行数 + 时间预算）。
async fn maintenance_limits(state: &Arc<AppState>) -> db::MaintenanceLimits {
    state
        .config_manager
        .get_config_guard()
        .await
        .maintenance
        .limits()
}

/// 执行一次 FTS `OPTIMIZE INDEX` 并记录耗时。
async fn optimize_fts_once(state: &Arc<AppState>) {
    let Some(store) = state.active_db().await else {
        return;
    };
    let started = std::time::Instant::now();
    match store.optimize_fts().await {
        Ok(()) => tracing::info!(
            elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "FTS index optimized"
        ),
        Err(error) => tracing::warn!(%error, "FTS index optimization failed"),
    }
}

#[cfg(test)]
mod tests {
    use super::{parse_shutdown_deadline, DEFAULT_SHUTDOWN_DEADLINE_SECS};

    #[test]
    fn shutdown_deadline_parses_valid_values() {
        assert_eq!(parse_shutdown_deadline("8"), Some(8));
        assert_eq!(parse_shutdown_deadline(" 30 "), Some(30));
        assert_eq!(parse_shutdown_deadline("1"), Some(1));
    }

    #[test]
    fn shutdown_deadline_zero_disables_watchdog() {
        assert_eq!(parse_shutdown_deadline("0"), None);
        assert_eq!(parse_shutdown_deadline(" 0 "), None);
    }

    #[test]
    fn shutdown_deadline_falls_back_on_invalid_input() {
        assert_eq!(
            parse_shutdown_deadline("abc"),
            Some(DEFAULT_SHUTDOWN_DEADLINE_SECS)
        );
        assert_eq!(
            parse_shutdown_deadline("-1"),
            Some(DEFAULT_SHUTDOWN_DEADLINE_SECS)
        );
        assert_eq!(
            parse_shutdown_deadline(""),
            Some(DEFAULT_SHUTDOWN_DEADLINE_SECS)
        );
        assert_eq!(
            DEFAULT_SHUTDOWN_DEADLINE_SECS, 8,
            "默认时限须小于 Docker 默认 stop-timeout(10s)，保证应用先于 SIGKILL 自行退出"
        );
    }
}

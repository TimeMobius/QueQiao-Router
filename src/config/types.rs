use super::connection_pool::ConnectionPoolConfig;
use serde::{Deserialize, Serialize};

/// Pre-parsed extra_body cache (set at config load, used at runtime).
#[derive(Debug, Clone, Default)]
pub struct ExtraBodyCached(pub Option<serde_json::Map<String, serde_json::Value>>);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LoadBalancingStrategy {
    /// 基于内容的确定性路由 (Rendezvous Hashing)
    /// 当请求提供 routing_keys 时使用确定性 voting,
    /// 无 routing_keys 时自动回退到 random。
    Deterministic,
    /// 加权随机路由 (Efraimidis-Spirakis 采样)
    Random,
    /// 加权最少连接路由，仅在该策略下读取 ACTIVE_REQUESTS metric
    LeastConnections,
    /// CacheWeave：前缀缓存亲和 + 实例繁忙度 + 实测推理速度的复合路由。
    ///
    /// 无额外配置项；是否使用完全由 `load_balancing.strategy: cache_weave`
    /// 决定。前缀索引与引擎探测状态由 `client::cache_weave` 模块自行维护。
    CacheWeave,
    /// Observe joint scheduling while preserving the CacheWeave order.
    JointCache,
}

impl LoadBalancingStrategy {
    /// 该策略是否需要读取 `ACTIVE_REQUESTS` gauge。
    pub fn needs_active_counts(&self) -> bool {
        matches!(
            self,
            LoadBalancingStrategy::LeastConnections
                | LoadBalancingStrategy::CacheWeave
                | LoadBalancingStrategy::JointCache
        )
    }

    /// 是否走 CacheWeave 的复合排序。
    pub fn is_cache_weave(&self) -> bool {
        matches!(self, LoadBalancingStrategy::CacheWeave)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "BalancingInput")]
pub struct LoadBalancingConfig {
    pub strategy: LoadBalancingStrategy,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub joint_cache: Option<crate::client::joint_cache::Settings>,
}
#[derive(Deserialize)]
struct BalancingInput {
    #[serde(default)]
    strategy: LoadBalancingStrategy,
    joint_cache: Option<crate::client::joint_cache::Settings>,
}
impl TryFrom<BalancingInput> for LoadBalancingConfig {
    type Error = String;
    fn try_from(input: BalancingInput) -> Result<Self, String> {
        if matches!(input.strategy, LoadBalancingStrategy::JointCache)
            && input.joint_cache.is_none()
        {
            return Err("joint_cache requires load_balancing.joint_cache".into());
        }
        Ok(Self {
            strategy: input.strategy,
            joint_cache: input.joint_cache,
        })
    }
}

/// 单个后端的 API Key 取值优先级。
///
/// 只决定“谁先”，另一侧仍作为回退：例如 `Config` 模式下配置 key 为空时用请求 key；
/// `Client` 模式下请求没带 key 时用配置 key。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApiKeyPriority {
    /// 后端配置的 `api_key` 优先，请求头 key 兜底（默认，与历史行为一致）。
    #[default]
    Config,
    /// 请求头 key（`Authorization: Bearer` / `x-api-key`）优先，配置 `api_key` 兜底。
    Client,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClientConfig {
    pub name: String,
    pub base_url: String,
    pub api_key: Option<String>,
    /// 本后端的 API Key 取值优先级，默认 `config`（配置 key 优先，请求 key 兜底）。
    #[serde(default)]
    pub api_key_priority: ApiKeyPriority,
    pub model_match: ModelMatch,
    pub priority: Option<u32>,
    pub fallback: Option<String>,
    pub special_prefix: Option<String>,
    pub stop: Option<Vec<String>>,
    pub max_tokens: Option<u32>,
    /// JSON 字符串，仅当请求未提供同名字段时注入进请求体。
    pub extra_body: Option<String>,
    /// 每后端覆盖全局 thinking_format；None 时回退全局配置
    #[serde(default)]
    pub thinking_format: Option<ThinkingFormat>,

    /// 模型名改写：入站名 → 上游名，仅精确映射。
    /// 映射的键自动并入本后端的可路由模型集（与 `model_match` 取并集），
    /// 因此纯别名后端可以把 `model_match.value` 留空。
    /// 未命中时原样透传入站名。
    #[serde(default)]
    pub model_rewrite: Option<std::collections::HashMap<String, String>>,

    /// 响应体 `model` 字段的回显策略，默认透传上游原名。
    /// `inbound` 会把流式热路径从"逐 chunk 原样透传"变成"逐 chunk JSON 往返"，
    /// 仅在确有必要时开启。
    #[serde(default)]
    pub model_echo: ModelEcho,

    /// 预解析的 extra_body，配置加载时由字符串解析为 Value 树。
    /// 运行时直接使用此缓存，避免每个请求重复 parse。
    #[serde(skip)]
    pub extra_body_cached: ExtraBodyCached,
}

/// 响应体中 `model` 字段的回显策略。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelEcho {
    /// 原样透传上游返回的模型名（默认，零额外开销）。
    #[default]
    Upstream,
    /// 改回客户端请求时使用的入站名。
    Inbound,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            name: Default::default(),
            base_url: Default::default(),
            api_key: Default::default(),
            api_key_priority: Default::default(),
            model_match: ModelMatch {
                match_type: "exact".to_string(),
                value: Default::default(),
            },
            priority: Default::default(),
            fallback: Default::default(),
            special_prefix: Default::default(),
            stop: Default::default(),
            max_tokens: Default::default(),
            extra_body: Default::default(),
            thinking_format: Default::default(),
            model_rewrite: Default::default(),
            model_echo: Default::default(),
            extra_body_cached: ExtraBodyCached::default(),
        }
    }
}

impl ClientConfig {
    /// 入站模型名是否可路由到本后端。
    ///
    /// 判定为 `model_match` 命中，**或**该名字存在于 `model_rewrite` 的键中。
    /// 后者让"配置了别名却忘记同步 `model_match.value`"不会变成静默不路由。
    pub fn matches_model(&self, inbound: &str) -> bool {
        let by_match = match self.model_match.match_type.as_str() {
            "keyword" => self
                .model_match
                .value
                .iter()
                .any(|keyword| inbound.contains(keyword.as_str())),
            "exact" => self
                .model_match
                .value
                .iter()
                .any(|value| value.as_str() == inbound),
            _ => false,
        };

        by_match
            || self
                .model_rewrite
                .as_ref()
                .is_some_and(|rewrite| rewrite.contains_key(inbound))
    }

    /// 把入站模型名解析为本后端的上游模型名；未配置或未命中时原样返回。
    pub fn resolve_upstream_model<'a>(&'a self, inbound: &'a str) -> &'a str {
        self.model_rewrite
            .as_ref()
            .and_then(|rewrite| rewrite.get(inbound))
            .map(String::as_str)
            .unwrap_or(inbound)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelMatch {
    #[serde(rename = "type")]
    pub match_type: String,
    pub value: Vec<String>,
}

/// Cache configuration for the /v1/models endpoint.
///
/// Default TTL is 600 seconds. Set `ttl_seconds: 0` to disable caching entirely.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ModelsCacheConfig {
    /// Time-to-live in seconds for cached model lists (default: 600).
    /// A value of 0 disables both cache reads and writes.
    #[serde(default = "default_models_cache_ttl")]
    pub ttl_seconds: u64,
}

/// Global backend health and circuit-breaker policy.
///
/// Recovery uses the next real user request as the half-open probe, so this
/// configuration never causes an extra model request.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct HealthCheckConfig {
    #[serde(default = "default_health_check_enabled")]
    pub enabled: bool,
    #[serde(default = "default_health_check_failure_threshold")]
    pub failure_threshold: u32,
    #[serde(default = "default_health_check_cooldown_seconds")]
    pub cooldown_seconds: u64,
    #[serde(default = "default_health_check_max_cooldown_seconds")]
    pub max_cooldown_seconds: u64,
    #[serde(default = "default_health_check_backoff_multiplier")]
    pub backoff_multiplier: f64,
}

const fn default_health_check_enabled() -> bool {
    true
}

const fn default_health_check_failure_threshold() -> u32 {
    3
}

const fn default_health_check_cooldown_seconds() -> u64 {
    30
}

const fn default_health_check_max_cooldown_seconds() -> u64 {
    300
}

const fn default_health_check_backoff_multiplier() -> f64 {
    2.0
}

impl Default for HealthCheckConfig {
    fn default() -> Self {
        Self {
            enabled: default_health_check_enabled(),
            failure_threshold: default_health_check_failure_threshold(),
            cooldown_seconds: default_health_check_cooldown_seconds(),
            max_cooldown_seconds: default_health_check_max_cooldown_seconds(),
            backoff_multiplier: default_health_check_backoff_multiplier(),
        }
    }
}

const fn default_models_cache_ttl() -> u64 {
    600
}

impl Default for ModelsCacheConfig {
    fn default() -> Self {
        Self {
            ttl_seconds: default_models_cache_ttl(),
        }
    }
}

/// `/v1/tools/fetch` 与 `/v1/tools/search` 的直通代理配置。
///
/// 这两个端点由中间件直接转发到上游，不参与模型路由、不解析请求体、
/// 不写审计库、不产生 Prometheus 指标。`base_url` 是上游根地址，缺省时
/// 直连 DeepSeek 官方端点 (`https://api.deepseek.com`)。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ToolsProxyConfig {
    /// 替换用的上游根地址；空值或未配置时使用 [`Self::DEFAULT_BASE_URL`]。
    #[serde(default)]
    pub base_url: Option<String>,
}

impl ToolsProxyConfig {
    /// 默认上游：DeepSeek 官方 API 根地址。
    pub const DEFAULT_BASE_URL: &'static str = "https://api.deepseek.com";

    /// 生效的上游根地址：配置值优先，空白/未配置时回退 DeepSeek。
    pub fn resolved_base_url(&self) -> &str {
        self.base_url
            .as_deref()
            .map(str::trim)
            .filter(|base| !base.is_empty())
            .unwrap_or(Self::DEFAULT_BASE_URL)
    }
}

/// 审计日志（`records` / `payloads` 表）写入策略。
///
/// 三级逐层包含：`raw_data` ⊆ `content` ⊆ `enabled`。
/// 关闭 `content` 时 `raw_data` 自动失效——原始请求/响应体里同样含有正文，
/// 只关 payload 而保留原文摘要没有意义。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AuditLogConfig {
    /// 总开关。`false` 时不写任何审计记录（连元数据都不写），
    /// 错误访问日志也不再附带请求体。
    pub enabled: bool,
    /// 是否记录 prompt / answer 等正文摘要
    /// （`Prompt` / `RequestTail` / `Answer` / `SearchText` 列）。
    /// `false` 时这些列留空，且 `raw_data` 一并失效。
    pub content: bool,
    /// 是否把完整请求体 / 响应体 / 请求头写入 `payloads` 表。
    /// 仅当 `content` 为 true 时生效；`false` 时保留元数据与正文摘要。
    pub raw_data: bool,
}

impl Default for AuditLogConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            content: true,
            raw_data: true,
        }
    }
}

impl AuditLogConfig {
    /// 允许写入正文（prompt / answer 摘要，或访问日志里的请求体）。
    pub fn stores_content(&self) -> bool {
        self.enabled && self.content
    }

    /// 允许写入完整原文（`payloads` 表）。
    pub fn stores_raw_data(&self) -> bool {
        self.stores_content() && self.raw_data
    }
}

/// 每日维护任务（分析 rollup / FTS 索引优化）的调度与限额。
///
/// 这类任务扫描量大、耗时长，历史上因为"整轮扫描 + 结束时才落盘进度"，
/// 中途被打断就从头再来，形成跑不完的死循环。现在它们分块执行、每块落盘
/// 进度、并受单轮时间预算约束：
/// - `at`：每天几点开始（本地时区），`"off"` 关闭；
/// - `time_budget_secs`：单轮最多跑多久，到期让出、下个触发点续跑；
/// - `block_rows`：单块扫描行数，决定单块峰值内存。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MaintenanceConfig {
    /// 每日执行时刻 `"HH:MM"`（本地时区）；`"off"` 关闭。默认 `"04:00"`。
    ///
    /// 环境变量 `ANALYSIS_ROLLUP_AT` / `DB_FTS_OPTIMIZE_AT` 优先于本项，
    /// 便于按任务单独覆盖。
    pub at: String,
    /// 单轮时间预算（秒）。默认 1800（30 分钟）。
    pub time_budget_secs: u64,
    /// 单块扫描行数。默认 20000。
    pub block_rows: i64,
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            at: "04:00".to_string(),
            time_budget_secs: 1_800,
            block_rows: 20_000,
        }
    }
}

impl MaintenanceConfig {
    /// 构造单轮执行限额；非法值由 [`crate::db::MaintenanceLimits`] 兜底。
    pub fn limits(&self) -> crate::db::MaintenanceLimits {
        crate::db::MaintenanceLimits::new(Some(self.block_rows), Some(self.time_budget_secs))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub openai_clients: Vec<ClientConfig>,
    #[serde(default)]
    pub load_balancing: LoadBalancingConfig,
    #[serde(default)]
    pub thinking_format: Option<ThinkingFormat>,
    /// Cache configuration for the /v1/models endpoint.
    /// Set ttl_seconds to 0 to disable caching.
    #[serde(default)]
    pub models_cache: ModelsCacheConfig,
    /// 每日维护（分析 rollup / FTS 索引优化）的调度与限额，支持热重载。
    #[serde(default)]
    pub maintenance: MaintenanceConfig,
    /// Global backend health and circuit-breaker policy.
    #[serde(default)]
    pub health_check: HealthCheckConfig,
    /// `/v1/tools/*` 直通代理配置（缺省直连 DeepSeek）。
    #[serde(default)]
    pub tools_proxy: ToolsProxyConfig,
    /// reqwest connection-pool settings, applied once when the shared HTTP client
    /// is built at startup. Hot reload does NOT rebuild the client; restart to apply.
    #[serde(default)]
    pub connection_pool: ConnectionPoolConfig,
    /// 审计日志写入策略（默认全量记录；支持热重载）。
    #[serde(default)]
    pub audit_log: AuditLogConfig,
    /// Internal generation counter, incremented on each successful hot reload.
    /// Skipped during serialization/deserialization; initialized to 1 by ConfigManager.
    #[serde(skip)]
    pub config_generation: u64,
}

impl Default for LoadBalancingConfig {
    fn default() -> Self {
        Self {
            strategy: LoadBalancingStrategy::Deterministic,
            joint_cache: None,
        }
    }
}

impl Default for LoadBalancingStrategy {
    fn default() -> Self {
        Self::Deterministic
    }
}

/// 思考内容归一化目标格式。
/// - `Passthrough`（默认）：不做任何转换，原样透传上游思考内容
/// - `ThinkTag`：统一封装为 `<think>...</think>` 包裹在 content 中
/// - `Reasoning`：统一放入 `reasoning` 字段
/// - `ReasoningContent`：统一放入 `reasoning_content` 字段
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThinkingFormat {
    Passthrough,
    ThinkTag,
    Reasoning,
    ReasoningContent,
}

impl Default for ThinkingFormat {
    fn default() -> Self {
        Self::Passthrough
    }
}

impl Config {
    /// 解析某后端最终生效的思考格式：优先 per-backend，其次全局，最后 Passthrough。
    pub fn resolve_thinking_format(&self, client: &ClientConfig) -> ThinkingFormat {
        client
            .thinking_format
            .or(self.thinking_format)
            .unwrap_or(ThinkingFormat::Passthrough)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_client_config(thinking_format: Option<ThinkingFormat>) -> ClientConfig {
        ClientConfig {
            name: "test".to_string(),
            base_url: "http://localhost".to_string(),
            api_key: None,
            api_key_priority: Default::default(),
            model_match: ModelMatch {
                match_type: "exact".to_string(),
                value: vec!["test".to_string()],
            },
            priority: None,
            fallback: None,
            special_prefix: None,
            stop: None,
            max_tokens: None,
            extra_body: None,
            thinking_format,
            model_rewrite: None,
            model_echo: ModelEcho::default(),
            extra_body_cached: ExtraBodyCached::default(),
        }
    }

    fn make_config(global_format: Option<ThinkingFormat>) -> Config {
        Config {
            openai_clients: vec![],
            load_balancing: LoadBalancingConfig::default(),
            thinking_format: global_format,
            models_cache: ModelsCacheConfig::default(),
            maintenance: MaintenanceConfig::default(),
            health_check: HealthCheckConfig::default(),
            tools_proxy: ToolsProxyConfig::default(),
            connection_pool: ConnectionPoolConfig::default(),
            audit_log: AuditLogConfig::default(),
            config_generation: 1,
        }
    }

    #[test]
    fn test_maintenance_defaults_to_four_am() {
        let cfg: Config = serde_yaml::from_str("openai_clients: []").unwrap();
        assert_eq!(cfg.maintenance.at, "04:00");
        assert_eq!(cfg.maintenance.time_budget_secs, 1_800);
        assert_eq!(cfg.maintenance.block_rows, 20_000);
        let limits = cfg.maintenance.limits();
        assert_eq!(limits.block_rows, 20_000);
    }

    #[test]
    fn test_maintenance_parses_overrides() {
        let yaml = r#"
openai_clients: []
maintenance:
  at: "02:30"
  time_budget_secs: 600
  block_rows: 5000
"#;
        let cfg: Config = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(cfg.maintenance.at, "02:30");
        let limits = cfg.maintenance.limits();
        assert_eq!(limits.block_rows, 5_000);
        assert_eq!(limits.time_budget, std::time::Duration::from_secs(600));
    }

    #[test]
    fn test_maintenance_clamps_invalid_values() {
        let yaml = r#"
openai_clients: []
maintenance:
  block_rows: 10
  time_budget_secs: 0
"#;
        let cfg: Config = serde_yaml::from_str(yaml).unwrap();
        let limits = cfg.maintenance.limits();
        // 非法值回退默认，避免退化成"逐行提交"或"零预算永远跑不完"。
        assert_eq!(limits.block_rows, 20_000);
        assert_eq!(limits.time_budget, std::time::Duration::from_secs(1_800));
    }

    #[test]
    fn test_tools_proxy_defaults_to_deepseek() {
        let cfg: Config = serde_yaml::from_str("openai_clients: []").unwrap();
        assert_eq!(
            cfg.tools_proxy.resolved_base_url(),
            ToolsProxyConfig::DEFAULT_BASE_URL
        );
        assert_eq!(
            cfg.tools_proxy.resolved_base_url(),
            "https://api.deepseek.com"
        );
    }

    #[test]
    fn test_tools_proxy_parses_base_url_override() {
        let yaml = r#"
openai_clients: []
tools_proxy:
  base_url: "https://proxy.example.com"
"#;
        let cfg: Config = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(
            cfg.tools_proxy.resolved_base_url(),
            "https://proxy.example.com"
        );
    }

    #[test]
    fn test_tools_proxy_blank_base_url_falls_back_to_deepseek() {
        let yaml = r#"
openai_clients: []
tools_proxy:
  base_url: "   "
"#;
        let cfg: Config = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(
            cfg.tools_proxy.resolved_base_url(),
            ToolsProxyConfig::DEFAULT_BASE_URL
        );
    }

    #[test]
    fn test_models_cache_default_is_600_seconds() {
        let yaml = r#"
openai_clients: []
"#;
        let cfg: Config = serde_yaml::from_str(yaml).expect("parse");
        assert_eq!(cfg.models_cache.ttl_seconds, 600);
    }

    #[test]
    fn test_models_cache_explicit_zero_disables() {
        let yaml = r#"
openai_clients: []
models_cache:
  ttl_seconds: 0
"#;
        let cfg: Config = serde_yaml::from_str(yaml).expect("parse");
        assert_eq!(cfg.models_cache.ttl_seconds, 0);
    }

    #[test]
    fn test_health_check_defaults_when_omitted_from_yaml() {
        let config: Config = serde_yaml::from_str("openai_clients: []").unwrap();

        assert!(config.health_check.enabled);
        assert_eq!(config.health_check.failure_threshold, 3);
        assert_eq!(config.health_check.cooldown_seconds, 30);
        assert_eq!(config.health_check.max_cooldown_seconds, 300);
        assert_eq!(config.health_check.backoff_multiplier, 2.0);
    }

    #[test]
    fn test_models_cache_custom_value() {
        let yaml = r#"
openai_clients: []
models_cache:
  ttl_seconds: 42
"#;
        let cfg: Config = serde_yaml::from_str(yaml).expect("parse");
        assert_eq!(cfg.models_cache.ttl_seconds, 42);
    }

    #[test]
    fn test_resolve_per_backend_overrides_global() {
        let cfg = make_config(Some(ThinkingFormat::ThinkTag));
        let client = make_client_config(Some(ThinkingFormat::Reasoning));
        assert_eq!(
            cfg.resolve_thinking_format(&client),
            ThinkingFormat::Reasoning
        );
    }

    #[test]
    fn test_resolve_global_when_per_backend_none() {
        let cfg = make_config(Some(ThinkingFormat::ReasoningContent));
        let client = make_client_config(None);
        assert_eq!(
            cfg.resolve_thinking_format(&client),
            ThinkingFormat::ReasoningContent
        );
    }

    #[test]
    fn test_resolve_passthrough_when_both_none() {
        let cfg = make_config(None);
        let client = make_client_config(None);
        assert_eq!(
            cfg.resolve_thinking_format(&client),
            ThinkingFormat::Passthrough
        );
    }

    // --- 模型名改写 (model_rewrite) ---

    fn client_with_rewrite(
        match_type: &str,
        matched: &[&str],
        rewrite: &[(&str, &str)],
    ) -> ClientConfig {
        ClientConfig {
            model_match: ModelMatch {
                match_type: match_type.to_string(),
                value: matched.iter().map(|s| s.to_string()).collect(),
            },
            model_rewrite: Some(
                rewrite
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
            ),
            ..ClientConfig::default()
        }
    }

    #[test]
    fn test_model_rewrite_defaults_to_none_and_echo_upstream() {
        let yaml = r#"
openai_clients:
  - name: plain
    base_url: "https://example.com/v1"
    model_match:
      type: exact
      value: ["m"]
"#;
        let cfg: Config = serde_yaml::from_str(yaml).expect("parse");
        let client = &cfg.openai_clients[0];
        assert!(client.model_rewrite.is_none());
        assert_eq!(client.model_echo, ModelEcho::Upstream);
    }

    #[test]
    fn test_model_rewrite_parsed_from_yaml() {
        let yaml = r#"
openai_clients:
  - name: hapiopen
    base_url: "https://hapiopen.cc/v1"
    model_match:
      type: exact
      value: []
    model_rewrite:
      "deepseek-flash": "deepseek-v4.1-flash"
    model_echo: inbound
"#;
        let cfg: Config = serde_yaml::from_str(yaml).expect("parse");
        let client = &cfg.openai_clients[0];
        let rewrite = client.model_rewrite.as_ref().expect("rewrite present");
        assert_eq!(
            rewrite.get("deepseek-flash").map(String::as_str),
            Some("deepseek-v4.1-flash")
        );
        assert_eq!(client.model_echo, ModelEcho::Inbound);
    }

    #[test]
    fn test_resolve_upstream_model_hit_miss_and_absent() {
        let client =
            client_with_rewrite("exact", &[], &[("deepseek-flash", "deepseek-v4.1-flash")]);
        assert_eq!(
            client.resolve_upstream_model("deepseek-flash"),
            "deepseek-v4.1-flash"
        );
        // 未命中映射：原样返回
        assert_eq!(
            client.resolve_upstream_model("deepseek-v4.1-flash"),
            "deepseek-v4.1-flash"
        );

        // 完全没有配置 model_rewrite：原样返回
        let plain = ClientConfig::default();
        assert!(plain.model_rewrite.is_none());
        assert_eq!(plain.resolve_upstream_model("any-model"), "any-model");
    }

    #[test]
    fn test_matches_model_exact_and_alias_union() {
        // model_match 为空，别名键仍应可路由
        let alias_only =
            client_with_rewrite("exact", &[], &[("deepseek-flash", "deepseek-v4.1-flash")]);
        assert!(alias_only.matches_model("deepseek-flash"));
        assert!(!alias_only.matches_model("unknown-model"));
        // 上游真名既不在 model_match 也不在映射键中 → 不可路由
        assert!(!alias_only.matches_model("deepseek-v4.1-flash"));

        // 显式列出的真名 + 别名，两者都可路由
        let both = client_with_rewrite(
            "exact",
            &["deepseek-v4.1-flash"],
            &[("deepseek-flash", "deepseek-v4.1-flash")],
        );
        assert!(both.matches_model("deepseek-flash"));
        assert!(both.matches_model("deepseek-v4.1-flash"));
    }

    #[test]
    fn test_matches_model_keyword_and_unknown_match_type() {
        let keyword = client_with_rewrite("keyword", &["deepseek"], &[]);
        assert!(keyword.matches_model("deepseek-flash"));
        assert!(keyword.matches_model("my-deepseek-v4"));
        assert!(!keyword.matches_model("gpt-4"));

        // 未知 match_type 恒为 false（与既有实现一致），但别名键仍生效
        let unknown = client_with_rewrite("regex", &["deepseek"], &[("alias", "target")]);
        assert!(!unknown.matches_model("deepseek-flash"));
        assert!(unknown.matches_model("alias"));
    }

    // --- 审计日志开关 (audit_log) ---

    #[test]
    fn audit_log_defaults_to_full_recording() {
        let cfg: Config = serde_yaml::from_str("openai_clients: []").expect("parse");
        assert_eq!(cfg.audit_log, AuditLogConfig::default());
        assert!(cfg.audit_log.enabled);
        assert!(cfg.audit_log.content);
        assert!(cfg.audit_log.raw_data);
        assert!(cfg.audit_log.stores_content());
        assert!(cfg.audit_log.stores_raw_data());
    }

    #[test]
    fn audit_log_parses_partial_settings() {
        // 只写一个字段时，其余字段保持默认（serde(default) 作用于结构体级）。
        let yaml = r#"
openai_clients: []
audit_log:
  raw_data: false
"#;
        let cfg: Config = serde_yaml::from_str(yaml).expect("parse");
        assert!(cfg.audit_log.enabled);
        assert!(cfg.audit_log.content);
        assert!(!cfg.audit_log.raw_data);
        assert!(cfg.audit_log.stores_content());
        assert!(!cfg.audit_log.stores_raw_data());
    }

    #[test]
    fn audit_log_content_off_also_disables_raw_data() {
        let yaml = r#"
openai_clients: []
audit_log:
  content: false
  raw_data: true
"#;
        let cfg: Config = serde_yaml::from_str(yaml).expect("parse");
        assert!(cfg.audit_log.enabled);
        assert!(!cfg.audit_log.stores_content());
        assert!(
            !cfg.audit_log.stores_raw_data(),
            "raw payloads contain content, so content=false must force raw_data off"
        );
    }

    #[test]
    fn audit_log_enabled_off_disables_everything() {
        let yaml = r#"
openai_clients: []
audit_log:
  enabled: false
  content: true
  raw_data: true
"#;
        let cfg: Config = serde_yaml::from_str(yaml).expect("parse");
        assert!(!cfg.audit_log.enabled);
        assert!(!cfg.audit_log.stores_content());
        assert!(!cfg.audit_log.stores_raw_data());
    }

    fn parse_client_with_priority(priority_line: &str) -> Result<ClientConfig, serde_yaml::Error> {
        let yaml = format!(
            r#"
openai_clients:
  - name: "a"
    base_url: "http://localhost"
    {priority_line}
    model_match:
      type: "exact"
      value: []
"#
        );
        let cfg: Config = serde_yaml::from_str(&yaml)?;
        Ok(cfg.openai_clients.into_iter().next().expect("one client"))
    }

    #[test]
    fn test_api_key_priority_defaults_to_config_when_omitted() {
        let client = parse_client_with_priority("").expect("parse");
        assert_eq!(client.api_key_priority, ApiKeyPriority::Config);
    }

    #[test]
    fn test_api_key_priority_explicit_client_and_config() {
        let client = parse_client_with_priority("api_key_priority: \"client\"").expect("parse");
        assert_eq!(client.api_key_priority, ApiKeyPriority::Client);

        let client = parse_client_with_priority("api_key_priority: \"config\"").expect("parse");
        assert_eq!(client.api_key_priority, ApiKeyPriority::Config);
    }

    #[test]
    fn test_api_key_priority_rejects_unknown_value() {
        assert!(parse_client_with_priority("api_key_priority: \"user\"").is_err());
    }
}

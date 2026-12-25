// Copyright 2024 QueQiao-Router Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Metrics worker module - 独立监控线程，将指标收集与请求处理分离
//!
//! 架构：
//! 请求处理线程 ──(channel)──> 独立监控线程
//!      │                              │
//!      │                              ▼
//!      │                       滑动窗口计算
//!      │                       Prometheus 指标更新
//!      ▼                       
//!   路由转发

use std::sync::Arc;
use tokio::sync::mpsc;

use crate::metrics::prometheus::{
    ACTIVE_REQUESTS, ACTIVE_REQUESTS_10M_MAX, ACTIVE_REQUESTS_1H_MAX, ACTIVE_REQUESTS_1M_MAX,
    LATENCY, LATENCY_10M_MAX, LATENCY_1H_MAX, LATENCY_1M_MAX, REQUESTS_TOTAL, RPS, SUCCESS_RATE,
    SUCCESS_RATE_10M, SUCCESS_RATE_1H, SUCCESS_RATE_1M, TOKENS_MISSING_TOTAL, TOKENS_TOTAL,
    TOKEN_DISTRIBUTION, TPS, TPS_10M_AVG, TPS_1H_AVG, TPS_1M_AVG,
};
use crate::metrics::sliding_window;
use crate::metrics::tps;

/// 指标数据消息 - 从请求处理线程发送到监控线程
#[derive(Debug, Clone)]
pub struct MetricEvent {
    /// 请求端点
    pub endpoint: String,
    /// HTTP 状态码字符串
    pub status: String,
    /// 模型名称
    pub model: String,
    /// 后端名称
    pub backend: String,
    /// 请求耗时（秒）
    pub latency: f64,
    /// 是否成功（2xx/3xx）
    pub is_success: bool,
    /// completion tokens 数量（用于 TPS 计算）
    pub completion_tokens: Option<u64>,
    /// prompt tokens 数量（用于统计）
    pub prompt_tokens: Option<u64>,
    /// TPS 计算的时间分母（秒）：
    /// - 流式请求：首 token 到末 token 的 decode 窗口；
    /// - 非流式请求：整请求耗时（网关拿不到首 token 时刻，只能给保守下界）。
    pub tps_secs: Option<f64>,
}

// ============================================================================
// Channel 管理
// ============================================================================

/// 全局指标 channel 发送端（Arc 包装以支持多线程共享）
pub type MetricsSender = Arc<mpsc::Sender<MetricEvent>>;

/// 创建指标 channel
pub fn create_metrics_channel() -> (MetricsSender, mpsc::Receiver<MetricEvent>) {
    // 使用较大的缓冲区以应对突发流量
    let (tx, rx) = mpsc::channel(1024);
    (Arc::new(tx), rx)
}

/// 检查 channel 是否还有容量（用于监控）
pub fn channel_has_capacity(sender: &MetricsSender) -> bool {
    // 剩余容量 > 100 视为健康
    sender.capacity() > 100
}

// ============================================================================
// Worker 处理逻辑
// ============================================================================

/// 处理单个指标事件 - 在独立线程中运行
fn process_metric_event(event: MetricEvent) {
    let MetricEvent {
        endpoint,
        status,
        model,
        backend,
        latency,
        is_success,
        completion_tokens,
        prompt_tokens,
        tps_secs,
    } = event;

    // 更新 Prometheus 计数器
    REQUESTS_TOTAL
        .with_label_values(&[&endpoint, &status, &model, &backend])
        .inc();

    // 更新延迟直方图
    LATENCY
        .with_label_values(&[&model, &backend])
        .observe(latency);

    // 更新滑动窗口
    sliding_window::update_latency_windows(latency, &model, &backend);
    sliding_window::update_success_overall(is_success);
    sliding_window::update_success_windows(is_success, &model, &backend);

    // 更新历史最大延迟
    LATENCY_1M_MAX
        .with_label_values(&[&model, &backend])
        .set(sliding_window::get_latency_1m_max(&model, &backend));
    LATENCY_10M_MAX
        .with_label_values(&[&model, &backend])
        .set(sliding_window::get_latency_10m_max(&model, &backend));
    LATENCY_1H_MAX
        .with_label_values(&[&model, &backend])
        .set(sliding_window::get_latency_1h_max(&model, &backend));

    // 采样当前活跃请求数并推入滑动窗口
    let current_active = ACTIVE_REQUESTS
        .with_label_values(&[&endpoint, &model, &backend])
        .get();
    sliding_window::update_active_windows(current_active as f64, &model, &backend);

    ACTIVE_REQUESTS_1M_MAX
        .with_label_values(&[&endpoint, &model, &backend])
        .set(sliding_window::get_active_1m_max(&model, &backend) as i64);
    ACTIVE_REQUESTS_10M_MAX
        .with_label_values(&[&endpoint, &model, &backend])
        .set(sliding_window::get_active_10m_max(&model, &backend) as i64);
    ACTIVE_REQUESTS_1H_MAX
        .with_label_values(&[&endpoint, &model, &backend])
        .set(sliding_window::get_active_1h_max(&model, &backend) as i64);

    // 更新成功率
    SUCCESS_RATE_1M
        .with_label_values(&[&endpoint, &model, &backend])
        .set(sliding_window::get_success_1m(&model, &backend));
    SUCCESS_RATE_10M
        .with_label_values(&[&endpoint, &model, &backend])
        .set(sliding_window::get_success_10m(&model, &backend));
    SUCCESS_RATE_1H
        .with_label_values(&[&endpoint, &model, &backend])
        .set(sliding_window::get_success_1h(&model, &backend));

    SUCCESS_RATE
        .with_label_values(&[&endpoint, &model, &backend])
        .set(sliding_window::get_success_overall());

    sliding_window::update_rps_windows(&endpoint);
    RPS.with_label_values(&[&endpoint])
        .set(sliding_window::get_rps_1m(&endpoint));

    // 处理 TPS 和 Token 统计（仅当有 usage 信息时）。
    // TPS 样本统一在这里落账：只接受通过最小 token 数 / 最短 decode 窗口 /
    // 物理上限校验的样本；窗口内按请求等权平均，样本随窗口过期，
    // 避免长请求凭 decode 时长压低/主导最近状态。
    match (completion_tokens, prompt_tokens) {
        (Some(completion), Some(prompt)) => {
            if let Some(decode_secs) = tps_secs {
                if let Some(tps) = tps::tps_from_tokens(completion, decode_secs) {
                    TPS.with_label_values(&[&model, &backend]).set(tps);
                    sliding_window::update_tps_windows(tps, &model, &backend);
                }
            }

            // 即使本次样本被过滤也要刷新窗口均值：这样窗口内旧样本过期后
            // gauge 能回落到 0/新值，不会一直停在历史高位。
            TPS_1M_AVG
                .with_label_values(&[&model, &backend])
                .set(sliding_window::get_tps_1m_avg(&model, &backend));
            TPS_10M_AVG
                .with_label_values(&[&model, &backend])
                .set(sliding_window::get_tps_10m_avg(&model, &backend));
            TPS_1H_AVG
                .with_label_values(&[&model, &backend])
                .set(sliding_window::get_tps_1h_avg(&model, &backend));

            TOKENS_TOTAL
                .with_label_values(&[&model, "completion"])
                .inc_by(completion as f64);
            TOKENS_TOTAL
                .with_label_values(&[&model, "prompt"])
                .inc_by(prompt as f64);

            // Token distribution histogram for analysis
            TOKEN_DISTRIBUTION
                .with_label_values(&[&model, &backend, "prompt"])
                .observe(prompt as f64);
            TOKEN_DISTRIBUTION
                .with_label_values(&[&model, &backend, "completion"])
                .observe(completion as f64);
        }
        _ => {
            TOKENS_MISSING_TOTAL
                .with_label_values(&[&endpoint, &model, &backend])
                .inc();
        }
    }
}

/// 启动 metrics worker - 应该在 tokio runtime 中调用
///
/// 这个函数会持续运行直到 channel 关闭
pub async fn start_metrics_worker(mut rx: mpsc::Receiver<MetricEvent>) {
    tracing::info!("Metrics worker started");

    while let Some(event) = rx.recv().await {
        process_metric_event(event);
    }

    tracing::warn!("Metrics worker stopped - channel closed");
}

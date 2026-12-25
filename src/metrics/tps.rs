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

//! 单请求 TPS（decode 速度）的计算口径。
//!
//! TPS 是给路由做“快慢参考”的辅助信号，样本质量比覆盖率更重要：
//! 1 个 token、几毫秒完成的请求会被算成上万 tok/s，如果按请求等权平均，
//! 少数这种样本就能把 1h 均值抬到几千。这里统一做三道过滤：
//! - token 数太少的请求无法代表稳定 decode 速度；
//! - 测量窗口太短的请求（典型是上游把多个 token 挤进一个 SSE/HTTP 包）
//!   分母过小，误差会被放大；
//! - 超过物理合理上限的样本直接丢弃，避免污染路由排序。

use std::time::Instant;

/// 进入 TPS 样本所需的最少 completion tokens。
pub const MIN_TPS_TOKENS: u64 = 16;

/// 进入 TPS 样本所需的最短计时窗口（秒）。
///
/// 这同时充当最小分母：没有达到该窗口的样本不会用“把分母抬高到某值”的
/// 方式伪造速度，而是直接丢弃。这样宁可暂时没有 TPS 信号（路由会退回
/// 引擎指标或中位数），也不产生虚高的速度估计。
pub const MIN_TPS_DECODE_SECS: f64 = 0.2;

/// 单请求 decode 速度的合理上限（tok/s）。
///
/// 取一个足够宽的安全边界（与 CacheWeave 对引擎指标的 10_000 钳制保持一致），
/// 只拦截明显异常的值；专用推理硬件上数千 tok/s 是可能真实出现的，不能用
/// 低上限把合法的高速后端误判成“慢后端”。真正压住离群尖峰的是 token/时长
/// 过滤；窗口均值保持按请求等权平均，并随滚动窗口自然淘汰旧样本。
pub const MAX_PLAUSIBLE_TPS: f64 = 10_000.0;

/// 流式请求中“第一个生成 token → 最后一个生成 token”的时间窗口。
///
/// 只记录携带真实输出 token 的事件时间，协议生命周期事件（role、
/// message_start、response.created 等）不会开启窗口。对只有一个 token
/// 事件的流窗口长度为 0，随后会被 [`tps_from_tokens`] 过滤。
#[derive(Debug, Default)]
pub struct DecodeWindow {
    first: Option<Instant>,
    last: Option<Instant>,
}

impl DecodeWindow {
    /// 记录一个带输出 token 的事件到达时间。
    pub fn observe(&mut self, at: Instant) {
        if self.first.is_none() {
            self.first = Some(at);
        }
        self.last = Some(at);
    }

    /// 返回首 token 到末 token 的秒数；尚未观测到 token 时返回 `None`。
    pub fn secs(&self) -> Option<f64> {
        let (first, last) = (self.first?, self.last?);
        Some(last.saturating_duration_since(first).as_secs_f64())
    }
}

/// 校验样本并计算 TPS；样本不合格时返回 `None`。
///
/// `decode_secs` 对流式请求是首 token 到末 token 的窗口，对非流式请求是
/// 整请求耗时（网关拿不到首 token 时刻，只能给出偏保守的下界）。
pub fn tps_from_tokens(completion_tokens: u64, decode_secs: f64) -> Option<f64> {
    if completion_tokens < MIN_TPS_TOKENS {
        return None;
    }
    if !decode_secs.is_finite() || decode_secs < MIN_TPS_DECODE_SECS {
        return None;
    }
    let tps = completion_tokens as f64 / decode_secs;
    if !tps.is_finite() || tps > MAX_PLAUSIBLE_TPS {
        return None;
    }
    Some(tps)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn drops_short_or_small_samples() {
        // 1 token / 1ms 的经典离群样本。
        assert!(tps_from_tokens(1, 0.001).is_none());
        // token 太少，即使窗口够长也不记录。
        assert!(tps_from_tokens(MIN_TPS_TOKENS - 1, 5.0).is_none());
        // 窗口太短，即使 token 很多也不记录。
        assert!(tps_from_tokens(100, MIN_TPS_DECODE_SECS - 0.01).is_none());
        // 非有限/负分母。
        assert!(tps_from_tokens(100, f64::NAN).is_none());
        assert!(tps_from_tokens(100, 0.0).is_none());
    }

    #[test]
    fn drops_implausibly_fast_samples() {
        // 1000 tokens 在 0.1s 内完成：短于最小窗口，直接丢弃。
        assert!(tps_from_tokens(1000, 0.1).is_none());
        // 足够长的窗口但速度超过安全上限，视为批量下发造成的失真。
        assert!(tps_from_tokens(20_000, 1.0).is_none());
    }

    #[test]
    fn accepts_representative_samples() {
        let tps = tps_from_tokens(200, 4.0).expect("200 tokens / 4s should be valid");
        assert!((tps - 50.0).abs() < 1e-9);
        assert!(tps_from_tokens(MIN_TPS_TOKENS, MIN_TPS_DECODE_SECS).is_some());
        // 专用推理硬件上数千 tok/s 可以真实存在，必须保留。
        assert!(tps_from_tokens(1000, 0.4).is_some());
    }

    #[test]
    fn decode_window_spans_first_and_last_token() {
        let start = Instant::now();
        let mut window = DecodeWindow::default();
        window.observe(start);
        window.observe(start + Duration::from_millis(1500));
        let secs = window.secs().expect("two token events must form a window");
        assert!(
            (secs - 1.5).abs() < 0.001,
            "unexpected decode window: {secs}"
        );
    }

    #[test]
    fn decode_window_needs_token_events() {
        assert_eq!(DecodeWindow::default().secs(), None);

        let mut single = DecodeWindow::default();
        single.observe(Instant::now());
        let secs = single.secs().expect("one token event yields a zero window");
        assert_eq!(secs, 0.0);
        assert!(tps_from_tokens(16, secs).is_none());
    }
}

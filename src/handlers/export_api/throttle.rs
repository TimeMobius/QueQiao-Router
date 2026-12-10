//! 导出限速与页大小自适应。
//!
//! 依据（见 `docs/design/audit-export.md` §8.1）：导出的磁盘/NFS 读会与审计写竞争，
//! 写队列积压后 `enqueue()` 会落到 `timeout(send)` 分支阻塞请求。所以最直接的
//! 反馈信号不是线上延迟，而是写队列本身：
//!
//! - `queue_depth / capacity > high_watermark`（默认 20%）→ 速率减半；
//! - `dropped` 出现增量 → 立即减半（已经丢审计，说明压迫过度）；
//! - 连续 `recover_observations` 次观测平稳 → 逐步恢复到基准速率。

use std::time::{Duration, Instant};

use crate::db::writer::WriterSnapshot;

/// 单次等待的安全上限（秒）。只为病态配置兜底；正常路径不会触达，
/// 尤其**不能**用它压缩速率保证（旧实现取 5s，导致大页时限速失效）。
const MAX_WAIT_SECS: f64 = 600.0;

/// 单页渲染产物的目标字节数。
///
/// 页太大有两个后果：内存峰值高（`buf` 与 `Bytes` 双份），且每页等待过久、
/// 限速粒度变粗。线上真实记录渲染后中位数约 350 KB/行，`limit=500` 的一页
/// 可达 175 MB，因此必须按字节而不是按行数控制页大小。
pub(crate) const TARGET_PAGE_BYTES: usize = 8 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(crate) struct ThrottleConfig {
    /// 基准速率（字节/秒）。
    pub base_bps: f64,
    /// 降速下限，避免降到不可用。
    pub min_bps: f64,
    /// 触发降速的队列水位数（占容量比例）。
    pub high_watermark: f64,
    /// 连续多少次平稳观测后尝试恢复。
    pub recover_observations: u32,
    /// 每次恢复的倍数。
    pub recover_factor: f64,
}

impl Default for ThrottleConfig {
    fn default() -> Self {
        Self {
            // 平稳运行时的上限设为 1 GiB/s：远高于磁盘/网络能力，因此正常情况下
            // **限速器不介入**，导出只受存储带宽约束。真正的保护来自
            // `observe()` 的水位降速——队列一旦过水位就按 0.5 逐级下压到磁盘以下。
            base_bps: 1024.0 * 1024.0 * 1024.0, // 1 GiB/s
            min_bps: 256.0 * 1024.0,            // 256 KiB/s
            high_watermark: 0.2,
            recover_observations: 3,
            recover_factor: 1.25,
        }
    }
}

/// 一次观测的结论（用于日志与指标）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Level {
    /// 速率不变。
    Steady,
    /// 因水位/丢弃而降速。
    Slowed,
    /// 平稳后恢复了一档。
    Recovered,
}

pub(crate) struct AdaptiveThrottle {
    cfg: ThrottleConfig,
    rate: f64,
    tokens: f64,
    burst: f64,
    last: Instant,
    last_dropped: u64,
    calm: u32,
    slowed_events: u64,
}

impl AdaptiveThrottle {
    pub(crate) fn new(cfg: ThrottleConfig) -> Self {
        let rate = cfg.base_bps.max(1.0);
        let burst = (rate * 0.5).max(64.0 * 1024.0);
        Self {
            cfg,
            rate,
            tokens: burst,
            burst,
            last: Instant::now(),
            last_dropped: 0,
            calm: 0,
            slowed_events: 0,
        }
    }

    /// 当前生效速率（字节/秒）。
    pub(crate) fn rate(&self) -> f64 {
        self.rate
    }

    /// 因水位/丢弃触发过多少次降速。
    pub(crate) fn slowed_events(&self) -> u64 {
        self.slowed_events
    }

    /// 观测写队列，决定是否降速/恢复。应在每页开始前调用一次。
    pub(crate) fn observe(&mut self, snap: &WriterSnapshot) -> Level {
        let hot = snap.queue_capacity > 0
            && (snap.queue_depth as f64) > (snap.queue_capacity as f64) * self.cfg.high_watermark;
        let dropped_delta = snap.dropped > self.last_dropped;
        self.last_dropped = snap.dropped;

        if hot || dropped_delta {
            self.calm = 0;
            self.slowed_events += 1;
            let next = (self.rate * 0.5).max(self.cfg.min_bps.min(self.cfg.base_bps));
            if (next - self.rate).abs() < f64::EPSILON {
                return Level::Steady; // 已在下限
            }
            self.rate = next;
            // 降速后丢弃桶内余量，避免立刻把攒下的配额一次打出去
            self.tokens = self.tokens.min(self.burst * 0.5);
            return Level::Slowed;
        }

        if self.rate < self.cfg.base_bps {
            self.calm += 1;
            if self.calm >= self.cfg.recover_observations {
                self.calm = 0;
                self.rate = (self.rate * self.cfg.recover_factor).min(self.cfg.base_bps);
                return Level::Recovered;
            }
        }
        Level::Steady
    }

    /// 消费 `bytes` 个字节的配额，返回需要等待的时长。
    pub(crate) fn consume(&mut self, bytes: usize) -> Duration {
        let now = Instant::now();
        let dt = now.duration_since(self.last).as_secs_f64();
        self.last = now;
        self.tokens = (self.tokens + dt * self.rate).min(self.burst);

        let need = bytes as f64;
        if self.tokens >= need {
            self.tokens -= need;
            return Duration::ZERO;
        }
        let deficit = need - self.tokens;
        self.tokens = 0.0;
        Duration::from_secs_f64((deficit / self.rate).min(MAX_WAIT_SECS))
    }
}

/// 按"每行渲染字节数"动态收缩单页行数，使单页产物稳定在 [`TARGET_PAGE_BYTES`] 附近。
pub(crate) struct PageSizer {
    max_limit: i64,
    target_bytes: usize,
    bytes_per_row: f64,
}

impl PageSizer {
    pub(crate) fn new(max_limit: i64) -> Self {
        Self {
            max_limit: max_limit.max(1),
            target_bytes: TARGET_PAGE_BYTES,
            // 初始按 4 KB/行 估计：小记录能直接跑满 max_limit
            bytes_per_row: 4096.0,
        }
    }

    /// 当前应使用的单页行数。
    pub(crate) fn limit(&self) -> i64 {
        let by_bytes = self.target_bytes as f64 / self.bytes_per_row.max(1.0);
        (by_bytes.round() as i64).clamp(1, self.max_limit)
    }

    /// 用上一页的实测结果更新估计，返回下一页行数。
    pub(crate) fn observe(&mut self, rendered_bytes: usize, rendered_rows: usize) -> i64 {
        if rendered_rows > 0 {
            let observed = rendered_bytes as f64 / rendered_rows as f64;
            if observed.is_finite() && observed > 0.0 {
                // 指数平滑，避免单页抖动导致页大小反复跳变
                self.bytes_per_row = self.bytes_per_row * 0.7 + observed * 0.3;
            }
        }
        self.limit()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snap(depth: usize, capacity: usize, dropped: u64) -> WriterSnapshot {
        WriterSnapshot {
            queue_depth: depth,
            queue_capacity: capacity,
            dropped,
            ..Default::default()
        }
    }

    fn throttle() -> AdaptiveThrottle {
        AdaptiveThrottle::new(ThrottleConfig {
            base_bps: 1_000_000.0,
            min_bps: 100_000.0,
            ..Default::default()
        })
    }

    #[test]
    fn high_watermark_halves_rate() {
        let mut t = throttle();
        assert_eq!(t.observe(&snap(100, 1000, 0)), Level::Steady); // 10% < 20%
        assert_eq!(t.rate(), 1_000_000.0);
        assert_eq!(t.observe(&snap(250, 1000, 0)), Level::Slowed); // 25% > 20%
        assert_eq!(t.rate(), 500_000.0);
    }

    #[test]
    fn dropped_delta_slows_only_once_per_increment() {
        let mut t = throttle();
        assert_eq!(t.observe(&snap(0, 1000, 1)), Level::Slowed);
        let after_first = t.rate();
        // 同一个 dropped 值再来一次，不应继续降速
        assert_eq!(t.observe(&snap(0, 1000, 1)), Level::Steady);
        assert_eq!(t.rate(), after_first);
        // 新的一次丢弃 → 再降
        assert_eq!(t.observe(&snap(0, 1000, 2)), Level::Slowed);
        assert!(t.rate() < after_first);
    }

    #[test]
    fn never_goes_below_floor() {
        let mut t = throttle();
        for _ in 0..20 {
            t.observe(&snap(900, 1000, 0));
        }
        assert_eq!(t.rate(), 100_000.0);
    }

    #[test]
    fn recovers_to_base_after_calm_observations() {
        let mut t = throttle();
        t.observe(&snap(500, 1000, 0));
        let slowed = t.rate();
        for _ in 0..3 {
            t.observe(&snap(0, 1000, 0));
        }
        assert!(t.rate() > slowed);
        for _ in 0..50 {
            t.observe(&snap(0, 1000, 0));
        }
        assert_eq!(t.rate(), 1_000_000.0);
    }

    #[test]
    fn consume_paces_bytes() {
        let mut t = throttle();
        // 桶初始 = 0.5s 配额，先全部打出去
        let burst = 500_000;
        assert_eq!(t.consume(burst), Duration::ZERO);
        // 再要同样多，必须等待约 0.5s
        let wait = t.consume(burst);
        assert!(wait >= Duration::from_millis(400), "wait={wait:?}");
    }

    #[test]
    fn large_page_wait_is_not_capped_into_a_rate_breach() {
        // 显式用 5 MiB/s 验证"等待不被安全上限截断"：
        // 177 MB 一页应等待约 34 秒，旧实现会把它压到 5 秒，实测速率飙到 34 MB/s。
        let mut t = AdaptiveThrottle::new(ThrottleConfig {
            base_bps: 5.0 * 1024.0 * 1024.0,
            min_bps: 100_000.0,
            ..Default::default()
        });
        let wait = t.consume(177 * 1024 * 1024);
        assert!(
            wait >= Duration::from_secs(30),
            "大页等待被压缩，限速失效：{wait:?}"
        );
    }

    #[test]
    fn default_ceiling_is_1gib_and_normal_pages_do_not_wait() {
        let mut t = AdaptiveThrottle::new(ThrottleConfig::default());
        assert_eq!(t.rate(), 1024.0 * 1024.0 * 1024.0);

        // 8 MiB 的标准页在 1 GiB/s 下约 8 ms，应直接放行（平稳运行不额外等待）
        assert_eq!(t.consume(8 * 1024 * 1024), Duration::ZERO);

        // 即便一整页 512 MB 也不会等待超过 1 秒
        let wait = t.consume(512 * 1024 * 1024);
        assert!(wait <= Duration::from_secs(1), "wait={wait:?}");
    }

    #[test]
    fn backpressure_still_bites_at_high_ceiling() {
        // 高上限下，水位信号仍会把速率压到磁盘以下（多级减半）
        let mut t = AdaptiveThrottle::new(ThrottleConfig::default());
        for _ in 0..10 {
            t.observe(&snap(500, 1000, 0));
        }
        assert!(
            t.rate() <= 64.0 * 1024.0 * 1024.0,
            "10 次降速后应低于磁盘量级，实际 {}",
            t.rate()
        );
    }

    #[test]
    fn zero_capacity_snapshot_does_not_divide_by_zero() {
        let mut t = throttle();
        assert_eq!(t.observe(&snap(0, 0, 0)), Level::Steady);
    }

    #[test]
    fn page_sizer_shrinks_pages_for_large_records() {
        let mut s = PageSizer::new(500);
        assert_eq!(s.limit(), 500, "初始按小记录估计，应跑满上限");

        // 实测 350 KB/行
        let next = s.observe(350 * 1024 * 500, 500);
        assert!(next < 100, "大记录必须显著收缩页大小，实际 {next}");
        assert!(next >= 1);

        // 连续观测收敛后，单页字节数应接近目标
        for _ in 0..20 {
            s.observe(350 * 1024 * next as usize, next as usize);
        }
        let bytes = (s.limit() as f64 * 350.0 * 1024.0) as usize;
        assert!(
            bytes <= TARGET_PAGE_BYTES * 3,
            "单页字节数应稳定在目标附近，实际 {bytes}"
        );
    }

    #[test]
    fn page_sizer_ignores_empty_pages_and_recovers() {
        let mut s = PageSizer::new(500);
        let shrunk = s.observe(350 * 1024 * 500, 500);
        assert!(shrunk < 500);
        // 全被过滤的空页不应把估计打成 0
        let _ = s.observe(0, 0);
        assert!(s.limit() >= 1);
        // 回到小记录后应能逐步放大
        for _ in 0..30 {
            s.observe(1024 * 50, 50);
        }
        assert!(s.limit() > shrunk);
    }
}

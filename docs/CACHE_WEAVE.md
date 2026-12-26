# CacheWeave：缓存感知 + prefill/TPS 的纯路由策略

> 状态：v6.4 已实现｜开关：`load_balancing.strategy: cache_weave`
> 代码：`src/client/cache_weave.rs` + `src/client/routing.rs` 的一个分派分支

## 1. 用法

只改一行，不需要新增配置：

```yaml
load_balancing:
  strategy: cache_weave   # deterministic | random | least_connections | cache_weave
```

未配置时仍是 `deterministic`。`cache_weave` 只影响候选排序，不改变模型匹配、鉴权、故障转移、熔断、审计、流式处理等业务路径。

## 2. 作用域

CacheWeave 是 `src/client/routing.rs` 里的一个策略分支，输入只有：

- `Vec<ClientConfig>`（候选后端、priority）；
- `routing_keys`（已有的多轮 user 锚点）；
- 模型名（读取已有的 `model:backend` TTFT/TPS 滑动窗口）；
- `ACTIVE_REQUESTS`（与 `least_connections` 共用的在途请求 gauge）。

它自己维护的状态（前缀索引、引擎探测结果、会话粘性、冷启动计数）全部封在 `cache_weave.rs` 内部，和策略生命周期一致。

## 3. v6.4 代价模型

不构造 E2E：prefill（首 token）与 decode（TPS/TPOT）是两条独立体验轴。

对请求 `r`、候选 `i`：

```text
P         = prompt tokens
c_i       = 连续前缀命中 token（网关索引 + 引擎命中率置信度）
u_i       = max(0, P - c_i)
prefill_i = u_i / S_i                       # S_i = 近期非缓存 prefill tok/s
queue_i   = recent_queue_i + waiting_i * prefill_i / running_i + over_cap
decode_i  = median_tps / TPS_i
rho_i     = inflight_i / cap_i
```

排序成本：

```text
cost_i = w_p * prefill_i/median_prefill
       + w_q * queue_i/median_queue
       + w_d * decode_i
       + w_rho * rho_i
       + 1.5 * kv_i
       - idle_bonus
```

- 长 prompt：`w_p=4, w_q=2, w_d=1.5, w_rho=2`；
- 短请求：`w_p=1.5, w_q=4, w_d=2, w_rho=2`；
- cache 只通过 `u_i` 影响 `prefill_i`，不再作为独立权重；
- TPS 保留在排序中；不假设输出长度。

## 4. 门控与粘性

- 容量：`inflight >= cap*1.2`（burst 时 1.0）；
- KV：已知 `kv > 0.9` 时排除；
- 长 prompt 且非缓存 prefill 明显偏慢（低于候选中位 0.4）时排除；
- `waiting>0` 且 `inflight>cap` 时排除；
- 全部候选被门时：先只放宽容量门，`kv_full`/`slow_prefill` 不放回；全硬故障才保留 rho 最低 2 个。

会话粘性只在 home 未拥堵时生效；长 prompt 的 home `waiting>0` 或 `rho>=0.95` 时降为第 2 候选，避免缓存把热点钉死。

## 5. 引擎指标与降级

引擎指标来自 vLLM/SGLang `/metrics`，延迟 30s 过期。近期值（recent TTFT/TPS/prefill/queue/hit）各自携带采样时间，
超过 120s 视为未知，不再由新一轮探测整组覆盖；decode/TTFT 的选值顺序为
`recent → 网关 1m 窗口 → 累计均值 → 候选中位数`，累计均值只作冷启动兜底。

- decode：优先使用 ITL 直方图的 recent 差分；缺少 ITL 时用
  `Δgeneration_tokens_total / Δt / 平均 running` 估算单请求速度（不再把总生成吞吐当单请求 TPS）；
- prefill：只使用 `recent_prefill_tps`（非缓存 token / prefill 时间）；缺少 prefill 直方图时，
  用近期 TTFT/queue 与每请求非缓存 prompt token 推导低置信 prefill 速率，不再用
  `prompt_tokens_total / Δt` 的总 prompt 吞吐代替；
- 缺失时：

- prefill/TPS 信号权重降低；
- KV 不做硬门；
- queue 使用网关 active/over-cap 近似；
- idle 只在 engine 或 active 至少一个已知时生效；
- 冷请求使用轻量 LRU 轮转，不发 synthetic probe。

兼容二级网关、外部 API、未开前缀缓存的后端；不会因为指标缺失把全部候选门掉。

## 6. 状态与清理

- 前缀索引 TTL 900s，单后端上限 300k；
- 会话/选择状态按会话 key 保存，索引定期清理；
- 引擎探测 lazy-start，成功 8s / 失败 120s，超时 400ms；
- 网关在途预留 lease 15s，避免 burst 内同一空闲快照被集中打爆。

## 7. v6.5：逐请求缓存校准与繁忙度约束

### 7.1 逐请求校准（最小侵入）

CacheWeave 仍然是纯策略模块；新增的唯一外部入口是：

```rust
cache_weave::observe_usage(model, backend, routing_keys, usage)
```

- 只在 handler 拿到最终 `usage` 后调用一次；
- handler 先判断 `cache_weave::is_active()`，其他策略不会计算 `routing_keys`；
- 不修改请求模型、main、dispatcher、DB 或鉴权；
- 支持 `prompt_tokens_details.cached_tokens`、`input_tokens_details.cached_tokens` 及 `cache_read_input_tokens`。

索引条目从 `timestamp` 改为 `(seen, confidence)`：

- `actual < predicted`：只降低未被 actual 覆盖的已预测后缀置信度；
- `actual >= predicted`：只确认已预测部分，不因 system/共享前缀而扩张；
- 选路 `record` 只刷新 `seen`，不覆盖负向置信度；
- `match_prefix` 只计 `confidence >= 50` 的连续前缀。

### 7.2 hot/idle 强约束

- `hot = waiting>0 || rho>=0.90`；
- `idle = waiting==0 && rho<=0.30`；
- 只有 hot 仍是 primary、且
  `queue_saving > migration_prefill_cost + 500ms` 才迁到 idle；
- 长 prompt 的高缓存 home 迁移成本高，不会被为了均衡硬迁走；
- 同一会话 spill 后冷却 15s。

### 7.3 低流量反饥饿

- 维护每后端 10min 近期选择计数；
- 仅当池整体低负载、请求是冷/新会话时，对份额低于 `0.5*fair` 的实例加一个小恢复 bonus；
- 长缓存会话不参与，避免为了份额丢缓存。

### 7.4 慢 prefill 兜底

- 有引擎指标：沿用 `uncached > 16k && cache < 0.6 && S < 0.4*median`；
- 无引擎指标：用审计 TTFT `> 3*median` 做保守兜底；
- `slow_prefill` 在分级 fail-open 中不会被放回。

## 8. 测试

`cargo test --lib` 覆盖：

- 缓存亲和/过载释放/长 prompt 让位；
- prefill/TPS 双轴、priority tie-break；
- 冷启动、NaN/cap0、未知 KV、无引擎降级；
- burst/queue 排队让位。

不在生产代码中保留回放/调试路径；算法模块不依赖测试专用时钟或外部 trace。

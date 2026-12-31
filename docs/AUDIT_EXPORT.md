# 审计数据导出接口规范 v1

| | |
|---|---|
| 状态 | v1 已实现（`src/handlers/export_api/`） |
| 适用版本 | 网关 **≥ b790**（b790 起列表/导出共用的筛选字段支持多值；b769 会把 `type=a,b` 当等值匹配并**静默返回 0 条**） |
| 前置依赖 | `audit_log.enabled=true` 且 `audit_log.raw_data=true`；否则 `payloads` 为空，导出无正文可用（接口必须显式返回 409 并说明原因，不得返回空成功） |
| 相关样例 | `reports/sft-export-samples/` |

---

## 0. 设计原则

1. **服务优先**：导出不得使线上转发延迟上升。隔离与限速是接口契约的一部分（§8），不是实现细节。
2. **契约稳定**：参数名、字段名、排序语义、错误码一次定死；破坏性变更走新路径，不改既有语义。
3. **可追溯**：每条样本可反查 `(shard, id)`；每次导出携带生效参数与行数统计，保证可复现。
4. **失败可判定**：流式响应必须以显式结束标记收尾，客户端能区分"导完"和"断了"。

---

## 1. 端点

```
GET /dashboard/api/records/export
```

单条长连接流式导出（**v1 唯一入口**）。响应为 `application/x-ndjson`，一行一条样本，服务端边查边发。

> 预留（v2，不在 v1 范围）：`POST /dashboard/api/export/jobs` 用于单次 > 1GB 或需要断点续传/多 part 的场景。v1 的流式接口在 5MB/s 限速下足以覆盖"单日 ~4GB"的常规需求——只是耗时长（十余分钟），而这是设计上接受的代价。

---

## 2. 请求参数

### 2.1 必填

| 参数 | 类型 | 说明 |
|---|---|---|
| `type` | string | **必填**。逗号分隔（或方括号包裹），白名单：`chat.completions`、`anthropic.messages`、`responses`、`text_completion`。**逐段**校验，缺省或任一段非法 → `400 invalid_type`。 |

> `embeddings` / `rerank` / `score` / `classify` / `systemone` 不产生可训练文本，**不支持导出**；传入即 `400`，不做静默过滤。

### 2.2 时间窗

| 参数 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `from` | int64 (ms) | **必填** | 起始时间，含 |
| `to` | int64 (ms) | **必填** | 结束时间，含 |

约束：

- `from < to`，且跨度 ≤ 90 天；违反 → `400`。
- **`to` 必须 ≤ `now - 2h`**（保护热区数据 + 规避迟到写入），违反 → `400`，可用 `allow_recent=1` 显式覆盖。
- `from` / `to` **必须显式给出**：无界导出等于"全表扫描"，直接 `400 invalid_range` 拒绝。

### 2.3 过滤（与 `/api/records` 完全一致）

导出与列表接口**共用 `build_filters`**（[records_query.rs](../../src/db/records_query.rs)），匹配语义由构造保证一致，不会出现"列表能筛到、导出筛不到"的漂移。

| 参数 | 匹配方式 | 多值 | 说明 |
|---|---|---|---|
| `type` | 精确等值（`=` / `IN`） | ✅ | 大小写敏感，取值见 §2.1 白名单 |
| `model` | **前缀匹配，大小写不敏感** | ✅ | `COLLATE NOCASE >= / <`；`DeepSeek-V4` 命中 `DeepSeek-V4.1-Flash` |
| `status` | 整数等值 / `IN` | ✅ | 逗号分隔如 `200,429`；含非法段 → `400 invalid_status` |
| `backend` | 精确等值 | ✅ | |
| `ip` | **前缀匹配，大小写不敏感** | ✅ | `192.168.10.` 命中该网段 |
| `client` | **子串匹配（`ClientName` OR `UserAgent`）** | ✅ | 传 `Codex` 会同时命中客户端名与 UA |
| `apikey` | 精确等值 | ✅ | 仅用于筛选，**不导出**（见 §4.2） |
| `session_id` | **子串匹配** | ✅ | 不是等值；前缀也能命中 |
| `parent_session_id` | **子串匹配** | ✅ | |
| `request_id` | **子串匹配** | ✅ | |
| `errors` | 开关 | — | `1` / `true` → `Status >= 400` |
| `q` | 全文检索 | — | ≥2 字符走 `fts_match` + 逐词 `instr`；1 字符走 `LIKE` |

#### 三个最容易写错的点

1. `model` / `ip` 是**前缀**匹配，不是等值；
2. `client` / `session_id` / `parent_session_id` / `request_id` 是**子串**匹配，不是等值；
3. `status` 的非法段是在 **HTTP 层**校验的（`list_records` 内），**不在** `build_filters` 里。导出 handler 必须**原样复制这段校验**，否则非法段会被静默跳过、过滤条件悄悄失效。

#### 多值语法（所有标 ✅ 的字段通用）

- 逗号分隔：`type=chat.completions,anthropic.messages`、`status=200,429`
- 也容忍成对方括号：`type=[chat.completions,anthropic.messages,responses]`
- 逐段 trim、跳过空段；**超过 50 段静默截断**（`MAX_MULTI_VALUES`）
- 单值生成的 SQL 与多值改造前逐字节一致，因此老调用方行为不变

### 2.4 导出专属

| 参数 | 取值 | 默认 | 说明 |
|---|---|---|---|
| `meta` | `inline` \| `none` | `inline` | `inline` = 每行附 `_meta`（与 `/api/records` 的 item **逐字段一致**）+ `_export`；`none` = 纯训练格式 |
| `limit` | 1–500 | 500 | 单页行数。`>500` → **`400`**（新接口显式拒绝，不沿用老接口的静默夹断） |
| `max_context_tokens` | int | **`0`（不限制）** | 输入侧（含历史）预算；超出按 `truncate` 策略处理。`0` = 不截断 |
| `truncate` | `keep_last_turns` \| `keep_head_tail` \| `drop` | `keep_last_turns` | `keep_last_turns` = 保留 system + 尾部完整轮次直到预算用尽；`keep_head_tail` = system + 头部 1/3 + 尾部 2/3，丢弃中间；`drop` = 整条跳过。**两种保留策略的产物都保证以 assistant 结尾** |
| `finish_reason` | 逗号分隔 | `stop,tool_calls,end_turn,tool_use` | 允许集合；`length` 默认排除 |
| `min_tokens` | int | **`8`** | 本次生成回复的**下限**（按 `completionTokens`）。滤掉几乎无内容的回复 |
| `max_tokens` | int | **`0`（不限制）** | 本次生成回复的**上限**（按 `completionTokens`）。`0` = 不限制 |
| `dedup` | `prompt_sha256` \| `none` | `prompt_sha256` | 去重键 |
| `images` | `drop` \| `keep` | `drop` | `drop` = **整轮丢弃**：含图片（结构化 part 或字符串内 `data:image/…`、超长 base64）的那个 `user` 及其后续 `assistant`/`tool`，直到下一个 `user` 之前全部删除；若被删的正是最终问答轮 → 整条样本跳过（`image_turn_dropped`）。`keep` = 完整保留全部多模态数据 |
| `reasoning` | `keep` \| `drop` | `keep` | 思考内容处理方式：`keep` = 统一保留到 `reasoning`（把旧 `reasoning_content` 迁移到该字段，原样保留，不污染 `content`）；`drop` = 丢弃 |
| `compress` | `none` \| `zstd` | `none` | 决定**产物的字节形态**（不是链路优化），详见 §3.4 |
| `allow_recent` | `0` \| `1` | `0` | 允许 `to > now-2h`（仅供排障，生产勿用） |
| `download` | `0` \| `1` | `1` | `1` 时加 `Content-Disposition: attachment`，浏览器原生落盘 |

### 2.5 token 三个参数的口径（易混淆）

| 参数 | 读哪一列 | 覆盖范围 |
|---|---|---|
| `min_tokens` | `completionTokens` | **本次生成的回复** |
| `max_tokens` | `completionTokens` | **本次生成的回复** |
| `max_context_tokens` | `promptTokens` | **整个输入上下文**（历史 + 本轮提问） |

关键区别：网关一条记录 = 一次 HTTP 请求。普通聊天客户端的记录通常只带最近几轮，而
agent 客户端（Codex / DSH）每次请求都带**完整历史**（线上实测有 1073 条消息 / 306k
prompt tokens），此时 `completionTokens` 只反映这一轮新生成的一小段。

因此用 `min_tokens` 过滤 agent 流量时有真实风险：**历史极丰富、但这次只回了「好的」
的记录会被整条丢弃**。默认值取 `8`（而非更高）就是为了压低这种误伤；需要更严格时
应由调用方显式提高。

`max_context_tokens` / `max_tokens` 默认 `0`（不限制）：默认路径**既不截断也不丢样本**，
宁可多占空间，也不做静默修改。

#### 截断语义（`keep_last_turns` 的 N 是结果不是参数）

N 不是固定轮数，而是**由 token 预算反推出来的结果**：同样 `max_context_tokens=32768`，
每条消息 500 token 时约 65 条，每条 3000 token 时约 11 条。要控制体积请调预算，不要数轮数。

两种保留策略都做**轮次修补**，保证截断产物是完整对话：

- 正文段必须以 `user` 开头（去掉前面悬空的 assistant / tool）；
- 正文段必须以 `assistant` 结尾（丢掉末尾没有回复的 user）。

留下半轮对话会污染训练数据，比多截一点更危险。

#### token 估算权重（实测，非经验值）

`estimate_text_tokens` 按字符类别加权，**以 Qwen / DeepSeek 实测值为基准**
（网关主力模型，两者实测一致）：

| 字符类别 | 实测 tok/字符（Qwen3.8 / Qwen4 / DeepSeek-V4.1） | 采用权重 |
|---|---|---|
| 中日韩文字 | **0.484** | 0.5 |
| ASCII 数字 | 0.44 – 0.98 | 0.5 |
| ASCII 其它 | 0.144 | 0.15 |
| 其它非 ASCII（emoji、全角标点） | 接近 CJK | 0.5 |

实测对照：100 字中文 Qwen/DeepSeek 实为 49 token，估算 50 token，误差约 2%。

估算还计入 `reasoning`、`tool_calls[].function.arguments` 以及每条消息的固定开销。

> **已知偏差**：xiaoke 系列按 1.0 tok/字 逐字切分，在上述基准下会被低估约一倍。
> 这是有意接受的——`max_context_tokens` 是**粗粒度体积阀门**，不保证精确 token 数；
> 精确筛选由训练侧用自己的 tokenizer 完成，`_export` 里记录了 `truncated` /
> `ctxTokens` / `ctxMessagesKept` 供其二次判断。
>
> 旧的 `chars / 3`（0.333）在中文上低估约 1.45×，导致显式设置预算时截断后仍超限，已修复。

## 3. 响应

### 3.1 成功响应头

```
HTTP/1.1 200 OK
Content-Type: application/x-ndjson; charset=utf-8
Transfer-Encoding: chunked
X-Accel-Buffering: no
Cache-Control: no-store
X-Export-Version: 1
X-Export-Id: exp-20261209-7f3a1c
Content-Disposition: attachment; filename="sft-20261209-7f3a1c.jsonl"   # download=1 时
```

`X-Accel-Buffering: no` 不可省略——否则 nginx 会缓冲，客户端要等几十秒才看到第一行。

### 3.2 行类型

流内只有两种行：

1. **数据行**：`{"messages":[...]}`（固定格式，无 `format` 参数）；`meta=inline` 时附带 `_meta`（记录元信息）与 `_export`（导出元信息）。
2. **结束行**：`{"_ctrl":"end", ...}`，**必须是最后一行**。

```json
{"_ctrl":"end","rows":123456,"skipped":3210,"bytes":4026531840,
 "skipReasons":{"truncated_by_max_tokens":2100,"empty":900,"tool_only_reply":210},
 "params_sha256":"…","elapsed_ms":812345}
```

规则：

- 数据行**绝不包含** `_ctrl` 字段；消费端遇到 `_ctrl` 即视为控制行并跳过。
- **缺少结束行 = 导出不完整**。客户端必须把"没收到 `end`"当作失败，不得静默接受。
- 不发送心跳行（NDJSON 无注释语法，心跳会污染数据）。防代理超时靠每页 flush + `X-Accel-Buffering: no`。

### 3.3 错误（在发送响应头之前）

```json
{"error":{"code":"invalid_type","message":"unsupported type: embeddings; allowed: chat.completions, anthropic.messages, responses, text_completion"}}
```

| HTTP | code | 触发条件 |
|---|---|---|
| 400 | `invalid_type` | `type` 缺失/非法 |
| 400 | `invalid_range` | `from >= to`、跨度 >90 天、`to` 过近（未带 `allow_recent`） |
| 400 | `invalid_limit` | `limit > 500` 或 `< 1` |
| 400 | `invalid_status` | `status` 含非整数字段（与列表接口同一校验） |
| 400 | `invalid_param` | 枚举值非法（`meta`/`truncate`/`finish_reason`…） |
| 401 | `unauthorized` | 启用鉴权时缺失/错误 token |
| 403 | `export_disabled` | 配置未开启导出（默认关闭） |
| 403 | `ip_not_allowed` | 来源 IP 不在允许列表 |
| 409 | `no_raw_data` | `audit_log.raw_data=false`，`payloads` 无正文 |
| 409 | `export_in_progress` | 已有导出在跑（单并发约束） |
| 429 | `rate_limited` | 限速器拒绝，附 `Retry-After` |
| 503 | `service_busy` | 网关负载保护触发 |

**一旦发出响应头，状态码不可再改。** 因此所有校验、鉴权、并发检查、`no_raw_data` 探测必须全部在发头之前完成。

---

### 3.4 `compress` 与 HTTP 压缩的分工

这是两层完全不同的压缩，混用会导致双重压缩和语义混乱：

| | HTTP 传输层 | `compress=zstd`（应用层） |
|---|---|---|
| 触发 | 请求头 `Accept-Encoding: zstd/gzip/br` | 查询参数 |
| 响应头 | `Content-Encoding: zstd` + `Vary: Accept-Encoding` | `Content-Type: application/zstd`，**不设** `Content-Encoding` |
| 客户端处理 | 自动解压，透明 | 必须显式解压 |
| 落盘产物 | 解压后的 `.jsonl`（浏览器/curl 都如此） | `.jsonl.zst`，可直接 `zstd -d` |
| 行边界 | 解压后可见 | 解压前**不可见** |
| 用途 | 省带宽 | 省**存储**、给训练流水线直接消费 |

**`compress` 决定的是产物的字节形态，不是链路优化。** 两条硬规则：

1. `compress=zstd` 时**禁止**再叠加 `Content-Encoding`（否则 zstd-inside-gzip，客户端要解两次）；
2. 网关当前没有 HTTP 压缩中间件（`tower-http` 只启用了 `cors`），所以 v1 只有 `compress` 这一层。将来若引入 `CompressionLayer`，必须让它跳过 `Content-Type: application/zstd` 的响应。

建议值：

- 调试/小范围：`compress=none`（行边界可见，`jq`/`head` 直接可用）；
- 生产导出：`compress=zstd`。NDJSON 每行重复 `_meta` 的键名，压缩比通常 **8–15×**，4 GB/天 → 300–500 MB/天。
  顺带一个反直觉的结论：`_meta` 内联虽然让文本变大，但因为高度重复，**压缩后几乎不额外占空间**，所以默认内联 `_meta` 与 `compress=zstd` 是互补的。
- 需要 `.zst` 落盘但又要逐行处理时，客户端用 `zstd -dc | while read` 或流式解码器，不要先整体解压到内存。

## 4. 数据格式

### 4.1 输出格式：`messages`（唯一格式，无 `format` 参数）

```json
{"messages":[
  {"role":"system","content":"…"},
  {"role":"user","content":"…"},
  {"role":"assistant","content":null,"tool_calls":[
    {"id":"call_01","type":"function","function":{"name":"shell","arguments":"{\"command\":\"ls\"}"}}]},
  {"role":"tool","tool_call_id":"call_01","content":"…"},
  {"role":"assistant","content":"…","reasoning":"…"}],
 "tools":[…]}
```

约定（详见 `reports/sft-export-samples/README.md`）：

- **角色统一**：`developer` 一律归一化为 `system`（三族接口都可能有 `developer`）。
- `reasoning` 默认独立字段，**不并入 `content`**；旧 `reasoning_content` 会统一迁移到 `reasoning`。可用 `reasoning=drop` 丢弃思考。
- `tool_calls[].function.arguments` 是 **JSON 字符串**；anthropic 的 `tool_use.input`（对象）由服务端 `to_string`。
- **`tool` 消息的 `content` 统一为字符串**（数组/对象会打平成文本）；仅当 `images=keep` 且确有图片时保留多模态数组。
- `content=null` 且带 `tool_calls` 合法；`content=null` 且无 `tool_calls` 的 assistant 消息不合法（该条进 skipped）。
- `tools` 统一提到行顶层（三族接口都尝试），并归一化为 OpenAI function-tool 形状：
  anthropic `{name,input_schema}` → `{type:function,function:{name,description,parameters}}`；
  responses `{type:function,name,parameters}` 同上；非 function 内建工具原样保留。
- **截断后判空**：截断结果若不以 `assistant` 结尾（目标回复被削掉），整条按 `context_too_long` 跳过。

### 4.2 `_meta` / `_export`（`meta=inline`，默认）

`_meta` **就是 `/api/records` 返回的 item 对象本身**——字段名、大小写、语义、空值形态完全一致，唯一附加的是跨分片导出时必定带 `shard`。这样下游可以用**同一个解析器**同时处理"列表接口"和"导出文件"，不需要维护第二套字段映射。

```json
{"messages":[...],
 "_meta":{
   "id":102923,"time":"2026-12-09 16:55:52.616510","timeMs":1796806552616,
   "type":"responses","model":"gpt-6.2-sol","status":200,"backend":"hapi-OpenAI",
   "ip":"192.168.10.23","method":null,"endpoint":"/v1/responses",
   "sessionId":"01a21ac2-c7ed-7a30-99e5-4d9ce2a0b10e","parentSessionId":null,"requestId":null,
   "clientName":"Codex","clientVersion":null,
   "userAgent":"Codex Desktop/0.174.0 (Rocky Linux 10.2.0; x86_64) unknown (Codex Desktop; 26.1201.41126)",
   "latencyMs":6740.406694,"ttftMs":15.623364,"upstreamMs":null,"streamMs":null,
   "promptTokens":306228,"completionTokens":152,"totalTokens":306380,
   "messageCount":1073,"systemCount":81,"toolCount":0,"assistantCount":66,
   "toolResultCount":6,"imageCount":0,"tool":false,"multimodal":false,
   "requestBytes":2251854,"responseBytes":310544,
   "finishReason":null,"error":null,"retryCount":null,
   "promptPreview":"好，那就重启继续训练吧\n",
   "shard":"record.db"
 },
 "_export":{
   "truncated":true,"truncatePolicy":"keep_last_turns",
   "ctxMessages":1073,"ctxMessagesKept":6,"ctxTokens":306228,
   "images":0,"warnings":["reasoning_dropped"]
 }}
```

字段规则：

- **字段集合与顺序**：与 `row_to_item`（[records_query.rs:108-149](src/db/records_query.rs#L108-L149)）一致，共 37 个 + `shard`。
- **绝不包含 `apiKey`**：与 `/api/records` 一致（该接口设计上从不暴露 ApiKey），导出也不破例。
- `promptPreview` 是 `Prompt` 前 201 字符的截断，与 `messages` 内容**冗余**。保留它是为了与列表接口对齐；需要省体积用 `meta=none`。
- `finishReason` 对 `responses` 类型可能为 `null`（实测），需要质量判断时回落 `_export.warnings` 或按 `status` 处理。
- `time` 是本地时区字符串，`timeMs` 是 UTC epoch ms，**跨时区场景只用 `timeMs`**。
- `shard` 是 `(id, shard)` 联合主键的另一半；单独用 `id` 会跨月撞号。

`_export` 是导出专属信息，刻意与 `_meta` 分开，保证 `_meta` 可原样复用列表接口的 schema：

| 字段 | 说明 |
|---|---|
| `truncated` / `truncatePolicy` | 是否触发上下文截断、用的哪种策略 |
| `ctxMessages` / `ctxMessagesKept` / `ctxTokens` | 原始上下文规模 vs 实际保留量 |
| `images` | 原始图片张数 |
| `warnings[]` | 归一化损失：`reasoning_dropped`、`images_dropped`、`tool_calls_dropped`、`finish_reason_from_status` 等 |

**体积开销**：`_meta` + `_export` 约 1.1–1.4 KB/行。相对真实记录（p50 数百 KB、p99 2 MB）小于 1%，可忽略；但对 `text_completion` 这类小记录（p50 3 KB）占比可达 30%，这种情况用 `meta=none`。

### 4.3 下游降级（不在网关范围）

网关**只输出 `messages`**，这是三种对话接口（`chat.completions` / `anthropic.messages` / `responses`）归一化后的超集：它保留多轮、工具调用、思维链与多模态引用，任何其他训练格式都能从它投影出来。

因此 sharegpt / alpaca 等投影**由下游自行完成**，网关不提供第二个渲染分支。理由：

- 减少契约面：只有一个格式要保证正确性和回归测试；
- 规避有损默认值：alpaca 会丢工具调用/思维链/多轮（`tool_calls_dropped` 等），这种取舍应由数据使用方决定，不该由网关替它决定；
- 下游改投影策略不需要重新导出 4GB 数据。

投影时的已知损失（下游需自行接受）：`tool_calls` 无处安放、`reasoning` 无处安放、多轮只能压成 `history`、图片只能丢。

---

## 5. 语义规范

| 项 | 规定 |
|---|---|
| 排序 | 全局全序 `(TimeMs DESC, id DESC, shard DESC)`，与 `/api/records` 完全一致 |
| 分片 | active + 与窗口相交的归档；每条样本带 `shard` |
| 唯一键 | **`(shard, id)`** 用于反查（id 在月度分片间重号，单独用 `id` 会撞，实测详情接口不带 `shard` 会 409） |
| 分片快照 | 导出开始时解析**一次** `candidates()` 并冻结，全程不重新解析 |
| 幂等/去重键 | **`(timeMs, id)`**。月度滚动重叠窗口内，同一条记录会以两个 `shard` 各出现一次（`rename` 完成到 `app_state.db` 换新之间），必须按此键去重后再输出 |
| 不重不漏 | 由全序 + cursor 保证；月度滚动迁移不影响（排序键与分片无关） |
| 幂等 | 同一 `(from,to,params)` 在数据不变时两次导出**逐行相同**；`X-Export-Id` 不同属正常 |
| 迟到数据 | 库表以外的时间窗结果不稳定，故 `to ≤ now-2h` 为默认强制 |
| 去重 | `dedup=prompt_sha256` 按首条保留，后续重复进 skipped（`reason: duplicate_prompt`） |
| 多轮语义 | `session=single`（默认）：每条记录是独立样本（请求里已含完整历史）；不做跨记录拼接 |

---

## 6. 鉴权

- 导出**默认关闭**（`export.enabled=false`），需显式开启。
- 若编译启用 `check-api-auth`，复用其鉴权。
- 否则必须配置 `export.token`：
  - header：`Authorization: Bearer <token>` 或 `X-Export-Token: <token>`
  - 浏览器直连下载额外支持 `?token=<token>`（`<a download>` 无法带 header）——**仅短时有效，且必须配合 IP 白名单**。
- 必须在发送响应头之前完成鉴权。

---

## 7. 使用规范（调用方义务）

1. **必须处理结束标记**：未收到 `_ctrl:end` → 视为失败，整个导出重跑或按已收行数续传（v1 不提供续传，需重跑）。
2. **必须支持限速**：默认 5MB/s。客户端不得并发发起多个导出（服务端会 409），不得用重试放大压测。
3. **必须按 `(shard,id)` 落库或去重**，不得只用 `id`。
4. **不得在高峰期（可选：网关负载高时）发起全月导出**；建议窗口 ≤ 1 天。
5. **浏览器下载不要用 Blob**：4GB 会撑爆内存。用 `<a download>`（`download=1`）或 `showSaveFilePicker` + `WritableStream`。
6. **生产环境不要用 `allow_recent=1`**。

---

## 8. 服务保护（接口保证）

| 约束 | 值 | 说明 |
|---|---|---|
| 并发导出 | **1** | 第二个请求返回 `409 export_in_progress` |
| 速率 | 平稳运行时上限 **1 GiB/s**（远高于存储能力，实际不介入）；降速下限 256 KiB/s | 令牌桶 + 水位降速。高上限下限速器基本不生效，**真正的保护是写队列水位** |
| 隔离 | 独立只读连接池 + 专用线程/运行时 | 不占用 dashboard 的 8 个 reader permit；CPU 不在主 runtime |
| 归一化并行 | 内部 rayon 线程池，默认 `min(核数, 64)` | **DB 读与网络发送仍单线程串行**，只把「解压 + 解析 + 归一化 + 序列化」这段纯 CPU 扇出到工作线程；线程数可用环境变量 `QQ_EXPORT_WORKERS` 覆盖。线程池属于导出专用进程内的独立线程，不占主转发 worker；实测 8 线程较单线程提速约 4.6×（默认上限 64，多核机器可继续线性扩展），且产物逐字节一致 |
| 分页读取 | 游标收紧时间索引上界 | 深分页直接从当前游标附近取数，避免重复扫描已处理的时间段；不新增索引、读连接或读并发。payload 在结果行与导出处理之间移交所有权，避免额外复制压缩正文。 |
| 事务 | 一页一短事务 | **禁止长读快照**（WAL 下会阻塞 checkpoint，拖慢写入） |
| 热区 | 默认 `to ≤ now-2h` | 不冲刷 active 库页缓存 |
| 断开 | 客户端断开即终止 | 生产者检测到 channel 关闭立即退出，不继续扫库 |
| 导出查询计划 | 多类型优先按时间索引有序读取 | 非搜索导出通过 `+Type IN (...)` 避免类型索引触发全窗口排序；单类型保留 `(Type, TimeMs)` 联合索引路径，面板列表的有界多类型数据页也使用该策略，但总数仍按原过滤条件独立计算；不改变全文搜索和数据库结构。 |
| 元数据与正文 | 元数据每页最多 `limit` 条；正文每批最多 64 条 | 正文按请求与响应字节数、近期渲染体积分别估算，以 8 MiB 为目标，并非硬上限；允许单条大记录独立处理。每批检查写队列、限速和断连，不并发预读正文。压缩时逐行写入同一个 zstd 帧，每批只刷新一次，不另建整批明文缓冲。查询失败不发送结束标记，避免把缺失批次误判为成功。 |
| 等待上限 | 600 s（仅病态配置兜底） | **不得**用它压缩速率保证；早期实现取 5 s，导致大页实际速率超限数倍 |

### 8.1 独立 runtime 能隔离什么、不能隔离什么

导出跑在专用的 `std::thread` + `current_thread` runtime 上，与主 runtime 之间只走有界 channel。这能隔离**调度**，但隔离不了**内核资源**：

| 资源 | 独立 runtime 是否隔离 | 说明 |
|---|---|---|
| CPU / tokio 调度 | ✅ | 解压、序列化、归一化（rayon 线程池）、游标循环都不占主 runtime 的 worker；多线程只加速归一化，DB 读与网络写仍串行 |
| 内存 | ✅ | 有界 channel + 一页一缓冲，导出再多也不影响服务堆用量 |
| DB 读连接 | ✅ | 独立只读 `AuditStore`，不占 dashboard 的 8 个 reader permit；且写路径用的是 `AuditStore.write` 的**独立连接**，本就与 reader pool 无关 |
| 磁盘 IO | ❌ | 同一块盘（或同一条 NFS），读带宽与 fsync 竞争 |
| page cache | ❌ | 内核共享；扫归档会挤掉 active 的热页 |
| **审计写入延迟** | ❌ | **这条链路是通的，详见下** |

#### 为什么"独立 runtime + 不限速"仍会影响转发

```
导出大量读盘 / 读 NFS
  → 磁盘或 NFS 队列排队，fsync 变慢
  → 审计 writer 批量落库变慢（[writer.rs](../../src/db/writer.rs)）
  → 写队列积压（AUDIT_QUEUE_CAPACITY 默认 10000）
  → enqueue() 从 try_send 落到 timeout(send) 分支（AUDIT_ENQUEUE_TIMEOUT_MS 默认 5000）
  → 请求任务在 enqueue 上等待，或超时后丢审计
  → 线上延迟上升 / 审计缺口
```

也就是说：**CPU 隔离 ≠ 服务隔离**。在不限速的情况下，这条 IO 传播链足以抬升转发延迟，在 NFS 部署上尤其明显。

因此：

- **默认仍要限速**（5 MB/s 起步，可按部署调高），不提供"完全关闭"；
- 若确实要高吞吐，需再叠加：`ionice -c3` 或 cgroup `io.max`、只读归档不碰热区（`to ≤ now-2h`）、可选 `posix_fadvise(DONTNEED)`；
- 最彻底的形态是**独立子进程**（`queqiao-router export ...`），可被 cgroup/nice 约束、可随时 kill、不占服务进程内存。

#### 用队列水位做自适应降速

比"看延迟"更直接的信号是审计写队列：

- `db_write_queue_depth`（Prometheus 指标，[metrics/db_writer.rs](../../src/metrics/db_writer.rs)）持续 > 容量的 20%；
- 或 `stats.dropped` 出现非零增量。

命中任一即自动降速（例如减半到 1 MB/s）并告警——这比等线上 P99 上升再反应早得多，也更可靠。

实测量级（本地 NVMe + mock 上游，41 条 × 约 280 KB）：

```
5 MiB/s 上限（旧默认）：11.5 MB / 2.23s → 5.14 MB/s
1 GiB/s 上限（现默认）：11.5 MB / 0.44s → 25.8 MB/s（受存储/序列化带宽约束）
```

验收门槛（联调必测）：

- 导出进行中，`/v1/chat/completions` P99 相对基线 **< +5%**，TTFT P99 **< +3%**
- 网关进程 CPU **< 70%**
- dashboard 读接口 P99 无劣化
- 断开客户端后 5 秒内导出任务完全停止（CPU 回落）

---

## 9. 调用示例

### 9.1 流式导出并校验完整性

```bash
curl -sS --no-buffer \
  "http://<gw>:8000/dashboard/api/records/export?\
type=chat.completions,anthropic.messages&\
from=1793462400000&to=1796000000000&\
meta=inline&limit=500" \
  -H "X-Export-Token: $TOKEN" \
  -D headers.txt -o out.jsonl

# 完整性检查：最后一行必须是 _ctrl:end，且 rows 与实际数据行数一致
tail -n1 out.jsonl | jq -e '. _ctrl=="end"' >/dev/null \
  && echo "OK：$(grep -vc '"_ctrl"' out.jsonl) 行数据" \
  || echo "FAIL：导出不完整"
```

### 9.2 Python（边收边写盘 + 逐行解析）

```python
import json, urllib.request

url = ("http://<gw>:8000/dashboard/api/records/export"
       "?type=chat.completions&from=1793462400000&to=1796000000000&meta=inline")
req = urllib.request.Request(url, headers={"X-Export-Token": token})
rows = skipped = 0
done = False
with urllib.request.urlopen(req, timeout=3600) as r, open("out.jsonl", "wb") as f:
    for line in r:                      # 流式逐行，不落内存
        line = line.strip()
        if not line:
            continue
        obj = json.loads(line)
        if obj.get("_ctrl") == "end":
            done = True
            skipped = obj.get("skipped", 0)
            assert obj["rows"] == rows, "行数不匹配，导出可能被截断"
            continue
        f.write(line + b"\n")
        rows += 1
assert done, "未收到 _ctrl:end，导出不完整"
```

### 9.3 浏览器

```html
<a href="http://<gw>:8000/dashboard/api/records/export?type=chat.completions&from=…&to=…&download=1&token=…">
  下载导出文件
</a>
```

浏览器原生边收边落盘，零 JS 内存占用。

---

## 10. 验收清单

**接口层**

- [ ] `type` 缺失/非法 → 400，错误体含允许列表
- [ ] `limit=501` → 400（不是静默夹断）
- [ ] `to > now-2h` → 400；带 `allow_recent=1` → 200
- [ ] `raw_data=false` 环境 → 409 `no_raw_data`
- [ ] 并发第二个导出 → 409 `export_in_progress`
- [ ] 所有错误都在响应头之前返回

**数据层**

- [ ] 每行合法 JSON；数据行不含 `_ctrl`
- [ ] `_meta` 的字段集与 `/api/records` item 完全一致（用同一份 schema 校验两边）
- [ ] `_meta` 中不含 `apiKey`；`shard` 恒存在
- [ ] 最后一行 `_ctrl:end`，`rows` == 实际数据行数
- [ ] 所有样本带 `(shard,id)`；跨月导出中不出现 id 冲突
- [ ] `finish_reason=length` 的样本为 0（除非 `include_truncated`）
- [ ] `content=null` 且无 `tool_calls` 的 assistant 为 0
- [ ] 无内联 base64 图片（`images=drop` 时）
- [ ] 同参数两次导出，数据行逐行相同
- [ ] **等价性**：同一组筛选参数下，导出的 `(shard,id)` 集合 == 用 `/api/records` 翻完所有页得到的 `(shard,id)` 集合（逐条比对，允许顺序不同）
- [ ] 多值语法：`type=[a,b]` 与 `type=a,b` 结果一致；`model` 前缀、`client` 子串、`session_id` 子串各自命中符合预期
- [ ] `status=200,abc` → 400 `invalid_status`（不是静默忽略）

**服务保护**

- [ ] 导出中线上 P99 < +5%
- [ ] 客户端断开后 5 秒内停止
- [ ] 导出期间不占用 dashboard reader permit

---

## 11. 版本策略

- 路径不带版本号；`X-Export-Version: 1` 标识契约版本。
- **新增**可选参数/字段：向后兼容，不升版本。
- **修改**既有字段语义、删除字段、改变默认值：升 `X-Export-Version`，并保留旧行为至少一个发布周期。
- 拒绝"按客户端猜行为"：所有行为差异必须由显式参数控制。

# 日志检索 API

监控面板（`/dashboard`）背后的只读查询接口，均为 **GET**、返回 JSON。这些接口自身不产生
metrics、不写访问日志，可安全频繁轮询。

---

## `GET /dashboard/api/records` — 列表检索

| 参数 | 类型 | 匹配方式 | 说明 |
| :--- | :--- | :--- | :--- |
| `from` / `to` | i64 | — | 起止时间（**epoch 毫秒**，含）。提供后（与任一月份归档的 `TimeMs` 范围相交时）启用跨月检索：同时查询当前库与命中的月度归档 |
| `model` | string（支持多值） | 前缀，大小写不敏感 | `gpt` 命中 `gpt-4o-mini`、`GPT-5.6-Sol` |
| `ip` | string（支持多值） | 前缀，大小写不敏感 | `192.168.10` 命中 `192.168.10.32` |
| `apikey` | string（支持多值） | 精确 | 需填完整 Key |
| `type` | string（支持多值） | 精确 | `chat.completions` / `responses` / `anthropic.messages` |
| `backend` | string（支持多值） | 精确 | 上游客户端名 |
| `status` | 整数（支持多值） | 精确 | HTTP 状态码，如 `429,500`；非法数字段返回 **400** |
| `client` | string（支持多值） | 子串 | 同时匹配 `ClientName` 或 `UserAgent` |
| `session_id` | string（支持多值） | 子串 | 按 `SessionId`（界面「会话 ID」）检索；来源请求头 `x-session-id`（见下「ID 字段与请求头对应关系」） |
| `parent_session_id` | string（支持多值） | 子串 | 按 `ParentSessionId`（界面「父会话 ID」）检索；来源请求头 `x-parent-session-id`（见下「ID 字段与请求头对应关系」） |
| `request_id` | string（支持多值） | 子串 | 按 `RequestId`（界面「请求 ID」）检索；来源为 `x-request-id` / `x-trace-id` / `request-id` / `x-correlation-id` 中第一个非空（见下「ID 字段与请求头对应关系」） |
| `q` | string | 见下 | 关键词检索（**不支持多值**，保持单值） |
| `errors` | `1` | — | 仅返回 `Status >= 400` |
| `cursor` | string | — | 翻页游标，对客户端**不透明**：单月为 `"<TimeMs>:<id>"`，跨月为 `"<TimeMs>:<id>:<shard>"` |
| `limit` | i64 | — | 每页条数，默认 50，范围 1–500 |

### 多值参数（逗号分隔）

`model` / `ip` / `apikey` / `type` / `backend` / `status` / `client` / `session_id` /
`parent_session_id` / `request_id` 这 10 个字段支持**逗号分隔的多值**：

- 语法 `field=v1,v2`；也容忍成对的外层方括号 `field=[v1,v2]`（curl 直发方括号会被
  URL 校验拒绝，需写成 `%5Bv1,v2%5D`；浏览器与常规 HTTP 库会自动编码）；
- 每段自动 trim，空段忽略；**单值（无逗号）与旧行为完全等价**，执行计划不变；
- **字段内多值为 OR**，字段之间仍为 AND：`type=chat.completions,responses&status=429,500`
  表示「type 属于两者之一 **且** status 属于两者之一」；
- 等值字段（`type`/`backend`/`apikey`/`status`）生成 `IN (…)`；前缀字段（`model`/`ip`）
  生成多个范围谓词的 OR；子串字段（`client`/`session_id`/`parent_session_id`/`request_id`）
  生成多个 `LIKE` 的 OR；
- 每字段上限 **50 个值**，超出部分静默截断（与 `limit` 的 clamp 风格一致）；
- 值本身含逗号时：子串字段拆段后按 OR 匹配（语义变宽，不会漏）；精确字段会被拆散导致
  查不到（现实 Key/枚举值不含逗号，风险可忽略）；
- `status` 每段解析为整数，任一段非法即返回 **400**（与旧版 i64 反序列化的严格行为一致）；
  空值 `status=` 视为未提供；
- `q` / `from` / `to` / `errors` / `cursor` / `limit` 保持单值。

`q` 按长度分支：**≥2 字符** 走 Turso 单列 ngram FTS + `instr` 残余谓词；**1 字符** 走
`SearchText LIKE '%x%'`。多词按空白切分后 AND。FTS 索引默认只覆盖每段 512 字节
（`AUDIT_FTS_*`），完整正文仍保存在 `Prompt/RequestTail/Answer`；长尾词可设 0 关闭截断。
若 `audit_log.content=false`，这些正文列与 `SearchText` 均为空，关键词检索不会命中。

### ID 字段与请求头对应关系

会话/请求标识由客户端请求头提取入库（见 `src/db/extract.rs` 的 `header_meta`），并按白名单
**原样转发**给上游（客户端 `User-Agent` 不转发，上游看到的是网关自身 UA）：

| 界面显示 | 数据库列 | 查询参数 / 响应字段 | 来源（按优先级） | 转发上游 |
| :--- | :--- | :--- | :--- | :--- |
| 会话 ID | `SessionId` | `session_id` / `sessionId` | 请求头 `x-session-id` → `x-deepseek-harness-session-id` → `session_id` → `x-client-request-id`；请求头全缺时回落到请求体 `dsh_session_log.session.id` → `prompt_cache_key` | 前三个白名单内的会转发 |
| 父会话 ID | `ParentSessionId` | `parent_session_id` / `parentSessionId` | 请求头 `x-parent-session-id`；否则请求体 `dsh_session_log.session.parentSession` | 是 |

**会话 ID 的别名回退**：不同客户端的叫法不同，网关按上表顺序取第一个非空值。
- `x-deepseek-harness-session-id` —— DSH（deepseek-harness）的 Anthropic Messages 路由；
- `session_id` / `x-client-request-id` —— pi-ai 的 `openai-responses` 协议；
- `prompt_cache_key`（请求体）—— OpenAI 兼容端在 `cacheRetention: long` 时携带，
  值即会话 id；网关同时把它原样透传给上游。

**父会话 ID 只能来自请求体**：DSH 不会为父会话发送任何请求头，子智能体的父会话 id
只出现在请求体的 `dsh_session_log.session.parentSession` 里（由
`dsh-session-log-deepseek` 插件注入，仅 DeepSeek Messages 路由）。

两个请求体来源都写进**现有**的 `SessionId` / `ParentSessionId` 列，未新增表结构。
| 请求 ID | `RequestId` | `request_id` / `requestId` | `x-request-id` / `x-trace-id` / `request-id` / `x-correlation-id` 中第一个非空（trim、截断 200 字符） | `x-request-id` / `x-trace-id` / `x-correlation-id` 三个会转发；裸 `request-id` 不转发 |

同一次请求若同时携带多个候选请求头：审计库 `RequestId` 只存上述顺序中第一个非空的值；
转发则按白名单逐个进行，两个行为相互独立。

### 返回结果

```json
{
  "items": [{
    "id": 273, "time": "2026-09-17 18:08:40.742568", "timeMs": 1789639720742,
    "type": "responses", "model": "gpt-5.6-sol", "status": 200, "ip": "192.168.10.32",
    "sessionId": "…", "requestId": "…", "toolCount": 34,
    "promptTokens": 1234, "totalTokens": 5678, "latencyMs": 20484.2, "promptPreview": "……",
    "shard": "record_202608"
  }],
  "nextCursor": "1789639720742:273:record_202608",
  "total": 273,
  "totalExact": true
}
```

- `items` 已按时间倒序（最新在前），同毫秒再按 `id` 倒序；跨月检索时以 `shard` 作为最终
  并列次序（`TimeMs DESC, id DESC, shard DESC`）。
- `shard` 字段仅跨月检索时出现：`"active"` 表示当前库，其余为归档分片 id
  （文件名去扩展名，如 `record_202608`）。
- `total` **最多统计 10000 条**；`totalExact` 为 `false` 时表示 `total` 语义是「**≥ 10000**」。
  跨月时 `total` 为各分片计数之和的上限值。
- 翻页只支持顺序前后翻：把上一页的 `nextCursor` 原样回传，`null` 表示已是最后一页。
  游标格式对客户端不透明，请勿自行拼接。翻页时筛选条件必须保持一致。
- 不提供 `from`/`to` 时行为与历史版本完全一致：只查询当前月数据库，游标为两段式。

```bash
curl 'http://127.0.0.1:8000/dashboard/api/records?model=gpt&limit=20'
curl 'http://127.0.0.1:8000/dashboard/api/records?ip=192.168.10'
curl 'http://127.0.0.1:8000/dashboard/api/records?apikey=sk-xxxxxxxx'
curl 'http://127.0.0.1:8000/dashboard/api/records?q=模型路由'
curl 'http://127.0.0.1:8000/dashboard/api/records?from=1789629022325&to=1789639720742&errors=1'
curl 'http://127.0.0.1:8000/dashboard/api/records?limit=20&cursor=1789639720742:273'
curl 'http://127.0.0.1:8000/dashboard/api/records?type=chat.completions,responses&status=429,500'
curl 'http://127.0.0.1:8000/dashboard/api/records?model=%5Bgpt,claude%5D&session_id=sess-1,sess-2'
```

---

## `GET /dashboard/api/records/facets` — 筛选项字典

返回去重后的可选项（每维最多 200 个），用于下拉与自动补全：

```json
{ "models": ["gpt-5.6-sol"], "types": ["chat.completions", "responses"],
  "backends": ["alpha"], "clients": ["python-httpx/0.27.0"] }
```

---

## `GET /dashboard/api/records/{id}` — 记录详情

返回列表字段外加 `prompt`、`requestTail`、`answer`、`toolNames`、`apiKey`、`hasPayload`。
命中归档时会额外返回 `"shard"` 字段标识来源分片。

| 参数 | 说明 |
| :--- | :--- |
| `include=body` | 额外返回完整 `request` / `response` / `headers`（按需 zstd 解压，体积可能很大，建议用户展开时再请求） |
| `shard` | 指定分片：`active` 为当前库，其余为归档分片 id（如 `record_202608`）。指定后只在该分片内查找，分片不存在返回 **404** |

不指定 `shard` 时先查当前库；当前库未命中则跨所有归档按 `id` 查找：唯一命中返回记录，
命中多个归档（`id` 在不同月份重复）返回 **409**，响应体为
`["ambiguous_record_id", "<shard>", …]`；均未命中返回 **404**。未知 `id` 返回 **404**；
`hasPayload=false` 表示该记录无压缩正文（可能是历史记录，也可能是写入时
`audit_log.raw_data=false`）。

> **审计开关的影响**：`audit_log.raw_data=false` 时新记录恒为 `hasPayload=false`；
> `audit_log.content=false` 时 `prompt` / `requestTail` / `answer` / `toolNames` 为空，
> `q` 关键词检索也匹配不到正文；`audit_log.enabled=false` 时不产生任何新记录。
> 详见 README 的[审计日志开关](../README.md#审计日志开关-audit_log)。

### 遗留归档的一次性迁移

扫描到旧 SQLite 归档时，网关会自动升级到 Turso v8，再以只读方式注册；已有 v8 归档直接
注册。更早版本复用原有正文提取逻辑：`TimeMs` 依据本地墙钟文本 `Time` 结合当时的历史 UTC
偏移（含夏令时）回填，明文 `Request`/`Response` 转成预览和压缩 payload，之后统一生成
`SearchText` 与新 FTS 索引。新文件验证通过后才替换原路径，同时保留备份。

设置 `ARCHIVE_LEGACY_MIGRATION=skip` 可禁用旧归档升级，此时这些归档不参与查询；已升级的
v8 归档不受影响。无法解析的时间戳保留为 NULL 隔离，并被时间范围查询排除。

---

## `GET /dashboard/api/error-log` — 错误日志（读文件，非数据库）

非 2xx 响应与流式中断**不写入数据库**，只存在于 `logs/error.<日期>.log`。该接口从文件
末尾**向前分块读取**，开销与页大小相关而非文件总大小。

| 参数 | 说明 |
| :--- | :--- |
| `limit` | 每页条数，默认 100，范围 1–500 |
| `before` | 字节偏移游标，回传上一页返回的 `nextBefore` |

```json
{
  "file": "error.2026-09-17.log",
  "size": 7040,
  "entries": [
    { "kind": "http_error", "raw": "10.0.0.5 - - [17/Sep/2026:07:28:00 +0000] \"POST /v1/messages HTTP/1.1\" 500 - \"-\" \"python-httpx/0.27.0\" 1.250s \"claude-x\" \"sk-abc12345…\" \"upstream boom\" \"{\\\"model\\\":\\\"claude-x\\\"}\"",
      "time": "17/Sep/2026:07:28:00 +0000", "ip": "10.0.0.5",
      "method": "POST", "path": "/v1/messages", "status": 500,
      "user_agent": "python-httpx/0.27.0", "latency": "1.250s",
      "model": "claude-x", "api_key": "sk-abc12345…", "backend": null,
      "error": "upstream boom", "error_truncated": false, "error_bytes": null,
      "request_body": "{\"model\":\"claude-x\"}" },
    { "kind": "stream_interrupted", "raw": "[17/Sep/2026:08:00:00 +0000] STREAM_INTERRUPTED client=10.0.0.9 endpoint=/v1/chat/completions model=gpt-5 backend=alpha error=\"upstream stream interrupted: connection reset\"",
      "time": "17/Sep/2026:08:00:00 +0000", "ip": "10.0.0.9",
      "path": "/v1/chat/completions", "model": "gpt-5", "backend": "alpha",
      "error": "upstream stream interrupted: connection reset" }
  ],
  "nextBefore": 4480,
  "hasMore": true
}
```

字段均为 **snake_case**。`kind` 取值 `http_error` / `stream_interrupted` / `unparsed`
（无法解析时仅保留 `raw`）。条目字段：

| 字段 | 说明 |
| :--- | :--- |
| `kind` | 条目类型 |
| `raw` | 原始日志行原文（始终存在） |
| `time` / `ip` / `method` / `path` / `status` | 解析出的请求信息；`stream_interrupted` 无 `status`/`method` |
| `user_agent` / `latency` / `model` / `api_key` | 请求标识；行内为 `-` 占位时保持 `"-"` 原样（不归一化为 null） |
| `backend` | 仅 `stream_interrupted` 有值 |
| `error` | 错误信息；超过 16 KiB 时按字符边界截断并标注 |
| `error_truncated` / `error_bytes` | 是否发生截断 / 截断前的原始字节数（未截断时为 `false`/`null`） |
| `request_body` | 请求体（`http_error` 且日志行带请求体时） |

> `request_body` **不是客户端发来的原始字节流**，而是网关解析请求后重建的请求体
> （`build_request_body_generic` 的产物，与真正转发给上游的内容一致）：
>
> - 字段顺序按重建顺序输出（`messages` / `model` / `stream` …），与客户端原始 JSON 的顺序无关；
> - 未配置的已知字段被省略，`model` 若命中 `model_rewrite` 则记录**改写后**的上游名；
> - 单个字符串超过 500 字符会被截断为 `...[TRUNCATED]`，数组超过 10 项会截断并标注总项数
>   （见 `handlers::log_utils::truncate_json`），因此长 base64 data URL 在日志里看不到完整内容。
>
> 因为日志体反映的是“网关实际转发的内容”，它适合定位网关链路问题；要确认客户端**原始**
> payload，请在客户端侧抓包或自行记录请求体。

某字段为 `null` 表示该行不含此信息，不是错误。`nextBefore` 为 `null` 表示已到文件开头。

---

## `GET /dashboard/api/session-timeline` — 会话时间线

把同一会话的记录按时间升序聚合。面板记录抽屉里的「会话时间线」按钮调用的就是它。

两种模式，**二选一**：

| 参数 | 说明 |
| :--- | :--- |
| `session_id` | 已知会话 id。按 `SessionId` 精确查询（不是子串匹配）。 |
| `fingerprint` | 对话前缀指纹，接受 `prefix:xxxxxxxxxxxxxxxx` 或裸 16 位串。 |
| `from` / `to` | epoch 毫秒；指纹模式下强烈建议带上，以缩小扫描范围 |
| `type` / `model` / `client` / `backend` | 与列表接口同语义，进一步收窄指纹扫描 |

### 对话前缀指纹（无会话 ID 时的回退）

部分客户端（DSH 的 OpenAI chat-completions 路由在非 OpenRouter 目标上）**不发任何会话标识头**，
请求体里也没有缓存键。这类记录的 `SessionId` 为空，面板原本只能禁用按钮。

网关因此提供一条推断路径：Agent 类客户端每轮都重发**完整历史**，且历史前缀在会话内不变，
所以「system + 首条 message」的 SHA-256 前 8 字节在会话内恒定、在会话间几乎必然不同。
指纹是**查询时现场从 `payloads` 表解压请求体计算**的派生量：

- **不新增数据库列**，零 schema 变更；
- 进程内按 `record_id` 缓存（记录落库后不再变化，可安全缓存），容量 5 万条，满了整体清空。

**已知局限**（UI 上已明示）：

- 会话被**压缩**（compaction）后前缀改变 → 时间线断成多段；
- 前缀完全相同的并发 fork 会被合并成一个会话；
- 只对「每轮重发全量历史」的客户端有效；一次性单轮请求各自独立成簇；
- 候选记录扫描上限 2000 条，超出时响应 `truncated: true`。

### 响应

`session_id` 模式：

```json
{ "mode": "session", "sessionId": "session-…", "items": [...], "total": 12, "totalExact": true }
```

`fingerprint` 模式（未给 `fingerprint` 时返回全部分组概览，供 UI 列出可选项）：

```json
{
  "mode": "fingerprint",
  "fingerprint": "a0fac5c69b4e10c8",
  "items": [ { "id": 22, "timeMs": 1793973877743, "fingerprint": "a0fac5c69b4e10c8", "...": "..." } ],
  "sessions": [ { "key": "prefix:a0fac5c69b4e10c8", "count": 5, "firstTime": "…", "lastTime": "…" } ],
  "scanned": 19,
  "unassigned": 0,
  "truncated": false
}
```

`items` 一律按 `(timeMs, id)` **升序**（时间线按时间正序阅读）。已有 `SessionId` 的记录
不参与指纹聚类——真实 id 永远优先。

### 详情接口的配合字段

`GET /dashboard/api/records/:id` 现在额外返回：

- `fingerprint`：无 `SessionId` 时给出推断用指纹，否则为 `null`；
- 面板据此决定按钮可用性与走哪条路径（真实 id 优先）。

```bash
curl 'http://127.0.0.1:8000/dashboard/api/session-timeline?session_id=session-abc'
curl 'http://127.0.0.1:8000/dashboard/api/session-timeline?fingerprint=prefix:a0fac5c69b4e10c8'
```

---

## 检索性能备注

| 条件 | 索引 |
| :--- | :--- |
| `from` / `to` | `idx_records_time`（覆盖索引，兼顾倒序与统计） |
| `type` / `backend` / `apikey` | 等值索引 |
| `model` / `ip` | 前缀范围索引（`COLLATE NOCASE`） |
| `q`（≥2 字） | `records_fts`（ngram）+ `instr` 残余 |
| `session_id` / `parent_session_id` / `request_id` / `client` / `status` / `q`（1 字） | **无索引，扫描** |

- **前缀 ≠ 子串**：`model=pt` 不会命中 `gpt-4`；任意位置匹配请用 `q`（≥2 字）。
- **`total` 是带上限的估算**，键集分页不依赖它；需要精确总数请自行带相同条件统计。
- 前缀/范围条件会附加一次临时排序（范围扫描的固有代价），但候选集已被收窄，影响很小。
- **详情接口返回完整明文 `apiKey`**（列表接口永不返回）。UI 默认脱敏需点击展开，接口本身
  不脱敏；本项目默认无网关认证，暴露在网络上等于泄露全部密钥，**部署时务必给 `/dashboard`
  加认证或限制来源**。
- 读取的是 `logs/` 下日期最大的 `error.*.log`，日志目录为进程工作目录下的 `logs/`；该目录
  在进程启动时会被重建，不要在其中存放需要留存的数据。

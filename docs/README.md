# QueQiao-Router 文档

本目录集中放置 QueQiao-Router 网关的**接口文档**与**数据库结构文档**。
它随代码一起提交（位于仓库 `docs/` 目录）；仓库 README 只保留基本功能介绍。

## 目录

| 文档 | 内容 |
| :--- | :--- |
| [API_LLM.md](./API_LLM.md) | 对外模型接口（OpenAI 兼容、Anthropic Messages、vLLM 扩展） |
| [API_RECORDS.md](./API_RECORDS.md) | 监控面板日志检索接口（`/dashboard/api/*`） |
| [API_ANALYSIS.md](./API_ANALYSIS.md) | 日志聚合分析接口（`/dashboard/api/analysis*`） |
| [DATABASE_SCHEMA.md](./DATABASE_SCHEMA.md) | Turso v8 审计库：表结构、单列 ngram FTS、月度轮转与归档分片 |
| [AUDIT_EXPORT.md](./AUDIT_EXPORT.md) | 审计数据导出接口（`/dashboard/api/records/export`）：SFT 语料流式导出规范 |
| [WRITE_BATCHING.md](./WRITE_BATCHING.md) | 审计写入批量化、吞吐数据、FTS 截断与维护参数 |
| [HIGH_AVAILABILITY.md](./HIGH_AVAILABILITY.md) | 高可用部署（冷备）：keepalived notify 起停 + Kubernetes Pod |
| [HIGH_AVAILABILITY_ALWAYS_ON.md](./HIGH_AVAILABILITY_ALWAYS_ON.md) | 高可用部署（常驻热备）：三副本 + VIP 跟随审计库写者（DaemonSet & 权重脚本） |

## 约定

- 面板查询接口返回 JSON，**只读**（轻量指标接口为 POST，其余为 GET）：不写数据库、不产生 metrics、不写访问日志。
- 这些接口自身不参与网关转发，可安全频繁轮询。
- 网关默认**无认证**，暴露在网络上等于泄露审计数据（含完整明文 API Key），
  部署时务必为 `/dashboard` 增加认证或限制来源。

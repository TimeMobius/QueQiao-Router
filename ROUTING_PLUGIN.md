# 可执行路由插件

使用配置文件选择已编入网关的可信 Rust 策略。默认配置不变。

```yaml
load_balancing:
  strategy: plugin
  plugin:
    name: fewest_active
```

fewest_active 是一个可独立使用的示例。在 CacheWeave 通过候选过滤并完成排序后，示例选出与首选同优先级且活动请求数最少的候选。并列保留原顺序。当前没有活动计数时保留原首选。移动首选发生在容量预留和历史写入前，其他候选的相对顺序保持不变。最终请求仍受熔断、重试和模型回退约束。

## 接口

- src/client/plugin/mod.rs 定义 Policy 和 Selection。choose 同步返回原 clients 下标或 None。跨优先级、已过滤或越界的选择一律忽略。少于两个可选项时不调用。过滤沿用网关原有的全候选放行规则。
- 在 src/client/plugin/registry.rs 中按名称返回 Arc<dyn Policy>。未知名称在配置载入时报错。Settings 只序列化身份，重新加载时重建插件。不要在同步选路中访问网络或读取文件。
- 可选 observer 产生按尝试生效的反馈回调。Chat 派发传入实际后端、请求体、请求头。非流式和流式通过 feedback::Completion 提交用量，未完成的令牌释放时由实现的 Drop 清理状态。
- 仅受信任的本地代码可以注册。插件与网关同进程，能读到 ClientConfig 及部分请求的原始头部和正文，不可记录凭据或用户内容。没有动态下载、外部脚本执行或进程隔离。调用者不能假定所有入口都有请求上下文。

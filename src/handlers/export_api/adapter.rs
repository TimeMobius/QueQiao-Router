//! 三族对话接口 → 统一 `messages` 格式的归一化。
//!
//! 输出形态固定为 OpenAI chat 的 `messages`（三种接口的超集），
//! 见 `docs/design/audit-export.md` §4.1。所有归一步骤都是纯函数，便于 golden 测试。
//!
//! 原则：
//! - 未知 block **不静默丢弃**，一律记入 `warnings`；
//! - `reasoning` / `thinking` 独立成 `reasoning_content`，绝不并入 `content`；
//! - 工具参数统一为 JSON **字符串**（anthropic 的 `tool_use.input` 是对象）。

use serde_json::{json, Map, Value};

/// 归一化结果。
#[derive(Debug, Default)]
pub(crate) struct Adapted {
    pub messages: Vec<Value>,
    pub warnings: Vec<String>,
    /// 原始上下文消息数（截断前）。
    pub ctx_messages: usize,
}

impl Adapted {
    fn warn(&mut self, w: impl Into<String>) {
        let w = w.into();
        if !self.warnings.iter().any(|x| x == &w) {
            self.warnings.push(w);
        }
    }
}

/// 无法产出一条合法样本的原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Skip {
    /// 请求/响应不是合法 JSON，或缺少必需结构。
    Unparsable,
    /// 没有任何可训练的 assistant 文本，且没有 tool_calls。
    Empty,
    /// 只有 tool_calls、没有自然语言目标。
    ToolOnly,
    /// `finish_reason=length`，输出被 max_tokens 截断。
    Truncated,
    /// 命中重复的 prompt 指纹。
    Duplicate,
    /// 上下文超预算且策略为 drop。
    TooLong,
    /// 没有 payload 正文（`raw_data=false` 或历史缺口）。
    NoPayload,
    /// `finish_reason` 不在允许集合内。
    FinishReason,
    /// `completion_tokens` 低于下限。
    TooShort,
    /// `completion_tokens` 高于上限。
    TooLongOutput,
}

impl Skip {
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Skip::Unparsable => "unparsable_payload",
            Skip::Empty => "empty_reply",
            Skip::ToolOnly => "tool_only_reply",
            Skip::Truncated => "truncated_by_max_tokens",
            Skip::Duplicate => "duplicate_prompt",
            Skip::TooLong => "context_too_long",
            Skip::NoPayload => "no_payload",
            Skip::FinishReason => "finish_reason_filtered",
            Skip::TooShort => "too_short",
            Skip::TooLongOutput => "too_long_output",
        }
    }
}

/// 按 `Type` 分派到对应适配器。
pub(crate) fn adapt(kind: &str, request: &Value, response: &Value) -> Result<Adapted, Skip> {
    match kind {
        "chat.completions" => chat(request, response),
        "anthropic.messages" => anthropic(request, response),
        "responses" => responses(request, response),
        "text_completion" => completion(request, response),
        _ => Err(Skip::Unparsable),
    }
}

// ---------------------------------------------------------------- chat.completions

fn chat(request: &Value, response: &Value) -> Result<Adapted, Skip> {
    let mut out = Adapted::default();
    let mut messages = request
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if messages.is_empty() {
        return Err(Skip::Unparsable);
    }

    let choice = response
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|c| c.first())
        .ok_or(Skip::Unparsable)?;
    let raw = choice
        .get("message")
        .cloned()
        .unwrap_or_else(|| json!({ "role": "assistant" }));
    let assistant = normalize_chat_assistant(&raw, &mut out);

    out.ctx_messages = messages.len();
    messages.extend(tool_defs(request));
    messages.push(assistant);
    out.messages = messages;
    Ok(out)
}

/// 规范 assistant 消息：`reasoning` → `reasoning_content`，丢弃未知键。
fn normalize_chat_assistant(raw: &Value, out: &mut Adapted) -> Value {
    let content = raw.get("content").cloned().unwrap_or(Value::Null);
    let mut msg = Map::new();
    msg.insert("role".into(), json!("assistant"));
    msg.insert("content".into(), content);
    if let Some(tc) = raw.get("tool_calls").and_then(Value::as_array) {
        if !tc.is_empty() {
            msg.insert("tool_calls".into(), Value::Array(tc.clone()));
        }
    }
    let reasoning = raw
        .get("reasoning_content")
        .or_else(|| raw.get("reasoning"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    if let Some(r) = reasoning {
        msg.insert("reasoning_content".into(), json!(r));
        if raw.get("reasoning").is_some() && raw.get("reasoning_content").is_none() {
            out.warn("reasoning_mapped_to_reasoning_content");
        }
    }
    Value::Object(msg)
}

fn tool_defs(request: &Value) -> Vec<Value> {
    // tools 由调用方提到行顶层，这里只保证 messages 里不含它。
    let _ = request;
    Vec::new()
}

// ---------------------------------------------------------------- anthropic.messages

fn anthropic(request: &Value, response: &Value) -> Result<Adapted, Skip> {
    let mut out = Adapted::default();
    let mut messages: Vec<Value> = Vec::new();

    if let Some(system) = request.get("system") {
        let text = blocks_to_text(system);
        if !text.is_empty() {
            messages.push(json!({"role": "system", "content": text}));
        }
    }

    let src = request
        .get("messages")
        .and_then(Value::as_array)
        .ok_or(Skip::Unparsable)?;
    if src.is_empty() {
        return Err(Skip::Unparsable);
    }
    out.ctx_messages = src.len();
    for m in src {
        convert_anthropic_message(m, &mut messages, &mut out);
    }

    let blocks = response
        .get("content")
        .and_then(Value::as_array)
        .ok_or(Skip::Unparsable)?;
    let assistant = anthropic_assistant(blocks, &mut out, response);
    messages.push(assistant);

    out.messages = messages;
    Ok(out)
}

fn anthropic_assistant(blocks: &[Value], out: &mut Adapted, response: &Value) -> Value {
    let mut texts: Vec<String> = Vec::new();
    let mut tool_calls: Vec<Value> = Vec::new();
    let mut reasoning: Option<String> = None;

    for b in blocks {
        match b.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(t) = b.get("text").and_then(Value::as_str) {
                    if !t.is_empty() {
                        texts.push(t.to_string());
                    }
                }
            }
            Some("thinking") => {
                if let Some(t) = b.get("thinking").and_then(Value::as_str) {
                    reasoning = Some(t.to_string());
                    out.warn("thinking_mapped_to_reasoning_content");
                }
            }
            Some("tool_use") => tool_calls.push(json!({
                "id": b.get("id").cloned().unwrap_or(Value::Null),
                "type": "function",
                "function": {
                    "name": b.get("name").cloned().unwrap_or(Value::Null),
                    // anthropic 的 input 是对象；OpenAI 侧要求字符串
                    "arguments": b.get("input").map(|v| v.to_string()).unwrap_or_else(|| "{}".into()),
                }
            })),
            other => out.warn(format!("unknown_block_dropped:{}", other.unwrap_or("?"))),
        }
    }
    // tool_use.input 由对象转字符串这件事本身就值得在元信息里留痕
    if !tool_calls.is_empty() {
        out.warn("tool_use_input_object_to_arguments_string");
    }

    let content = if texts.is_empty() {
        Value::Null
    } else {
        json!(texts.join(""))
    };
    let mut msg = Map::new();
    msg.insert("role".into(), json!("assistant"));
    msg.insert("content".into(), content);
    if !tool_calls.is_empty() {
        msg.insert("tool_calls".into(), Value::Array(tool_calls));
    }
    if let Some(r) = reasoning {
        msg.insert("reasoning_content".into(), json!(r));
    }
    let stop = response
        .get("stop_reason")
        .and_then(Value::as_str)
        .unwrap_or("");
    if !stop.is_empty() {
        msg.insert("x_stop_reason".into(), json!(stop));
    }
    Value::Object(msg)
}

fn convert_anthropic_message(m: &Value, out: &mut Vec<Value>, adapted: &mut Adapted) {
    let role = m.get("role").and_then(Value::as_str).unwrap_or("user");
    let Some(content) = m.get("content") else {
        return;
    };
    if let Some(text) = content.as_str() {
        out.push(json!({"role": role, "content": text}));
        return;
    }
    let Some(blocks) = content.as_array() else {
        return;
    };

    let mut texts: Vec<String> = Vec::new();
    let mut tool_calls: Vec<Value> = Vec::new();
    for b in blocks {
        match b.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(t) = b.get("text").and_then(Value::as_str) {
                    texts.push(t.to_string());
                }
            }
            Some("image") => out_warning_image(adapted),
            Some("tool_use") => tool_calls.push(json!({
                "id": b.get("id").cloned().unwrap_or(Value::Null),
                "type": "function",
                "function": {
                    "name": b.get("name").cloned().unwrap_or(Value::Null),
                    "arguments": b.get("input").map(|v| v.to_string()).unwrap_or_else(|| "{}".into()),
                }
            })),
            Some("tool_result") => {
                let call_id = b.get("tool_use_id").cloned().unwrap_or(Value::Null);
                let text = blocks_to_text(b.get("content").unwrap_or(&Value::Null));
                out.push(json!({"role": "tool", "tool_call_id": call_id, "content": text}));
            }
            other => adapted.warn(format!("unknown_block_dropped:{}", other.unwrap_or("?"))),
        }
    }
    if !texts.is_empty() || !tool_calls.is_empty() {
        let mut msg = Map::new();
        msg.insert("role".into(), json!(role));
        msg.insert(
            "content".into(),
            if texts.is_empty() {
                Value::Null
            } else {
                json!(texts.join(""))
            },
        );
        if !tool_calls.is_empty() {
            msg.insert("tool_calls".into(), Value::Array(tool_calls));
        }
        out.push(Value::Object(msg));
    }
}

fn out_warning_image(adapted: &mut Adapted) {
    adapted.warn("images_dropped");
}

fn blocks_to_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Array(items) => items
            .iter()
            .filter_map(|b| {
                b.get("text")
                    .or_else(|| b.get("content"))
                    .and_then(Value::as_str)
            })
            .collect::<Vec<_>>()
            .join(""),
        Value::Object(o) => o
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        _ => String::new(),
    }
}

// ---------------------------------------------------------------- responses

fn responses(request: &Value, response: &Value) -> Result<Adapted, Skip> {
    let mut out = Adapted::default();
    let mut messages: Vec<Value> = Vec::new();

    if let Some(instr) = request.get("instructions").and_then(Value::as_str) {
        if !instr.is_empty() {
            messages.push(json!({"role": "system", "content": instr}));
        }
    }

    match request.get("input") {
        Some(Value::String(s)) => {
            out.ctx_messages = 1;
            messages.push(json!({"role": "user", "content": s}));
        }
        Some(Value::Array(items)) => {
            out.ctx_messages = items.len();
            for item in items {
                convert_responses_input(item, &mut messages, &mut out);
            }
        }
        _ => return Err(Skip::Unparsable),
    }
    if messages.is_empty() {
        return Err(Skip::Unparsable);
    }

    let output = response
        .get("output")
        .and_then(Value::as_array)
        .ok_or(Skip::Unparsable)?;
    let assistant = responses_assistant(output, &mut out);
    let has_content = assistant
        .get("content")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty());
    let has_tools = assistant
        .get("tool_calls")
        .and_then(Value::as_array)
        .is_some_and(|a| !a.is_empty());
    if !has_content && !has_tools {
        return Err(Skip::Empty);
    }
    if !has_content && has_tools {
        // 仍然保留（工具轮次），但标记出来供上层策略决定
        out.warn("tool_only_reply");
    }
    messages.push(assistant);
    out.messages = messages;
    Ok(out)
}

fn convert_responses_input(item: &Value, out: &mut Vec<Value>, adapted: &mut Adapted) {
    let typ = item.get("type").and_then(Value::as_str).unwrap_or("");
    match typ {
        "function_call_output" => {
            out.push(json!({
                "role": "tool",
                "tool_call_id": item.get("call_id").cloned().unwrap_or(Value::Null),
                "content": item.get("output").cloned().unwrap_or(Value::Null),
            }));
            return;
        }
        "function_call" => {
            out.push(json!({
                "role": "assistant",
                "content": Value::Null,
                "tool_calls": [{
                    "id": item.get("call_id").cloned().unwrap_or(Value::Null),
                    "type": "function",
                    "function": {
                        "name": item.get("name").cloned().unwrap_or(Value::Null),
                        "arguments": item.get("arguments").cloned().unwrap_or_else(|| json!("{}")),
                    }
                }],
            }));
            return;
        }
        _ => {}
    }
    let role = item.get("role").and_then(Value::as_str).unwrap_or("user");
    let Some(content) = item.get("content") else {
        return;
    };
    out.push(json!({"role": role, "content": normalize_responses_parts(content, adapted)}));
}

fn normalize_responses_parts(content: &Value, adapted: &mut Adapted) -> Value {
    let Some(parts) = content.as_array() else {
        return content.clone();
    };
    let mut out: Vec<Value> = Vec::new();
    for p in parts {
        match p.get("type").and_then(Value::as_str) {
            Some("input_text") | Some("output_text") | Some("text") => {
                out.push(
                    json!({"type": "text", "text": p.get("text").cloned().unwrap_or(Value::Null)}),
                );
            }
            Some("input_image") => adapted.warn("images_dropped"),
            other => adapted.warn(format!("unknown_block_dropped:{}", other.unwrap_or("?"))),
        }
    }
    if out.len() == 1 && out[0]["type"] == "text" {
        return out[0]["text"].clone();
    }
    Value::Array(out)
}

fn responses_assistant(output: &[Value], out: &mut Adapted) -> Value {
    let mut texts: Vec<String> = Vec::new();
    let mut tool_calls: Vec<Value> = Vec::new();
    let mut has_encrypted = false;

    for item in output {
        match item.get("type").and_then(Value::as_str) {
            Some("message") => {
                if let Some(parts) = item.get("content").and_then(Value::as_array) {
                    for c in parts {
                        if c.get("type").and_then(Value::as_str) == Some("output_text") {
                            if let Some(t) = c.get("text").and_then(Value::as_str) {
                                if !t.is_empty() {
                                    texts.push(t.to_string());
                                }
                            }
                        }
                    }
                }
                if item.get("encrypted_content").is_some() {
                    has_encrypted = true;
                }
            }
            Some("function_call") => tool_calls.push(json!({
                "id": item.get("call_id").cloned().unwrap_or(Value::Null),
                "type": "function",
                "function": {
                    "name": item.get("name").cloned().unwrap_or(Value::Null),
                    "arguments": item.get("arguments").cloned().unwrap_or_else(|| json!("{}")),
                }
            })),
            Some("reasoning") => {
                if item.get("encrypted_content").is_some() {
                    has_encrypted = true;
                }
            }
            other => out.warn(format!("unknown_block_dropped:{}", other.unwrap_or("?"))),
        }
    }
    if has_encrypted {
        out.warn("encrypted_content_dropped");
    }

    let mut msg = Map::new();
    msg.insert("role".into(), json!("assistant"));
    msg.insert(
        "content".into(),
        if texts.is_empty() {
            Value::Null
        } else {
            json!(texts.join(""))
        },
    );
    if !tool_calls.is_empty() {
        msg.insert("tool_calls".into(), Value::Array(tool_calls));
    }
    Value::Object(msg)
}

// ---------------------------------------------------------------- text_completion

fn completion(request: &Value, response: &Value) -> Result<Adapted, Skip> {
    let prompt = request
        .get("prompt")
        .and_then(Value::as_str)
        .ok_or(Skip::Unparsable)?;
    let choice = response
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|c| c.first())
        .ok_or(Skip::Unparsable)?;
    let raw = choice
        .get("text")
        .and_then(Value::as_str)
        .ok_or(Skip::Unparsable)?;

    let mut out = Adapted::default();
    // echo=true 时 text 里已经包含 prompt 本身，必须裁掉否则 prompt 重复两遍
    let completion = if request
        .get("echo")
        .and_then(Value::as_bool)
        .unwrap_or(false)
    {
        raw.strip_prefix(prompt).unwrap_or(raw)
    } else {
        raw
    };
    if completion.trim().is_empty() {
        return Err(Skip::Empty);
    }
    out.ctx_messages = 1;
    out.messages = vec![
        json!({"role": "user", "content": prompt}),
        json!({"role": "assistant", "content": completion}),
    ];
    Ok(out)
}

// ---------------------------------------------------------------- 通用后处理

/// 去掉图片 part（策略 `images=drop`），返回被移除的数量。
pub(crate) fn strip_images(messages: &mut [Value]) -> usize {
    let mut removed = 0;
    for m in messages.iter_mut() {
        // 先在 content 数组上原地过滤，借用结束再回写对象字段
        let replacement: Option<Value> = {
            let Some(obj) = m.as_object_mut() else {
                continue;
            };
            let Some(Value::Array(parts)) = obj.get_mut("content") else {
                continue;
            };
            let before = parts.len();
            parts.retain(|p| p.get("type").and_then(Value::as_str) != Some("image_url"));
            removed += before - parts.len();
            if parts.is_empty() {
                Some(Value::Null)
            } else if parts.len() == 1
                && parts[0].get("type").and_then(Value::as_str) == Some("text")
            {
                Some(parts[0].get("text").cloned().unwrap_or(Value::Null))
            } else {
                None
            }
        };
        if let (Some(rep), Some(obj)) = (replacement, m.as_object_mut()) {
            obj.insert("content".into(), rep);
        }
    }
    removed
}

/// 粗估消息体积（字符数 / 3 ≈ token），用于上下文预算与截断。
pub(crate) fn estimate_tokens(messages: &[Value]) -> i64 {
    let chars: usize = messages
        .iter()
        .map(|m| {
            m.get("content")
                .map(|c| match c {
                    Value::String(s) => s.chars().count(),
                    other => other.to_string().chars().count(),
                })
                .unwrap_or(0)
        })
        .sum();
    i64::try_from(chars / 3).unwrap_or(i64::MAX)
}

/// 保留 system + 最后若干轮，使估算 token 落在预算内。
/// 返回实际保留的消息数。
pub(crate) fn keep_last_turns(messages: Vec<Value>, budget_tokens: i64) -> (Vec<Value>, usize) {
    if budget_tokens <= 0 || estimate_tokens(&messages) <= budget_tokens {
        let n = messages.len();
        return (messages, n);
    }
    let mut head: Vec<Value> = messages
        .iter()
        .take_while(|m| m.get("role").and_then(Value::as_str) == Some("system"))
        .cloned()
        .collect();
    let tail: Vec<Value> = messages[head.len()..].to_vec();
    let mut kept: Vec<Value> = Vec::new();
    let mut total = estimate_tokens(&head);
    // 从尾部往前收，保证最后一条 assistant（目标）一定保留
    for m in tail.into_iter().rev() {
        let t = estimate_tokens(std::slice::from_ref(&m));
        if total + t > budget_tokens && !kept.is_empty() {
            break;
        }
        total += t;
        kept.push(m);
    }
    kept.reverse();
    // 保留段必须以 user 打头，否则语义不完整
    while kept
        .first()
        .map(|m| m.get("role").and_then(Value::as_str) != Some("user"))
        .unwrap_or(false)
        && kept.len() > 1
    {
        kept.remove(0);
    }
    head.extend(kept);
    let n = head.len();
    (head, n)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kinds(messages: &[Value]) -> Vec<(String, String)> {
        messages
            .iter()
            .map(|m| {
                (
                    m.get("role")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    m.get("content")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                )
            })
            .collect()
    }

    #[test]
    fn chat_maps_reasoning_and_tool_calls() {
        let req = json!({"messages": [{"role": "user", "content": "hi"}]});
        let resp = json!({"choices": [{"message": {
            "role": "assistant",
            "content": "ok",
            "reasoning": "think",
            "tool_calls": [{"id": "c1", "type": "function",
                            "function": {"name": "f", "arguments": "{}"}}]
        }}]});
        let a = adapt("chat.completions", &req, &resp).unwrap();
        assert_eq!(a.messages.len(), 2);
        assert_eq!(a.messages[1]["reasoning_content"], json!("think"));
        assert_eq!(a.messages[1]["tool_calls"][0]["id"], json!("c1"));
        assert!(a
            .warnings
            .contains(&"reasoning_mapped_to_reasoning_content".to_string()));
        // 绝不把 reasoning 混进 content
        assert_eq!(a.messages[1]["content"], json!("ok"));
    }

    #[test]
    fn anthropic_maps_tool_use_input_to_arguments_string() {
        let req = json!({
            "system": "sys",
            "messages": [{"role": "user", "content": [{"type": "text", "text": "read it"}]}]
        });
        let resp = json!({"content": [{"type": "tool_use", "id": "t1", "name": "read_file",
                                       "input": {"path": "Cargo.toml"}}],
                          "stop_reason": "tool_use"});
        let a = adapt("anthropic.messages", &req, &resp).unwrap();
        assert_eq!(a.messages[0], json!({"role": "system", "content": "sys"}));
        assert_eq!(a.messages[1]["role"], json!("user"));
        let assistant = a.messages.last().expect("assistant message");
        assert_eq!(assistant["role"], json!("assistant"));
        let args = assistant["tool_calls"][0]["function"]["arguments"]
            .as_str()
            .unwrap();
        // 必须是字符串，且可再解析回对象
        let parsed: Value = serde_json::from_str(args).unwrap();
        assert_eq!(parsed["path"], json!("Cargo.toml"));
        assert_eq!(assistant["content"], Value::Null);
    }

    #[test]
    fn anthropic_tool_result_becomes_tool_message() {
        let req = json!({"messages": [
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t1", "content": "file body"}
            ]}
        ]});
        let resp = json!({"content": [{"type": "text", "text": "done"}]});
        let a = adapt("anthropic.messages", &req, &resp).unwrap();
        assert_eq!(a.messages[0]["role"], json!("tool"));
        assert_eq!(a.messages[0]["tool_call_id"], json!("t1"));
        assert_eq!(a.messages[0]["content"], json!("file body"));
        assert_eq!(a.messages[1]["role"], json!("assistant"));
    }

    #[test]
    fn responses_handles_string_and_array_input() {
        let resp = json!({"output": [{"type": "message",
            "content": [{"type": "output_text", "text": "hello"}]}]});
        let a = adapt("responses", &json!({"input": "hi"}), &resp).unwrap();
        assert_eq!(a.messages[0]["role"], json!("user"));
        assert_eq!(a.messages[1]["content"], json!("hello"));

        let a2 = adapt(
            "responses",
            &json!({"instructions": "be nice", "input": [
                {"role": "user", "content": [{"type": "input_text", "text": "hi"}]}
            ]}),
            &resp,
        )
        .unwrap();
        assert_eq!(
            a2.messages[0],
            json!({"role": "system", "content": "be nice"})
        );
        assert_eq!(a2.messages[1]["content"], json!("hi"));
    }

    #[test]
    fn responses_function_call_output_becomes_tool_message() {
        let req = json!({"input": [
            {"role": "user", "content": "q"},
            {"type": "function_call_output", "call_id": "c9", "output": "42"}
        ]});
        let resp = json!({"output": [
            {"type": "function_call", "call_id": "c10", "name": "get", "arguments": "{}"}
        ]});
        let a = adapt("responses", &req, &resp).unwrap();
        assert_eq!(
            a.messages[1],
            json!({"role": "tool", "tool_call_id": "c9", "content": "42"})
        );
        assert_eq!(a.messages[2]["tool_calls"][0]["id"], json!("c10"));
    }

    #[test]
    fn responses_encrypted_content_is_dropped_with_warning() {
        // 有明文 + 密文推理项：成功，且密文被丢弃并留痕
        let resp = json!({"output": [
            {"type": "reasoning", "encrypted_content": "gAAAA"},
            {"type": "message", "content": [{"type": "output_text", "text": "hello"}]}
        ]});
        let a = adapt("responses", &json!({"input": "hi"}), &resp).unwrap();
        assert_eq!(a.messages.last().unwrap()["content"], json!("hello"));
        assert!(a
            .warnings
            .contains(&"encrypted_content_dropped".to_string()));
    }

    #[test]
    fn responses_without_plaintext_output_is_empty() {
        // 只有密文推理、没有明文也没有工具 → 无法训练，应判 Empty
        let resp = json!({"output": [{"type": "reasoning", "encrypted_content": "gAAAA"}]});
        assert_eq!(
            adapt("responses", &json!({"input": "hi"}), &resp).unwrap_err(),
            Skip::Empty
        );
    }

    #[test]
    fn completion_strips_prompt_when_echo() {
        let req = json!({"prompt": "ABC", "echo": true});
        let resp = json!({"choices": [{"text": "ABCDEF"}]});
        let a = adapt("text_completion", &req, &resp).unwrap();
        assert_eq!(a.messages[0]["content"], json!("ABC"));
        assert_eq!(
            a.messages[1]["content"],
            json!("DEF"),
            "echo=true 必须裁掉 prompt 前缀"
        );
    }

    #[test]
    fn strip_images_removes_parts_and_flattens_single_text() {
        let mut messages = vec![json!({"role": "user", "content": [
            {"type": "text", "text": "look"},
            {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAA"}}
        ]})];
        let removed = strip_images(&mut messages);
        assert_eq!(removed, 1);
        assert_eq!(messages[0]["content"], json!("look"));
    }

    #[test]
    fn keep_last_turns_respects_budget_and_keeps_assistant() {
        let messages = vec![
            json!({"role": "system", "content": "sys"}),
            json!({"role": "user", "content": "x".repeat(300)}),
            json!({"role": "assistant", "content": "y".repeat(300)}),
            json!({"role": "user", "content": "final question"}),
            json!({"role": "assistant", "content": "final answer"}),
        ];
        let (kept, n) = keep_last_turns(messages, 50);
        assert!(n >= 2);
        assert_eq!(kept[0]["role"], json!("system"));
        assert_eq!(kept.last().unwrap()["content"], json!("final answer"));
        assert_eq!(kept[1]["role"], json!("user"), "保留段必须以 user 打头");
    }

    #[test]
    fn unknown_type_is_unparsable() {
        assert_eq!(
            adapt("embeddings", &json!({}), &json!({})).unwrap_err(),
            Skip::Unparsable
        );
    }

    #[test]
    fn chat_missing_choices_is_unparsable() {
        assert_eq!(
            adapt(
                "chat.completions",
                &json!({"messages": [{"role": "user", "content": "hi"}]}),
                &json!({})
            )
            .unwrap_err(),
            Skip::Unparsable
        );
        let _ = kinds(&[]);
    }
}

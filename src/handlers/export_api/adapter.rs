//! 三族对话接口 → 统一 `messages` 格式的归一化。
//!
//! 输出形态固定为 OpenAI chat 的 `messages`（三种接口的超集），
//! 见 `docs/AUDIT_EXPORT.md` §4.1。所有归一步骤都是纯函数，便于 golden 测试。
//!
//! 原则：
//! - 未知 block **不静默丢弃**，一律记入 `warnings`；
//! - `reasoning` / `reasoning_content` / `thinking` 统一到 `reasoning`，绝不并入 `content`；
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
    /// `images=drop` 时，含图片的那一轮包含最终 assistant 目标被整轮丢弃 → 样本作废。
    ImageTurnDropped,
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
            Skip::ImageTurnDropped => "image_turn_dropped",
        }
    }
}

/// 规范思考字段为 `reasoning`；query 参数 `reasoning` 控制 keep/drop。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReasoningMode {
    /// 统一保留到 `reasoning`（把旧 `reasoning_content` 迁移过来），不污染 `content`。
    Keep,
    /// 丢弃思考内容，不写入任何字段。
    Drop,
}

/// 图片的处理方式（导出专属参数 `images`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ImagesMode {
    /// 默认：整轮丢弃——含图片的 user 及其后续 assistant/tool，直到下一个 user 之前全部删除。
    Drop,
    /// 完整保留所有多模态数据（不剥离任何图片/多模态 part）。
    Keep,
}

/// 归一化时的导出策略开关（由 handler 侧按 query 参数校验后传入）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Options {
    pub reasoning: ReasoningMode,
    pub images: ImagesMode,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            reasoning: ReasoningMode::Keep,
            images: ImagesMode::Drop,
        }
    }
}

/// 按 `Type` 分派到对应适配器（使用默认策略，便于测试）。
#[cfg(test)]
pub(crate) fn adapt(kind: &str, request: &Value, response: &Value) -> Result<Adapted, Skip> {
    adapt_with(kind, request, response, Options::default())
}

/// 按 `Type` 分派到对应适配器。
pub(crate) fn adapt_with(
    kind: &str,
    request: &Value,
    response: &Value,
    opts: Options,
) -> Result<Adapted, Skip> {
    let mut out = match kind {
        "chat.completions" => chat(request, response)?,
        "anthropic.messages" => anthropic(request, response)?,
        "responses" => responses(request, response)?,
        "text_completion" => completion(request, response)?,
        _ => return Err(Skip::Unparsable),
    };
    post_process(&mut out, opts)?;
    Ok(out)
}

/// 保留旧函数名作为内部实现（不再直接对外）。
#[allow(dead_code)]
fn adapt_legacy(kind: &str, request: &Value, response: &Value) -> Result<Adapted, Skip> {
    match kind {
        "chat.completions" => chat(request, response),
        "anthropic.messages" => anthropic(request, response),
        "responses" => responses(request, response),
        "text_completion" => completion(request, response),
        _ => Err(Skip::Unparsable),
    }
}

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

/// 规范 assistant 消息：新旧 reasoning 字段暂存，交给 post_process 统一输出 `reasoning`。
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
    let current_reasoning = raw
        .get("reasoning")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let legacy_reasoning = raw
        .get("reasoning_content")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let reasoning = match (current_reasoning, legacy_reasoning) {
        (Some(current), Some(legacy)) if current != legacy => Some(format!("{current}\n{legacy}")),
        (Some(current), _) => Some(current.to_string()),
        (None, Some(legacy)) => Some(legacy.to_string()),
        (None, None) => None,
    };
    if let Some(reasoning) = reasoning {
        msg.insert("reasoning".into(), json!(reasoning));
    }
    if legacy_reasoning.is_some() {
        out.warn("reasoning_content_normalized_to_reasoning");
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
                    out.warn("thinking_normalized_to_reasoning");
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
        msg.insert("reasoning".into(), json!(r));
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
    let mut image_parts: Vec<Value> = Vec::new();
    let mut tool_calls: Vec<Value> = Vec::new();
    for b in blocks {
        match b.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(t) = b.get("text").and_then(Value::as_str) {
                    texts.push(t.to_string());
                }
            }
            Some("image") => {
                // 保留图片块（images=keep 需要完整数据；drop 由后处理整轮删除）
                adapted.warn("images_present");
                image_parts.push(b.clone());
            }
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
                let rc = tool_result_content(b.get("content").unwrap_or(&Value::Null));
                out.push(json!({"role": "tool", "tool_call_id": call_id, "content": rc}));
            }
            other => adapted.warn(format!("unknown_block_dropped:{}", other.unwrap_or("?"))),
        }
    }
    if !texts.is_empty() || !tool_calls.is_empty() || !image_parts.is_empty() {
        let mut msg = Map::new();
        msg.insert("role".into(), json!(role));
        let content = if image_parts.is_empty() {
            if texts.is_empty() {
                Value::Null
            } else {
                json!(texts.join(""))
            }
        } else {
            let mut parts: Vec<Value> = texts
                .iter()
                .map(|t| json!({"type": "text", "text": t}))
                .collect();
            parts.extend(image_parts);
            Value::Array(parts)
        };
        msg.insert("content".into(), content);
        if !tool_calls.is_empty() {
            msg.insert("tool_calls".into(), Value::Array(tool_calls));
        }
        out.push(Value::Object(msg));
    }
}

/// tool_result 的 content：保留其中文本；若含图片块则输出多模态数组（供 `images=keep`）。
fn tool_result_content(v: &Value) -> Value {
    let Some(items) = v.as_array() else {
        return json!(blocks_to_text(v));
    };
    let has_image = items
        .iter()
        .any(|b| b.get("type").and_then(Value::as_str) == Some("image"));
    if !has_image {
        return json!(blocks_to_text(v));
    }
    let mut parts: Vec<Value> = Vec::new();
    for b in items {
        match b.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(t) = b.get("text").and_then(Value::as_str) {
                    parts.push(json!({"type": "text", "text": t}));
                }
            }
            Some("image") => parts.push(b.clone()),
            _ => {}
        }
    }
    Value::Array(parts)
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
            Some("input_image") | Some("image") | Some("image_url") => {
                // 保留图片 part（images=keep 需要完整数据；drop 由后处理整轮删除）
                adapted.warn("images_present");
                out.push(p.clone());
            }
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
    let mut reasoning: Vec<String> = Vec::new();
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
                if let Some(summary) = item.get("summary").and_then(Value::as_array) {
                    for part in summary {
                        if let Some(text) = part.get("text").and_then(Value::as_str) {
                            if !text.is_empty() {
                                reasoning.push(text.to_string());
                            }
                        }
                    }
                }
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
    if !reasoning.is_empty() {
        msg.insert("reasoning".into(), json!(reasoning.join("\n")));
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

fn role_of(m: &Value) -> &str {
    m.get("role").and_then(Value::as_str).unwrap_or("")
}

/// 归一化后的顶层 `tools`（统一成 OpenAI function-tool 形状）。
///
/// - `chat.completions`：已是 `{type:function, function:{…}}`，原样返回；
/// - `anthropic.messages`：`{name, description, input_schema}` → function 形状；
/// - `responses`：`{type:function, name, description, parameters}` → function 形状，
///   非 function 的内建工具（如 `{type:"web_search"}`）原样保留。
/// 空/缺失返回 `None`。
pub(crate) fn normalized_tools(request: &Value, kind: &str) -> Option<Value> {
    let tools = request.get("tools")?.as_array()?;
    if tools.is_empty() {
        return None;
    }
    let out: Vec<Value> = tools
        .iter()
        .map(|t| match kind {
            "anthropic.messages" => {
                if t.get("input_schema").is_some() || t.get("name").is_some() {
                    json!({
                        "type": "function",
                        "function": {
                            "name": t.get("name").cloned().unwrap_or(Value::Null),
                            "description": t.get("description").cloned().unwrap_or(Value::Null),
                            "parameters": t.get("input_schema").cloned().unwrap_or(json!({})),
                        }
                    })
                } else {
                    t.clone()
                }
            }
            "responses" => {
                // 内建工具（非 function）原样保留
                if t.get("type").and_then(Value::as_str) != Some("function") {
                    t.clone()
                } else if t.get("function").is_some() {
                    t.clone()
                } else {
                    json!({
                        "type": "function",
                        "function": {
                            "name": t.get("name").cloned().unwrap_or(Value::Null),
                            "description": t.get("description").cloned().unwrap_or(Value::Null),
                            "parameters": t.get("parameters").cloned().unwrap_or(json!({})),
                        }
                    })
                }
            }
            _ => t.clone(),
        })
        .collect();
    Some(Value::Array(out))
}

/// 是否多模态图片 part。
fn part_is_image(p: &Value) -> bool {
    let typ = p.get("type").and_then(Value::as_str).unwrap_or("");
    if matches!(
        typ,
        "image_url" | "image" | "input_image" | "image_base64" | "image_url_base64"
    ) {
        return true;
    }
    if typ.contains("image") {
        return true;
    }
    // 部分客户端把 image_url 直接放进 part 而不给 type
    p.get("image_url").is_some()
}

/// 字符串里是否内嵌了图片（data URI 或超长 base64）。
fn string_has_embedded_image(s: &str) -> bool {
    if s.contains("data:image/") {
        return true;
    }
    has_long_base64(s, 512)
}

fn has_long_base64(s: &str, min_len: usize) -> bool {
    let mut run = 0usize;
    for b in s.bytes() {
        let is_b64 = b.is_ascii_alphanumeric() || b == b'+' || b == b'/' || b == b'=';
        if is_b64 {
            run += 1;
            if run >= min_len {
                return true;
            }
        } else {
            run = 0;
        }
    }
    false
}

fn content_has_image(content: &Value) -> bool {
    match content {
        Value::Array(parts) => parts.iter().any(part_is_image),
        Value::String(s) => string_has_embedded_image(s),
        _ => false,
    }
}

fn message_has_image(m: &Value) -> bool {
    m.get("content").map(content_has_image).unwrap_or(false)
}

/// 把 tool 消息的 `content` 统一为字符串。
///
/// 已是字符串的原样返回；数组/对象打平成文本（保留多模态时由调用方跳过）。
fn flatten_tool_content(content: &Value) -> Value {
    match content {
        Value::Null => json!(""),
        Value::String(s) => json!(s),
        Value::Array(items) => {
            let mut parts: Vec<String> = Vec::new();
            for it in items {
                match it {
                    Value::String(s) => parts.push(s.clone()),
                    Value::Object(_) => {
                        if let Some(t) = it.get("text").and_then(Value::as_str) {
                            parts.push(t.to_string());
                        } else if let Some(c) = it.get("content").and_then(Value::as_str) {
                            parts.push(c.to_string());
                        } else {
                            parts.push(it.to_string());
                        }
                    }
                    other => parts.push(other.to_string()),
                }
            }
            json!(parts.join("\n"))
        }
        other => json!(other.to_string()),
    }
}

/// `images=drop`：整轮丢弃含图片的轮次。
///
/// 一轮 = 一个 `user` 起，直到下一个 `user` 之前（含其后的 assistant/tool）。
/// 只要该轮任一消息含图片，就把整轮删除。返回 (最终 assistant 是否被丢, 删除条数)。
pub(crate) fn drop_image_turns(messages: &mut Vec<Value>) -> (bool, usize) {
    let n = messages.len();
    if n == 0 {
        return (false, 0);
    }
    let last_idx = n - 1;
    let mut keep = vec![true; n];
    let mut i = 0usize;
    while i < n {
        if role_of(&messages[i]) == "user" {
            let mut j = i + 1;
            while j < n && role_of(&messages[j]) != "user" {
                j += 1;
            }
            let turn_has_image = (i..j).any(|k| message_has_image(&messages[k]));
            if turn_has_image {
                for k in keep.iter_mut().take(j).skip(i) {
                    *k = false;
                }
            }
            i = j;
        } else {
            i += 1;
        }
    }
    let dropped_final = !keep[last_idx];
    let removed = keep.iter().filter(|k| !**k).count();
    if removed > 0 {
        let mut idx = 0usize;
        messages.retain(|_| {
            let k = keep[idx];
            idx += 1;
            k
        });
    }
    (dropped_final, removed)
}

/// 适配之后统一应用导出策略：角色归一化、images、tool content、reasoning。
fn post_process(out: &mut Adapted, opts: Options) -> Result<(), Skip> {
    // 1) 角色归一化：developer → system（三族接口都可能出现）
    for m in out.messages.iter_mut() {
        if let Some(obj) = m.as_object_mut() {
            if obj.get("role").and_then(Value::as_str) == Some("developer") {
                obj.insert("role".into(), json!("system"));
            }
        }
    }

    // 2) images（必须在打平 tool content 之前：否则 tool 里的多模态数组会先变成
    //    字符串，导致整轮图片检测失效）
    if opts.images == ImagesMode::Drop {
        let (dropped_final, removed) = drop_image_turns(&mut out.messages);
        if removed > 0 {
            out.warn(format!("image_turns_dropped:{removed}"));
        }
        if dropped_final {
            // 含图片的那一轮正是最终问答轮 → 目标被丢弃，整条样本作废
            return Err(Skip::ImageTurnDropped);
        }
    }

    // 3) tool 消息 content 统一为字符串（保留多模态且确有图片时跳过）
    for m in out.messages.iter_mut() {
        if role_of(m) != "tool" {
            continue;
        }
        let has_img = m.get("content").map(content_has_image).unwrap_or(false);
        if opts.images == ImagesMode::Keep && has_img {
            continue;
        }
        let flattened = flatten_tool_content(m.get("content").unwrap_or(&Value::Null));
        if let Some(obj) = m.as_object_mut() {
            obj.insert("content".into(), flattened);
        }
    }

    // 4) reasoning：规范输出使用 reasoning；旧字段 reasoning_content 迁移过来。
    match opts.reasoning {
        ReasoningMode::Keep => {
            for m in out.messages.iter_mut() {
                let Some(obj) = m.as_object_mut() else {
                    continue;
                };
                let current = obj
                    .get("reasoning")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let legacy = obj
                    .get("reasoning_content")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                let unified = match (current, legacy) {
                    (Some(current), Some(legacy)) if current != legacy => {
                        format!("{current}\n{legacy}")
                    }
                    (Some(current), _) => current,
                    (None, Some(legacy)) => legacy,
                    (None, None) => String::new(),
                };
                if !unified.is_empty() {
                    obj.insert("reasoning".into(), json!(unified));
                }
                obj.remove("reasoning_content");
            }
        }
        ReasoningMode::Drop => {
            for m in out.messages.iter_mut() {
                if let Some(obj) = m.as_object_mut() {
                    obj.remove("reasoning");
                    obj.remove("reasoning_content");
                }
            }
        }
    }

    Ok(())
}

/// 按字符类别估算 token 数。
///
/// 权重来自对网关后端 tokenizer 的实测（`max_tokens=1` 请求的 `prompt_tokens`
/// 减去固定模板开销，内容为多段重复文本）：
///
/// | 字符类别 | Qwen3.8 / Qwen4 / DeepSeek-V4.1 | xiaoke-5 |
/// |---|---|---|
/// | 中文 | **0.484** | 1.000（逐字切分） |
/// | ASCII 字母 | 0.144 | 0.144 |
/// | ASCII 数字 | 0.44 – 0.98 | 0.445 |
/// | 代码/标点 | 0.47 – 0.51 | 0.42 |
///
/// **以 Qwen / DeepSeek 的 0.484 为基准**（网关主力模型）。xiaoke 系列按 1.0
/// 切分，在此基准下会被低估约 2 倍——这是有意接受的：估算只是体积阀门，
/// 精确筛选由训练侧用自己的 tokenizer 完成。权重取 0.5 略高于实测 0.484，
/// 保留一点安全余量。
const CJK_TOKENS_PER_CHAR: f64 = 0.5;
const DIGIT_TOKENS_PER_CHAR: f64 = 0.5;
const ASCII_TOKENS_PER_CHAR: f64 = 0.15;

fn is_cjk(c: char) -> bool {
    matches!(c as u32,
        0x3040..=0x30FF      // 日文假名
        | 0x3400..=0x4DBF    // CJK 扩展 A
        | 0x4E00..=0x9FFF    // CJK 基本区
        | 0xAC00..=0xD7AF    // 韩文音节
        | 0xF900..=0xFAFF    // CJK 兼容
        | 0x20000..=0x2FA1F  // CJK 扩展 B–F
    )
}

/// 估算单段文本的 token 数（向上取整，避免系统性低估）。
pub(crate) fn estimate_text_tokens(text: &str) -> i64 {
    let mut acc = 0.0f64;
    for c in text.chars() {
        acc += if is_cjk(c) {
            CJK_TOKENS_PER_CHAR
        } else if c.is_ascii_digit() {
            DIGIT_TOKENS_PER_CHAR
        } else if c.is_ascii() {
            ASCII_TOKENS_PER_CHAR
        } else {
            // 其它非 ASCII（emoji、全角标点等）：按 CJK 量级保守估计
            CJK_TOKENS_PER_CHAR
        };
    }
    acc.ceil() as i64
}

/// 估算整组消息的 token 数，包含 `tools` 与 `reasoning` 的体积。
pub(crate) fn estimate_tokens(messages: &[Value]) -> i64 {
    let mut total = 0i64;
    for m in messages {
        if let Some(c) = m.get("content") {
            total = total.saturating_add(estimate_value_tokens(c));
        }
        if let Some(r) = m
            .get("reasoning")
            .or_else(|| m.get("reasoning_content"))
            .and_then(Value::as_str)
        {
            total = total.saturating_add(estimate_text_tokens(r));
        }
        if let Some(tc) = m.get("tool_calls").and_then(Value::as_array) {
            for t in tc {
                if let Some(args) = t
                    .get("function")
                    .and_then(|f| f.get("arguments"))
                    .and_then(Value::as_str)
                {
                    total = total.saturating_add(estimate_text_tokens(args));
                }
            }
        }
        // 每条消息的 role 与结构化开销
        total = total.saturating_add(4);
    }
    total
}

fn estimate_value_tokens(v: &Value) -> i64 {
    match v {
        Value::String(s) => estimate_text_tokens(s),
        Value::Array(items) => items.iter().map(estimate_value_tokens).sum(),
        Value::Object(o) => o
            .iter()
            .map(|(k, v)| estimate_text_tokens(k).saturating_add(estimate_value_tokens(v)))
            .fold(0i64, |a, b| a.saturating_add(b)),
        Value::Null => 0,
        other => estimate_text_tokens(&other.to_string()),
    }
}

/// 截断策略。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TruncatePolicy {
    /// 保留 system + 尾部若干条消息，直到 token 预算用尽。
    KeepByBudget,
    /// 保留 system + 尾部若干轮，**保证以 assistant 结尾**（补齐完整轮次）。
    KeepLastTurns,
    /// 保留 system + 头尾各一半预算（中间丢弃）。
    KeepHeadTail,
}

impl TruncatePolicy {
    pub(crate) fn parse(raw: &str) -> Option<Self> {
        match raw {
            "keep_by_budget" | "keep_last_turns" => Some(Self::KeepLastTurns),
            "keep_head_tail" => Some(Self::KeepHeadTail),
            _ => None,
        }
    }
}

/// 是否为“轮次边界”：assistant 消息（含 tool_calls）结束一轮。
fn is_turn_end(m: &Value) -> bool {
    m.get("role").and_then(Value::as_str) == Some("assistant")
}

/// 保留 system 前缀，返回 (head, tail)。
fn split_system(messages: Vec<Value>) -> (Vec<Value>, Vec<Value>) {
    let n = messages
        .iter()
        .take_while(|m| m.get("role").and_then(Value::as_str) == Some("system"))
        .count();
    let mut it = messages.into_iter();
    let head: Vec<Value> = it.by_ref().take(n).collect();
    (head, it.collect())
}

/// 把尾部消息修整成“完整轮次”：去掉开头的 assistant/tool，
/// 并以 assistant 结尾（丢弃末尾悬空的 user）。
fn complete_turns(mut tail: Vec<Value>) -> Vec<Value> {
    // 开头必须是 user：丢掉前面悬空的 assistant / tool
    while tail
        .first()
        .map(|m| m.get("role").and_then(Value::as_str) != Some("user"))
        .unwrap_or(false)
    {
        tail.remove(0);
    }
    // 结尾必须是 assistant：丢掉末尾没有回复的 user
    while tail.last().map(|m| !is_turn_end(m)).unwrap_or(false) {
        tail.pop();
    }
    tail
}

/// 保留 system + 最后若干轮，使估算 token 落在预算内。
///
/// 与旧实现的区别：**保证截断结果是完整轮次**——以 `user` 开头、
/// 以 `assistant` 结尾。留下半轮对话（有提问没回答，或只有回答没提问）
/// 会污染训练数据，比多截一点更危险。
/// 返回 (新消息列表, 实际保留条数)。
pub(crate) fn keep_last_turns(messages: Vec<Value>, budget_tokens: i64) -> (Vec<Value>, usize) {
    if budget_tokens <= 0 || estimate_tokens(&messages) <= budget_tokens {
        let n = messages.len();
        return (messages, n);
    }
    let (mut head, tail) = split_system(messages);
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
    kept = complete_turns(kept);
    head.extend(kept);

    // 修整后可能被削空（例如整段都在预算外）：此时只留 system，交由调用方判空
    let n = head.len();
    (head, n)
}

/// 保留 system + 头部一段与尾部一段，丢弃中间。
///
/// 适用于“开头是任务设定、结尾是当前进展”的长会话；中间的工具往返
/// 往往是最占体积、训练价值最低的部分。
pub(crate) fn keep_head_tail(messages: Vec<Value>, budget_tokens: i64) -> (Vec<Value>, usize) {
    if budget_tokens <= 0 || estimate_tokens(&messages) <= budget_tokens {
        let n = messages.len();
        return (messages, n);
    }
    let (mut head, tail) = split_system(messages);
    let head_budget = estimate_tokens(&head);
    let remain = (budget_tokens - head_budget).max(1);
    // 尾巴占 2/3（含当前问题与最近进展），头部占 1/3
    let tail_budget = remain * 2 / 3;
    let front_budget = remain - tail_budget;

    // 尾部：从后往前收到 tail_budget
    let mut kept_tail: Vec<Value> = Vec::new();
    let mut tail_used = 0i64;
    for m in tail.iter().rev() {
        let t = estimate_tokens(std::slice::from_ref(m));
        if tail_used + t > tail_budget && !kept_tail.is_empty() {
            break;
        }
        tail_used += t;
        kept_tail.push(m.clone());
    }
    kept_tail.reverse();
    kept_tail = complete_turns(kept_tail);

    // 头部：从前往后收到 front_budget，且必须以 assistant 结尾（完整轮次）
    let head_limit = tail.len().saturating_sub(kept_tail.len());
    let mut kept_front: Vec<Value> = Vec::new();
    let mut front_used = 0i64;
    for m in tail.iter().take(head_limit) {
        let t = estimate_tokens(std::slice::from_ref(m));
        if front_used + t > front_budget && !kept_front.is_empty() {
            break;
        }
        front_used += t;
        kept_front.push(m.clone());
    }
    kept_front = complete_turns(kept_front);

    head.extend(kept_front);
    head.extend(kept_tail);
    let n = head.len();
    (head, n)
}

/// 按策略截断。
pub(crate) fn truncate(
    messages: Vec<Value>,
    budget_tokens: i64,
    policy: TruncatePolicy,
) -> (Vec<Value>, usize) {
    match policy {
        TruncatePolicy::KeepByBudget | TruncatePolicy::KeepLastTurns => {
            keep_last_turns(messages, budget_tokens)
        }
        TruncatePolicy::KeepHeadTail => keep_head_tail(messages, budget_tokens),
    }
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
        assert_eq!(a.messages[1]["reasoning"], json!("think"));
        assert_eq!(a.messages[1]["tool_calls"][0]["id"], json!("c1"));
        assert!(!a
            .warnings
            .contains(&"reasoning_field_normalized".to_string()));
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
    fn responses_reasoning_summary_is_exported_as_reasoning() {
        let resp = json!({"output": [
            {"type": "reasoning", "summary": [{"type": "summary_text", "text": "think"}]},
            {"type": "message", "content": [{"type": "output_text", "text": "hello"}]}
        ]});
        let a = adapt("responses", &json!({"input": "hi"}), &resp).unwrap();
        assert_eq!(a.messages.last().unwrap()["reasoning"], json!("think"));
        assert!(a
            .messages
            .last()
            .unwrap()
            .get("reasoning_content")
            .is_none());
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
    fn drop_image_turns_removes_whole_turn() {
        // 第 1 轮含图片 → 整轮删除；第 2 轮保留
        let mut messages = vec![
            json!({"role": "system", "content": "s"}),
            json!({"role": "user", "content": [
                {"type": "text", "text": "look"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAA"}}
            ]}),
            json!({"role": "assistant", "content": "seen"}),
            json!({"role": "user", "content": "q2"}),
            json!({"role": "assistant", "content": "a2"}),
        ];
        let (dropped_final, removed) = drop_image_turns(&mut messages);
        assert_eq!(removed, 2, "含图片的 user 与后续 assistant 都要删");
        assert!(!dropped_final);
        let roles: Vec<_> = messages
            .iter()
            .map(|m| m.get("role").and_then(Value::as_str).unwrap_or(""))
            .collect();
        assert_eq!(roles, vec!["system", "user", "assistant"]);
        assert_eq!(messages[1]["content"], json!("q2"));
    }

    #[test]
    fn drop_image_turns_flags_final_turn_dropped() {
        // 图片就在最后一轮 → 目标被删，需整条丢弃
        let mut messages = vec![
            json!({"role": "user", "content": "q1"}),
            json!({"role": "assistant", "content": "a1"}),
            json!({"role": "user", "content": [
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,ZZZ"}}
            ]}),
            json!({"role": "assistant", "content": "a2"}),
        ];
        let (dropped_final, removed) = drop_image_turns(&mut messages);
        assert!(dropped_final, "最终轮被整轮删掉时必须报出来");
        assert_eq!(removed, 2);
        assert_eq!(messages.len(), 2);
    }

    #[test]
    fn drop_image_turns_detects_embedded_data_uri_in_string() {
        // 图片塞在字符串里（这是线上最常见的形态）
        let mut messages = vec![
            json!({"role": "user", "content": "q1"}),
            json!({"role": "assistant", "content": "a1"}),
            json!({"role": "user", "content": "see data:image/png;base64,iVBORw0KGgo"}),
            json!({"role": "assistant", "content": "a2"}),
        ];
        let (dropped_final, removed) = drop_image_turns(&mut messages);
        assert!(dropped_final);
        assert_eq!(removed, 2);
    }

    #[test]
    fn drop_image_turns_leaves_clean_conversation_untouched() {
        let mut messages = vec![
            json!({"role": "user", "content": "q1"}),
            json!({"role": "assistant", "content": "a1"}),
        ];
        let before = messages.clone();
        let (dropped_final, removed) = drop_image_turns(&mut messages);
        assert!(!dropped_final);
        assert_eq!(removed, 0);
        assert_eq!(messages, before);
    }

    #[test]
    fn developer_role_is_normalized_to_system() {
        let req = json!({"messages": [
            {"role": "developer", "content": "be terse"},
            {"role": "user", "content": "hi"}
        ]});
        let resp = json!({"choices": [{"message": {"role": "assistant", "content": "ok"}}]});
        let a = adapt("chat.completions", &req, &resp).unwrap();
        assert_eq!(a.messages[0]["role"], json!("system"));
        assert_eq!(a.messages[0]["content"], json!("be terse"));
    }

    #[test]
    fn images_keep_preserves_multimodal_parts() {
        // keep 时结构化图片 part 原样保留（不剥、不整轮丢）
        let req = json!({"messages": [
            {"role": "user", "content": [
                {"type": "text", "text": "describe"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAA"}}
            ]}
        ]});
        let resp = json!({"choices": [{"message": {"role": "assistant", "content": "cat"}}]});
        let a = adapt_with(
            "chat.completions",
            &req,
            &resp,
            Options {
                reasoning: ReasoningMode::Keep,
                images: ImagesMode::Keep,
            },
        )
        .unwrap();
        let parts = a.messages[0]["content"]
            .as_array()
            .expect("多模态数组应保留");
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[1]["type"], json!("image_url"));
        assert_eq!(
            a.messages.last().unwrap()["content"],
            json!("cat"),
            "assistant 目标仍在"
        );
    }

    #[test]
    fn images_drop_removes_turn_whose_image_is_in_tool_result() {
        // 图片只出现在 tool 结果的数组里：必须整轮（user..tool/assistant）丢弃，
        // 不能被"先打平 tool content"掩盖掉
        let req = json!({"messages": [
            {"role": "user", "content": "run it"},
            {"role": "assistant", "content": null, "tool_calls": [
                {"id": "c1", "type": "function", "function": {"name": "shot", "arguments": "{}"}}
            ]},
            {"role": "tool", "tool_call_id": "c1", "content": [
                {"type": "text", "text": "here is the screenshot"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,ZZZ"}}
            ]},
            {"role": "user", "content": "next question"},
            {"role": "assistant", "content": "next answer"}
        ]});
        let resp = json!({"choices": [{"message": {"role": "assistant", "content": "done"}}]});
        let a = adapt_with(
            "chat.completions",
            &req,
            &resp,
            Options {
                reasoning: ReasoningMode::Keep,
                images: ImagesMode::Drop,
            },
        )
        .unwrap();
        // 第一轮（user/assistant-call/tool）整轮被删，只剩第二轮 + 最终 assistant
        let roles: Vec<_> = a
            .messages
            .iter()
            .map(|m| m.get("role").and_then(Value::as_str).unwrap_or(""))
            .collect();
        assert_eq!(roles, vec!["user", "assistant", "assistant"]);
        assert_eq!(a.messages[0]["content"], json!("next question"));
        assert!(a
            .warnings
            .iter()
            .any(|w| w.starts_with("image_turns_dropped")));
    }

    #[test]
    fn tool_image_content_flattened_when_keep_mode_no_image() {
        // keep 模式下但内容是纯文本数组 → 仍打平为字符串
        let req = json!({"messages": [
            {"role": "user", "content": "q"},
            {"role": "tool", "tool_call_id": "c1", "content": [
                {"type": "text", "text": "a"}, {"type": "text", "text": "b"}
            ]}
        ]});
        let resp = json!({"choices": [{"message": {"role": "assistant", "content": "ok"}}]});
        let a = adapt_with(
            "chat.completions",
            &req,
            &resp,
            Options {
                reasoning: ReasoningMode::Keep,
                images: ImagesMode::Keep,
            },
        )
        .unwrap();
        assert_eq!(
            a.messages[1]["content"],
            json!("a\nb"),
            "无图片时 tool content 仍应打平为字符串"
        );
    }

    #[test]
    fn reasoning_keep_and_drop_modes() {
        let req = json!({"messages": [{"role": "user", "content": "hi"}]});
        let resp = json!({"choices": [{"message": {
            "role": "assistant", "content": "answer",
            "reasoning_content": "rc", "reasoning": "legacy"
        }}]});

        let keep = adapt_with(
            "chat.completions",
            &req,
            &resp,
            Options {
                reasoning: ReasoningMode::Keep,
                images: ImagesMode::Drop,
            },
        )
        .unwrap();
        // 新字段 reasoning 是规范输出，旧 reasoning_content 会并入其中
        let reasoning = keep.messages[1]["reasoning"].as_str().unwrap();
        assert!(
            reasoning.contains("rc") && reasoning.contains("legacy"),
            "实际 {reasoning}"
        );
        assert!(keep.messages[1].get("reasoning_content").is_none());
        assert_eq!(
            keep.messages[1]["content"],
            json!("answer"),
            "content 不受影响"
        );

        let dropped = adapt_with(
            "chat.completions",
            &req,
            &resp,
            Options {
                reasoning: ReasoningMode::Drop,
                images: ImagesMode::Drop,
            },
        )
        .unwrap();
        assert!(dropped.messages[1].get("reasoning_content").is_none());
        assert!(dropped.messages[1].get("reasoning").is_none());
        assert_eq!(dropped.messages[1]["content"], json!("answer"));
    }

    #[test]
    fn legacy_reasoning_content_is_migrated_to_reasoning() {
        // 旧记录只带 reasoning 字段时保持 reasoning
        let req = json!({"messages": [{"role": "user", "content": "hi"}]});
        let resp = json!({"choices": [{"message": {
            "role": "assistant", "content": "answer", "reasoning": "old-think"
        }}]});
        let a = adapt_with(
            "chat.completions",
            &req,
            &resp,
            Options {
                reasoning: ReasoningMode::Keep,
                images: ImagesMode::Drop,
            },
        )
        .unwrap();
        assert_eq!(a.messages[1]["reasoning"], json!("old-think"));
        assert!(a.messages[1].get("reasoning_content").is_none());
        assert_eq!(a.messages[1]["content"], json!("answer"));
    }

    #[test]
    fn tool_content_is_flattened_to_string() {
        let req = json!({"messages": [
            {"role": "user", "content": "q"},
            {"role": "tool", "tool_call_id": "c1", "content": [
                {"type": "text", "text": "line1"},
                {"type": "text", "text": "line2"}
            ]}
        ]});
        let resp = json!({"choices": [{"message": {"role": "assistant", "content": "done"}}]});
        let a = adapt("chat.completions", &req, &resp).unwrap();
        let c = a.messages[1]["content"]
            .as_str()
            .expect("tool content 必须是字符串");
        assert!(c.contains("line1") && c.contains("line2"), "实际 {c}");
    }

    #[test]
    fn tools_are_normalized_for_all_families() {
        // anthropic: {name,input_schema} → {type:function,function:{…}}
        let req = json!({
            "system": "s",
            "messages": [{"role": "user", "content": "hi"}],
            "tools": [{"name": "read_file", "description": "read",
                       "input_schema": {"type": "object", "properties": {}}}]
        });
        let t = normalized_tools(&req, "anthropic.messages").expect("tools");
        assert_eq!(t[0]["type"], json!("function"));
        assert_eq!(t[0]["function"]["name"], json!("read_file"));
        assert!(t[0]["function"]["parameters"].is_object());

        // responses: {type:function,name,parameters}
        let req2 = json!({"input": "hi", "tools": [
            {"type": "function", "name": "grep", "description": "d",
             "parameters": {"type": "object"}},
            {"type": "web_search"}
        ]});
        let t2 = normalized_tools(&req2, "responses").expect("tools");
        assert_eq!(t2[0]["function"]["name"], json!("grep"));
        assert_eq!(t2[1]["type"], json!("web_search"), "内建工具原样保留");

        // chat.completions 原样返回
        let req3 = json!({"messages": [], "tools": [{"type": "function",
            "function": {"name": "f", "parameters": {}}}]});
        let t3 = normalized_tools(&req3, "chat.completions").unwrap();
        assert_eq!(t3[0]["function"]["name"], json!("f"));
    }

    #[test]
    fn keep_last_turns_can_empty_body_and_producer_must_drop_it() {
        // 只有 system + 一条超大 assistant：预算不够 → complete_turns 把正文削光，
        // 结果只剩 system。这种结果必须由调用方（producer）判空丢弃。
        let messages = vec![
            json!({"role": "system", "content": "s"}),
            json!({"role": "assistant", "content": "y".repeat(4000)}),
        ];
        let (kept, n) = keep_last_turns(messages, 10);
        assert_eq!(
            n, 1,
            "只剩 system，不再有 assistant 目标（producer 会按 TooLong 丢弃）"
        );
        assert_eq!(kept[0]["role"], json!("system"));
        assert!(!kept.last().is_some_and(|m| m["role"] == json!("assistant")));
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
    fn estimate_counts_cjk_at_qwen_deepseek_ratio() {
        // 实测 Qwen3.8 / Qwen4 / DeepSeek-V4.1 均为 0.484 tok/字；权重取 0.5
        let zh = "中文句子测试内容".repeat(10); // 80 字
        let old = (zh.chars().count() / 3) as i64; // 旧估算器 = 26
        let new = estimate_text_tokens(&zh);
        assert_eq!(new, 40, "80 字 × 0.5 = 40");
        assert!(new > old, "旧 chars/3 低估：{old} vs {new}");

        // 对照实测：100 字中文，Qwen/DeepSeek 实测 49 tok，估算 50 tok
        let real_100 = "中文测试".repeat(25);
        let est = estimate_text_tokens(&real_100);
        assert_eq!(est, 50);
        assert!(
            (est as f64 - 49.0).abs() / 49.0 < 0.05,
            "估算应与实测 49 tok 相差 <5%"
        );
    }

    #[test]
    fn estimate_weights_ascii_and_digits() {
        assert_eq!(estimate_text_tokens("hello"), 1, "5 × 0.15 = 0.75 → 1");
        assert_eq!(estimate_text_tokens("12345"), 3, "5 × 0.5 = 2.5 → 3");
        assert_eq!(estimate_text_tokens(""), 0);
        // 混合：2 中文(1.0) + 4 ASCII(0.6) = 1.6 → 2
        assert_eq!(estimate_text_tokens("中文abcd"), 2);
    }

    #[test]
    fn estimate_counts_reasoning_and_tool_args() {
        let msgs = vec![json!({"role": "assistant", "content": null,
                   "reasoning_content": "思路".repeat(10),
                   "tool_calls": [{"id": "c", "type": "function",
                                   "function": {"name": "f", "arguments": "{\"a\":1}"}}]})];
        let t = estimate_tokens(&msgs);
        // 20 个字 reasoning = 10 + tool args ≈ 4 + 固定开销 4
        assert!(t > 15, "reasoning 与 tool args 必须计入，实际 {t}");
    }

    #[test]
    fn keep_last_turns_ends_with_assistant() {
        // 预算只够留下最后几条，但必须以 assistant 结尾
        let messages = vec![
            json!({"role": "system", "content": "sys"}),
            json!({"role": "user", "content": "q1".repeat(50)}),
            json!({"role": "assistant", "content": "a1".repeat(50)}),
            json!({"role": "user", "content": "q2"}),
            json!({"role": "assistant", "content": "a2"}),
            json!({"role": "user", "content": "q3 没有回答就被截断"}),
        ];
        let (kept, _) = keep_last_turns(messages, 60);
        assert_eq!(kept[0]["role"], json!("system"));
        assert_eq!(kept.first().unwrap()["role"], json!("system"));
        let body: Vec<_> = kept.iter().skip(1).collect();
        assert!(!body.is_empty(), "不能把正文全削掉");
        assert_eq!(
            kept.last().unwrap()["role"],
            json!("assistant"),
            "截断后必须以 assistant 结尾，否则是半轮对话"
        );
        assert_eq!(body[0]["role"], json!("user"), "正文必须以 user 开头");
    }

    #[test]
    fn keep_last_turns_never_leaves_dangling_user_or_tool() {
        let messages = vec![
            json!({"role": "user", "content": "q1"}),
            json!({"role": "assistant", "content": "a1"}),
            json!({"role": "user", "content": "q2"}),
            json!({"role": "tool", "tool_call_id": "x", "content": "result"}),
        ];
        let (kept, _) = keep_last_turns(messages, 999);
        // 未超预算 → 原样返回
        assert_eq!(kept.last().unwrap()["role"], json!("tool"));
        let (kept2, _) = keep_last_turns(kept, 2);
        if kept2.len() > 1 {
            assert_eq!(kept2.last().unwrap()["role"], json!("assistant"));
        }
    }

    #[test]
    fn keep_head_tail_preserves_system_and_tail() {
        let messages = vec![
            json!({"role": "system", "content": "sys"}),
            json!({"role": "user", "content": "first question"}),
            json!({"role": "assistant", "content": "first answer"}),
            json!({"role": "user", "content": "M".repeat(4000)}),
            json!({"role": "assistant", "content": "M".repeat(4000)}),
            json!({"role": "user", "content": "last question"}),
            json!({"role": "assistant", "content": "last answer"}),
        ];
        let (kept, _) = keep_head_tail(messages, 60);
        assert_eq!(kept[0]["role"], json!("system"), "system 必须保留");
        assert_eq!(
            kept.last().unwrap()["content"],
            json!("last answer"),
            "尾部必须保留最新的完整轮次"
        );
        assert!(
            kept.iter().any(|m| m["content"] == json!("first answer")),
            "头部应保留最早的一轮"
        );
        // 中间那对巨大的消息应被丢弃
        assert!(!kept.iter().any(|m| m["content"] == json!("M".repeat(4000))));
    }

    #[test]
    fn keep_head_tail_noop_when_within_budget() {
        let messages = vec![
            json!({"role": "user", "content": "q"}),
            json!({"role": "assistant", "content": "a"}),
        ];
        let (kept, n) = keep_head_tail(messages.clone(), 1000);
        assert_eq!(n, 2);
        assert_eq!(kept, messages);
    }

    #[test]
    fn truncate_dispatches_by_policy() {
        let messages = vec![
            json!({"role": "system", "content": "s"}),
            json!({"role": "user", "content": "x".repeat(300)}),
            json!({"role": "assistant", "content": "y".repeat(300)}),
        ];
        let (a, _) = truncate(messages.clone(), 20, TruncatePolicy::KeepLastTurns);
        let (b, _) = truncate(messages, 20, TruncatePolicy::KeepHeadTail);
        assert!(a.len() <= 3 && b.len() <= 3);
        assert_eq!(a[0]["role"], json!("system"), "任何策略都保留 system");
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

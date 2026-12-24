//! Strategy-neutral attempt lifecycle. The token moves to the stream task.
//! Dropping a token without completion cancels the pending observation.
use axum::http::HeaderMap;
use serde_json::Value;
use std::{cell::Cell, future::Future, sync::Arc};

pub(crate) trait Completion: Send {
    fn first_content(&self);
    fn complete(self: Box<Self>, usage: Option<&Value>);
}
pub(crate) type Observer =
    Arc<dyn Fn(&str, &Value, &HeaderMap) -> Option<Box<dyn Completion>> + Send + Sync>;
#[derive(Default)]
pub(crate) struct Token {
    inner: Option<Box<dyn Completion>>,
    visible: bool,
}
fn failed(response: &Value) -> bool {
    response.get("error").is_some_and(|v| !v.is_null())
        || response
            .get("choices")
            .and_then(Value::as_array)
            .is_some_and(|choices| {
                choices
                    .iter()
                    .any(|c| c.get("finish_reason").and_then(Value::as_str) == Some("error"))
            })
}
impl Token {
    pub(crate) fn response(self, body: &Value) {
        if self.inner.is_some() && !failed(body) {
            self.complete(body.get("usage"))
        }
    }
    pub(crate) fn cancel(&mut self) {
        self.inner = None
    }

    pub(crate) fn chunk(&mut self, chunk: &Value) {
        // Some upstreams return HTTP 200 and terminate with an SSE error
        // followed by [DONE]. A later usage event must not re-arm this token.
        if self.inner.is_some() && failed(chunk) {
            self.cancel();
            return;
        }
        if let Some(a) = &self.inner {
            if !self.visible
                && chunk
                    .pointer("/choices/0/delta/content")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty())
            {
                self.visible = true;
                a.first_content();
            }
        }
    }
    pub(crate) fn complete(self, usage: Option<&Value>) {
        if let Some(a) = self.inner {
            a.complete(usage)
        }
    }
}
tokio::task_local! {
 static OBSERVER:Option<Observer>;
 static CURRENT:Cell<Token>;
}
pub(crate) async fn scope<F: Future>(observer: Option<Observer>, f: F) -> F::Output {
    if observer.is_some() || OBSERVER.try_with(|_| ()).is_ok() {
        OBSERVER.scope(observer, f).await
    } else {
        f.await
    }
}
pub(crate) async fn attempt<F: Future>(f: F) -> F::Output {
    if OBSERVER.try_with(Option::is_some).unwrap_or(false) || CURRENT.try_with(|_| ()).is_ok() {
        CURRENT.scope(Cell::default(), f).await
    } else {
        f.await
    }
}
pub(crate) fn begin(name: &str, body: &Value, headers: &HeaderMap) {
    let _ = CURRENT.try_with(|slot| {
        let inner = OBSERVER
            .try_with(|f| f.as_ref()?(name, body, headers))
            .ok()
            .flatten();
        slot.set(Token {
            inner,
            visible: false,
        });
    });
}
pub(crate) fn take() -> Token {
    CURRENT.try_with(Cell::take).unwrap_or_default()
}
pub(super) fn cached_tokens_from_usage(usage: &serde_json::Value) -> Option<u64> {
    let details = usage
        .get("prompt_tokens_details")
        .or_else(|| usage.get("input_tokens_details"));
    if let Some(details) = details {
        if let Some(n) = details.get("cached_tokens").and_then(|v| v.as_u64()) {
            return Some(n);
        }
    }
    usage
        .get("cache_read_input_tokens")
        .and_then(|v| v.as_u64())
        .or_else(|| usage.get("cached_tokens").and_then(|v| v.as_u64()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Count(Arc<AtomicUsize>);
    impl Completion for Count {
        fn first_content(&self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
        fn complete(self: Box<Self>, usage: Option<&Value>) {
            assert_eq!(usage.unwrap()["prompt_tokens"], 42);
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    #[tokio::test]
    async fn callbacks_are_scoped_and_first_content_fires_once() {
        let n = Arc::new(AtomicUsize::new(0));
        let m = n.clone();
        let observer: Observer = Arc::new(move |_, _, _| Some(Box::new(Count(m.clone()))));
        let mut token = scope(
            Some(observer),
            attempt(async {
                begin("a", &Value::Null, &HeaderMap::new());
                take()
            }),
        )
        .await;
        for delta in [
            serde_json::json!({"reasoning_content":"r"}),
            serde_json::json!({"content":""}),
        ] {
            token.chunk(&serde_json::json!({"choices":[{"delta":delta}]}));
        }
        assert_eq!(n.load(Ordering::Relaxed), 0);
        for _ in 0..2 {
            token.chunk(&serde_json::json!({"choices":[{"delta":{"content":"x"}}]}));
        }
        token.complete(Some(&serde_json::json!({"prompt_tokens":42})));
        assert_eq!(n.load(Ordering::Relaxed), 2);
        assert!(take().inner.is_none());
    }

    #[test]
    fn errors_never_complete_even_with_usage() {
        let count = Arc::new(AtomicUsize::new(0));
        let token = || Token {
            inner: Some(Box::new(Count(count.clone()))),
            visible: false,
        };
        let usage = serde_json::json!({"prompt_tokens":42});
        for response in [
            serde_json::json!({"error":{"message":"failure"},"usage":usage}),
            serde_json::json!({"choices":[{"finish_reason":"error"}],"usage":usage}),
        ] {
            token().response(&response);
            let mut t = token();
            t.chunk(&response);
            t.chunk(&serde_json::json!({"choices":[{"delta":{"content":"late"}}]}));
            t.complete(Some(&usage));
        }
        assert_eq!(count.load(Ordering::Relaxed), 0);
        token().response(&serde_json::json!({"error":null,"usage":usage}));
        assert_eq!(count.load(Ordering::Relaxed), 1);
    }
    #[tokio::test]
    async fn nested_disabled_scope_does_not_borrow_outer_attempt() {
        let n = Arc::new(AtomicUsize::new(0));
        let m = n.clone();
        let observer: Observer = Arc::new(move |_, _, _| Some(Box::new(Count(m.clone()))));
        scope(
            Some(observer),
            attempt(async {
                begin("outer", &Value::Null, &HeaderMap::new());
                scope(
                    None,
                    attempt(async {
                        begin("inner", &Value::Null, &HeaderMap::new());
                        assert!(take().inner.is_none());
                    }),
                )
                .await;
                take().complete(Some(&serde_json::json!({"prompt_tokens":42})));
            }),
        )
        .await;
        assert_eq!(n.load(Ordering::Relaxed), 1);
    }
}

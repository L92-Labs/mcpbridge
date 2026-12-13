// Shared HTTP plumbing for listeners: auth, CORS, health paths, response
// header injection, SSE response bodies.
use crate::args::{Cfg, Cors};
use axum::body::Body;
use axum::http::{header, HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::Response;
use futures_util::StreamExt;
use serde_json::json;
use std::collections::HashSet;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

pub const BODY_LIMIT: usize = 64 * 1024 * 1024;

pub struct Guards {
    keys: HashSet<String>,
    cors: Cors,
    extra: Vec<(String, String)>,
    health: Vec<String>,
}

impl Guards {
    pub fn from_cfg(cfg: &Cfg) -> Arc<Guards> {
        Arc::new(Guards {
            keys: cfg.api_keys.clone(),
            cors: cfg.cors.clone(),
            extra: cfg.headers.clone(),
            health: cfg.health_endpoints.clone(),
        })
    }

    pub fn is_health(&self, path: &str) -> bool {
        self.health.iter().any(|h| h == path)
    }

    /// None = request may proceed. Some = respond immediately.
    pub fn check(&self, method: &Method, path: &str, headers: &HeaderMap) -> Option<Response> {
        if self.is_health(path) {
            return None;
        }
        if method == Method::OPTIONS {
            return Some(self.preflight(headers));
        }
        if !self.keys.is_empty() {
            let ok = bearer(headers)
                .map(|t| self.keys.contains(&t))
                .unwrap_or(false)
                || headers
                    .get("x-api-key")
                    .and_then(|v| v.to_str().ok())
                    .map(|k| self.keys.contains(k))
                    .unwrap_or(false);
            if !ok {
                return Some(json_response(
                    StatusCode::UNAUTHORIZED,
                    &json!({ "error": "unauthorized", "message": "missing or invalid API key" }),
                ));
            }
        }
        None
    }

    fn preflight(&self, req_headers: &HeaderMap) -> Response {
        let origin = req_headers.get(header::ORIGIN).cloned();
        let mut resp = Response::new(Body::empty());
        *resp.status_mut() = StatusCode::NO_CONTENT;
        let h = resp.headers_mut();
        h.insert(
            header::ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_static("GET, POST, DELETE, OPTIONS"),
        );
        let allow_headers = req_headers
            .get(header::ACCESS_CONTROL_REQUEST_HEADERS)
            .cloned()
            .unwrap_or_else(|| {
                HeaderValue::from_static(
                    "Authorization, X-API-Key, Content-Type, Mcp-Session-Id, Last-Event-ID, mcp-protocol-version",
                )
            });
        h.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, allow_headers);
        h.insert(
            header::ACCESS_CONTROL_MAX_AGE,
            HeaderValue::from_static("600"),
        );
        self.apply_cors(&mut resp, origin.as_ref());
        self.apply_extra(&mut resp);
        resp
    }

    fn apply_cors(&self, resp: &mut Response, origin: Option<&HeaderValue>) {
        match &self.cors {
            Cors::Off => {}
            Cors::AllowAll => {
                resp.headers_mut().insert(
                    header::ACCESS_CONTROL_ALLOW_ORIGIN,
                    HeaderValue::from_static("*"),
                );
            }
            Cors::Origins(list) => {
                let Some(o) = origin else { return };
                let Ok(o_str) = o.to_str() else { return };
                let allowed = list.iter().any(|pat| {
                    if let Some(re) = pat.strip_prefix('/').and_then(|p| p.strip_suffix('/')) {
                        regex::Regex::new(re)
                            .map(|r| r.is_match(o_str))
                            .unwrap_or(false)
                    } else {
                        pat == o_str
                    }
                });
                if allowed {
                    resp.headers_mut()
                        .insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, o.clone());
                    resp.headers_mut()
                        .insert(header::VARY, HeaderValue::from_static("Origin"));
                }
            }
        }
    }

    fn apply_extra(&self, resp: &mut Response) {
        for (k, v) in &self.extra {
            if let (Ok(name), Ok(val)) = (
                header::HeaderName::from_bytes(k.as_bytes()),
                HeaderValue::from_str(v),
            ) {
                resp.headers_mut().insert(name, val);
            }
        }
    }

    /// Attach CORS + static headers to any outgoing response.
    pub fn finish(&self, mut resp: Response, origin: Option<&HeaderValue>) -> Response {
        self.apply_cors(&mut resp, origin);
        self.apply_extra(&mut resp);
        resp
    }
}

fn bearer(headers: &HeaderMap) -> Option<String> {
    let v = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    v.strip_prefix("Bearer ").map(str::to_string)
}

pub fn origin_of(headers: &HeaderMap) -> Option<HeaderValue> {
    headers.get(header::ORIGIN).cloned()
}

pub fn json_response(status: StatusCode, v: &serde_json::Value) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(v.to_string()))
        .unwrap()
}

pub fn accepted() -> Response {
    Response::builder()
        .status(StatusCode::ACCEPTED)
        .body(Body::empty())
        .unwrap()
}

/// Build an SSE response; sender takes `event: message` / `data:` framing done.
pub fn sse_response() -> (mpsc::Sender<String>, Response) {
    let (tx, rx) = mpsc::channel::<String>(256);
    let stream = ReceiverStream::new(rx).map(|chunk| Ok::<_, std::convert::Infallible>(chunk));
    let resp = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .header("x-accel-buffering", "no")
        .body(Body::from_stream(stream))
        .unwrap();
    (tx, resp)
}

pub fn sse_event(line: &str) -> String {
    format!("event: message\ndata: {line}\n\n")
}

/// Resolve when the shutdown flag flips (or the channel closes).
pub async fn wait_shutdown(mut rx: tokio::sync::watch::Receiver<bool>) {
    loop {
        if *rx.borrow_and_update() {
            return;
        }
        if rx.changed().await.is_err() {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::args::Cfg;
    use axum::http::{HeaderName, HeaderValue};

    fn guards(cors: Cors, keys: &[&str]) -> Guards {
        Guards {
            keys: keys.iter().map(|k| k.to_string()).collect(),
            cors,
            extra: Vec::new(),
            health: vec!["/healthz".to_string()],
        }
    }

    fn cfg_for(cors: Cors, keys: &[&str]) -> Cfg {
        // Only used for from_cfg path coverage; direct struct is tested above.
        let mut c = Cfg {
            input: crate::args::Input::Stdio(String::new()),
            output: crate::args::Output::Sse,
            port: 0,
            host: String::new(),
            base_url: None,
            sse_path: "/sse".into(),
            message_path: "/message".into(),
            streamable_http_path: "/mcp".into(),
            stateful: false,
            session_timeout_ms: None,
            protocol_version: "2024-11-05".into(),
            request_timeout_ms: 1000,
            headers: vec![],
            bearer: None,
            cors,
            health_endpoints: vec![],
            health_check_server: false,
            tool_prefix: None,
            tools: None,
            api_keys: keys.iter().map(|k| k.to_string()).collect(),
            log_level: crate::log::Level::Info,
            log_format: crate::log::Fmt::Text,
            exit_with_process: None,
            child_idle_timeout_ms: None,
            metrics_path: None,
        };
        let _ = &mut c;
        c
    }

    #[test]
    fn cors_allow_all() {
        let g = guards(Cors::AllowAll, &[]);
        let mut h = HeaderMap::new();
        h.insert(header::ORIGIN, HeaderValue::from_static("https://any.test"));
        let r = g.check(&Method::OPTIONS, "/mcp", &h).unwrap();
        assert_eq!(
            r.headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .unwrap(),
            "*"
        );
        let r = g.preflight(&h);
        assert_eq!(
            r.headers()
                .get(header::ACCESS_CONTROL_ALLOW_METHODS)
                .unwrap(),
            "GET, POST, DELETE, OPTIONS"
        );
    }

    #[test]
    fn cors_exact_and_regex_origins() {
        let g = guards(
            Cors::Origins(vec![
                "https://good.test".into(),
                r"/\.corp\.example/".into(),
            ]),
            &[],
        );
        let mut h = HeaderMap::new();
        h.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://good.test"),
        );
        let r = g.check(&Method::OPTIONS, "/mcp", &h).unwrap();
        assert_eq!(
            r.headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .unwrap(),
            "https://good.test"
        );

        let mut h2 = HeaderMap::new();
        h2.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://team.corp.example"),
        );
        let r2 = g.check(&Method::OPTIONS, "/mcp", &h2).unwrap();
        assert_eq!(
            r2.headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .unwrap(),
            "https://team.corp.example"
        );

        let mut h3 = HeaderMap::new();
        h3.insert(
            header::ORIGIN,
            HeaderValue::from_static("https://evil.test"),
        );
        let r3 = g.check(&Method::OPTIONS, "/mcp", &h3).unwrap();
        assert!(r3
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .is_none());
    }

    #[test]
    fn auth_bearer_and_api_key_with_health_bypass() {
        let g = guards(Cors::Off, &["sekrit"]);

        // no key -> 401
        assert_eq!(
            g.check(&Method::POST, "/mcp", &HeaderMap::new())
                .unwrap()
                .status(),
            401
        );
        // health is open
        assert!(g
            .check(&Method::GET, "/healthz", &HeaderMap::new())
            .is_none());

        let mut bearer = HeaderMap::new();
        bearer.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer sekrit"),
        );
        assert!(g.check(&Method::POST, "/mcp", &bearer).is_none());

        let mut xkey = HeaderMap::new();
        xkey.insert(
            HeaderName::from_static("x-api-key"),
            HeaderValue::from_static("sekrit"),
        );
        assert!(g.check(&Method::POST, "/mcp", &xkey).is_none());

        let mut wrong = HeaderMap::new();
        wrong.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer nope"),
        );
        assert_eq!(
            g.check(&Method::POST, "/mcp", &wrong).unwrap().status(),
            401
        );
    }

    #[test]
    fn extra_headers_attached() {
        let mut g = guards(Cors::Off, &[]);
        g.extra.push(("X-Frame-Options".into(), "DENY".into()));
        let resp = axum::response::Response::builder()
            .status(200)
            .body(Body::empty())
            .unwrap();
        let r = g.finish(resp, None);
        assert_eq!(r.headers().get("x-frame-options").unwrap(), "DENY");
    }

    #[test]
    fn origin_of_extracts_header() {
        let mut h = HeaderMap::new();
        assert_eq!(origin_of(&h), None);
        h.insert(header::ORIGIN, HeaderValue::from_static("https://x.test"));
        assert_eq!(
            origin_of(&h),
            Some(HeaderValue::from_static("https://x.test"))
        );
    }

    #[test]
    fn body_limit_is_64mib() {
        assert_eq!(BODY_LIMIT, 64 * 1024 * 1024);
    }

    #[test]
    fn from_cfg_builds_keys() {
        let c = cfg_for(Cors::Off, &["a", "b"]);
        let g = Guards::from_cfg(&c);
        assert_eq!(g.keys.len(), 2);
    }
}

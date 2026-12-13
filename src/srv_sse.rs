// stdio/remote -> SSE (legacy HTTP+SSE 2024-11-05) listener.
// One backend per SSE connection; POST /message?sessionId=... delivers input.
// Supports Last-Event-ID resumption with a bounded replay buffer.
use crate::args::Cfg;
use crate::backend::Factory;
use crate::bridge::{Bridge, Mode};
use crate::httpx::{self, Guards, BODY_LIMIT};
use crate::intercept::Intercept;
use anyhow::Result;
use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, Mutex};

const REPLAY_BUFFER: usize = 512;

struct SseSess {
    bridge: Arc<Bridge>,
    last_used: AtomicU64,
    replay: Mutex<VecDeque<(u64, String)>>,
    seq: AtomicU64,
}

pub struct SseState {
    pub cfg: Arc<Cfg>,
    pub factory: Factory,
    pub intercept: Arc<Intercept>,
    pub guards: Arc<Guards>,
    sessions: Mutex<HashMap<String, Arc<SseSess>>>,
}

impl SseState {
    pub fn new(cfg: Arc<Cfg>, factory: Factory) -> Arc<SseState> {
        Arc::new(SseState {
            intercept: Arc::new(Intercept::from_cfg(&cfg)),
            guards: Guards::from_cfg(&cfg),
            cfg,
            factory,
            sessions: Mutex::new(HashMap::new()),
        })
    }
}

pub fn router(state: Arc<SseState>) -> Router {
    let mut app = Router::new()
        .route(&state.cfg.sse_path, get(subscribe))
        .route(&state.cfg.message_path, post(message))
        .layer(axum::extract::DefaultBodyLimit::max(BODY_LIMIT))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            guard_middleware,
        ))
        .with_state(state.clone());
    for h in &state.cfg.health_endpoints {
        app = app.route(h, get(health));
    }
    if let Some(m) = &state.cfg.metrics_path {
        app = app.route(m, get(|| async { crate::metrics::render() }));
    }
    app
}

pub async fn run(cfg: Arc<Cfg>, factory: Factory, shutdown: watch::Receiver<bool>) -> Result<()> {
    let state = SseState::new(cfg.clone(), factory);
    let app = router(state.clone());

    let addr = format!("{}:{}", cfg.host, cfg.port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    crate::log::info_kv(
        "listening",
        json!({
            "addr": addr,
            "transport": "sse",
            "ssePath": cfg.sse_path,
            "messagePath": cfg.message_path,
            "backend": state.factory.describe(),
        }),
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(httpx::wait_shutdown(shutdown.clone()))
        .await?;

    let sessions: Vec<Arc<SseSess>> = state
        .sessions
        .lock()
        .await
        .drain()
        .map(|(_, v)| v)
        .collect();
    for s in sessions {
        s.bridge.close().await;
    }
    Ok(())
}

async fn guard_middleware(
    State(st): State<Arc<SseState>>,
    req: Request,
    next: axum::middleware::Next,
) -> Response {
    crate::metrics::inc_requests();
    let origin = httpx::origin_of(req.headers());
    if let Some(r) = st
        .guards
        .check(req.method(), req.uri().path(), req.headers())
    {
        return st.guards.finish(r, origin.as_ref());
    }
    let resp = next.run(req).await;
    st.guards.finish(resp, origin.as_ref())
}

fn message_endpoint(cfg: &Cfg, sid: &str) -> String {
    let prefix = cfg
        .base_url
        .as_deref()
        .and_then(|b| url::Url::parse(b).ok())
        .map(|u| {
            let p = u.path();
            let p = p.strip_suffix('/').unwrap_or(p);
            p.to_string()
        })
        .unwrap_or_default();
    format!("{prefix}{}?sessionId={sid}", cfg.message_path)
}

async fn subscribe(State(st): State<Arc<SseState>>, req: Request) -> Response {
    let (parts, _) = req.into_parts();
    let bridge = match Bridge::open(&st.factory, Mode::Pipe, st.cfg.request_timeout_ms).await {
        Ok(b) => b,
        Err(e) => {
            return httpx::json_response(
                StatusCode::BAD_GATEWAY,
                &json!({ "error": format!("backend unavailable: {e}") }),
            )
        }
    };
    let sid = uuid::Uuid::new_v4().simple().to_string();
    st.sessions.lock().await.insert(
        sid.clone(),
        Arc::new(SseSess {
            bridge: bridge.clone(),
            last_used: AtomicU64::new(now_ms()),
            replay: Mutex::new(VecDeque::new()),
            seq: AtomicU64::new(0),
        }),
    );
    crate::log::info_kv("sse session opened", json!({ "sessionId": sid }));

    let (tx, resp) = httpx::sse_response();

    // Last-Event-ID resumption on a reconnected client.
    let since: Option<u64> = parts
        .headers
        .get("Last-Event-ID")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse().ok());
    if let (Some(cursor), Some(sess)) = (since, st.sessions.lock().await.get(&sid).cloned()) {
        let replay: Vec<String> = {
            let replay = sess.replay.lock().await;
            replay
                .iter()
                .filter(|(seq, _)| *seq > cursor)
                .map(|(seq, line)| format!("id: {seq}\n{}", httpx::sse_event(line)))
                .collect()
        };
        for chunk in replay {
            let _ = tx.send(chunk).await;
        }
    }

    // The endpoint event must arrive first; broadcast queues the rest.
    let _ = tx
        .send(format!(
            "event: endpoint\ndata: {}\n\n",
            message_endpoint(&st.cfg, &sid)
        ))
        .await;

    // Pump: backend lines -> SSE stream (responses, notifications, requests).
    let mut erx = bridge.events.subscribe();
    let intercept = st.intercept.clone();
    let st2 = st.clone();
    let sid2 = sid.clone();
    let b2 = bridge.clone();
    let sess = st.sessions.lock().await.get(&sid).cloned();
    tokio::spawn(async move {
        loop {
            let line = tokio::select! {
                r = erx.recv() => match r {
                    Ok(l) => l,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                },
                _ = tokio::time::sleep(Duration::from_millis(500)) => {
                    if b2.dead() { break }
                    continue;
                }
            };
            let mut line = line;
            if let Ok(mut v) = serde_json::from_str::<Value>(&line) {
                intercept.to_client(&mut v);
                line = v.to_string();
            }
            if let Some(sess) = &sess {
                let seq = sess.seq.fetch_add(1, Ordering::Relaxed) + 1;
                {
                    let mut replay = sess.replay.lock().await;
                    replay.push_back((seq, line.clone()));
                    while replay.len() > REPLAY_BUFFER {
                        replay.pop_front();
                    }
                }
                if tx
                    .send(format!("id: {seq}\n{}", httpx::sse_event(&line)))
                    .await
                    .is_err()
                {
                    break; // client went away
                }
            } else if tx.send(httpx::sse_event(&line)).await.is_err() {
                break;
            }
        }
        drop(tx);
        st2.sessions.lock().await.remove(&sid2);
        b2.close().await;
        crate::log::info_kv("sse session closed", json!({ "sessionId": sid2 }));
    });

    resp
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn query_param(query: &str, key: &str) -> Option<String> {
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        (k == key).then(|| v.to_string())
    })
}

async fn message(State(st): State<Arc<SseState>>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let Some(sid) = parts.uri.query().and_then(|q| query_param(q, "sessionId")) else {
        return httpx::json_response(
            StatusCode::BAD_REQUEST,
            &json!({ "error": "sessionId required" }),
        );
    };
    let session = {
        let sessions = st.sessions.lock().await;
        sessions.get(&sid).cloned()
    };
    let Some(sess) = session else {
        return httpx::json_response(
            StatusCode::NOT_FOUND,
            &json!({ "error": "unknown sessionId" }),
        );
    };
    sess.last_used.store(now_ms(), Ordering::Relaxed);

    let bytes = match to_bytes(body, BODY_LIMIT).await {
        Ok(b) => b,
        Err(e) => {
            return httpx::json_response(
                StatusCode::BAD_REQUEST,
                &json!({ "error": e.to_string() }),
            )
        }
    };
    let mut msg: Value = match serde_json::from_slice(&bytes) {
        Ok(v) => v,
        Err(e) => {
            return httpx::json_response(
                StatusCode::BAD_REQUEST,
                &json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32700, "message": format!("parse error: {e}") }
                }),
            )
        }
    };
    if let Err(err_resp) = st.intercept.to_server(&mut msg) {
        return httpx::json_response(StatusCode::BAD_REQUEST, &err_resp);
    }

    match sess.bridge.notify(msg.to_string()).await {
        Ok(()) => httpx::accepted(),
        Err(e) => httpx::json_response(StatusCode::BAD_GATEWAY, &json!({ "error": e.to_string() })),
    }
}

async fn health() -> Response {
    axum::response::Response::builder()
        .status(StatusCode::OK)
        .body(Body::from("ok"))
        .unwrap()
}

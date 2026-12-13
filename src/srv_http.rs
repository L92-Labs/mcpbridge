// stdio/remote -> Streamable HTTP listener.
//
// Stateless (default): one shared backend multiplexed across all clients,
// initialize replayed from cache. This is the mode where the Node original
// spawned a child per request and leaked them; here there is exactly one
// child, supervised, reaped on shutdown — and optionally reaped after idle
// (--childIdleTimeout) and respawned on demand.
//
// Stateful (--stateful): Mcp-Session-Id per client, one backend per session,
// reaped on DELETE, idle timeout, or gateway shutdown.
use crate::args::Cfg;
use crate::backend::Factory;
use crate::bridge::{Bridge, Mode};
use crate::httpx::{self, Guards, BODY_LIMIT};
use crate::intercept::Intercept;
use crate::jsonrpc::{self, id_key};
use anyhow::Result;
use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router;
use serde_json::{json, Value};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{broadcast, watch, Mutex};

const MAX_SESSIONS: usize = 256;
const REPLAY_BUFFER: usize = 512;

pub struct Sess {
    bridge: Arc<Bridge>,
    last_used: AtomicU64,
    gets: AtomicUsize,
    /// (seq, line) for Last-Event-ID resumption on the push stream
    replay: Mutex<VecDeque<(u64, String)>>,
    seq: AtomicU64,
}

pub struct HttpState {
    pub cfg: Arc<Cfg>,
    pub factory: Factory,
    pub intercept: Arc<Intercept>,
    pub guards: Arc<Guards>,
    /// Shared (stateless) backend slot. Cleared on death or idle timeout.
    shared: Mutex<Option<Arc<Bridge>>>,
    init_cache: Mutex<Option<Value>>,
    initialized_fwd: AtomicBool,
    pub sessions: Mutex<HashMap<String, Arc<Sess>>>,
    health_cache: Mutex<Option<(Instant, Result<(), String>)>>,
    last_used: AtomicU64,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl HttpState {
    pub fn new(cfg: Arc<Cfg>, factory: Factory) -> Arc<HttpState> {
        Arc::new(HttpState {
            intercept: Arc::new(Intercept::from_cfg(&cfg)),
            guards: Guards::from_cfg(&cfg),
            cfg,
            factory,
            shared: Mutex::new(None),
            init_cache: Mutex::new(None),
            initialized_fwd: AtomicBool::new(false),
            sessions: Mutex::new(HashMap::new()),
            health_cache: Mutex::new(None),
            last_used: AtomicU64::new(now_ms()),
        })
    }

    fn touch(&self) {
        self.last_used.store(now_ms(), Ordering::Relaxed);
    }

    fn last_activity_ms(&self) -> u64 {
        self.last_used.load(Ordering::Relaxed)
    }

    async fn shared_bridge(&self) -> Result<Arc<Bridge>> {
        let mut slot = self.shared.lock().await;
        self.touch();
        if let Some(b) = slot.as_ref() {
            if !b.dead() {
                return Ok(b.clone());
            }
            // Backend died: drop all derived state with it.
            crate::log::info("shared backend died; will restart on demand");
            b.close().await;
            *slot = None;
            *self.init_cache.lock().await = None;
            self.initialized_fwd.store(false, Ordering::Relaxed);
        }
        crate::log::info_kv(
            "starting shared backend",
            json!({ "backend": self.factory.describe() }),
        );
        let b = Bridge::open(&self.factory, Mode::Shared, self.cfg.request_timeout_ms).await?;
        *slot = Some(b.clone());
        Ok(b)
    }

    async fn reset_shared(&self) {
        let mut slot = self.shared.lock().await;
        if let Some(b) = slot.take() {
            b.close().await;
        }
        *self.init_cache.lock().await = None;
        self.initialized_fwd.store(false, Ordering::Relaxed);
    }

    fn bridge_error_response(&self, id: Value, e: anyhow::Error) -> Response {
        let status = if e.to_string().contains("timed out") {
            StatusCode::GATEWAY_TIMEOUT
        } else {
            StatusCode::BAD_GATEWAY
        };
        let body = json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32000, "message": e.to_string() }
        });
        httpx::json_response(status, &body)
    }
}

/// Router for this listener (paths from cfg). Mounted standalone or nested
/// under a prefix by --config mode.
pub fn router(state: Arc<HttpState>) -> Router {
    let mut app = Router::new()
        .route(
            &state.cfg.streamable_http_path,
            post(mcp_post).get(mcp_get).delete(mcp_delete),
        )
        .layer(axum::extract::DefaultBodyLimit::max(BODY_LIMIT))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            guard_middleware,
        ))
        .with_state(state.clone());
    for h in &state.cfg.health_endpoints {
        app = app.route(h, get(health).with_state(state.clone()));
    }
    if let Some(m) = &state.cfg.metrics_path {
        app = app.route(m, get(|| async { crate::metrics::render() }));
    }
    app
}

/// Idle-backend + reload supervision. Runs for standalone and mounted states.
pub fn spawn_supervisor(state: Arc<HttpState>, shutdown: watch::Receiver<bool>) {
    let mut reload = crate::reload::subscribe();
    tokio::spawn(async move {
        loop {
            let sweep = state
                .cfg
                .child_idle_timeout_ms
                .map(|t| (t / 2).clamp(500, 30_000))
                .map(Duration::from_millis);
            let idle_check = async {
                match sweep {
                    Some(d) => tokio::time::sleep(d).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = idle_check => {}
                _ = reload.recv() => {}
                _ = httpx::wait_shutdown(shutdown.clone()) => return,
            }

            if reload.try_recv().is_ok() {
                crate::log::info("reload: restarting backends with fresh state");
                state.reset_shared().await;
                let sessions: Vec<Arc<Sess>> = state
                    .sessions
                    .lock()
                    .await
                    .drain()
                    .map(|(_, v)| v)
                    .collect();
                crate::metrics::session_closed_many(sessions.len());
                for s in sessions {
                    s.bridge.close().await;
                }
            }

            if let Some(timeout_ms) = state.cfg.child_idle_timeout_ms {
                let slot = state.shared.lock().await;
                if let Some(b) = slot.as_ref() {
                    let idle = now_ms() - state.last_activity_ms();
                    if idle > timeout_ms && state.sessions.lock().await.is_empty() {
                        crate::log::info_kv(
                            "shared backend idle; stopping until next request",
                            json!({ "idleMs": idle }),
                        );
                        b.close().await;
                        drop(slot);
                        state.reset_shared().await;
                    }
                }
            }
        }
    });
}

pub async fn run(cfg: Arc<Cfg>, factory: Factory, shutdown: watch::Receiver<bool>) -> Result<()> {
    let state = HttpState::new(cfg.clone(), factory);
    let app = router(state.clone());
    spawn_supervisor(state.clone(), shutdown.clone());

    let addr = format!("{}:{}", cfg.host, cfg.port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    crate::log::info_kv(
        "listening",
        json!({
            "addr": addr,
            "transport": "streamableHttp",
            "mode": if cfg.stateful { "stateful" } else { "stateless" },
            "path": cfg.streamable_http_path,
            "backend": state.factory.describe(),
        }),
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(httpx::wait_shutdown(shutdown.clone()))
        .await?;

    // Shutdown: close everything we spawned.
    {
        let sessions: Vec<Arc<Sess>> = state
            .sessions
            .lock()
            .await
            .drain()
            .map(|(_, v)| v)
            .collect();
        for s in sessions {
            s.bridge.close().await;
        }
        if let Some(b) = state.shared.lock().await.take() {
            b.close().await;
        }
    }
    Ok(())
}

/// Auth + CORS + static response headers for every route, including
/// OPTIONS preflights (which never reach the method routers). Also the
/// request counter hook.
async fn guard_middleware(
    State(st): State<Arc<HttpState>>,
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

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow_and_update() {
            return;
        }
        if rx.changed().await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await;
            return;
        }
    }
}

fn accept_sse(headers: &HeaderMap) -> bool {
    headers
        .get(axum::http::header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .map(|a| a.contains("text/event-stream"))
        .unwrap_or(false)
}

async fn mcp_post(State(st): State<Arc<HttpState>>, req: Request) -> Response {
    let (parts, body) = req.into_parts();
    let bytes = match to_bytes(body, BODY_LIMIT).await {
        Ok(b) => b,
        Err(e) => {
            return httpx::json_response(
                StatusCode::BAD_REQUEST,
                &json!({ "error": "body read failed", "message": e.to_string() }),
            )
        }
    };
    let msg: Value = match serde_json::from_slice(&bytes) {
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

    let mut msg = msg;
    // Tool interception on the way in.
    if let Err(err_resp) = st.intercept.to_server(&mut msg) {
        return httpx::json_response(StatusCode::BAD_REQUEST, &err_resp);
    }

    if st.cfg.stateful {
        stateful_post(&st, msg, &parts.headers).await
    } else {
        stateless_post(&st, msg, &parts.headers).await
    }
}

fn sse_bundled_response(resp: &Value, bundle: &[Value]) -> Response {
    let (tx, r) = httpx::sse_response();
    for b in bundle {
        let _ = tx.try_send(httpx::sse_event(&b.to_string()));
    }
    let _ = tx.try_send(httpx::sse_event(&resp.to_string()));
    drop(tx); // close the stream
    r
}

fn respond_result(resp: Value, bundle: Vec<Value>, accept_sse: bool) -> Response {
    if !bundle.is_empty() {
        if accept_sse {
            return sse_bundled_response(&resp, &bundle);
        }
        crate::log::debug_kv(
            "dropping server-initiated messages (client did not accept SSE)",
            json!({ "count": bundle.len() }),
        );
    }
    httpx::json_response(StatusCode::OK, &resp)
}

async fn stateless_post(st: &Arc<HttpState>, msg: Value, headers: &HeaderMap) -> Response {
    let accept = accept_sse(headers);
    let bridge = match st.shared_bridge().await {
        Ok(b) => b,
        Err(e) => {
            return st.bridge_error_response(msg.get("id").cloned().unwrap_or(Value::Null), e)
        }
    };

    if jsonrpc::is_request(&msg) {
        let id = msg["id"].clone();
        let is_init = msg["method"] == "initialize";
        if is_init {
            let cached = st.init_cache.lock().await.clone();
            if let Some(cached) = cached {
                let resp = json!({ "jsonrpc": "2.0", "id": id, "result": cached });
                return respond_result(resp, Vec::new(), accept);
            }
        }
        match bridge.request(msg).await {
            Ok((mut resp, mut bundle)) => {
                if is_init {
                    if let Some(result) = resp.get("result") {
                        *st.init_cache.lock().await = Some(result.clone());
                    }
                }
                st.intercept.to_client(&mut resp);
                for b in bundle.iter_mut() {
                    st.intercept.to_client(b);
                }
                respond_result(resp, bundle, accept)
            }
            Err(e) => {
                crate::metrics::inc_errors();
                st.bridge_error_response(id, e)
            }
        }
    } else if jsonrpc::is_notification(&msg) {
        // The shared backend is initialized once; forward this exactly once.
        if msg["method"] == "notifications/initialized"
            && st.initialized_fwd.swap(true, Ordering::Relaxed)
        {
            return httpx::accepted();
        }
        match bridge.notify(msg.to_string()).await {
            Ok(()) => httpx::accepted(),
            Err(e) => st.bridge_error_response(Value::Null, e),
        }
    } else if jsonrpc::is_response(&msg) {
        let _ = bridge.client_response(msg.to_string()).await;
        httpx::accepted()
    } else {
        httpx::json_response(
            StatusCode::BAD_REQUEST,
            &json!({ "error": "unrecognized JSON-RPC message shape" }),
        )
    }
}

/// One request over a pipe-mode bridge, bundling in-flight server messages.
/// When a GET push stream is open (`suppress`), notifications are delivered
/// there instead of bundled, so the client never sees duplicates.
async fn pipe_request(
    bridge: &Bridge,
    msg: Value,
    timeout: Duration,
    suppress: bool,
) -> Result<(Value, Vec<Value>)> {
    let key = id_key(&msg).ok_or_else(|| anyhow::anyhow!("request without id"))?;
    let mut rx = bridge.events.subscribe();
    bridge.notify(msg.to_string()).await?;

    let deadline = tokio::time::Instant::now() + timeout;
    let mut window: Vec<Value> = Vec::new();
    loop {
        let line = tokio::select! {
            r = tokio::time::timeout_at(deadline, rx.recv()) => match r {
                Err(_) => return Err(anyhow::anyhow!("backend timed out after {timeout:?}")),
                Ok(Err(broadcast::error::RecvError::Lagged(_))) => continue,
                Ok(Err(broadcast::error::RecvError::Closed)) => {
                    return Err(anyhow::anyhow!("backend went away"))
                }
                Ok(Ok(l)) => l,
            },
            _ = tokio::time::sleep(Duration::from_millis(500)) => {
                if bridge.dead() {
                    return Err(anyhow::anyhow!("backend went away"));
                }
                continue;
            }
        };
        let v: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(_) => continue,
        };
        if jsonrpc::is_response(&v) && id_key(&v).as_deref() == Some(key.as_str()) {
            return Ok((v, window));
        }
        if !suppress && (jsonrpc::is_request(&v) || jsonrpc::is_notification(&v)) {
            window.push(v);
        }
    }
}

async fn stateful_post(st: &Arc<HttpState>, msg: Value, headers: &HeaderMap) -> Response {
    let accept = accept_sse(headers);
    let timeout = Duration::from_millis(st.cfg.request_timeout_ms);

    let sid_opt = headers
        .get("Mcp-Session-Id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    if let Some(sid) = sid_opt {
        let session = {
            let sessions = st.sessions.lock().await;
            sessions.get(&sid).cloned()
        };
        let Some(session) = session else {
            return httpx::json_response(
                StatusCode::NOT_FOUND,
                &json!({
                    "jsonrpc": "2.0",
                    "id": msg.get("id").cloned().unwrap_or(Value::Null),
                    "error": { "code": -32001, "message": "session expired or unknown" }
                }),
            );
        };
        session.last_used.store(now_ms(), Ordering::Relaxed);

        if jsonrpc::is_request(&msg) {
            let id = msg["id"].clone();
            match pipe_request(
                &session.bridge,
                msg,
                timeout,
                session.gets.load(Ordering::Relaxed) > 0,
            )
            .await
            {
                Ok((mut resp, mut bundle)) => {
                    st.intercept.to_client(&mut resp);
                    for b in bundle.iter_mut() {
                        st.intercept.to_client(b);
                    }
                    respond_result(resp, bundle, accept)
                }
                Err(e) => {
                    crate::metrics::inc_errors();
                    st.bridge_error_response(id, e)
                }
            }
        } else if jsonrpc::is_notification(&msg) {
            match session.bridge.notify(msg.to_string()).await {
                Ok(()) => httpx::accepted(),
                Err(e) => st.bridge_error_response(Value::Null, e),
            }
        } else if jsonrpc::is_response(&msg) {
            let _ = session.bridge.client_response(msg.to_string()).await;
            httpx::accepted()
        } else {
            httpx::json_response(
                StatusCode::BAD_REQUEST,
                &json!({ "error": "unrecognized JSON-RPC message shape" }),
            )
        }
    } else {
        // No session yet: must be an initialize.
        let is_init_req = jsonrpc::is_request(&msg) && msg["method"] == "initialize";
        if !is_init_req {
            return httpx::json_response(
                StatusCode::BAD_REQUEST,
                &json!({
                    "jsonrpc": "2.0",
                    "id": msg.get("id").cloned().unwrap_or(Value::Null),
                    "error": { "code": -32001, "message": "Mcp-Session-Id header required" }
                }),
            );
        }

        if st.sessions.lock().await.len() >= MAX_SESSIONS {
            return httpx::json_response(
                StatusCode::SERVICE_UNAVAILABLE,
                &json!({ "error": "too many sessions" }),
            );
        }

        let id = msg["id"].clone();
        let bridge = match Bridge::open(&st.factory, Mode::Pipe, st.cfg.request_timeout_ms).await {
            Ok(b) => b,
            Err(e) => return st.bridge_error_response(id, e),
        };
        let result = pipe_request(&bridge, msg, timeout, false).await;
        match result {
            Ok((mut resp, mut bundle)) => {
                st.intercept.to_client(&mut resp);
                for b in bundle.iter_mut() {
                    st.intercept.to_client(b);
                }
                let sid = uuid::Uuid::new_v4().simple().to_string();
                st.sessions.lock().await.insert(
                    sid.clone(),
                    Arc::new(Sess {
                        bridge,
                        last_used: AtomicU64::new(now_ms()),
                        gets: AtomicUsize::new(0),
                        replay: Mutex::new(VecDeque::with_capacity(64)),
                        seq: AtomicU64::new(0),
                    }),
                );
                crate::metrics::session_opened();
                let mut r = respond_result(resp, bundle, accept);
                if let Ok(v) = axum::http::HeaderValue::from_str(&sid) {
                    r.headers_mut().insert("Mcp-Session-Id", v);
                }
                r
            }
            Err(e) => {
                bridge.close().await;
                crate::metrics::inc_errors();
                st.bridge_error_response(id, e)
            }
        }
    }
}

async fn mcp_get(State(st): State<Arc<HttpState>>, req: Request) -> Response {
    let (parts, _) = req.into_parts();
    if !st.cfg.stateful {
        return httpx::json_response(
            StatusCode::METHOD_NOT_ALLOWED,
            &json!({ "error": "stateless mode has no standalone stream; POST messages instead" }),
        );
    }
    let Some(sid) = parts
        .headers
        .get("Mcp-Session-Id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
    else {
        return httpx::json_response(
            StatusCode::BAD_REQUEST,
            &json!({ "error": "Mcp-Session-Id header required" }),
        );
    };
    let session = {
        let sessions = st.sessions.lock().await;
        sessions.get(&sid).cloned()
    };
    let Some(session) = session else {
        return httpx::json_response(
            StatusCode::NOT_FOUND,
            &json!({ "error": "session expired or unknown" }),
        );
    };
    session.last_used.store(now_ms(), Ordering::Relaxed);
    session.gets.fetch_add(1, Ordering::Relaxed);

    // Last-Event-ID resumption: replay everything after the client's cursor.
    let since: Option<u64> = parts
        .headers
        .get("Last-Event-ID")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .or_else(|| {
            parts.uri.query().and_then(|q| {
                q.split('&').find_map(|kv| {
                    let (k, v) = kv.split_once('=')?;
                    (k == "lastEventId").then(|| v.to_string())
                })
            })
        })
        .and_then(|v| v.parse().ok());

    if let Some(cursor) = since {
        let replay: Vec<String> = {
            let replay = session.replay.lock().await;
            replay
                .iter()
                .filter(|(seq, _)| *seq > cursor)
                .map(|(seq, line)| format!("id: {seq}\n{}", httpx::sse_event(line)))
                .collect()
        };
        let (tx, resp) = httpx::sse_response();
        for chunk in replay {
            let _ = tx.send(chunk).await;
        }
        return resp;
    }

    let (tx, resp) = httpx::sse_response();
    let mut rx = session.bridge.events.subscribe();
    let bridge = session.bridge.clone();
    let sess = session.clone();
    tokio::spawn(async move {
        let session = sess;
        loop {
            let line = tokio::select! {
                r = rx.recv() => match r {
                    Ok(l) => l,
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                },
                _ = tokio::time::sleep(Duration::from_millis(500)) => {
                    if bridge.dead() { break }
                    continue;
                }
            };
            let keep = serde_json::from_str::<Value>(&line)
                .map(|v| jsonrpc::is_request(&v) || jsonrpc::is_notification(&v))
                .unwrap_or(false);
            if keep {
                let seq = session.seq.fetch_add(1, Ordering::Relaxed) + 1;
                {
                    let mut replay = session.replay.lock().await;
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
                    break;
                }
            }
        }
        drop(tx);
    });

    resp
}

async fn mcp_delete(State(st): State<Arc<HttpState>>, req: Request) -> Response {
    let (parts, _) = req.into_parts();
    let Some(sid) = parts
        .headers
        .get("Mcp-Session-Id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
    else {
        return httpx::json_response(
            StatusCode::BAD_REQUEST,
            &json!({ "error": "Mcp-Session-Id header required" }),
        );
    };
    let removed = st.sessions.lock().await.remove(&sid);
    match removed {
        Some(s) => {
            s.bridge.close().await;
            crate::metrics::session_closed();
            crate::log::info("session terminated");
            axum::response::Response::builder()
                .status(StatusCode::OK)
                .body(Body::empty())
                .unwrap()
        }
        None => httpx::json_response(
            StatusCode::NOT_FOUND,
            &json!({ "error": "unknown session" }),
        ),
    }
}

async fn health(State(st): State<Arc<HttpState>>, _req: Request) -> Response {
    if !st.cfg.health_check_server {
        return ok_response();
    }

    // server check: start one, initialize + ping, stop. Cached 10s.
    let mut cache = st.health_cache.lock().await;
    let fresh = matches!(&*cache, Some((at, _)) if at.elapsed() < Duration::from_secs(10));
    if !fresh {
        let result = check_server(&st.cfg, &st.factory).await;
        *cache = Some((Instant::now(), result));
    }
    match &*cache {
        Some((_, Ok(()))) => ok_response(),
        Some((_, Err(reason))) => axum::response::Response::builder()
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .body(Body::from(format!("unhealthy: {reason}")))
            .unwrap(),
        None => unreachable!(),
    }
}

fn ok_response() -> Response {
    axum::response::Response::builder()
        .status(StatusCode::OK)
        .body(Body::from("ok"))
        .unwrap()
}

async fn check_server(cfg: &Cfg, factory: &Factory) -> Result<(), String> {
    let bridge = Bridge::open(factory, Mode::Pipe, 10_000)
        .await
        .map_err(|e| e.to_string())?;
    let init = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": cfg.protocol_version,
            "capabilities": {},
            "clientInfo": { "name": "mcpbridge", "version": env!("CARGO_PKG_VERSION") }
        }
    });
    let r = async {
        bridge
            .request(init)
            .await
            .map_err(|e| format!("initialize failed: {e}"))?;
        bridge
            .request(json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" }))
            .await
            .map_err(|e| format!("ping failed: {e}"))?;
        Ok::<(), String>(())
    };
    let out = tokio::time::timeout(Duration::from_secs(10), r)
        .await
        .unwrap_or_else(|_| Err("server did not answer within 10s".to_string()));
    bridge.close().await;
    out
}

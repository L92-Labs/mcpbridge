// stdio/remote -> WebSocket listener. One backend per connection; text
// frames are JSON-RPC lines both ways.
use crate::args::Cfg;
use crate::backend::Factory;
use crate::bridge::{Bridge, Mode};
use crate::httpx::Guards;
use crate::intercept::Intercept;
use anyhow::Result;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::watch;

pub struct WsState {
    pub cfg: Arc<Cfg>,
    pub factory: Factory,
    pub intercept: Arc<Intercept>,
    pub guards: Arc<Guards>,
}

impl WsState {
    pub fn new(cfg: Arc<Cfg>, factory: Factory) -> Arc<WsState> {
        Arc::new(WsState {
            intercept: Arc::new(Intercept::from_cfg(&cfg)),
            guards: Guards::from_cfg(&cfg),
            cfg,
            factory,
        })
    }
}

pub fn router(state: Arc<WsState>) -> Router {
    let mut app = Router::new()
        .route(&state.cfg.message_path, get(ws_upgrade))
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
    let state = WsState::new(cfg.clone(), factory);
    let app = router(state.clone());

    let addr = format!("{}:{}", cfg.host, cfg.port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    crate::log::info_kv(
        "listening",
        json!({
            "addr": addr,
            "transport": "ws",
            "path": cfg.message_path,
            "backend": state.factory.describe(),
        }),
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(wait_shutdown(shutdown.clone()))
        .await?;
    Ok(())
}

async fn guard_middleware(
    State(st): State<Arc<WsState>>,
    req: Request,
    next: axum::middleware::Next,
) -> Response {
    crate::metrics::inc_requests();
    let origin = origin_of(req.headers());
    if let Some(r) = st
        .guards
        .check(req.method(), req.uri().path(), req.headers())
    {
        return st.guards.finish(r, origin.as_ref());
    }
    let resp = next.run(req).await;
    st.guards.finish(resp, origin.as_ref())
}

async fn wait_shutdown(mut rx: watch::Receiver<bool>) {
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

fn origin_of(headers: &HeaderMap) -> Option<HeaderValue> {
    headers.get(axum::http::header::ORIGIN).cloned()
}

async fn ws_upgrade(State(st): State<Arc<WsState>>, req: Request) -> Response {
    let (mut parts, _body) = req.into_parts();
    let ws = match WebSocketUpgrade::from_request_parts(&mut parts, &()).await {
        Ok(ws) => ws,
        Err(rej) => return rej.into_response(),
    };
    ws.on_upgrade(move |socket| async move {
        handle_socket(st, socket).await;
    })
}

async fn handle_socket(st: Arc<WsState>, mut socket: WebSocket) {
    let bridge = match Bridge::open(&st.factory, Mode::Pipe, st.cfg.request_timeout_ms).await {
        Ok(b) => b,
        Err(e) => {
            crate::log::info_kv("ws backend unavailable", json!({ "error": e.to_string() }));
            let err = json!({ "jsonrpc": "2.0", "id": Value::Null,
                "error": { "code": -32000, "message": "backend unavailable" } });
            let _ = socket.send(Message::Text(err.to_string().into())).await;
            return;
        }
    };

    let mut erx = bridge.events.subscribe();
    let intercept = st.intercept.clone();

    loop {
        tokio::select! {
            frame = socket.recv() => {
                let Some(Ok(frame)) = frame else { break };
                match frame {
                    Message::Text(t) => {
                        let mut msg: Value = match serde_json::from_str(&t) {
                            Ok(v) => v,
                            Err(e) => {
                                let err = json!({ "jsonrpc": "2.0", "id": Value::Null,
                                    "error": { "code": -32700, "message": format!("parse error: {e}") } });
                                if socket.send(Message::Text(err.to_string().into())).await.is_err() { break; }
                                continue;
                            }
                        };
                        if let Err(err_resp) = intercept.to_server(&mut msg) {
                            if socket.send(Message::Text(err_resp.to_string().into())).await.is_err() { break; }
                            continue;
                        }
                        if bridge.notify(msg.to_string()).await.is_err() {
                            break;
                        }
                    }
                    Message::Close(_) => break,
                    _ => {}
                }
            }
            out = erx.recv() => {
                let mut line = match out {
                    Ok(l) => l,
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                };
                if let Ok(mut v) = serde_json::from_str::<Value>(&line) {
                    intercept.to_client(&mut v);
                    line = v.to_string();
                }
                if socket.send(Message::Text(line.into())).await.is_err() {
                    break;
                }
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(500)) => {
                if bridge.dead() {
                    break;
                }
                continue;
            }
        }
    }

    bridge.close().await;
}

async fn health() -> Response {
    axum::response::Response::builder()
        .status(StatusCode::OK)
        .body(axum::body::Body::from("ok"))
        .unwrap()
}

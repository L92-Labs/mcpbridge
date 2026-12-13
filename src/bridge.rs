// Bridge: owns one backend session and exposes request/notify/response
// primitives to listeners.
//
// Two modes:
//  - Pipe  (1:1): used by SSE/WS listeners and stateful streamable sessions.
//          Raw pass-through: ids untouched, client responses forwarded blind.
//  - Shared (N:1): used by stateless streamable. One backend multiplexed
//          across all clients: request ids are remapped into a gateway-owned
//          space, responses routed back by id, and messages the server emits
//          while a request is in flight are bundled with that request's
//          answer (the "window"). Server->client requests are registered so
//          the client's reply POST can be forwarded back to the backend.
//
// Every queue here is bounded and every request has a timeout: the gateway
// cannot accumulate unbounded state, which is what makes the Node original
// balloon RAM.
use crate::backend::{Factory, Transport};
use crate::jsonrpc::{self, id_key, id_to_key};
use anyhow::{anyhow, Result};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, oneshot, Mutex};
use tokio::task::JoinHandle;

#[derive(Clone, Copy, PartialEq)]
pub enum Mode {
    Shared,
    Pipe,
}

const INBOUND_CAP: usize = 4096;

struct Pending {
    tx: oneshot::Sender<(String, Vec<String>)>,
    window: Mutex<Vec<String>>,
}

/// State that only exists in shared (N:1) mode.
struct SharedState {
    next_id: AtomicU64,
    /// progressToken (canonical) -> pending key
    tokens: Mutex<HashMap<String, String>>,
    /// ids of server->client requests awaiting the client's reply
    inbound: Mutex<HashSet<String>>,
}

pub struct Bridge {
    stdin: mpsc::Sender<String>,
    /// Raw backend output lines. Pipe-mode listeners subscribe to this.
    pub events: broadcast::Sender<String>,
    transport: Arc<Mutex<Option<Transport>>>,
    mode: Mode,
    timeout: Duration,
    pending: Arc<Mutex<HashMap<String, Pending>>>,
    shared: Option<Arc<SharedState>>,
    dispatcher: Mutex<Option<JoinHandle<()>>>,
    /// Set by close() or when the watcher notices the backend is gone.
    closed: Arc<AtomicBool>,
}

impl Bridge {
    /// Open a backend session through `factory` and wrap it in a Bridge.
    /// The broadcast channel is created here so the dispatcher (shared mode)
    /// or the caller's subscription (pipe mode) can attach before the
    /// transport starts producing.
    pub async fn open(factory: &Factory, mode: Mode, timeout_ms: u64) -> Result<Arc<Bridge>> {
        let (events, _) = broadcast::channel(1024);
        let transport = factory.open(events.clone()).await?;
        let stdin = transport.stdin().clone();

        let shared = if mode == Mode::Shared {
            Some(Arc::new(SharedState {
                next_id: AtomicU64::new(1),
                tokens: Mutex::new(HashMap::new()),
                inbound: Mutex::new(HashSet::new()),
            }))
        } else {
            None
        };

        let pending: Arc<Mutex<HashMap<String, Pending>>> = Arc::new(Mutex::new(HashMap::new()));

        let closed = Arc::new(AtomicBool::new(false));
        let transport = Arc::new(Mutex::new(Some(transport)));

        // The dispatcher runs in both modes: in shared mode it routes
        // remapped responses and bundles in-flight messages; in pipe mode
        // listeners read the raw broadcast, and the dispatcher only serves
        // the rare request() call (health checks, probes).
        let dispatcher = {
            let rx = events.subscribe();
            let inner = shared.clone().unwrap_or_else(|| {
                Arc::new(SharedState {
                    next_id: AtomicU64::new(1),
                    tokens: Mutex::new(HashMap::new()),
                    inbound: Mutex::new(std::collections::HashSet::new()),
                })
            });
            let stdin = stdin.clone();
            let pend = pending.clone();
            let closed2 = closed.clone();
            Some(tokio::spawn(dispatch_loop(rx, inner, stdin, pend, closed2)))
        };

        // Death watcher: flips `closed` when the backend goes away so every
        // pending request fails fast instead of hanging until timeout.
        {
            let t = transport.clone();
            let closed2 = closed.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    if closed2.load(Ordering::Relaxed) {
                        break;
                    }
                    let dead = match t.try_lock() {
                        Ok(g) => match g.as_ref() {
                            Some(t) => t.dead(),
                            None => true,
                        },
                        Err(_) => false, // contended: someone is closing us
                    };
                    if dead {
                        closed2.store(true, Ordering::SeqCst);
                        break;
                    }
                }
            });
        }

        Ok(Arc::new(Bridge {
            stdin,
            events,
            transport,
            mode,
            timeout: Duration::from_millis(timeout_ms),
            pending,
            shared,
            dispatcher: Mutex::new(dispatcher),
            closed,
        }))
    }

    pub fn dead(&self) -> bool {
        self.closed.load(Ordering::Relaxed)
    }

    /// Send a JSON-RPC request; resolves with the backend's answer plus every
    /// message the backend emitted while the request was in flight.
    /// (Shared mode remaps ids; pipe mode matches on the original id.)
    pub async fn request(&self, mut msg: Value) -> Result<(Value, Vec<Value>)> {
        let orig_id = msg
            .get("id")
            .cloned()
            .ok_or_else(|| anyhow!("request() without id"))?;
        let key = if self.mode == Mode::Shared {
            let shared = self.shared.as_ref().unwrap();
            let n = shared.next_id.fetch_add(1, Ordering::Relaxed);
            let wire_id = Value::String(format!("gw{n}"));
            msg["id"] = wire_id.clone();
            id_to_key(&wire_id)
        } else {
            id_key(&msg).unwrap()
        };

        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(
            key.clone(),
            Pending {
                tx,
                window: Mutex::new(Vec::new()),
            },
        );

        // progressToken scoping (shared mode only).
        if let Some(shared) = &self.shared {
            if let Some(tok) = jsonrpc::progress_token(&msg) {
                shared
                    .tokens
                    .lock()
                    .await
                    .insert(id_to_key(tok), key.clone());
            }
        }

        if self.stdin.send(msg.to_string()).await.is_err() {
            self.pending.lock().await.remove(&key);
            return Err(anyhow!("backend stdin closed"));
        }

        let outcome = tokio::time::timeout(self.timeout, rx).await;
        if let Some(shared) = &self.shared {
            shared.tokens.lock().await.retain(|_, v| *v != key);
        }
        match outcome {
            Ok(Ok((resp_line, bundle))) => {
                let mut resp: Value =
                    serde_json::from_str(&resp_line).map_err(|e| anyhow!("bad response: {e}"))?;
                resp["id"] = orig_id;
                let bundle = bundle
                    .iter()
                    .filter_map(|l| serde_json::from_str(l).ok())
                    .collect();
                Ok((resp, bundle))
            }
            Ok(Err(_)) => Err(anyhow!("backend dropped the request")),
            Err(_) => {
                self.pending.lock().await.remove(&key);
                Err(anyhow!(
                    "backend timed out after {:?} waiting for id {orig_id}",
                    self.timeout
                ))
            }
        }
    }

    /// Forward a notification (or any method-bearing, id-less message).
    pub async fn notify(&self, line: String) -> Result<()> {
        self.stdin
            .send(line)
            .await
            .map_err(|_| anyhow!("backend stdin closed"))
    }

    /// A client sent a response (reply to a server->client request).
    /// Returns true if it was routed to the backend.
    pub async fn client_response(&self, line: String) -> bool {
        if let Some(shared) = &self.shared {
            let routed = match serde_json::from_str::<Value>(&line) {
                Ok(v) => match id_key(&v) {
                    Some(k) => shared.inbound.lock().await.remove(&k),
                    None => false,
                },
                Err(_) => false,
            };
            if !routed {
                return false;
            }
        }
        // Pipe mode: 1:1 — any client response belongs to the backend.
        self.stdin.send(line).await.is_ok()
    }

    /// Kill / tear down the backend and stop internal tasks.
    pub async fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        if let Some(h) = self.dispatcher.lock().await.take() {
            h.abort();
        }
        if let Some(t) = self.transport.lock().await.take() {
            t.close().await;
        }
    }
}

async fn dispatch_loop(
    mut rx: broadcast::Receiver<String>,
    shared: Arc<SharedState>,
    stdin: mpsc::Sender<String>,
    pending: Arc<Mutex<HashMap<String, Pending>>>,
    closed: Arc<AtomicBool>,
) {
    loop {
        let line = tokio::select! {
            r = rx.recv() => match r {
                Ok(l) => l,
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    crate::log::info_kv(
                        "backend fan-out lagged; messages dropped",
                        serde_json::json!({ "dropped": n }),
                    );
                    continue;
                }
                Err(broadcast::error::RecvError::Closed) => break,
            },
            _ = tokio::time::sleep(Duration::from_millis(500)) => {
                if closed.load(Ordering::Relaxed) {
                    // Backend is gone: fail every pending request with a
                    // proper JSON-RPC error so clients don't hang.
                    let mut pend = pending.lock().await;
                    for (key, p) in pend.drain() {
                        let id = serde_json::from_str::<Value>(&key[2..])
                            .map(|v| v)
                            .unwrap_or(Value::String(key.clone()));
                        let err = crate::jsonrpc::error_response(
                            id,
                            -32001,
                            "mcpbridge: backend went away",
                        );
                        let _ = p.tx.send((err.to_string(), Vec::new()));
                    }
                    break;
                }
                continue;
            }
        };
        let msg: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(_) => {
                crate::log::debug_kv("dropping non-JSON backend line", Value::String(line));
                continue;
            }
        };

        if jsonrpc::is_response(&msg) {
            let key = id_key(&msg).unwrap();
            let found = pending.lock().await.remove(&key);
            if let Some(p) = found {
                let bundle = p.window.lock().await.clone();
                let _ = p.tx.send((line, bundle));
            } else {
                crate::log::debug_kv("unmatched backend response", Value::String(line));
            }
            continue;
        }

        if jsonrpc::is_request(&msg) {
            let key = id_key(&msg).unwrap();
            let mut inbound = shared.inbound.lock().await;
            if inbound.len() >= INBOUND_CAP {
                inbound.clear();
            }
            inbound.insert(key);
            drop(inbound);
        }

        // Which open request windows should see this message?
        let targets: Vec<String> = if let Some(tok) = jsonrpc::progress_token(&msg) {
            match shared.tokens.lock().await.get(&id_to_key(tok)) {
                Some(k) => vec![k.clone()],
                None => Vec::new(),
            }
        } else {
            pending.lock().await.keys().cloned().collect()
        };

        if targets.is_empty() {
            if jsonrpc::is_request(&msg) {
                // Nobody to answer this; tell the backend so it doesn't hang.
                let err = jsonrpc::error_response(
                    msg["id"].clone(),
                    -32601,
                    "mcpbridge: no client attached for a server-initiated request",
                );
                let _ = stdin.send(err.to_string()).await;
            } else if jsonrpc::is_notification(&msg) {
                crate::log::debug_kv("notification with no open window", Value::String(line));
            }
            continue;
        }

        let pend = pending.lock().await;
        for k in targets {
            if let Some(p) = pend.get(&k) {
                p.window.lock().await.push(line.clone());
            }
        }
    }
}

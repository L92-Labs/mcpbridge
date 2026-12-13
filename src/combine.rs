// CombinedBridge: several backend servers behind one MCP endpoint
// (nested mcpServers in a config file).
//
// The Bridge that wraps this transport already owns id remapping and
// in-flight message bundling; CombinedBridge only:
//   - fans `initialize` out and merges answers (lowest protocol version,
//     union capabilities, instructions joined per server)
//   - merges tools/prompts/resources lists, first-wins on name conflicts
//     (logged once), applying each server's toolPrefix on the way out
//   - routes tools/call / prompts/get / resources/read to the owner found
//     during the last list merge
//   - broadcasts notifications, and re-emits server->client requests with
//     remapped ids so replies route back to the right server
//   - answers ping locally; drops servers that fail or die while at least
//     one remains
use crate::backend::Factory;
use crate::bridge::Bridge;
use anyhow::{anyhow, Result};
use futures_util::stream::select_all;
use futures_util::StreamExt;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc, Mutex};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::BroadcastStream;

const PROTOCOL_ORDER: [&str; 5] = [
    "2024-11-05",
    "2025-03-26",
    "2025-06-18",
    "2025-11-25",
    "2026-07-28",
];

struct Sub {
    name: String,
    prefix: Option<String>,
    bridge: Arc<Bridge>,
    dead: AtomicBool,
}

impl Sub {
    fn alive(&self) -> bool {
        !self.dead.load(Ordering::Relaxed) && !self.bridge.dead()
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Init,
    List,
    Route(usize),
    First,
}

struct Pending {
    kind: Kind,
    method: String,
    parts: Mutex<Vec<(usize, Value)>>,
    waiting: Vec<usize>,
}

struct Inner {
    subs: Vec<Sub>,
    pending: Mutex<HashMap<String, Pending>>,
    /// emitted (prefixed) name/uri -> owning sub index
    owners: Mutex<HashMap<String, usize>>,
    /// remapped server->client request id -> (sub index, original id)
    inbound: Mutex<HashMap<String, (usize, Value)>>,
    conflicts_logged: AtomicBool,
    next_seq: AtomicU64,
}

pub struct CombinedBridge {
    pub stdin: mpsc::Sender<String>,
    pub events: broadcast::Sender<String>,
    inner: Arc<Inner>,
    closed: Arc<AtomicBool>,
    pump: Mutex<Option<JoinHandle<()>>>,
}

impl CombinedBridge {
    pub async fn open(
        factories: Arc<Vec<(String, Option<String>, Factory)>>,
        events: broadcast::Sender<String>,
    ) -> Result<CombinedBridge> {
        let mut subs = Vec::new();
        for (name, prefix, factory) in factories.iter() {
            match Bridge::open(factory, crate::bridge::Mode::Pipe, 60_000).await {
                Ok(b) => subs.push(Sub {
                    name: name.clone(),
                    prefix: prefix.clone(),
                    bridge: b,
                    dead: AtomicBool::new(false),
                }),
                Err(e) => crate::log::info_kv(
                    "combined server failed to start; excluding",
                    json!({ "server": name, "error": e.to_string() }),
                ),
            }
        }
        if subs.is_empty() {
            return Err(anyhow!("no combined server could start"));
        }

        let inner = Arc::new(Inner {
            subs,
            pending: Mutex::new(HashMap::new()),
            owners: Mutex::new(HashMap::new()),
            inbound: Mutex::new(HashMap::new()),
            conflicts_logged: AtomicBool::new(false),
            next_seq: AtomicU64::new(1),
        });

        let (stdin_tx, stdin_rx) = mpsc::channel::<String>(256);
        let closed = Arc::new(AtomicBool::new(false));

        let pump = {
            let inner = inner.clone();
            let events = events.clone();
            let closed = closed.clone();
            tokio::spawn(async move { pump_loop(inner, events, closed).await })
        };

        {
            let inner = inner.clone();
            let events = events.clone();
            let closed = closed.clone();
            tokio::spawn(async move { stdin_loop(inner, events, closed, stdin_rx).await });
        }

        Ok(CombinedBridge {
            stdin: stdin_tx,
            events,
            inner,
            closed,
            pump: Mutex::new(Some(pump)),
        })
    }

    pub fn dead(&self) -> bool {
        self.closed.load(Ordering::Relaxed) || self.inner.subs.iter().all(|s| !s.alive())
    }

    pub async fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        if let Some(h) = self.pump.lock().await.take() {
            h.abort();
        }
        for s in &self.inner.subs {
            s.bridge.close().await;
        }
    }
}

async fn pump_loop(inner: Arc<Inner>, events: broadcast::Sender<String>, closed: Arc<AtomicBool>) {
    let mut streams = Vec::new();
    for (i, s) in inner.subs.iter().enumerate() {
        let rx = s.bridge.events.subscribe();
        let s: futures_util::stream::BoxStream<'static, (usize, String)> = Box::pin(
            BroadcastStream::new(rx)
                .filter_map(move |r| async move { r.ok().map(|line| (i, line)) }),
        );
        streams.push(s);
    }
    let mut all = select_all(streams);

    while let Some((i, line)) = all.next().await {
        if closed.load(Ordering::SeqCst) {
            return;
        }
        let Ok(mut msg) = serde_json::from_str::<Value>(&line) else {
            continue;
        };

        if crate::jsonrpc::is_response(&msg) {
            handle_sub_response(&inner, i, &msg, &events).await;
        } else if crate::jsonrpc::is_request(&msg) {
            // Server -> client request: remap id so the reply comes back here.
            let seq = inner.next_seq.fetch_add(1, Ordering::Relaxed);
            let remapped = format!("s{i}c{seq}");
            let orig_id = msg["id"].clone();
            msg["id"] = Value::String(remapped.clone());
            inner.inbound.lock().await.insert(remapped, (i, orig_id));
            let _ = events.send(msg.to_string());
        } else if crate::jsonrpc::is_notification(&msg) {
            let _ = events.send(msg.to_string());
        }
    }
}

async fn handle_sub_response(
    inner: &Arc<Inner>,
    i: usize,
    msg: &Value,
    events: &broadcast::Sender<String>,
) {
    // Leg ids are strings we minted ("c{idx}:{gw_key}"); match on the RAW id,
    // not the canonical key form (which would double-prefix with "s:").
    let raw_id = msg.get("id").and_then(|v| v.as_str()).unwrap_or_default();
    let Some(rest) = raw_id.strip_prefix(&format!("c{i}:")) else {
        return; // not ours
    };
    let gw_key = rest.to_string();

    let mut pend = inner.pending.lock().await;
    let Some(p) = pend.get_mut(&gw_key) else {
        return;
    };

    match p.kind {
        Kind::Route(idx) => {
            if i != idx {
                return;
            }
            let mut out = msg.clone();
            out["id"] = id_from_gw_key(&gw_key);
            let _ = events.send(out.to_string());
            pend.remove(&gw_key);
        }
        Kind::First => {
            let mut out = msg.clone();
            out["id"] = id_from_gw_key(&gw_key);
            let _ = events.send(out.to_string());
            pend.remove(&gw_key);
        }
        Kind::Init | Kind::List => {
            p.parts.lock().await.push((i, msg.clone()));
            // Complete when every leg answered or died.
            let answered: Vec<usize> = p.parts.lock().await.iter().map(|(k, _)| *k).collect();
            let done = p
                .waiting
                .iter()
                .all(|&j| j == i || answered.contains(&j) || !inner.subs[j].alive());
            if done {
                let mut parts = p.parts.lock().await.clone();
                // Deterministic first-wins: merge in declaration order, not
                // arrival order.
                parts.sort_by_key(|(i, _)| *i);
                let kind = p.kind;
                let method = p.method.clone();
                pend.remove(&gw_key);
                drop(pend);

                let out = match kind {
                    Kind::Init => merge_init(inner, &parts),
                    _ => merge_list(inner, &parts, &method).await,
                };
                let mut out = out;
                if out.get("result").is_none() && out.get("error").is_none() {
                    out["error"] = json!({ "code": -32000, "message": "combined merge failed" });
                }
                out["id"] = id_from_gw_key(&gw_key);
                let _ = events.send(out.to_string());
            }
        }
    }
}

fn id_from_gw_key(gw_key: &str) -> Value {
    // Pipe-mode Bridge keys are canonical ("s:<orig>" / "n:<orig>"); restore
    // the original. Shared-mode keys are the raw gw ids ("gw123").
    if let Some(rest) = gw_key.strip_prefix("s:") {
        Value::String(rest.to_string())
    } else if let Some(rest) = gw_key.strip_prefix("n:") {
        rest.parse::<i64>().map(Value::from).unwrap_or(Value::Null)
    } else {
        Value::String(gw_key.to_string())
    }
}

fn merge_init(inner: &Arc<Inner>, parts: &[(usize, Value)]) -> Value {
    let ok: Vec<&(usize, Value)> = parts
        .iter()
        .filter(|(_, v)| v.get("result").is_some())
        .collect();
    if ok.is_empty() {
        return json!({
            "error": { "code": -32000, "message": "no combined server answered initialize" }
        });
    }
    let version = ok
        .iter()
        .filter_map(|(_, v)| {
            v.pointer("/result/protocolVersion")
                .and_then(|x| x.as_str())
        })
        .filter_map(|s| {
            PROTOCOL_ORDER
                .iter()
                .position(|p| *p == s)
                .map(|ix| (ix, s))
        })
        .min_by_key(|(ix, _)| *ix)
        .map(|(_, s)| Value::String(s.to_string()))
        .unwrap_or_else(|| json!("2024-11-05"));

    let mut caps = Map::new();
    for (_, v) in &ok {
        if let Some(c) = v
            .pointer("/result/capabilities")
            .and_then(|c| c.as_object())
        {
            for (k, val) in c {
                caps.entry(k.clone()).or_insert_with(|| val.clone());
            }
        }
    }

    let mut instructions = String::new();
    for (idx, v) in &ok {
        if let Some(text) = v.pointer("/result/instructions").and_then(|x| x.as_str()) {
            if !text.trim().is_empty() {
                instructions.push_str(&format!("## {}\n{text}\n\n", inner.subs[*idx].name));
            }
        }
    }

    let server_info = ok
        .iter()
        .filter_map(|(_, v)| v.pointer("/result/serverInfo").cloned())
        .next()
        .unwrap_or(json!({ "name": "mcpbridge-combined", "version": "0" }));

    let mut result = json!({
        "protocolVersion": version,
        "capabilities": Value::Object(caps),
        "serverInfo": server_info,
    });
    if !instructions.is_empty() {
        result["instructions"] = Value::String(instructions.trim_end().to_string());
    }
    json!({ "result": result })
}

async fn merge_list(inner: &Arc<Inner>, parts: &[(usize, Value)], method: &str) -> Value {
    let key = match method {
        "resources/templates/list" => "resourceTemplates",
        "resources/list" => "resources",
        "prompts/list" => "prompts",
        _ => "tools",
    };
    let id_field = match method {
        "resources/templates/list" => "uriTemplate",
        "resources/list" => "uri",
        _ => "name",
    };

    let mut merged: Vec<Value> = Vec::new();
    let mut seen: Vec<String> = Vec::new();
    let mut owners = inner.owners.lock().await;
    for (idx, v) in parts {
        let Some(items) = v
            .pointer(&format!("/result/{key}"))
            .and_then(|x| x.as_array())
        else {
            continue;
        };
        for item in items {
            let Some(id) = item
                .get(id_field)
                .and_then(|v| v.as_str())
                .map(str::to_string)
            else {
                continue;
            };
            if seen.contains(&id) {
                if !inner.conflicts_logged.swap(true, Ordering::Relaxed) {
                    crate::log::info(
                        "duplicate entries across combined servers are hidden (first server wins; set toolPrefix to keep both)",
                    );
                }
                continue;
            }
            let mut item = item.clone();
            if let Some(prefix) = &inner.subs[*idx].prefix {
                if let Some(name) = item
                    .get_mut(id_field)
                    .and_then(|n| n.as_str())
                    .map(str::to_string)
                {
                    item[id_field] = Value::String(format!("{prefix}{name}"));
                }
            }
            seen.push(id);
            owners.insert(seen.last().unwrap().clone(), *idx);
            merged.push(item);
        }
    }
    json!({ "result": { key: merged } })
}

async fn stdin_loop(
    inner: Arc<Inner>,
    events: broadcast::Sender<String>,
    closed: Arc<AtomicBool>,
    mut rx: mpsc::Receiver<String>,
) {
    while let Some(line) = rx.recv().await {
        if closed.load(Ordering::SeqCst) {
            return;
        }
        let Ok(msg) = serde_json::from_str::<Value>(&line) else {
            continue;
        };

        if crate::jsonrpc::is_response(&msg) {
            // Reply to a server->client request; undo the s{i}c{seq} remap.
            let key = crate::jsonrpc::id_key(&msg).unwrap_or_default();
            let route = key
                .strip_prefix('s')
                .and_then(|rest| rest.split_once('c'))
                .and_then(|(idx, _rem)| idx.parse::<usize>().ok().map(|ix| (ix, key.clone())));
            if let Some((_idx, full_key)) = route {
                if let Some((orig_sub, orig_id)) = inner.inbound.lock().await.remove(&full_key) {
                    let mut out = msg.clone();
                    out["id"] = orig_id;
                    if let Some(s) = inner.subs.get(orig_sub) {
                        let _ = s.bridge.notify(out.to_string()).await;
                    }
                }
            }
            continue;
        }

        if crate::jsonrpc::is_notification(&msg) {
            for s in inner.subs.iter().filter(|s| s.alive()) {
                let _ = s.bridge.notify(msg.to_string()).await;
            }
            continue;
        }

        if !crate::jsonrpc::is_request(&msg) {
            continue;
        }
        let gw_key = crate::jsonrpc::id_key(&msg).unwrap();
        let orig_id = msg["id"].clone();
        let method = crate::jsonrpc::method_name(&msg).unwrap_or("").to_string();

        match method.as_str() {
            "initialize" => {
                fan_out(&inner, &events, &msg, gw_key, Kind::Init, method.clone()).await
            }
            "tools/list" | "prompts/list" | "resources/list" | "resources/templates/list" => {
                fan_out(&inner, &events, &msg, gw_key, Kind::List, method.clone()).await
            }
            "ping" => {
                let out = json!({ "jsonrpc": "2.0", "id": orig_id, "result": {} });
                let _ = events.send(out.to_string());
            }
            "tools/call"
            | "prompts/get"
            | "resources/read"
            | "resources/subscribe"
            | "resources/unsubscribe" => {
                let id_field = match method.as_str() {
                    "tools/call" | "prompts/get" => "/params/name",
                    _ => "/params/uri",
                };
                let raw = msg
                    .pointer(id_field)
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let mut owner = inner.owners.lock().await.get(&raw).copied();
                if owner.is_none() {
                    // No list merge yet (or new name): fall back to prefix
                    // matching so calls still route without a prior list.
                    owner = inner.subs.iter().position(|s| {
                        s.prefix
                            .as_ref()
                            .map(|p| raw.starts_with(p.as_str()))
                            .unwrap_or(false)
                    });
                }
                match owner {
                    Some(idx) => {
                        let mut out = msg.clone();
                        // Remap the id so the sub's answer is recognizable.
                        out["id"] = Value::String(format!("c{idx}:{gw_key}"));
                        if let Some(prefix) = &inner.subs[idx].prefix {
                            if let Some(stripped) = raw.strip_prefix(prefix.as_str()) {
                                out.pointer_mut(id_field)
                                    .map(|v| *v = Value::String(stripped.to_string()));
                            }
                        }
                        route_one(&inner, &events, gw_key, idx, out).await;
                    }
                    None => {
                        let err = crate::jsonrpc::error_response(
                            orig_id,
                            -32602,
                            &format!("Unknown: {raw}"),
                        );
                        let _ = events.send(err.to_string());
                    }
                }
            }
            _ => fan_out(&inner, &events, &msg, gw_key, Kind::First, method.clone()).await,
        }
    }
}

async fn route_one(
    inner: &Arc<Inner>,
    events: &broadcast::Sender<String>,
    gw_key: String,
    idx: usize,
    msg: Value,
) {
    let pending = Pending {
        kind: Kind::Route(idx),
        method: String::new(),
        parts: Mutex::new(Vec::new()),
        waiting: vec![idx],
    };
    inner.pending.lock().await.insert(gw_key.clone(), pending);
    if let Some(s) = inner.subs.get(idx) {
        if s.bridge.notify(msg.to_string()).await.is_err() {
            s.dead.store(true, Ordering::Relaxed);
            inner.pending.lock().await.remove(&gw_key);
            let err = json!({
                "error": { "code": -32000, "message": "combined server went away" }
            });
            let mut err = err;
            err["id"] = id_from_gw_key(&gw_key);
            let _ = events.send(err.to_string());
        }
    }
}

async fn fan_out(
    inner: &Arc<Inner>,
    events: &broadcast::Sender<String>,
    msg: &Value,
    gw_key: String,
    kind: Kind,
    method: String,
) {
    let waiting: Vec<usize> = inner
        .subs
        .iter()
        .enumerate()
        .filter(|(_, s)| s.alive())
        .map(|(i, _)| i)
        .collect();
    if waiting.is_empty() {
        let mut err = json!({
            "error": { "code": -32000, "message": "no combined server is alive" }
        });
        err["id"] = id_from_gw_key(&gw_key);
        let _ = events.send(err.to_string());
        return;
    }
    let pending = Pending {
        kind,
        method,
        parts: Mutex::new(Vec::new()),
        waiting,
    };
    let waiting_list = pending.waiting.clone();
    inner.pending.lock().await.insert(gw_key.clone(), pending);
    for idx in waiting_list {
        let mut out = msg.clone();
        out["id"] = Value::String(format!("c{idx}:{gw_key}"));
        if let Some(s) = inner.subs.get(idx) {
            if s.bridge.notify(out.to_string()).await.is_err() {
                s.dead.store(true, Ordering::Relaxed);
            }
        }
    }
}

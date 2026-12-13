// --config mode: one port, many servers, each at /<name> (or a custom path).
// Builds a merged axum Router from per-server listener routers; a server
// with "outputTransport": "stdio" is relayed on the gateway's own
// stdin/stdout instead (for desktop clients that launch the gateway).
use crate::args::{Cfg, ConfigOverrides, Cors, Input, Output};
use crate::backend::Factory;
use crate::config::{to_cfg, FileGateway, FileServer};
use anyhow::{bail, Result};
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use serde_json::json;
use std::sync::Arc;
use tokio::sync::watch;

fn base_cfg(ov: &ConfigOverrides, port: u16) -> Cfg {
    Cfg {
        input: Input::Stdio(String::new()), // overwritten per server
        output: Output::Sse,
        port,
        host: ov.host.clone().unwrap_or_else(|| "0.0.0.0".to_string()),
        base_url: None,
        sse_path: "/sse".to_string(),
        message_path: "/message".to_string(),
        streamable_http_path: "/mcp".to_string(),
        stateful: false,
        session_timeout_ms: None,
        protocol_version: ov
            .protocol_version
            .clone()
            .unwrap_or_else(|| "2024-11-05".to_string()),
        request_timeout_ms: ov.request_timeout_ms.unwrap_or(600_000),
        headers: Vec::new(),
        bearer: None,
        cors: Cors::Off,
        health_endpoints: Vec::new(),
        health_check_server: ov.health_check_server.unwrap_or(false),
        tool_prefix: None,
        tools: None,
        api_keys: ov.api_keys.clone(),
        log_level: ov.log_level.unwrap_or(crate::log::Level::Info),
        log_format: ov.log_format.unwrap_or(crate::log::Fmt::Text),
        exit_with_process: ov.exit_with_process,
        child_idle_timeout_ms: ov.child_idle_timeout_ms,
        metrics_path: None,
    }
}

fn sub_factory(
    fs: &FileServer,
    gw: &FileGateway,
    base: &Cfg,
    client: reqwest::Client,
) -> Result<(String, Option<String>, Factory)> {
    if fs.combined.is_some() {
        bail!(
            "server '{}': combined servers cannot be nested (one level deep)",
            fs.name
        );
    }
    let c = to_cfg(fs, gw, base)?;
    Ok((
        fs.name.clone(),
        fs.tool_prefix.clone(),
        Factory::from_cfg(&c, client),
    ))
}

fn combined_cfg(fs: &FileServer, gw: &FileGateway, base: &Cfg) -> Cfg {
    let mut c = base.clone();
    c.output = fs
        .output_transport
        .or(gw.default_output)
        .unwrap_or(Output::Sse);
    c.stateful = fs.stateful.unwrap_or(false);
    c.session_timeout_ms = fs.session_timeout_ms;
    c.request_timeout_ms = fs.request_timeout_ms.unwrap_or(base.request_timeout_ms);
    c.protocol_version = fs
        .protocol_version
        .clone()
        .unwrap_or_else(|| base.protocol_version.clone());
    c.headers = fs.headers.clone();
    c.bearer = fs.bearer.clone();
    c.cors = fs.cors.clone().unwrap_or(Cors::Off);
    c.health_endpoints = fs.health_endpoints.clone();
    c.tool_prefix = fs.tool_prefix.clone();
    c.tools = fs.tools.clone();
    if let Some(keys) = &fs.api_keys {
        c.api_keys = keys.iter().cloned().collect();
    }
    c
}

pub struct Mount {
    pub router: Router,
    /// Number of stdio-output relays the caller must spawn (0 or 1).
    pub stdio_relay: Option<(Arc<Cfg>, Factory)>,
}

pub fn build(gw: &FileGateway, ov: &ConfigOverrides, client: reqwest::Client) -> Result<Mount> {
    let port = ov.port.or(gw.port).unwrap_or(8000);
    let base = base_cfg(ov, port);

    let mut top = Router::new();
    let mut used_paths: Vec<(String, String)> = Vec::new(); // (path, owner)
    let mut stdio_relay = None;

    for fs in &gw.servers {
        if fs.disabled {
            continue;
        }
        let prefix = normalize(&fs.path.clone().unwrap_or_else(|| format!("/{}", fs.name)));
        if prefix == "/" {
            bail!(
                "server '{}': use \"path\" or a name that can be part of a URL",
                fs.name
            );
        }

        let c = if fs.combined.is_some() {
            combined_cfg(fs, gw, &base)
        } else {
            to_cfg(fs, gw, &base)?
        };

        let factory = if let Some(nested) = &fs.combined {
            let mut subs = Vec::new();
            for sub in &nested.servers {
                if sub.disabled {
                    continue;
                }
                subs.push(sub_factory(sub, &nested, &base, client.clone())?);
            }
            if subs.is_empty() {
                bail!(
                    "server '{}': combined entry has no enabled servers",
                    fs.name
                );
            }
            Factory::Combined(Arc::new(subs), client.clone())
        } else {
            Factory::from_cfg(&c, client.clone())
        };

        // Register this server's endpoints for conflict detection.
        let endpoints: Vec<String> = match c.output {
            Output::StreamableHttp => vec![format!("{}{}", prefix, c.streamable_http_path)],
            Output::Sse => vec![
                format!("{}{}", prefix, c.sse_path),
                format!("{}{}", prefix, c.message_path),
            ],
            Output::Ws => vec![format!("{}{}", prefix, c.message_path)],
            Output::Stdio => vec![],
        };
        for ep in &endpoints {
            if used_paths.iter().any(|(p, _)| p == ep) {
                bail!("path conflict: {ep} is served by more than one server");
            }
            used_paths.push((ep.clone(), fs.name.clone()));
        }
        for h in &c.health_endpoints {
            let hp = format!("{}{h}", prefix);
            if used_paths.iter().any(|(p, _)| p == &hp) {
                bail!("path conflict: {hp} is served by more than one server");
            }
            used_paths.push((hp, fs.name.clone()));
        }

        let output = c.output;
        let child = match output {
            Output::Stdio => {
                if stdio_relay.is_some() {
                    bail!("only one server may use \"outputTransport\": \"stdio\"");
                }
                stdio_relay = Some((Arc::new(c), factory));
                continue;
            }
            Output::StreamableHttp => {
                let st = crate::srv_http::HttpState::new(Arc::new(c), factory);
                crate::srv_http::spawn_supervisor(st.clone(), watch::channel(false).1);
                crate::srv_http::router(st)
            }
            Output::Sse => {
                let st = crate::srv_sse::SseState::new(Arc::new(c), factory);
                crate::srv_sse::router(st)
            }
            Output::Ws => {
                let st = crate::srv_ws::WsState::new(Arc::new(c), factory);
                crate::srv_ws::router(st)
            }
        };
        top = top.nest(&prefix, child);
        crate::log::info_kv(
            "server mounted",
            json!({ "path": prefix, "name": fs.name, "output": format!("{output:?}") }),
        );
    }

    if stdio_relay.is_none() && used_paths.is_empty() {
        bail!("config has no enabled servers");
    }

    // Gateway-level health endpoints.
    let mut gw_health: Vec<String> = ov.health_endpoints.clone();
    for h in &gw.health_endpoints {
        gw_health.push(normalize(h));
    }
    for h in gw_health {
        if used_paths.iter().any(|(p, _)| p == &h) {
            bail!("path conflict: gateway health endpoint {h} collides with a server");
        }
        top = top.route(
            &h,
            get(|| async {
                Response::builder()
                    .status(StatusCode::OK)
                    .body(axum::body::Body::from("ok"))
                    .unwrap()
            }),
        );
    }

    // Metrics.
    if let Some(m) = ov.metrics_path.clone().or_else(|| gw.metrics.clone()) {
        top = top.route(&normalize(&m), get(|| async { crate::metrics::render() }));
    }

    Ok(Mount {
        router: top,
        stdio_relay,
    })
}

fn normalize(p: &str) -> String {
    let mut p = p.to_string();
    if !p.starts_with('/') {
        p.insert(0, '/');
    }
    while p.len() > 1 && p.ends_with('/') {
        p.pop();
    }
    p
}

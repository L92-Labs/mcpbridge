// Client for remote Streamable HTTP MCP servers (2025-03-26 and later):
// POST per message (JSON or SSE response), Mcp-Session-Id tracking,
// a GET push stream for server-initiated traffic, DELETE on close.
use crate::backend::{CloseFuture, RemotePipe};
use anyhow::Result;
use eventsource_stream::Eventsource;
use futures_util::StreamExt;
use reqwest::header::{HeaderMap, ACCEPT, CONTENT_TYPE};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};

const SESSION_HEADER: &str = "Mcp-Session-Id";

pub async fn open(
    client: &reqwest::Client,
    url: &str,
    headers: &HeaderMap,
    events: broadcast::Sender<String>,
) -> Result<RemotePipe> {
    let (closed_tx, closed_rx) = watch::channel(false);
    let (session_tx, session_rx) = watch::channel(Option::<String>::None);
    let get_started = Arc::new(AtomicBool::new(false));

    // stdin poster: one POST per outgoing line, response inlined.
    let (stdin_tx, mut stdin_rx) = mpsc::channel::<String>(256);
    {
        let client = client.clone();
        let headers = headers.clone();
        let url = url.to_string();
        let events = events.clone();
        let session_rx = session_rx.clone();
        let session_tx = session_tx.clone();
        let get_started = get_started.clone();
        let closed_end = closed_tx.clone();
        let closed_for_get = closed_tx.clone();
        let mut closed = closed_tx.subscribe();
        tokio::spawn(async move {
            loop {
                let line = tokio::select! {
                    _ = closed.changed() => {
                        if *closed.borrow() { break } else { continue }
                    }
                    l = stdin_rx.recv() => match l {
                        Some(l) => l,
                        None => break,
                    }
                };

                let mut req = client
                    .post(&url)
                    .headers(headers.clone())
                    .header(ACCEPT, "application/json, text/event-stream")
                    .header(CONTENT_TYPE, "application/json")
                    .body(line);
                if let Some(sid) = session_rx.borrow().clone() {
                    req = req.header(SESSION_HEADER, sid);
                }
                let resp = match req.send().await {
                    Ok(r) => r,
                    Err(e) => {
                        crate::log::info_kv(
                            "POST to remote Streamable HTTP server failed",
                            serde_json::json!({ "error": e.to_string() }),
                        );
                        continue;
                    }
                };
                let status = resp.status();
                if status.as_u16() == 404 {
                    crate::log::info("remote server ended the session (404)");
                    let _ = closed_end.send(true);
                    break;
                }
                if !status.is_success() {
                    crate::log::info_kv(
                        "remote Streamable HTTP server returned an error",
                        serde_json::json!({ "status": status.as_u16() }),
                    );
                    let _ = resp.bytes().await;
                    continue;
                }

                // First successful response establishes the session.
                if let Some(sid) = resp
                    .headers()
                    .get(SESSION_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string)
                {
                    if session_tx.send(Some(sid)).is_ok()
                        && !get_started.swap(true, Ordering::SeqCst)
                    {
                        spawn_get_push(
                            client.clone(),
                            url.clone(),
                            headers.clone(),
                            events.clone(),
                            session_rx.clone(),
                            closed_for_get.clone(),
                        );
                    }
                }

                let ct = resp
                    .headers()
                    .get(CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();

                if ct.contains("text/event-stream") {
                    let mut es = resp.bytes_stream().eventsource();
                    loop {
                        let ev = tokio::select! {
                            _ = closed.changed() => {
                                if *closed.borrow() { break } else { continue }
                            }
                            ev = es.next() => match ev {
                                Some(Ok(ev)) => ev,
                                _ => break,
                            }
                        };
                        if ev.event == "message" || ev.event.is_empty() {
                            if events.send(ev.data).is_err() {
                                break;
                            }
                        }
                    }
                } else {
                    match resp.text().await {
                        Ok(t) if !t.trim().is_empty() => {
                            let _ = events.send(t);
                        }
                        _ => {}
                    }
                }
            }
        });
    }

    let close_url = url.to_string();
    let close_headers = headers.clone();
    let close_client = client.clone();
    let close_session = session_rx;
    let close_closed = closed_tx;
    let close = Arc::new(move || {
        let _ = close_closed.send(true);
        let client = close_client.clone();
        let url = close_url.clone();
        let headers = close_headers.clone();
        let sid = close_session.borrow().clone();
        Box::pin(async move {
            if let Some(sid) = sid {
                let req = client
                    .delete(&url)
                    .headers(headers)
                    .header(SESSION_HEADER, sid);
                let _ = tokio::time::timeout(Duration::from_secs(5), req.send()).await;
            }
        }) as CloseFuture
    });

    Ok(RemotePipe::new(stdin_tx, closed_rx, close))
}

/// Server-initiated push (notifications, sampling/roots/elicitation requests).
/// Reconnects quietly; gives up after five consecutive failures.
fn spawn_get_push(
    client: reqwest::Client,
    url: String,
    headers: HeaderMap,
    events: broadcast::Sender<String>,
    session_rx: watch::Receiver<Option<String>>,
    closed_tx: watch::Sender<bool>,
) {
    let mut closed = closed_tx.subscribe();
    tokio::spawn(async move {
        let mut backoff = Duration::from_secs(2);
        loop {
            if *closed.borrow() {
                break;
            }
            let Some(sid) = session_rx.borrow().clone() else {
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            };
            let req = client
                .get(&url)
                .headers(headers.clone())
                .header(ACCEPT, "text/event-stream")
                .header(SESSION_HEADER, sid);
            match tokio::select! {
                _ = closed.changed() => {
                    if *closed.borrow() { break } else { continue }
                }
                r = req.send() => r,
            } {
                Ok(resp) if resp.status().is_success() => {
                    backoff = Duration::from_secs(2);
                    let mut es = resp.bytes_stream().eventsource();
                    loop {
                        let ev = tokio::select! {
                            _ = closed.changed() => {
                                if *closed.borrow() { break } else { continue }
                            }
                            ev = es.next() => match ev {
                                Some(Ok(ev)) => ev,
                                _ => break,
                            }
                        };
                        if ev.event == "message" || ev.event.is_empty() {
                            if events.send(ev.data).is_err() {
                                break;
                            }
                        }
                    }
                }
                Ok(resp) if resp.status().as_u16() == 404 => {
                    crate::log::info("remote server ended the session (GET 404)");
                    let _ = closed_tx.send(true);
                    break;
                }
                Ok(resp) => {
                    let _ = resp.bytes().await;
                    crate::log::info_kv(
                        "remote push stream failed; retrying",
                        serde_json::json!({ "retryInSecs": backoff.as_secs() }),
                    );
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
                Err(e) => {
                    crate::log::info_kv(
                        "remote push stream unreachable; retrying",
                        serde_json::json!({ "error": e.to_string(), "retryInSecs": backoff.as_secs() }),
                    );
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                }
            }
            tokio::time::sleep(backoff).await;
        }
    });
}

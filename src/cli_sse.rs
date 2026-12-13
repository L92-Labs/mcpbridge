// Client for remote legacy HTTP+SSE (2024-11-05) MCP servers:
// GET the SSE stream, receive the `endpoint` event, POST messages there.
use crate::backend::RemotePipe;
use anyhow::{Context, Result};
use eventsource_stream::Eventsource;
use futures_util::StreamExt;
use reqwest::header::{HeaderMap, ACCEPT, CONTENT_TYPE};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, watch};

pub async fn open(
    client: &reqwest::Client,
    url: &str,
    headers: &HeaderMap,
    events: broadcast::Sender<String>,
) -> Result<RemotePipe> {
    let client = client.clone();
    let url = url.to_string();
    let headers = headers.clone();

    // Probe once so a bad URL fails fast at startup.
    if let Err(e) = connect_sse(&client, &url, &headers).await {
        return Err(e.context("connecting to remote SSE server"));
    }

    let base: url::Url = url.parse().context("invalid --sse URL")?;
    let (closed_tx, closed_rx) = watch::channel(false);
    let (endpoint_tx, endpoint_rx) = watch::channel(Option::<String>::None);

    // SSE reader with automatic reconnect (1s -> 30s capped backoff). The
    // message endpoint persists across reconnects; the bridge's own request
    // timeouts cover the gap.
    {
        let events = events.clone();
        let closed_end = closed_tx.clone();
        let mut closed = closed_tx.subscribe();
        let client = client.clone();
        let url = url.clone();
        let headers = headers.clone();
        tokio::spawn(async move {
            let mut backoff = Duration::from_secs(1);
            loop {
                if *closed.borrow() {
                    break;
                }
                let resp = match connect_sse(&client, &url, &headers).await {
                    Ok(r) => {
                        backoff = Duration::from_secs(1);
                        r
                    }
                    Err(e) => {
                        crate::log::info_kv(
                            "remote SSE server unreachable; retrying",
                            serde_json::json!({
                                "error": e.to_string(),
                                "retryInSecs": backoff.as_secs()
                            }),
                        );
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_secs(30));
                        continue;
                    }
                };
                let mut es = resp.bytes_stream().eventsource();
                loop {
                    let ev = tokio::select! {
                        _ = closed.changed() => {
                            if *closed.borrow() { break }
                            else { continue }
                        }
                        ev = es.next() => match ev {
                            Some(Ok(ev)) => ev,
                            _ => break,
                        }
                    };
                    match ev.event.as_str() {
                        "endpoint" => match base.join(ev.data.trim()) {
                            Ok(u) => {
                                let _ = endpoint_tx.send(Some(u.to_string()));
                            }
                            Err(e) => crate::log::info_kv(
                                "bad endpoint event from remote SSE server",
                                serde_json::json!({ "data": ev.data, "error": e.to_string() }),
                            ),
                        },
                        "message" | "" => {
                            if events.send(ev.data).is_err() {
                                // bridge went away entirely
                                let _ = closed_end.send(true);
                                return;
                            }
                        }
                        _ => {}
                    }
                }
                if *closed.borrow() {
                    break;
                }
                crate::log::info("remote SSE stream ended; reconnecting");
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
            let _ = closed_end.send(true);
        });
    }

    // stdin poster: wait for the endpoint URL once, then POST each line.
    let (stdin_tx, mut stdin_rx) = mpsc::channel::<String>(256);
    {
        let client = client.clone();
        let headers = headers.clone();
        let mut endpoint_rx = endpoint_rx.clone();
        let mut closed = closed_tx.subscribe();
        tokio::spawn(async move {
            let mut message_url: Option<String> = None;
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
                if message_url.is_none() {
                    let wait = async {
                        loop {
                            if let Some(u) = endpoint_rx.borrow().clone() {
                                break u;
                            }
                            if endpoint_rx.changed().await.is_err() {
                                break String::new();
                            }
                        }
                    };
                    match tokio::time::timeout(Duration::from_secs(30), wait).await {
                        Ok(u) if !u.is_empty() => message_url = Some(u),
                        _ => {
                            crate::log::info("remote SSE server never sent an endpoint event");
                            break;
                        }
                    }
                }
                let u = message_url.clone().unwrap();
                match client
                    .post(&u)
                    .headers(headers.clone())
                    .header(CONTENT_TYPE, "application/json")
                    .body(line)
                    .send()
                    .await
                {
                    Ok(resp) => {
                        let status = resp.status();
                        if !status.is_success() {
                            crate::log::info_kv(
                                "remote SSE server rejected a message",
                                serde_json::json!({ "status": status.as_u16() }),
                            );
                        }
                        let _ = resp.bytes().await; // drain
                    }
                    Err(e) => {
                        crate::log::info_kv(
                            "failed POSTing to remote SSE server",
                            serde_json::json!({ "error": e.to_string() }),
                        );
                    }
                }
            }
        });
    }

    let close_url = url.to_string();
    let close = Arc::new(move || {
        let _ = closed_tx.send(true);
        Box::pin(async {}) as crate::backend::CloseFuture
    });
    let _ = close_url; // legacy SSE has no DELETE handshake

    Ok(RemotePipe::new(stdin_tx, closed_rx, close))
}

async fn connect_sse(
    client: &reqwest::Client,
    url: &str,
    headers: &HeaderMap,
) -> Result<reqwest::Response> {
    Ok(client
        .get(url)
        .headers(headers.clone())
        .header(ACCEPT, "text/event-stream")
        .send()
        .await
        .context("request failed")?
        .error_for_status()
        .context("server refused")?)
}

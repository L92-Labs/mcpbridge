// Remote (SSE / Streamable HTTP) -> stdio. mcpbridge itself becomes a stdio
// MCP server for a local client (Claude Desktop, Cursor, CLIs...), relaying
// to the remote server. One upstream session; closed when stdin closes.
use crate::args::Cfg;
use crate::backend::Factory;
use crate::bridge::{Bridge, Mode};
use crate::child::MAX_LINE;
use crate::intercept::Intercept;
use crate::jsonrpc;
use anyhow::Result;
use serde_json::Value;
use std::sync::Arc;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::sync::broadcast;
use tokio::sync::watch;

type BcastError = broadcast::error::RecvError;

pub async fn run(cfg: Arc<Cfg>, factory: Factory, shutdown: watch::Receiver<bool>) -> Result<()> {
    let intercept = Intercept::from_cfg(&cfg);

    let mut reader = BufReader::new(tokio::io::stdin());
    let mut out = tokio::io::stdout();
    let mut scratch: Vec<u8> = Vec::with_capacity(4096);
    let mut bridge: Option<Arc<Bridge>> = None;
    let mut erx: Option<broadcast::Receiver<String>> = None;

    crate::log::info_kv(
        "bridging to stdio",
        serde_json::json!({ "backend": factory.describe() }),
    );

    // After stdin EOF we keep pumping upstream output briefly, so responses
    // to in-flight requests still reach the client's pipe.
    let mut drain_deadline: Option<tokio::time::Instant> = None;

    let result: Result<()> = loop {
        tokio::select! {
            r = async {
                if drain_deadline.is_some() {
                    // Draining: stdin is gone; never resolve this arm again.
                    std::future::pending::<std::io::Result<Option<Vec<u8>>>>().await
                } else {
                    crate::child::read_line_capped(&mut reader, MAX_LINE, &mut scratch).await
                }
            } => {
                let line = match r {
                    Ok(Some(l)) => l,
                    Ok(None) => {
                        if bridge.is_some() {
                            drain_deadline = Some(
                                tokio::time::Instant::now() + std::time::Duration::from_secs(2),
                            );
                            continue;
                        }
                        break Ok(());
                    }
                    Err(e) => break Err(anyhow::anyhow!("stdin read failed: {e}")),
                };
                if line.iter().all(|b| b.is_ascii_whitespace()) {
                    continue;
                }
                match on_client_line(
                    &cfg, &factory, &intercept, &mut bridge, &mut erx, &mut out, line,
                )
                .await
                {
                    Ok(Flow::Continue) => continue,
                    Ok(Flow::Stop) => break Ok(()),
                    Err(e) => break Err(e),
                }
            }
            out_line = async {
                match erx.as_mut() {
                    Some(rx) => rx.recv().await,
                    None => std::future::pending::<Result<String, BcastError>>().await,
                }
            } => {
                match out_line {
                    Ok(mut line) => {
                        if let Ok(mut v) = serde_json::from_str::<Value>(&line) {
                            intercept.to_client(&mut v);
                            line = v.to_string();
                        }
                        if out.write_all(line.as_bytes()).await.is_err()
                            || out.write_all(b"\n").await.is_err()
                            || out.flush().await.is_err()
                        {
                            break Ok(()); // stdout closed: parent gone
                        }
                    }
                    Err(BcastError::Lagged(n)) => {
                        crate::log::info_kv(
                            "backend fan-out lagged",
                            serde_json::json!({ "dropped": n }),
                        );
                        continue;
                    }
                    Err(BcastError::Closed) => break Ok(()), // backend stream ended
                }
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(200)) => {
                if bridge.as_ref().map(|b| b.dead()).unwrap_or(false) {
                    break Ok(());
                }
                if let Some(d) = drain_deadline {
                    if tokio::time::Instant::now() >= d {
                        break Ok(());
                    }
                }
                continue;
            }
            _ = wait_shutdown(shutdown.clone()) => break Ok(()),
        }
    };

    if let Some(b) = bridge.take() {
        b.close().await;
    }
    result?;
    crate::log::info("stdio bridge stopped");
    Ok(())
}

enum Flow {
    Continue,
    Stop,
}

#[allow(clippy::too_many_arguments)]
async fn on_client_line(
    cfg: &Cfg,
    factory: &Factory,
    intercept: &Intercept,
    bridge: &mut Option<Arc<Bridge>>,
    erx: &mut Option<broadcast::Receiver<String>>,
    out: &mut tokio::io::Stdout,
    line: Vec<u8>,
) -> Result<Flow> {
    let text = String::from_utf8_lossy(&line).into_owned();
    let mut msg: Value = match serde_json::from_str(&text) {
        Ok(v) => v,
        Err(e) => {
            let err = jsonrpc::error_response(Value::Null, -32700, &format!("parse error: {e}"));
            out.write_all(format!("{err}\n").as_bytes()).await?;
            out.flush().await?;
            return Ok(Flow::Continue);
        }
    };

    // Lazily open the backend on the first client message.
    if bridge.is_none() {
        match Bridge::open(factory, Mode::Pipe, cfg.request_timeout_ms).await {
            Ok(b) => {
                *erx = Some(b.events.subscribe());
                *bridge = Some(b);
            }
            Err(e) => {
                crate::log::info_kv(
                    "remote server unavailable",
                    serde_json::json!({ "error": e.to_string() }),
                );
                let err = jsonrpc::error_response(
                    msg.get("id").cloned().unwrap_or(Value::Null),
                    -32000,
                    &format!("remote server unavailable: {e}"),
                );
                out.write_all(format!("{err}\n").as_bytes()).await?;
                out.flush().await?;
                return Ok(Flow::Continue);
            }
        }
    }

    if let Err(err_resp) = intercept.to_server(&mut msg) {
        out.write_all(format!("{err_resp}\n").as_bytes()).await?;
        out.flush().await?;
        return Ok(Flow::Continue);
    }

    // Pipe mode: everything goes raw to the backend.
    let b = bridge.as_ref().unwrap();
    if b.notify(msg.to_string()).await.is_err() {
        return Ok(Flow::Stop);
    }
    Ok(Flow::Continue)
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

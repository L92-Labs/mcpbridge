// Backend factories: how mcpbridge obtains a JSON-RPC line transport.
use crate::args::{Cfg, Input};
use crate::child::{self, ChildPipe};
use crate::{cli_http, cli_sse};
use anyhow::Result;
use futures_util::future::BoxFuture;
use reqwest::header::HeaderMap;
use reqwest::Client;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc, watch};

pub type CloseFuture = BoxFuture<'static, ()>;

pub struct RemotePipe {
    pub stdin: mpsc::Sender<String>,
    pub closed: watch::Receiver<bool>,
    close: Arc<dyn Fn() -> CloseFuture + Send + Sync>,
}

impl RemotePipe {
    pub fn new(
        stdin: mpsc::Sender<String>,
        closed: watch::Receiver<bool>,
        close: Arc<dyn Fn() -> CloseFuture + Send + Sync>,
    ) -> Self {
        Self {
            stdin,
            closed,
            close,
        }
    }

    pub async fn close(&self) {
        (self.close)().await;
    }
}

pub enum Transport {
    Child(ChildPipe),
    Remote(RemotePipe),
    Combined(crate::combine::CombinedBridge),
}

impl Transport {
    pub fn stdin(&self) -> &mpsc::Sender<String> {
        match self {
            Transport::Child(c) => &c.stdin,
            Transport::Remote(r) => &r.stdin,
            Transport::Combined(c) => &c.stdin,
        }
    }
    pub fn dead(&self) -> bool {
        match self {
            Transport::Child(c) => c.exited(),
            Transport::Remote(r) => *r.closed.borrow(),
            Transport::Combined(c) => c.dead(),
        }
    }
    pub async fn close(&self) {
        match self {
            Transport::Child(c) => c.terminate().await,
            Transport::Remote(r) => r.close().await,
            Transport::Combined(c) => Box::pin(c.close()).await,
        }
    }
}

/// Where a backend session comes from.
#[derive(Clone)]
pub enum Factory {
    Stdio(String),
    StdioCmd(
        String,
        Vec<String>,
        Option<std::collections::HashMap<String, String>>,
        Option<String>,
    ),
    Sse(String, HeaderMap, Client),
    StreamableHttp(String, HeaderMap, Client),
    /// Several servers combined behind one endpoint (nested mcpServers).
    Combined(Arc<Vec<(String, Option<String>, Factory)>>, Client),
}

impl Factory {
    pub fn from_cfg(cfg: &Cfg, client: Client) -> Factory {
        let mut headers = HeaderMap::new();
        for (k, v) in &cfg.headers {
            if let (Ok(name), Ok(val)) = (
                reqwest::header::HeaderName::from_bytes(k.as_bytes()),
                reqwest::header::HeaderValue::from_str(v),
            ) {
                headers.insert(name, val);
            }
        }
        if let Some(tok) = &cfg.bearer {
            if let Ok(val) = reqwest::header::HeaderValue::from_str(&format!("Bearer {tok}")) {
                headers.insert(reqwest::header::AUTHORIZATION, val);
            }
        }
        match &cfg.input {
            Input::Stdio(cmd) => Factory::Stdio(cmd.clone()),
            Input::StdioCommand {
                program,
                args,
                env,
                cwd,
            } => Factory::StdioCmd(program.clone(), args.clone(), env.clone(), cwd.clone()),
            Input::Sse(url) => Factory::Sse(url.clone(), headers, client),
            Input::StreamableHttp(url) => Factory::StreamableHttp(url.clone(), headers, client),
        }
    }

    pub fn describe(&self) -> String {
        match self {
            Factory::Stdio(cmd) => format!("stdio({cmd})"),
            Factory::StdioCmd(prog, args, ..) => format!("cmd({prog} {})", args.join(" ")),
            Factory::Sse(url, _, _) => format!("sse({url})"),
            Factory::StreamableHttp(url, _, _) => format!("http({url})"),
            Factory::Combined(subs, _) => {
                let names: Vec<&str> = subs.iter().map(|(n, _, _)| n.as_str()).collect();
                format!("combined({})", names.join("+"))
            }
        }
    }

    /// Open a fresh backend session. `events` is the broadcast channel the
    /// caller already (or will) subscribe to, so no early messages are lost.
    pub async fn open(&self, events: broadcast::Sender<String>) -> Result<Transport> {
        Ok(match self {
            Factory::Stdio(cmd) => Transport::Child(child::spawn_shell(cmd, events).await?),
            Factory::StdioCmd(prog, args, env, cwd) => Transport::Child(
                child::spawn_cmd(prog, args, env.as_ref(), cwd.as_deref(), events).await?,
            ),
            Factory::Sse(url, headers, client) => {
                Transport::Remote(cli_sse::open(client, url, headers, events).await?)
            }
            Factory::StreamableHttp(url, headers, client) => {
                Transport::Remote(cli_http::open(client, url, headers, events).await?)
            }
            Factory::Combined(subs, _client) => Transport::Combined(
                Box::pin(crate::combine::CombinedBridge::open(subs.clone(), events)).await?,
            ),
        })
    }
}

pub fn build_http_client() -> Result<Client> {
    Ok(Client::builder()
        .connect_timeout(std::time::Duration::from_secs(10))
        .user_agent(concat!("mcpbridge/", env!("CARGO_PKG_VERSION")))
        .build()?)
}

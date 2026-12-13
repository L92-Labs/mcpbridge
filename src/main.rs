mod args;
mod backend;
mod bridge;
mod child;
mod cli_http;
mod cli_sse;
mod combine;
mod config;
mod httpx;
mod intercept;
mod jsonrpc;
mod log;
mod metrics;
mod multi;
mod reload;
mod srv_http;
mod srv_sse;
mod srv_stdio;
mod srv_ws;

use anyhow::Result;
use std::process::ExitCode;
use std::sync::{Arc, OnceLock};
use tokio::sync::watch;

static ARGV: OnceLock<Vec<String>> = OnceLock::new();

#[tokio::main]
async fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let _ = ARGV.set(argv.clone());

    let config_mode = argv.iter().any(|a| a == "--config");

    let cfg: Arc<args::Cfg> = if config_mode {
        match run_config_mode(&argv).await {
            Ok(Some(code)) => return code,
            Ok(None) => return ExitCode::SUCCESS, // served and stopped
            Err(e) => {
                eprintln!("mcpbridge: {e:#}\n(run `mcpbridge --help`)");
                return ExitCode::from(2);
            }
        }
    } else {
        match args::parse(&argv) {
            Ok(c) => Arc::new(c),
            Err(e) => {
                eprintln!("mcpbridge: {e:#}\n(run `mcpbridge --help`)");
                return ExitCode::from(2);
            }
        }
    };

    log::init(cfg.log_level, cfg.log_format);
    metrics::init();

    let client = match backend::build_http_client() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("mcpbridge: cannot build HTTP client: {e}");
            return ExitCode::from(2);
        }
    };
    let factory = backend::Factory::from_cfg(&cfg, client);

    log::info_kv(
        "starting",
        serde_json::json!({
            "version": env!("CARGO_PKG_VERSION"),
            "input": format!("{:?}", cfg.input).split('(').next().unwrap_or(""),
            "output": format!("{:?}", cfg.output),
            "backend": factory.describe(),
        }),
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    spawn_signal_handler(shutdown_tx.clone());
    spawn_exit_watch(cfg.exit_with_process, shutdown_tx.clone());
    if cfg.output != args::Output::Stdio && stdin_is_pipe() {
        spawn_stdin_monitor(shutdown_tx.clone());
    }

    let res: Result<()> = match (&cfg.input, cfg.output) {
        (args::Input::Stdio(_), args::Output::Sse) => {
            srv_sse::run(cfg.clone(), factory, shutdown_rx).await
        }
        (args::Input::Stdio(_), args::Output::Ws) => {
            srv_ws::run(cfg.clone(), factory, shutdown_rx).await
        }
        (args::Input::Stdio(_), args::Output::StreamableHttp) => {
            srv_http::run(cfg.clone(), factory, shutdown_rx).await
        }
        (_, args::Output::Stdio) => srv_stdio::run(cfg.clone(), factory, shutdown_rx).await,
        (_, args::Output::Sse) => srv_sse::run(cfg.clone(), factory, shutdown_rx).await,
        (_, args::Output::Ws) => srv_ws::run(cfg.clone(), factory, shutdown_rx).await,
        (_, args::Output::StreamableHttp) => srv_http::run(cfg.clone(), factory, shutdown_rx).await,
    };

    let _ = shutdown_tx.send(true);
    child::kill_all().await;

    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            log::info_kv("fatal", serde_json::json!({ "error": e.to_string() }));
            eprintln!("mcpbridge: {e:#}");
            ExitCode::FAILURE
        }
    }
}

/// --config mode. Ok(None) = served until shutdown; Ok(Some(code)) = short
/// circuit (--checkConfig / --printConfig).
async fn run_config_mode(argv: &[String]) -> Result<Option<ExitCode>> {
    let ov = args::parse_config_mode(argv)?;
    let path = ov.config_path.clone().context("--config needs a path")?;
    let text =
        std::fs::read_to_string(&path).with_context(|| format!("cannot read config {path}"))?;
    let mut gw = config::parse_file(&text).with_context(|| format!("in {path}"))?;
    config::expand_gateway(&mut gw).with_context(|| format!("in {path}"))?;

    // Overrides win over the file, and the log says so.
    if let Some(p) = ov.port {
        if gw.port.is_some() && gw.port != Some(p) {
            log::info_kv("--config override", serde_json::json!({ "port": p }));
        }
        gw.port = Some(p);
    }
    if let Some(h) = &ov.host {
        gw.host = Some(h.clone());
    }
    if let Some(l) = ov.log_level {
        gw.log_level = Some(match l {
            log::Level::Debug => "debug".into(),
            log::Level::Info => "info".into(),
            log::Level::Quiet => "none".into(),
        });
    }
    if let Some(f) = ov.log_format {
        gw.log_format = Some(match f {
            log::Fmt::Text => "text".into(),
            log::Fmt::Json => "json".into(),
        });
    }

    if ov.print_config {
        print!("{}", config::print_masked(&gw));
        return Ok(Some(ExitCode::SUCCESS));
    }

    metrics::init();
    log::init(
        ov.log_level.unwrap_or(log::Level::Info),
        ov.log_format.unwrap_or(log::Fmt::Text),
    );

    let client = backend::build_http_client()?;
    let mount = multi::build(&gw, &ov, client.clone())?;

    if ov.check_config {
        let servers = gw.servers.iter().filter(|s| !s.disabled).count();
        println!(
            "config OK: {servers} server(s), port {}",
            ov.port.or(gw.port).unwrap_or(8000)
        );
        return Ok(Some(ExitCode::SUCCESS));
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    spawn_signal_handler(shutdown_tx.clone());
    spawn_exit_watch(ov.exit_with_process, shutdown_tx.clone());

    if let Some((cfg, factory)) = mount.stdio_relay {
        let rx = shutdown_rx.clone();
        tokio::spawn(async move {
            let _ = srv_stdio::run(cfg, factory, rx).await;
        });
    }

    let port = ov.port.or(gw.port).unwrap_or(8000);
    let host = ov.host.clone().unwrap_or_else(|| "0.0.0.0".to_string());
    let addr = format!("{host}:{port}");
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    log::info_kv(
        "listening",
        serde_json::json!({
            "addr": addr,
            "transport": "config",
            "servers": gw.servers.iter().filter(|s| !s.disabled).count(),
            "metrics": ov.metrics_path.clone().or_else(|| gw.metrics.clone()),
        }),
    );

    let res = axum::serve(listener, mount.router)
        .with_graceful_shutdown(httpx::wait_shutdown(shutdown_rx))
        .await;

    let _ = shutdown_tx.send(true);
    child::kill_all().await;
    res?;
    Ok(None)
}

use anyhow::Context as _;

#[allow(unused_imports)]
use args::ConfigOverrides;

fn spawn_signal_handler(shutdown_tx: watch::Sender<bool>) {
    tokio::spawn(async move {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{signal, SignalKind};
            let mut term = match signal(SignalKind::terminate()) {
                Ok(s) => s,
                Err(_) => return,
            };
            let mut hangup = match signal(SignalKind::hangup()) {
                Ok(s) => s,
                Err(_) => return,
            };
            loop {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => { break }
                    _ = term.recv() => { break }
                    _ = hangup.recv() => {
                        log::info("SIGHUP: reloading backends");
                        reload::trigger();
                    }
                }
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        log::info("shutting down");
        let _ = shutdown_tx.send(true);
    });
}

fn spawn_exit_watch(pid: Option<u32>, shutdown_tx: watch::Sender<bool>) {
    let Some(pid) = pid else { return };
    tokio::spawn(async move {
        #[cfg(unix)]
        loop {
            let alive = unsafe { libc::kill(pid as i32, 0) == 0 } || errno_alive();
            if !alive {
                log::info_kv("watched process exited", serde_json::json!({ "pid": pid }));
                let _ = shutdown_tx.send(true);
                return;
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
        #[cfg(not(unix))]
        {
            let _ = (pid, shutdown_tx);
        }
    });
}

fn spawn_stdin_monitor(shutdown_tx: watch::Sender<bool>) {
    tokio::spawn(async move {
        let mut reader = tokio::io::BufReader::new(tokio::io::stdin());
        let mut scratch = Vec::new();
        loop {
            match child::read_line_capped(&mut reader, 1 << 20, &mut scratch).await {
                Ok(Some(_)) => continue, // drained; stdout belongs to MCP
                _ => break,
            }
        }
        log::info("stdin closed; shutting down");
        let _ = shutdown_tx.send(true);
    });
}

#[cfg(unix)]
fn errno_alive() -> bool {
    // kill(pid,0) with EPERM still means "alive".
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

/// stdin is a pipe or regular file -> EOF means "stop". Char devices (tty,
/// /dev/null) keep the gateway alive.
fn stdin_is_pipe() -> bool {
    #[cfg(unix)]
    unsafe {
        let mut st: libc::stat = std::mem::zeroed();
        if libc::fstat(0, &mut st) != 0 {
            return false;
        }
        (st.st_mode & libc::S_IFMT) == libc::S_IFIFO || (st.st_mode & libc::S_IFMT) == libc::S_IFREG
    }
    #[cfg(not(unix))]
    {
        true
    }
}

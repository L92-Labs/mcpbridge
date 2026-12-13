// Child process supervision: spawn in its own process group, stream stdout
// lines (newline-delimited JSON-RPC), cap line length, kill the whole group
// and reap on session end. This is the anti-leak core.
use crate::log;
use anyhow::{Context, Result};
use std::collections::HashMap;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::{broadcast, mpsc, Mutex};

pub const MAX_LINE: usize = 32 * 1024 * 1024; // 32 MiB hard cap per message

pub struct ChildPipe {
    /// Raw JSON-RPC lines to write to the child's stdin.
    pub stdin: mpsc::Sender<String>,
    kill: Arc<Kill>,
    exited: Arc<AtomicBool>,
}

impl ChildPipe {
    pub fn exited(&self) -> bool {
        self.exited.load(Ordering::Relaxed)
    }

    /// SIGTERM the process group, wait up to 3s, then SIGKILL it and reap.
    pub async fn terminate(&self) {
        self.kill.terminate().await;
    }
}

struct Kill {
    pid: Option<u32>,
    child: Mutex<Option<Child>>,
    done: AtomicBool,
}

/// Registry of every child this process spawned; `kill_all` is the final
/// backstop on shutdown so nothing survives the gateway.
static REGISTRY: std::sync::OnceLock<std::sync::Mutex<Vec<std::sync::Weak<Kill>>>> =
    std::sync::OnceLock::new();

fn register(kill: &Arc<Kill>) {
    let reg = REGISTRY.get_or_init(|| std::sync::Mutex::new(Vec::new()));
    reg.lock().unwrap().push(Arc::downgrade(kill));
}

/// How many child processes this gateway currently owns (metrics).
pub fn registry_len() -> u64 {
    match REGISTRY.get() {
        Some(reg) => reg
            .lock()
            .unwrap()
            .iter()
            .filter(|w| w.upgrade().is_some())
            .count() as u64,
        None => 0,
    }
}

/// Terminate every registered child (best effort, in parallel).
pub async fn kill_all() {
    let Some(reg) = REGISTRY.get() else { return };
    let kills: Vec<Arc<Kill>> = reg
        .lock()
        .unwrap()
        .iter()
        .filter_map(|w| w.upgrade())
        .collect();
    let mut joins = Vec::with_capacity(kills.len());
    for k in kills {
        let k2 = k.clone();
        joins.push(tokio::spawn(async move { k2.terminate().await }));
    }
    for j in joins {
        let _ = j.await;
    }
}

impl Kill {
    async fn terminate(&self) {
        if self.done.swap(true, Ordering::SeqCst) {
            return;
        }
        #[cfg(unix)]
        if let Some(pid) = self.pid {
            unsafe {
                // Negative pid targets the whole process group (setsid'd child).
                libc::kill(-(pid as i32), libc::SIGTERM);
            }
        }
        let mut guard = self.child.lock().await;
        if let Some(child) = guard.as_mut() {
            match tokio::time::timeout(std::time::Duration::from_secs(3), child.wait()).await {
                Ok(Ok(_)) => {}
                _ => {
                    #[cfg(unix)]
                    if let Some(pid) = self.pid {
                        unsafe {
                            libc::kill(-(pid as i32), libc::SIGKILL);
                        }
                    }
                    #[cfg(not(unix))]
                    if let Some(child) = guard.as_mut() {
                        let _ = child.start_kill();
                    }
                    if let Some(child) = guard.as_mut() {
                        let _ = child.wait().await;
                    }
                }
            }
        }
        *guard = None;
        #[cfg(unix)]
        if let Some(pid) = self.pid {
            // Final sweep for the group in case of race.
            unsafe {
                libc::kill(-(pid as i32), libc::SIGKILL);
            }
        }
    }
}

/// Spawn the backing MCP server for a command line (run through the shell,
/// matching supergateway's `--stdio "cmd ..."` semantics). `events` is the
/// caller-owned broadcast channel so subscribers can attach first.
pub async fn spawn_shell(cmdline: &str, events: broadcast::Sender<String>) -> Result<ChildPipe> {
    #[cfg(unix)]
    let (prog, args): (&str, Vec<&str>) = ("sh", vec!["-c", cmdline]);
    #[cfg(windows)]
    let (prog, args): (&str, Vec<&str>) = ("cmd", vec!["/C", cmdline]);
    spawn(prog, &args, None, None, events)
        .await
        .with_context(|| format!("spawning: {cmdline}"))
}

/// Spawn a specific program with args (no shell), plus optional env/cwd —
/// the `command`+`args` shape from mcpServers config files.
pub async fn spawn_cmd(
    prog: &str,
    args: &[String],
    env: Option<&HashMap<String, String>>,
    cwd: Option<&str>,
    events: broadcast::Sender<String>,
) -> Result<ChildPipe> {
    let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
    spawn(prog, &arg_refs, env, cwd, events)
        .await
        .with_context(|| format!("spawning: {prog} {}", args.join(" ")))
}

pub async fn spawn(
    prog: &str,
    args: &[&str],
    env: Option<&HashMap<String, String>>,
    cwd: Option<&str>,
    events: broadcast::Sender<String>,
) -> Result<ChildPipe> {
    let mut cmd = Command::new(prog);
    cmd.args(args);
    if let Some(env) = env {
        for (k, v) in env {
            cmd.env(k, v);
        }
    }
    if let Some(cwd) = cwd {
        cmd.current_dir(cwd);
    }
    cmd.args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    {
        // Own process group: one kill takes down wrappers (sh/npx/uvx) and all.
        cmd.process_group(0);
    }

    let mut child = cmd.spawn().context("failed to spawn MCP server")?;
    let pid = child.id();
    let stdin = child.stdin.take().context("no stdin pipe")?;
    let stdout = child.stdout.take().context("no stdout pipe")?;
    let stderr = child.stderr.take().context("no stderr pipe")?;

    let (in_tx, mut in_rx) = mpsc::channel::<String>(256);
    let exited = Arc::new(AtomicBool::new(false));

    // stdin writer task
    tokio::spawn(async move {
        let mut w = stdin;
        while let Some(line) = in_rx.recv().await {
            if w.write_all(line.as_bytes()).await.is_err()
                || w.write_all(b"\n").await.is_err()
                || w.flush().await.is_err()
            {
                break;
            }
        }
    });

    // stdout reader task: newline-delimited JSON lines, length-capped.
    // Holds its own sender clone; dropping it when the child dies closes the
    // channel for every subscriber.
    let reader_tx = events.clone();
    {
        let tx = reader_tx;
        let exited = exited.clone();
        tokio::spawn(async move {
            let mut r = BufReader::new(stdout);
            let mut buf = Vec::with_capacity(4096);
            loop {
                match read_line_capped(&mut r, MAX_LINE, &mut buf).await {
                    Ok(Some(line)) => {
                        let text = String::from_utf8_lossy(&line).into_owned();
                        if tx.send(text).is_err() {
                            break; // no subscribers left
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        log::debug_kv(
                            "server stdout read failed",
                            serde_json::json!({"error": e.to_string()}),
                        );
                        break;
                    }
                }
            }
            exited.store(true, Ordering::Relaxed);
        });
    }

    // stderr -> log (debug), keeps the child from blocking on a full pipe
    tokio::spawn(async move {
        let mut r = BufReader::new(stderr);
        let mut buf = Vec::with_capacity(1024);
        loop {
            match read_line_capped(&mut r, 64 * 1024, &mut buf).await {
                Ok(Some(line)) => {
                    log::log(
                        log::Level::Debug,
                        "[server]",
                        Some(serde_json::Value::String(
                            String::from_utf8_lossy(&line).into_owned(),
                        )),
                    );
                }
                _ => break,
            }
        }
    });

    let kill = Arc::new(Kill {
        pid,
        child: Mutex::new(Some(child)),
        done: AtomicBool::new(false),
    });
    register(&kill);

    Ok(ChildPipe {
        stdin: in_tx,
        kill,
        exited,
    })
}

/// One line read with a hard cap, so a misbehaving child can't balloon memory.
/// `scratch` is a scratch buffer reused across calls.
pub(crate) async fn read_line_capped<R: tokio::io::AsyncBufRead + Unpin>(
    r: &mut R,
    cap: usize,
    scratch: &mut Vec<u8>,
) -> std::io::Result<Option<Vec<u8>>> {
    use tokio::io::AsyncBufReadExt;
    scratch.clear();
    loop {
        let ready = r.fill_buf().await?;
        if ready.is_empty() {
            // EOF
            if scratch.is_empty() {
                return Ok(None);
            }
            return Ok(Some(scratch.clone()));
        }
        if let Some(pos) = ready.iter().position(|&b| b == b'\n') {
            scratch.extend_from_slice(&ready[..pos]);
            r.consume(pos + 1);
            if scratch.last() == Some(&b'\r') {
                scratch.pop();
            }
            if scratch.len() > cap {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "line exceeds cap",
                ));
            }
            return Ok(Some(scratch.clone()));
        }
        scratch.extend_from_slice(ready);
        let n = ready.len();
        r.consume(n);
        if scratch.len() > cap {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "line exceeds cap",
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncBufRead;

    async fn read_one(data: &[u8], cap: usize) -> std::io::Result<Option<Vec<u8>>> {
        let mut r = BufReader::new(data);
        let mut scratch = Vec::new();
        read_line_capped(&mut r, cap, &mut scratch).await
    }

    #[tokio::test]
    async fn reads_lines_with_and_without_newline() {
        let l = read_one(b"hello\nworld", 1024).await.unwrap().unwrap();
        assert_eq!(l, b"hello");
        let l = read_one(b"hello\nworld", 1024).await.unwrap().unwrap();
        assert_eq!(l, b"hello");
        // second call on fresh reader for the unterminated tail
        let mut r = BufReader::new(&b"abc"[..]);
        let mut scratch = Vec::new();
        let l = read_line_capped(&mut r, 1024, &mut scratch)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(l, b"abc");
        // EOF with no data
        let l = read_one(b"", 1024).await.unwrap();
        assert!(l.is_none());
    }

    #[tokio::test]
    async fn crlf_stripped() {
        let l = read_one(b"a\r\nb\n", 1024).await.unwrap().unwrap();
        assert_eq!(l, b"a");
    }

    #[tokio::test]
    async fn cap_enforced() {
        let big = vec![b'x'; 100];
        let e = read_one(&big, 10).await.unwrap_err();
        assert_eq!(e.kind(), std::io::ErrorKind::InvalidData);
        // exactly at cap is fine
        let l = read_one(&big, 100).await.unwrap().unwrap();
        assert_eq!(l.len(), 100);
    }

    #[tokio::test]
    async fn reader_is_async_bufread() {
        fn assert_bufread<T: AsyncBufRead + Unpin>(_: &T) {}
        let r = BufReader::new(&b"x\n"[..]);
        assert_bufread(&r);
    }
}

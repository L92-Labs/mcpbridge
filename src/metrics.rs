// Minimal Prometheus-style metrics (opt-in via --metrics).
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::Instant;

static REQUESTS: AtomicU64 = AtomicU64::new(0);
static ERRORS: AtomicU64 = AtomicU64::new(0);
static SESSIONS: AtomicI64 = AtomicI64::new(0);
static START: OnceLock<Instant> = OnceLock::new();

pub fn init() {
    let _ = START.set(Instant::now());
}

pub fn inc_requests() {
    REQUESTS.fetch_add(1, Ordering::Relaxed);
}

pub fn inc_errors() {
    ERRORS.fetch_add(1, Ordering::Relaxed);
}

pub fn session_opened() {
    SESSIONS.fetch_add(1, Ordering::Relaxed);
}

pub fn session_closed() {
    SESSIONS.fetch_sub(1, Ordering::Relaxed);
}

pub fn session_closed_many(n: usize) {
    SESSIONS.fetch_sub(n as i64, Ordering::Relaxed);
}

fn rss_kb() -> u64 {
    #[cfg(unix)]
    {
        // /proc/self/statm: size resident pages (2nd field) * page size
        if let Ok(s) = std::fs::read_to_string("/proc/self/statm") {
            if let Some(resident) = s.split_whitespace().nth(1) {
                if let Ok(pages) = resident.parse::<u64>() {
                    return pages * 4; // 4 KiB pages
                }
            }
        }
        0
    }
    #[cfg(not(unix))]
    {
        0
    }
}

pub fn render() -> String {
    let uptime = START
        .get()
        .map(|s| s.elapsed().as_secs_f64())
        .unwrap_or(0.0);
    format!(
        "# TYPE mcpbridge_requests_total counter\n\
         mcpbridge_requests_total {}\n\
         # TYPE mcpbridge_errors_total counter\n\
         mcpbridge_errors_total {}\n\
         # TYPE mcpbridge_sessions_active gauge\n\
         mcpbridge_sessions_active {}\n\
         # TYPE mcpbridge_child_processes gauge\n\
         mcpbridge_child_processes {}\n\
         # TYPE mcpbridge_rss_kib gauge\n\
         mcpbridge_rss_kib {}\n\
         # TYPE mcpbridge_uptime_seconds gauge\n\
         mcpbridge_uptime_seconds {:.3}\n",
        REQUESTS.load(Ordering::Relaxed),
        ERRORS.load(Ordering::Relaxed),
        SESSIONS.load(Ordering::Relaxed),
        crate::child::registry_len(),
        rss_kb(),
        uptime,
    )
}

// Tiny stderr logger — no tracing/subscriber stack, keeps the binary lean.
use std::io::Write;
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
pub enum Level {
    Debug = 0,
    Info = 1,
    /// --logLevel none: suppress everything.
    Quiet = 2,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Fmt {
    Text,
    Json,
}

static CFG: OnceLock<(Level, Fmt)> = OnceLock::new();

pub fn init(level: Level, fmt: Fmt) {
    let _ = CFG.set((level, fmt));
}

pub fn log(level: Level, msg: &str, data: Option<serde_json::Value>) {
    let Some(&(min, fmt)) = CFG.get() else { return };
    if level < min {
        return;
    }
    let lvl = match level {
        Level::Debug => "debug",
        Level::Info => "info",
        Level::Quiet => "quiet",
    };
    let mut err = std::io::stderr().lock();
    match fmt {
        Fmt::Text => {
            let line = match &data {
                Some(d) => format!("[mcpbridge] {} {}: {d}", lvl, msg),
                None => format!("[mcpbridge] {}: {msg}", lvl),
            };
            let _ = writeln!(err, "{line}");
        }
        Fmt::Json => {
            let mut o = serde_json::json!({ "time": iso_now(), "level": lvl, "msg": msg });
            if let Some(d) = data {
                o["data"] = d;
            }
            let _ = writeln!(err, "{o}");
        }
    }
}

#[allow(dead_code)]
pub fn debug(msg: &str) {
    log(Level::Debug, msg, None);
}

pub fn debug_kv(msg: &str, data: serde_json::Value) {
    log(Level::Debug, msg, Some(data));
}

pub fn info(msg: &str) {
    log(Level::Info, msg, None);
}

pub fn info_kv(msg: &str, data: serde_json::Value) {
    log(Level::Info, msg, Some(data));
}

/// ISO-8601 UTC timestamp without pulling chrono.
pub fn iso_now() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs() as i64;
    let ms = now.subsec_millis();
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (h, mi, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}.{ms:03}Z")
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

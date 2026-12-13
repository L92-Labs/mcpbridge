// --config servers.json: multi-server gateway.
//
// Accepts the mcpServers file format that Claude Desktop and other MCP
// clients use, so a client's file works as-is. JSONC (comments and trailing
// commas) is allowed. Values support ${VAR}, ${VAR:-default} and ${env:VAR}
// expansion from the environment; `$$` is a literal `$`.
//
//   {
//     "port": 8000,
//     "mcpServers": {
//       "git":  { "command": "uvx", "args": ["mcp-server-git"] },
//       "fs":   { "stdio": "npx -y @modelcontextprotocol/server-filesystem .",
//                 "outputTransport": "streamableHttp", "toolPrefix": "fs_" },
//       "docs": { "url": "https://x.example/mcp", "type": "http",
//                 "oauth2Bearer": "${DOCS_TOKEN}" },
//       "dev":  { "mcpServers": { ... } }        // combined behind one URL
//     }
//   }
use crate::args::{Cfg, Cors, Input, Output};
use anyhow::{anyhow, bail, Context, Result};
use serde_json::Value;
use std::collections::HashMap;

#[derive(Clone, Debug)]
pub struct FileServer {
    pub name: String,
    /// URL path prefix for this server (default /<name>).
    pub path: Option<String>,
    /// Nested servers: served combined behind this entry's URL.
    pub combined: Option<Box<FileGateway>>,
    // spec
    pub command: Option<(String, Vec<String>)>,
    pub stdio_line: Option<String>,
    pub url: Option<(String, String)>, // (url, type: sse|http)
    pub env: Option<HashMap<String, String>>,
    pub cwd: Option<String>,
    // options
    pub output_transport: Option<Output>,
    pub stateful: Option<bool>,
    pub session_timeout_ms: Option<u64>,
    pub request_timeout_ms: Option<u64>,
    pub protocol_version: Option<String>,
    pub cors: Option<Cors>,
    pub headers: Vec<(String, String)>,
    pub bearer: Option<String>,
    pub api_keys: Option<Vec<String>>, // None = inherit top level
    pub health_endpoints: Vec<String>,
    pub tool_prefix: Option<String>,
    pub tools: Option<Vec<String>>,
    pub disabled: bool,
}

#[derive(Clone, Debug)]
pub struct FileGateway {
    pub port: Option<u16>,
    pub host: Option<String>,
    pub log_level: Option<String>,
    pub log_format: Option<String>,
    pub exit_with_process: Option<u32>,
    pub health_endpoints: Vec<String>,
    pub health_check_server: Option<bool>,
    pub request_timeout_ms: Option<u64>,
    pub child_idle_timeout_ms: Option<u64>,
    pub metrics: Option<String>,
    pub default_output: Option<Output>,
    pub servers: Vec<FileServer>,
}

pub fn parse_file(text: &str) -> Result<FileGateway> {
    let v: Value = json5::from_str(text).map_err(|e| anyhow!("config is not valid JSONC: {e}"))?;
    let obj = v.as_object().context("config must be a JSON object")?;
    parse_gateway(obj, true)
}

fn parse_gateway(obj: &serde_json::Map<String, Value>, top: bool) -> Result<FileGateway> {
    let mut gw = FileGateway {
        port: None,
        host: None,
        log_level: None,
        log_format: None,
        exit_with_process: None,
        health_endpoints: Vec::new(),
        health_check_server: None,
        request_timeout_ms: None,
        child_idle_timeout_ms: None,
        metrics: None,
        default_output: None,
        servers: Vec::new(),
    };

    gw.port = opt_num(obj.get("port"))?.map(|n| n as u16);
    gw.host = opt_str(obj.get("host"));
    gw.log_level = opt_str(obj.get("logLevel"));
    gw.log_format = opt_str(obj.get("logFormat"));
    gw.exit_with_process = opt_num(obj.get("exitWithProcess"))?.map(|n| n as u32);
    gw.health_endpoints = str_list(obj.get("healthEndpoint"))?;
    gw.health_check_server = match obj.get("healthCheck") {
        None => None,
        Some(Value::String(s)) if s == "gateway" => Some(false),
        Some(Value::String(s)) if s == "server" => Some(true),
        Some(other) => bail!("healthCheck must be \"gateway\" or \"server\", got {other}"),
    };
    gw.request_timeout_ms = opt_num(obj.get("requestTimeout"))?.map(|n| n as u64);
    gw.child_idle_timeout_ms = opt_num(obj.get("childIdleTimeout"))?.map(|n| n as u64);
    gw.metrics = match obj.get("metrics") {
        None | Some(Value::Bool(false)) => None,
        Some(Value::Bool(true)) => Some("/metrics".to_string()),
        Some(Value::String(s)) => Some(normalize_path(s)),
        Some(other) => bail!("metrics must be a boolean or a path, got {other}"),
    };
    gw.default_output = match obj.get("outputTransport") {
        None => None,
        Some(v) => Some(Output::parse(
            opt_str(Some(v))
                .context("outputTransport must be a string")?
                .as_str(),
        )?),
    };

    let servers = obj.get("mcpServers").context(
        top.then(|| "config needs an \"mcpServers\" object")
            .unwrap_or_default(),
    )?;
    let servers = servers
        .as_object()
        .context("\"mcpServers\" must be an object")?;
    for (name, spec) in servers {
        gw.servers.push(parse_server(name, spec, top)?);
    }
    Ok(gw)
}

fn parse_server(name: &str, spec: &Value, top: bool) -> Result<FileServer> {
    let obj = spec
        .as_object()
        .with_context(|| format!("server '{name}' must be an object"))?;
    let mut fs = FileServer {
        name: name.to_string(),
        path: None,
        combined: None,
        command: None,
        stdio_line: None,
        url: None,
        env: None,
        cwd: None,
        output_transport: None,
        stateful: None,
        session_timeout_ms: None,
        request_timeout_ms: None,
        protocol_version: None,
        cors: None,
        headers: Vec::new(),
        bearer: None,
        api_keys: None,
        health_endpoints: Vec::new(),
        tool_prefix: None,
        tools: None,
        disabled: matches!(obj.get("disabled"), Some(Value::Bool(true))),
    };

    if let Some(nested) = obj.get("mcpServers") {
        let nested = nested
            .as_object()
            .context("nested mcpServers must be an object")?;
        let mut m = serde_json::Map::new();
        m.insert("mcpServers".into(), Value::Object(nested.clone()));
        fs.combined = Some(Box::new(parse_gateway(&m, false)?));
    }

    // Spec: command+args | stdio line | url+type. Combined and disabled
    // entries skip these.
    if fs.combined.is_none() && !fs.disabled {
        match (
            obj.get("command").is_some(),
            obj.get("stdio").is_some(),
            obj.get("url").is_some(),
        ) {
            (true, false, false) => {
                let cmd = opt_str(obj.get("command")).unwrap();
                let args = match obj.get("args") {
                    None => Vec::new(),
                    Some(Value::Array(a)) => a
                        .iter()
                        .map(|v| {
                            v.as_str()
                                .map(str::to_string)
                                .context(format!("server '{name}': args must be strings"))
                        })
                        .collect::<Result<Vec<_>>>()?,
                    Some(other) => bail!("server '{name}': args must be an array, got {other}"),
                };
                fs.command = Some((cmd, args));
            }
            (false, true, false) => {
                fs.stdio_line = Some(opt_str(obj.get("stdio")).unwrap());
            }
            (false, false, true) => {
                let url = opt_str(obj.get("url")).unwrap();
                let typ = opt_str(obj.get("type")).unwrap_or_else(|| "http".into());
                if !matches!(typ.as_str(), "sse" | "http" | "streamableHttp") {
                    bail!("server '{name}': type must be \"sse\" or \"http\", got '{typ}'");
                }
                fs.url = Some((url, typ));
            }
            (c, s, u) => {
                bail!(
                    "server '{name}': pick exactly one of command+args / stdio / url (got command={}, stdio={}, url={})",
                    c, s, u
                )
            }
        }
    }

    fs.path = opt_str(obj.get("path")).map(|p| normalize_path(&p));
    fs.env = match obj.get("env") {
        None => None,
        Some(Value::Object(m)) => {
            let mut out = HashMap::new();
            for (k, v) in m {
                let v = v
                    .as_str()
                    .context(format!("server '{name}': env values must be strings"))?;
                out.insert(k.clone(), v.to_string());
            }
            Some(out)
        }
        Some(other) => bail!("server '{name}': env must be an object, got {other}"),
    };
    fs.cwd = opt_str(obj.get("cwd"));
    fs.output_transport = match obj.get("outputTransport") {
        None => None,
        Some(v) => Some(Output::parse(
            opt_str(Some(v))
                .context(format!("server '{name}': outputTransport must be a string"))?
                .as_str(),
        )?),
    };
    fs.stateful = opt_bool(obj.get("stateful"))?;
    fs.session_timeout_ms = opt_num(obj.get("sessionTimeout"))?.map(|n| n as u64);
    fs.request_timeout_ms = opt_num(obj.get("requestTimeout"))?.map(|n| n as u64);
    fs.protocol_version = opt_str(obj.get("protocolVersion"));
    fs.cors = match obj.get("cors") {
        None => None,
        Some(Value::Bool(true)) => Some(Cors::AllowAll),
        Some(Value::Array(a)) => Some(Cors::Origins(
            a.iter()
                .map(|v| {
                    v.as_str()
                        .map(str::to_string)
                        .context("cors entries must be strings")
                })
                .collect::<Result<Vec<_>>>()?,
        )),
        Some(other) => bail!("server '{name}': cors must be true or an array, got {other}"),
    };
    if let Some(Value::Object(m)) = obj.get("headers") {
        for (k, v) in m {
            let v = v
                .as_str()
                .context(format!("server '{name}': header values must be strings"))?;
            fs.headers.push((k.clone(), v.to_string()));
        }
    }
    fs.bearer = opt_str(obj.get("oauth2Bearer"));
    fs.api_keys = match obj.get("apiKey") {
        None => None,
        Some(Value::String(s)) => Some(vec![s.clone()]),
        Some(Value::Array(a)) => Some(
            a.iter()
                .map(|v| {
                    v.as_str()
                        .map(str::to_string)
                        .context("apiKey entries must be strings")
                })
                .collect::<Result<Vec<_>>>()?,
        ),
        Some(other) => bail!("server '{name}': apiKey must be a string or array, got {other}"),
    };
    fs.health_endpoints = str_list(obj.get("healthEndpoint"))?;
    fs.tool_prefix = opt_str(obj.get("toolPrefix"));
    fs.tools = match obj.get("tools") {
        None => None,
        Some(Value::Array(a)) => Some(
            a.iter()
                .map(|v| {
                    v.as_str()
                        .map(str::to_string)
                        .context(format!("server '{name}': tools must be strings"))
                })
                .collect::<Result<Vec<_>>>()?,
        ),
        Some(other) => bail!("server '{name}': tools must be an array, got {other}"),
    };

    if fs.combined.is_none()
        && fs.command.is_none()
        && fs.stdio_line.is_none()
        && fs.url.is_none()
        && !fs.disabled
    {
        bail!("server '{name}': needs command+args, stdio, url or nested mcpServers");
    }

    let _ = top;
    Ok(fs)
}

fn expand(s: &str) -> Result<String> {
    if !s.contains('$') {
        return Ok(s.to_string());
    }
    let mut out = String::with_capacity(s.len());
    let mut rest = s;
    while let Some(i) = rest.find('$') {
        out.push_str(&rest[..i]);
        rest = &rest[i..];
        if let Some(r) = rest.strip_prefix("$$") {
            out.push('$');
            rest = r;
            continue;
        }
        let Some(body) = rest.strip_prefix("${").and_then(|r| r.split_once('}')) else {
            out.push('$');
            rest = &rest[1..];
            continue;
        };
        let (expr, tail) = body;
        if let Some(var) = expr.strip_prefix("env:") {
            out.push_str(&std::env::var(var).context(format!("${{{expr}}} is not set"))?);
        } else if let Some((var, default)) = expr.split_once(":-") {
            out.push_str(&std::env::var(var).unwrap_or_else(|_| default.to_string()));
        } else {
            out.push_str(&std::env::var(expr).context(format!("${{{expr}}} is not set"))?);
        }
        rest = tail;
    }
    out.push_str(rest);
    Ok(out)
}

/// Apply ${VAR} expansion to every string in the parsed structure.
pub fn expand_gateway(gw: &mut FileGateway) -> Result<()> {
    let ex = |s: &String| expand(s);
    if let Some(h) = &mut gw.host {
        *h = ex(h)?;
    }
    for s in &mut gw.health_endpoints {
        *s = ex(s)?;
    }
    if let Some(m) = &mut gw.metrics {
        *m = ex(m)?;
    }
    for s in &mut gw.servers {
        expand_server(s)?;
    }
    Ok(())
}

fn expand_server(fs: &mut FileServer) -> Result<()> {
    if let Some((c, args)) = &mut fs.command {
        *c = expand(c)?;
        for a in args.iter_mut() {
            *a = expand(a)?;
        }
    }
    if let Some(l) = &mut fs.stdio_line {
        *l = expand(l)?;
    }
    if let Some((u, _)) = &mut fs.url {
        *u = expand(u)?;
    }
    if let Some(env) = &mut fs.env {
        for v in env.values_mut() {
            *v = expand(v)?;
        }
    }
    if let Some(c) = &mut fs.cwd {
        *c = expand(c)?;
    }
    for (k, v) in &mut fs.headers {
        *k = expand(k)?;
        *v = expand(v)?;
    }
    if let Some(b) = &mut fs.bearer {
        *b = expand(b)?;
    }
    if let Some(keys) = &mut fs.api_keys {
        for k in keys.iter_mut() {
            *k = expand(k)?;
        }
    }
    if let Some(c) = &mut fs.combined {
        expand_gateway(c)?;
    }
    Ok(())
}

fn normalize_path(p: &str) -> String {
    let mut p = p.to_string();
    if !p.starts_with('/') {
        p.insert(0, '/');
    }
    while p.len() > 1 && p.ends_with('/') {
        p.pop();
    }
    p
}

fn opt_str(v: Option<&Value>) -> Option<String> {
    v.and_then(|v| v.as_str()).map(str::to_string)
}

fn opt_bool(v: Option<&Value>) -> Result<Option<bool>> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(b)) => Ok(Some(*b)),
        Some(other) => bail!("expected boolean, got {other}"),
    }
}

fn opt_num(v: Option<&Value>) -> Result<Option<u64>> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Number(n)) => Ok(n.as_u64()),
        Some(other) => bail!("expected a number, got {other}"),
    }
}

fn str_list(v: Option<&Value>) -> Result<Vec<String>> {
    match v {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::String(s)) => Ok(vec![s.clone()]),
        Some(Value::Array(a)) => a
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_string)
                    .context("expected string entries")
            })
            .collect(),
        Some(other) => bail!("expected a string or array of strings, got {other}"),
    }
}

/// Build the effective `Cfg` for one file server. `gateway_keys` are the
/// CLI/env keys that lock every server; a server's own apiKey replaces them.
pub fn to_cfg(fs: &FileServer, gw: &FileGateway, base: &Cfg) -> Result<Cfg> {
    let input = if let Some((cmd, args)) = &fs.command {
        // Run without a shell, exactly as clients do.
        Input::StdioCommand {
            program: cmd.clone(),
            args: args.clone(),
            env: fs.env.clone(),
            cwd: fs.cwd.clone(),
        }
    } else if let Some(line) = &fs.stdio_line {
        Input::Stdio(line.clone())
    } else if let Some((url, typ)) = &fs.url {
        if typ == "sse" {
            Input::Sse(url.clone())
        } else {
            Input::StreamableHttp(url.clone())
        }
    } else {
        bail!(
            "server '{}' is combined and must be built via to_combined",
            fs.name
        );
    };

    let output = fs
        .output_transport
        .or(gw.default_output)
        .unwrap_or(match input_kind(&input) {
            true => Output::Sse,    // local server
            false => Output::Stdio, // remote server
        });

    let mut api_keys = base.api_keys.clone();
    if let Some(keys) = &fs.api_keys {
        api_keys = keys.iter().cloned().collect();
    }

    Ok(Cfg {
        input,
        output,
        port: base.port,
        host: base.host.clone(),
        base_url: None,
        sse_path: base.sse_path.clone(),
        message_path: base.message_path.clone(),
        streamable_http_path: base.streamable_http_path.clone(),
        stateful: fs.stateful.unwrap_or(false),
        session_timeout_ms: fs.session_timeout_ms,
        protocol_version: fs
            .protocol_version
            .clone()
            .unwrap_or_else(|| base.protocol_version.clone()),
        request_timeout_ms: fs.request_timeout_ms.unwrap_or(base.request_timeout_ms),
        headers: fs.headers.clone(),
        bearer: fs.bearer.clone(),
        cors: fs.cors.clone().unwrap_or(Cors::Off),
        health_endpoints: fs.health_endpoints.clone(),
        health_check_server: gw.health_check_server.unwrap_or(false),
        tool_prefix: fs.tool_prefix.clone(),
        tools: fs.tools.clone(),
        api_keys,
        log_level: base.log_level,
        log_format: base.log_format,
        exit_with_process: None,
        child_idle_timeout_ms: gw.child_idle_timeout_ms,
        metrics_path: None,
    })
}

fn input_kind(i: &Input) -> bool {
    matches!(i, Input::Stdio(_) | Input::StdioCommand { .. })
}

/// Print the resolved config with secrets masked (for --printConfig).
pub fn print_masked(gw: &FileGateway) -> String {
    let mask = |s: &str| {
        if s.is_empty() {
            "\"\"".to_string()
        } else {
            format!("\"{}\"", "*".repeat(s.len().min(8)))
        }
    };
    let mut out = String::new();
    if let Some(p) = gw.port {
        out.push_str(&format!("port: {p}\n"));
    }
    if let Some(h) = &gw.host {
        out.push_str(&format!("host: {h}\n"));
    }
    for s in &gw.servers {
        let path = s.path.clone().unwrap_or_else(|| format!("/{}", s.name));
        if s.disabled {
            out.push_str(&format!("{}: (disabled)\n", path));
            continue;
        }
        let kind = if let Some((c, a)) = &s.command {
            format!("command: {c} {}", a.join(" "))
        } else if let Some(l) = &s.stdio_line {
            format!("stdio: {l}")
        } else if let Some((u, t)) = &s.url {
            format!("url: {u} (type {t})")
        } else {
            "combined (nested mcpServers)".to_string()
        };
        let out_transport = s
            .output_transport
            .map(|o| format!(" output={o:?}"))
            .unwrap_or_default();
        out.push_str(&format!("{path}: {kind}{out_transport}\n"));
        if let Some(keys) = &s.api_keys {
            let masked: Vec<String> = keys.iter().map(|k| mask(k)).collect();
            out.push_str(&format!("  apiKey: [{}]\n", masked.join(", ")));
        }
        if s.bearer.is_some() {
            out.push_str("  oauth2Bearer: ********\n");
        }
        if !s.headers.is_empty() {
            let hs: Vec<String> = s
                .headers
                .iter()
                .map(|(k, _)| {
                    let sensitive = k.to_lowercase().contains("authorization")
                        || k.to_lowercase().contains("token")
                        || k.to_lowercase().contains("key");
                    if sensitive {
                        format!("{k}: ********")
                    } else {
                        format!("{k}: <set>")
                    }
                })
                .collect();
            out.push_str(&format!("  headers: {}\n", hs.join(", ")));
        }
        if let Some(env) = &s.env {
            let es: Vec<String> = env.keys().map(|k| format!("{k}=********")).collect();
            out.push_str(&format!("  env: {}\n", es.join(", ")));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_jsonc_with_comments_and_trailing_commas() {
        let gw = parse_file(
            r#"{
                // comment
                "port": 8123,
                "mcpServers": {
                    "a": { "stdio": "run x", }, // trailing comma
                },
            }"#,
        )
        .unwrap();
        assert_eq!(gw.port, Some(8123));
        assert_eq!(gw.servers.len(), 1);
        assert_eq!(gw.servers[0].stdio_line.as_deref(), Some("run x"));
    }

    #[test]
    fn spec_shapes_are_exclusive() {
        let e = parse_file(r#"{"mcpServers":{"a":{"stdio":"x","url":"http://y"}}}"#).unwrap_err();
        assert!(e.to_string().contains("exactly one"));
        // a url server needs no type (defaults to http)
        let gw = parse_file(r#"{"mcpServers":{"a":{"url":"http://y"}}}"#).unwrap();
        assert_eq!(gw.servers[0].url.as_ref().unwrap().1, "http");
        // bad type refused
        assert!(parse_file(r#"{"mcpServers":{"a":{"url":"u","type":"ws"}}}"#).is_err());
    }

    #[test]
    fn empty_and_disabled_servers() {
        assert!(parse_file(r#"{"mcpServers":{"a":{}}}"#).is_err());
        let gw = parse_file(r#"{"mcpServers":{"a":{"stdio":"x","disabled":true}}}"#).unwrap();
        assert!(gw.servers[0].disabled);
    }

    #[test]
    fn nested_combined() {
        let gw = parse_file(
            r#"{"mcpServers":{"dev":{"outputTransport":"streamableHttp","mcpServers":{"x":{"stdio":"a"}}}}}"#,
        )
        .unwrap();
        let dev = &gw.servers[0];
        assert!(dev.combined.is_some());
        assert_eq!(dev.combined.as_ref().unwrap().servers.len(), 1);
    }

    #[test]
    fn env_expansion_forms() {
        std::env::set_var("MCPB_TEST_VAR", "hello");
        std::env::remove_var("MCPB_TEST_UNSET");
        assert_eq!(expand("x ${MCPB_TEST_VAR} y").unwrap(), "x hello y");
        assert_eq!(expand("${MCPB_TEST_UNSET:-dflt}").unwrap(), "dflt");
        assert_eq!(expand("$$not-a-var").unwrap(), "$not-a-var");
        assert_eq!(expand("plain").unwrap(), "plain");
        let e = expand("${MCPB_TEST_UNSET}").unwrap_err();
        assert!(e.to_string().contains("not set"));
        std::env::remove_var("MCPB_TEST_VAR");
    }

    #[test]
    fn expansion_applies_to_file_values() {
        std::env::set_var("MCPB_TEST_CMD", "echo");
        let mut gw = parse_file(
            r#"{"mcpServers":{"a":{"stdio":"${MCPB_TEST_CMD} hello","oauth2Bearer":"${MCPB_TEST_CMD}"}}}"#,
        )
        .unwrap();
        expand_gateway(&mut gw).unwrap();
        assert_eq!(gw.servers[0].stdio_line.as_deref(), Some("echo hello"));
        assert_eq!(gw.servers[0].bearer.as_deref(), Some("echo"));
        std::env::remove_var("MCPB_TEST_CMD");
    }

    #[test]
    fn to_cfg_maps_options_and_key_scoping() {
        std::env::remove_var("SUPERGATEWAY_API_KEY");
        std::env::remove_var("MCPBRIDGE_API_KEY");
        let mut base = crate::args::Cfg {
            input: Input::Stdio(String::new()),
            output: crate::args::Output::Sse,
            port: 0,
            host: "0.0.0.0".into(),
            base_url: None,
            sse_path: "/sse".into(),
            message_path: "/message".into(),
            streamable_http_path: "/mcp".into(),
            stateful: false,
            session_timeout_ms: None,
            protocol_version: "2024-11-05".into(),
            request_timeout_ms: 600_000,
            headers: vec![],
            bearer: None,
            cors: Cors::Off,
            health_endpoints: vec![],
            health_check_server: false,
            tool_prefix: None,
            tools: None,
            api_keys: ["global".to_string()].into_iter().collect(),
            log_level: crate::log::Level::Info,
            log_format: crate::log::Fmt::Text,
            exit_with_process: None,
            child_idle_timeout_ms: None,
            metrics_path: None,
        };
        let mut gw = parse_file(
            r#"{"mcpServers":{
                "a":{"stdio":"x","toolPrefix":"a_","sessionTimeout":99},
                "b":{"stdio":"y","apiKey":["own1","own2"]}
            }}"#,
        )
        .unwrap();
        let _ = &mut base;
        let c = to_cfg(&gw.servers[0], &gw, &base).unwrap();
        assert_eq!(c.tool_prefix.as_deref(), Some("a_"));
        assert_eq!(c.session_timeout_ms, Some(99));
        assert!(c.api_keys.contains("global")); // inherits global keys

        let c = to_cfg(&gw.servers[1], &gw, &base).unwrap();
        assert_eq!(c.api_keys.len(), 2); // own keys REPLACE global
        assert!(!c.api_keys.contains("global"));
        let _ = &mut gw;
    }

    #[test]
    fn print_mask_hides_secrets() {
        let gw = parse_file(
            r#"{"mcpServers":{"a":{"stdio":"x","apiKey":"supersecret","headers":{"X-Thing":"v"}}}}"#,
        )
        .unwrap();
        let out = print_masked(&gw);
        assert!(!out.contains("supersecret"));
        assert!(out.contains('*'));
    }

    #[test]
    fn normalize_path_forms() {
        assert_eq!(normalize_path("/sse"), "/sse");
        assert_eq!(normalize_path("sse"), "/sse");
        assert_eq!(normalize_path("/msg/"), "/msg");
        assert_eq!(normalize_path("/"), "/");
        assert_eq!(normalize_path("/a//"), "/a");
    }

    #[test]
    fn health_check_values() {
        let gw =
            parse_file(r#"{"healthCheck":"server","mcpServers":{"a":{"stdio":"x"}}}"#).unwrap();
        assert_eq!(gw.health_check_server, Some(true));
        let gw =
            parse_file(r#"{"healthCheck":"gateway","mcpServers":{"a":{"stdio":"x"}}}"#).unwrap();
        assert_eq!(gw.health_check_server, Some(false));
        assert!(parse_file(r#"{"healthCheck":"bogus","mcpServers":{"a":{"stdio":"x"}}}"#).is_err());
    }

    #[test]
    fn bool_and_string_list_parsers() {
        let gw = parse_file(
            r#"{"mcpServers":{
                "a":{"stdio":"x","stateful":true,"healthEndpoint":["/h1","/h2"]},
                "b":{"stdio":"y","stateful":false,"healthEndpoint":"/h3"}
            }}"#,
        )
        .unwrap();
        assert_eq!(gw.servers[0].stateful, Some(true));
        assert_eq!(gw.servers[0].health_endpoints, vec!["/h1", "/h2"]);
        assert_eq!(gw.servers[1].stateful, Some(false));
        assert_eq!(gw.servers[1].health_endpoints, vec!["/h3"]);
        assert!(parse_file(r#"{"mcpServers":{"a":{"stdio":"x","stateful":"yes"}}}"#).is_err());
        assert!(parse_file(r#"{"mcpServers":{"a":{"stdio":"x","healthEndpoint":[1]}}}"#).is_err());
    }

    #[test]
    fn url_type_maps_to_input_kind() {
        let base = crate::args::Cfg {
            input: Input::Stdio(String::new()),
            output: crate::args::Output::Sse,
            port: 0,
            host: String::new(),
            base_url: None,
            sse_path: "/sse".into(),
            message_path: "/message".into(),
            streamable_http_path: "/mcp".into(),
            stateful: false,
            session_timeout_ms: None,
            protocol_version: "2024-11-05".into(),
            request_timeout_ms: 600_000,
            headers: vec![],
            bearer: None,
            cors: Cors::Off,
            health_endpoints: vec![],
            health_check_server: false,
            tool_prefix: None,
            tools: None,
            api_keys: Default::default(),
            log_level: crate::log::Level::Info,
            log_format: crate::log::Fmt::Text,
            exit_with_process: None,
            child_idle_timeout_ms: None,
            metrics_path: None,
        };
        let gw = parse_file(
            r#"{"mcpServers":{"s":{"url":"u","type":"sse"},"h":{"url":"u","type":"http"},"l":{"stdio":"x"}}}"#,
        )
        .unwrap();
        let by = |n: &str| gw.servers.iter().find(|s| s.name == n).unwrap();
        let cs = to_cfg(by("s"), &gw, &base).unwrap();
        assert!(matches!(cs.input, Input::Sse(_)));
        assert!(matches!(cs.output, crate::args::Output::Stdio)); // remote default
        let ch = to_cfg(by("h"), &gw, &base).unwrap();
        assert!(matches!(ch.input, Input::StreamableHttp(_)));
        let cl = to_cfg(by("l"), &gw, &base).unwrap();
        assert!(matches!(cl.output, crate::args::Output::Sse)); // local default
    }

    #[test]
    fn disabled_server_needs_no_spec() {
        let gw = parse_file(r#"{"mcpServers":{"a":{"disabled":true}}}"#).unwrap();
        assert!(gw.servers[0].disabled);
        assert!(gw.servers[0].stdio_line.is_none());
    }

    #[test]
    fn header_masking_is_sensitivity_aware() {
        let gw = parse_file(
            r#"{"mcpServers":{"a":{"stdio":"x","headers":{"Authorization":"Bearer z","X-API-Key":"k","X-Plain":"v"}}}}"#,
        )
        .unwrap();
        let out = print_masked(&gw);
        assert!(!out.contains("Bearer z"));
        assert!(!out.contains("\"k\""));
        // Sensitive headers show asterisks; plain ones show <set>.
        assert!(out.contains("Authorization: ********"), "out was: {out}");
        assert!(out.contains("X-API-Key: ********"), "out was: {out}");
        assert!(out.contains("X-Plain: <set>"), "out was: {out}");
    }

    #[test]
    fn combined_cannot_be_built_with_to_cfg() {
        let gw =
            parse_file(r#"{"mcpServers":{"dev":{"mcpServers":{"x":{"stdio":"a"}}}}}"#).unwrap();
        let base = crate::args::Cfg {
            input: Input::Stdio(String::new()),
            output: crate::args::Output::Sse,
            port: 0,
            host: String::new(),
            base_url: None,
            sse_path: "/sse".into(),
            message_path: "/message".into(),
            streamable_http_path: "/mcp".into(),
            stateful: false,
            session_timeout_ms: None,
            protocol_version: "2024-11-05".into(),
            request_timeout_ms: 600_000,
            headers: vec![],
            bearer: None,
            cors: Cors::Off,
            health_endpoints: vec![],
            health_check_server: false,
            tool_prefix: None,
            tools: None,
            api_keys: Default::default(),
            log_level: crate::log::Level::Info,
            log_format: crate::log::Fmt::Text,
            exit_with_process: None,
            child_idle_timeout_ms: None,
            metrics_path: None,
        };
        assert!(to_cfg(&gw.servers[0], &gw, &base).is_err());
    }
}

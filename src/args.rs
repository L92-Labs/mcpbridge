use anyhow::{bail, Context, Result};
use std::collections::{HashMap, HashSet};

#[derive(Clone, Debug, PartialEq)]
pub enum Input {
    Stdio(String),
    StdioCommand {
        program: String,
        args: Vec<String>,
        env: Option<HashMap<String, String>>,
        cwd: Option<String>,
    },
    Sse(String),
    StreamableHttp(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Output {
    Stdio,
    Sse,
    Ws,
    StreamableHttp,
}

impl Output {
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "stdio" => Ok(Output::Stdio),
            "sse" => Ok(Output::Sse),
            "ws" => Ok(Output::Ws),
            "streamableHttp" => Ok(Output::StreamableHttp),
            other => {
                bail!("unknown --outputTransport '{other}' (want stdio|sse|ws|streamableHttp)")
            }
        }
    }
}

#[derive(Clone, Debug)]
pub enum Cors {
    Off,
    AllowAll,
    Origins(Vec<String>), // exact origin or /regex/
}

#[derive(Clone, Debug)]
pub struct Cfg {
    pub input: Input,
    pub output: Output,
    pub port: u16,
    pub host: String,
    pub base_url: Option<String>,
    pub sse_path: String,
    pub message_path: String,
    pub streamable_http_path: String,
    pub stateful: bool,
    pub session_timeout_ms: Option<u64>,
    pub protocol_version: String,
    pub request_timeout_ms: u64,
    /// Static headers added to gateway HTTP responses (local-server mode) or
    /// sent to the remote server (remote modes).
    pub headers: Vec<(String, String)>,
    pub bearer: Option<String>,
    pub cors: Cors,
    pub health_endpoints: Vec<String>,
    pub health_check_server: bool,
    pub tool_prefix: Option<String>,
    /// None = expose everything. Some(list) = expose only those (server's own names).
    pub tools: Option<Vec<String>>,
    pub api_keys: HashSet<String>,
    pub log_level: crate::log::Level,
    pub log_format: crate::log::Fmt,
    pub exit_with_process: Option<u32>,
    /// Kill the shared backend after this much idle time; respawn on demand.
    pub child_idle_timeout_ms: Option<u64>,
    /// Serve Prometheus metrics at this path (network-output modes).
    pub metrics_path: Option<String>,
}

fn print_help() {
    println!(
        "mcpbridge — tiny MCP transport gateway (stdio <-> Streamable HTTP / SSE / WebSocket)

USAGE:
  mcpbridge --stdio \"<command>\"  [server options]   # serve a local stdio server
  mcpbridge --sse <url>          [client options]   # remote SSE -> stdio
  mcpbridge --streamableHttp <url> [client options] # remote Streamable HTTP -> stdio

INPUT (one required):
  --stdio \"command\"                  Command that runs an MCP server over stdio
  --sse <url>                        Connect to a remote SSE (HTTP+SSE 2024-11-05) server
  --streamableHttp <url>             Connect to a remote Streamable HTTP server

OUTPUT:
  --outputTransport sse|ws|streamableHttp|stdio
                                     Default: sse with --stdio, stdio with a remote URL.
                                     A remote URL can also be re-served over sse/ws/streamableHttp.

SERVER:
  --port 8000                        Port to listen on (default 8000)
  --host 127.0.0.1                   Address to bind (default: every interface)
  --baseUrl <url>                    Base URL advertised to SSE clients (path part only is used)
  --ssePath /sse                     SSE subscription path (default /sse)
  --messagePath /message             Message POST path for sse/ws (default /message)
  --streamableHttpPath /mcp          Streamable HTTP path (default /mcp)
  --stateful                         Streamable HTTP: one backend session per client (Mcp-Session-Id)
  --sessionTimeout 60000             Idle ms before a stateful session is reaped
  --protocolVersion 2024-11-05       Version used to initialize a shared backend when the
                                     client's request does not name one
  --requestTimeout 600000            ms to wait for a backend response before giving up
  --healthEndpoint /healthz          Register an endpoint answering \"ok\" (repeatable)
  --healthCheck gateway|server       What health endpoints check (default gateway)
  --cors [origin|/regex/]...         Enable CORS; no values = allow all origins
  --apiKey <key>                     Require clients to present this key (repeatable).
                                     Authorization: Bearer <key> or X-API-Key: <key>.
                                     Also SUPERGATEWAY_API_KEY / MCPBRIDGE_API_KEY
  --apiKeyFile <path>                File with one key per line. Also *_FILE env.
  --header \"K: V\"                    Repeatable. On gateway responses with a local server;
                                     sent to the remote server in remote modes
  --oauth2Bearer <token>             Authorization: Bearer <token> (to the remote server in
                                     remote modes, or on responses with a local server)
  --toolPrefix \"github_\"             Prefix every tool name listed to clients
  --tools a b                        Expose only these tools (server's own names); bare --tools = none

CLIENT (remote modes):
  Same --header/--oauth2Bearer flags, sent upstream. Requests from the remote server
  (sampling, roots, elicitation) are passed through to the local client.

CLIENT PROCESS:
  --exitWithProcess <pid>            Shut down when process <pid> exits (checked ~1/s).
                                     With a piped stdin, closing stdin also stops the gateway.

LOGGING:
  --logLevel debug|info|none         Default info. Logs go to stderr only.
  --logFormat text|json              json writes one object per line (time, level, msg, data)

  -h, --help                         This text
  -V, --version                      Version

EXAMPLES:
  mcpbridge --stdio \"npx -y @modelcontextprotocol/server-filesystem .\" --port 8000
  mcpbridge --stdio \"uvx mcp-server-git\" --outputTransport streamableHttp --port 8000
  mcpbridge --sse https://example.com/sse --oauth2Bearer TOKEN
  mcpbridge --streamableHttp https://example.com/mcp --outputTransport sse --port 8001
"
    );
}

fn print_version() {
    println!("mcpbridge {}", env!("CARGO_PKG_VERSION"));
}

struct Cursor {
    v: Vec<String>,
    i: usize,
}

impl Cursor {
    fn next(&mut self) -> Option<String> {
        let r = self.v.get(self.i).cloned();
        if r.is_some() {
            self.i += 1;
        }
        r
    }
    fn peek(&self) -> Option<&String> {
        self.v.get(self.i)
    }
    /// Consume zero-or-more values up to the next flag (for --cors / --tools).
    fn next_many(&mut self) -> Vec<String> {
        let mut out = Vec::new();
        while let Some(p) = self.peek() {
            if p.starts_with('-') {
                break;
            }
            out.push(p.clone());
            self.i += 1;
        }
        out
    }
}

pub fn parse(cli: &[String]) -> Result<Cfg> {
    let mut c = Cursor {
        v: cli.to_vec(),
        i: 0,
    };

    let mut input: Option<Input> = None;
    let mut output: Option<Output> = None;
    let mut port: u16 = 8000;
    let mut host: Option<String> = None;
    let mut base_url: Option<String> = None;
    let mut sse_path: Option<String> = None;
    let mut message_path: Option<String> = None;
    let mut streamable_http_path: Option<String> = None;
    let mut stateful = false;
    let mut session_timeout_ms: Option<u64> = None;
    let mut protocol_version: Option<String> = None;
    let mut request_timeout_ms: u64 = 600_000;
    let mut headers: Vec<(String, String)> = Vec::new();
    let mut bearer: Option<String> = None;
    let mut cors: Option<Cors> = None;
    let mut health_endpoints: Vec<String> = Vec::new();
    let mut health_check_server = false;
    let mut tool_prefix: Option<String> = None;
    let mut tools: Option<Vec<String>> = None;
    let mut api_keys: HashSet<String> = HashSet::new();
    let mut log_level = crate::log::Level::Info;
    let mut log_format = crate::log::Fmt::Text;
    let mut exit_with_process: Option<u32> = None;
    let mut child_idle_timeout_ms: Option<u64> = None;
    let mut metrics_path: Option<String> = None;

    while let Some(a) = c.next() {
        match a.as_str() {
            "-h" | "--help" => {
                print_help();
                std::process::exit(0);
            }
            "-V" | "--version" => {
                print_version();
                std::process::exit(0);
            }
            "--stdio" => {
                let v = c.next().context("--stdio needs a command")?;
                input = Some(Input::Stdio(v));
            }
            "--sse" => {
                let v = c.next().context("--sse needs a URL")?;
                input = Some(Input::Sse(v));
            }
            "--streamableHttp" => {
                let v = c.next().context("--streamableHttp needs a URL")?;
                input = Some(Input::StreamableHttp(v));
            }
            "--outputTransport" => {
                let v = c.next().context("--outputTransport needs a value")?;
                output = Some(Output::parse(&v)?);
            }
            "--port" => {
                let v = c.next().context("--port needs a number")?;
                port = v.parse().context("--port must be a number")?;
            }
            "--host" => host = Some(c.next().context("--host needs a value")?),
            "--baseUrl" => base_url = Some(c.next().context("--baseUrl needs a URL")?),
            "--ssePath" => sse_path = Some(c.next().context("--ssePath needs a value")?),
            "--messagePath" => {
                message_path = Some(c.next().context("--messagePath needs a value")?)
            }
            "--streamableHttpPath" => {
                streamable_http_path = Some(c.next().context("--streamableHttpPath needs a value")?)
            }
            "--stateful" => stateful = true,
            "--sessionTimeout" => {
                let v = c.next().context("--sessionTimeout needs milliseconds")?;
                session_timeout_ms = Some(v.parse().context("--sessionTimeout must be a number")?);
            }
            "--protocolVersion" => {
                protocol_version = Some(c.next().context("--protocolVersion needs a value")?);
            }
            "--requestTimeout" => {
                let v = c.next().context("--requestTimeout needs milliseconds")?;
                request_timeout_ms = v.parse().context("--requestTimeout must be a number")?;
            }
            "--header" => {
                let v = c.next().context("--header needs \"Name: value\"")?;
                let (k, val) = v
                    .split_once(':')
                    .context("--header must be \"Name: value\"")?;
                headers.push((k.trim().to_string(), val.trim().to_string()));
            }
            "--oauth2Bearer" => bearer = Some(c.next().context("--oauth2Bearer needs a token")?),
            "--cors" => {
                let vals = c.next_many();
                cors = Some(if vals.is_empty() {
                    Cors::AllowAll
                } else {
                    Cors::Origins(vals)
                });
            }
            "--healthEndpoint" => {
                let v = c.next().context("--healthEndpoint needs a path")?;
                health_endpoints.push(v);
            }
            "--healthCheck" => {
                let v = c.next().context("--healthCheck needs gateway|server")?;
                match v.as_str() {
                    "gateway" => health_check_server = false,
                    "server" => health_check_server = true,
                    other => bail!("--healthCheck must be gateway|server, got '{other}'"),
                }
            }
            "--toolPrefix" => tool_prefix = Some(c.next().context("--toolPrefix needs a value")?),
            "--tools" => {
                let vals = c.next_many();
                tools = Some(vals);
            }
            "--apiKey" => {
                let v = c.next().context("--apiKey needs a value")?;
                api_keys.insert(v);
            }
            "--apiKeyFile" => {
                let p = c.next().context("--apiKeyFile needs a path")?;
                let content = std::fs::read_to_string(&p)
                    .with_context(|| format!("cannot read --apiKeyFile {p}"))?;
                for line in content.lines() {
                    let line = line.trim();
                    if !line.is_empty() {
                        api_keys.insert(line.to_string());
                    }
                }
            }
            "--logLevel" => {
                let v = c.next().context("--logLevel needs debug|info|none")?;
                log_level = match v.as_str() {
                    "debug" => crate::log::Level::Debug,
                    "info" => crate::log::Level::Info,
                    "none" => crate::log::Level::Quiet,
                    other => bail!("--logLevel must be debug|info|none, got '{other}'"),
                };
            }
            "--logFormat" => {
                let v = c.next().context("--logFormat needs text|json")?;
                log_format = match v.as_str() {
                    "text" => crate::log::Fmt::Text,
                    "json" => crate::log::Fmt::Json,
                    other => bail!("--logFormat must be text|json, got '{other}'"),
                };
            }
            "--exitWithProcess" => {
                let v = c.next().context("--exitWithProcess needs a pid")?;
                exit_with_process = Some(v.parse().context("--exitWithProcess must be a pid")?);
            }
            "--childIdleTimeout" => {
                let v = c.next().context("--childIdleTimeout needs milliseconds")?;
                child_idle_timeout_ms =
                    Some(v.parse().context("--childIdleTimeout must be a number")?);
            }
            "--metrics" => {
                let vals = c.next_many();
                metrics_path = Some(match vals.first() {
                    Some(p) => {
                        let mut p = p.clone();
                        if !p.starts_with('/') {
                            p.insert(0, '/');
                        }
                        p
                    }
                    None => "/metrics".to_string(),
                });
            }
            other => bail!("unknown flag '{other}' (see --help)"),
        }
    }

    // Environment keys.
    if let Ok(k) =
        std::env::var("SUPERGATEWAY_API_KEY").or_else(|_| std::env::var("MCPBRIDGE_API_KEY"))
    {
        if !k.is_empty() {
            api_keys.insert(k);
        }
    }
    for var in ["SUPERGATEWAY_API_KEY_FILE", "MCPBRIDGE_API_KEY_FILE"] {
        if let Ok(p) = std::env::var(var) {
            let content =
                std::fs::read_to_string(&p).with_context(|| format!("cannot read {var}={p}"))?;
            for line in content.lines() {
                let line = line.trim();
                if !line.is_empty() {
                    api_keys.insert(line.to_string());
                }
            }
        }
    }

    let input = input.context("one of --stdio / --sse / --streamableHttp is required")?;
    let output = match (&input, output) {
        (_, Some(o)) => o,
        (Input::Stdio(_) | Input::StdioCommand { .. }, None) => Output::Sse,
        (_, None) => Output::Stdio,
    };

    if matches!(input, Input::Stdio(_) | Input::StdioCommand { .. }) && output == Output::Stdio {
        bail!("stdio input with stdio output would just echo; pick --outputTransport sse|ws|streamableHttp");
    }

    let network_output = output != Output::Stdio;
    if !network_output {
        if !api_keys.is_empty() {
            bail!("--apiKey is only valid when serving over the network (sse|ws|streamableHttp)");
        }
        if !health_endpoints.is_empty() {
            bail!("--healthEndpoint is only valid when serving over the network");
        }
        if !matches!(cors, None | Some(Cors::Off)) {
            bail!("--cors is only valid when serving over the network");
        }
    }

    for k in &api_keys {
        if k.is_empty() {
            bail!("API keys must not be empty");
        }
    }

    if let Some(p) = tool_prefix.as_ref() {
        if p.is_empty()
            || p.len() > 128
            || !p
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
        {
            bail!("--toolPrefix must be letters, digits, '_', '-' or '.' and at most 128 chars");
        }
    }

    Ok(Cfg {
        input,
        output,
        port,
        host: host.unwrap_or_else(|| "0.0.0.0".to_string()),
        base_url,
        sse_path: norm_path(sse_path, "/sse"),
        message_path: norm_path(message_path, "/message"),
        streamable_http_path: norm_path(streamable_http_path, "/mcp"),
        stateful,
        session_timeout_ms,
        protocol_version: protocol_version.unwrap_or_else(|| "2024-11-05".to_string()),
        request_timeout_ms,
        headers,
        bearer,
        cors: cors.unwrap_or(Cors::Off),
        health_endpoints,
        health_check_server,
        tool_prefix,
        tools,
        api_keys,
        log_level,
        log_format,
        exit_with_process,
        child_idle_timeout_ms,
        metrics_path,
    })
}

fn norm_path(v: Option<String>, default: &str) -> String {
    let mut p = v.unwrap_or_else(|| default.to_string());
    if !p.starts_with('/') {
        p.insert(0, '/');
    }
    p
}

/// Flags accepted alongside --config: only gateway-global ones. Server-level
/// flags are refused, because it would be unclear which server they mean.
#[derive(Debug, Default)]
pub struct ConfigOverrides {
    pub config_path: Option<String>,
    pub check_config: bool,
    pub print_config: bool,
    pub port: Option<u16>,
    pub host: Option<String>,
    pub log_level: Option<crate::log::Level>,
    pub log_format: Option<crate::log::Fmt>,
    pub exit_with_process: Option<u32>,
    pub health_endpoints: Vec<String>,
    pub health_check_server: Option<bool>,
    pub api_keys: HashSet<String>,
    pub protocol_version: Option<String>,
    pub request_timeout_ms: Option<u64>,
    pub child_idle_timeout_ms: Option<u64>,
    pub metrics_path: Option<String>,
}

pub fn parse_config_mode(cli: &[String]) -> Result<ConfigOverrides> {
    let mut c = Cursor {
        v: cli.to_vec(),
        i: 0,
    };
    let mut o = ConfigOverrides::default();
    while let Some(a) = c.next() {
        match a.as_str() {
            "-h" | "--help" => {
                print_help();
                std::process::exit(0);
            }
            "-V" | "--version" => {
                print_version();
                std::process::exit(0);
            }
            "--config" => o.config_path = Some(c.next().context("--config needs a path")?),
            "--checkConfig" => o.check_config = true,
            "--printConfig" => o.print_config = true,
            "--port" => {
                let v = c.next().context("--port needs a number")?;
                o.port = Some(v.parse().context("--port must be a number")?);
            }
            "--host" => o.host = Some(c.next().context("--host needs a value")?),
            "--logLevel" => {
                let v = c.next().context("--logLevel needs debug|info|none")?;
                o.log_level = Some(match v.as_str() {
                    "debug" => crate::log::Level::Debug,
                    "info" => crate::log::Level::Info,
                    "none" => crate::log::Level::Quiet,
                    other => bail!("--logLevel must be debug|info|none, got '{other}'"),
                });
            }
            "--logFormat" => {
                let v = c.next().context("--logFormat needs text|json")?;
                o.log_format = Some(match v.as_str() {
                    "text" => crate::log::Fmt::Text,
                    "json" => crate::log::Fmt::Json,
                    other => bail!("--logFormat must be text|json, got '{other}'"),
                });
            }
            "--exitWithProcess" => {
                let v = c.next().context("--exitWithProcess needs a pid")?;
                o.exit_with_process = Some(v.parse().context("--exitWithProcess must be a pid")?);
            }
            "--healthEndpoint" => {
                o.health_endpoints.push(c.next().context("--healthEndpoint needs a path")?)
            }
            "--healthCheck" => {
                let v = c.next().context("--healthCheck needs gateway|server")?;
                o.health_check_server = Some(match v.as_str() {
                    "gateway" => false,
                    "server" => true,
                    other => bail!("--healthCheck must be gateway|server, got '{other}'"),
                });
            }
            "--apiKey" => {
                let v = c.next().context("--apiKey needs a value")?;
                o.api_keys.insert(v);
            }
            "--apiKeyFile" => {
                let p = c.next().context("--apiKeyFile needs a path")?;
                let content = std::fs::read_to_string(&p)
                    .with_context(|| format!("cannot read --apiKeyFile {p}"))?;
                for line in content.lines() {
                    let line = line.trim();
                    if !line.is_empty() {
                        o.api_keys.insert(line.to_string());
                    }
                }
            }
            "--protocolVersion" => {
                o.protocol_version = Some(c.next().context("--protocolVersion needs a value")?)
            }
            "--requestTimeout" => {
                let v = c.next().context("--requestTimeout needs milliseconds")?;
                o.request_timeout_ms = Some(v.parse().context("--requestTimeout must be a number")?);
            }
            "--childIdleTimeout" => {
                let v = c.next().context("--childIdleTimeout needs milliseconds")?;
                o.child_idle_timeout_ms =
                    Some(v.parse().context("--childIdleTimeout must be a number")?);
            }
            "--metrics" => {
                let vals = c.next_many();
                o.metrics_path = Some(match vals.first() {
                    Some(p) => {
                        let mut p = p.clone();
                        if !p.starts_with('/') {
                            p.insert(0, '/');
                        }
                        p
                    }
                    None => "/metrics".to_string(),
                });
            }
            other => bail!(
                "'{other}' is not valid with --config (only gateway-global flags like --port, --logLevel, --apiKey, --healthEndpoint are)"
            ),
        }
    }
    if o.config_path.is_none() {
        bail!("--config needs a path");
    }
    // Environment keys lock every server.
    if let Ok(k) =
        std::env::var("SUPERGATEWAY_API_KEY").or_else(|_| std::env::var("MCPBRIDGE_API_KEY"))
    {
        if !k.is_empty() {
            o.api_keys.insert(k);
        }
    }
    for var in ["SUPERGATEWAY_API_KEY_FILE", "MCPBRIDGE_API_KEY_FILE"] {
        if let Ok(p) = std::env::var(var) {
            let content =
                std::fs::read_to_string(&p).with_context(|| format!("cannot read {var}={p}"))?;
            for line in content.lines() {
                let line = line.trim();
                if !line.is_empty() {
                    o.api_keys.insert(line.to_string());
                }
            }
        }
    }
    Ok(o)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_ok(args: &[&str]) -> Cfg {
        let v: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        parse(&v).unwrap_or_else(|e| panic!("parse {args:?} failed: {e:#}"))
    }

    fn parse_err(args: &[&str]) -> String {
        let v: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        parse(&v).unwrap_err().to_string()
    }

    #[test]
    fn defaults_stdio_to_sse_output() {
        let c = parse_ok(&["--stdio", "run me"]);
        assert_eq!(c.input, Input::Stdio("run me".into()));
        assert_eq!(c.output, Output::Sse);
        assert_eq!(c.port, 8000);
        assert_eq!(c.protocol_version, "2024-11-05");
    }

    #[test]
    fn remote_defaults_to_stdio_output() {
        let c = parse_ok(&["--streamableHttp", "http://x/mcp"]);
        assert_eq!(c.output, Output::Stdio);
        let c = parse_ok(&["--sse", "http://x/sse"]);
        assert_eq!(c.output, Output::Stdio);
    }

    #[test]
    fn stdio_to_stdio_refused() {
        assert!(parse_err(&["--stdio", "x", "--outputTransport", "stdio"]).contains("echo"));
    }

    #[test]
    fn repeatable_flags_and_many_values() {
        let c = parse_ok(&[
            "--stdio",
            "x",
            "--header",
            "A: 1",
            "--header",
            "B: 2",
            "--apiKey",
            "k1",
            "--apiKey",
            "k2",
            "--cors",
            "https://a.test",
            "/\\.b\\.test$/",
            "--tools",
            "alpha",
            "beta",
            "--outputTransport",
            "ws",
        ]);
        assert_eq!(c.headers.len(), 2);
        assert_eq!(c.api_keys.len(), 2);
        assert!(matches!(c.cors, Cors::Origins(ref v) if v.len() == 2));
        assert_eq!(c.tools, Some(vec!["alpha".into(), "beta".into()]));
    }

    #[test]
    fn empty_tool_prefix_refused() {
        assert!(parse_err(&["--stdio", "x", "--toolPrefix", ""]).contains("toolPrefix"));
    }

    #[test]
    fn path_normalization() {
        let c = parse_ok(&["--stdio", "x", "--ssePath", "sse", "--messagePath", "/msg/"]);
        assert_eq!(c.sse_path, "/sse");
        assert_eq!(c.message_path, "/msg/");
    }

    #[test]
    fn unknown_flag_errors() {
        assert!(parse_err(&["--bogus"]).contains("unknown flag"));
    }

    #[test]
    fn missing_input_errors() {
        assert!(parse_err(&[]).contains("--stdio"));
    }

    #[test]
    fn config_mode_flag_scoping() {
        let v: Vec<String> = vec!["--config", "f.json", "--stdio", "x"]
            .into_iter()
            .map(String::from)
            .collect();
        let e = parse_config_mode(&v).unwrap_err().to_string();
        assert!(e.contains("--config"));
        let v: Vec<String> = vec!["--checkConfig"]
            .into_iter()
            .map(String::from)
            .collect();
        assert!(parse_config_mode(&v)
            .unwrap_err()
            .to_string()
            .contains("--config"));
    }
}

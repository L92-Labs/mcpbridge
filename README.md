# mcpbridge

[![CI](https://github.com/L92-Labs/mcpbridge/actions/workflows/ci.yml/badge.svg)](https://github.com/L92-Labs/mcpbridge/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Rust gateway for the [Model Context Protocol](https://modelcontextprotocol.io).
Serve a stdio MCP server over **Streamable HTTP**, **SSE**, or **WebSocket**.
Connect a local stdio client to a remote Streamable HTTP or SSE server.

The `mcpbridge` binary supports Supergateway-style flags.

![MCPBridge transport and command options](docs/images/mcpbridge.svg)

```
┌──────────────┐   stdio    ┌────────────────────────────────┐  streamable HTTP / SSE / WS  ┌────────┐
│ MCP server   │◄──────────►│ mcpbridge                      │◄────────────────────────────►│ clients│
│ (npx/uvx/..) │            │ one child, strict process-group│                              └────────┘
└──────────────┘            │ supervision, bounded queues    │
                            └────────────────────────────────┘
```

## Why

- **One shared backend process** in stateless mode, multiplexed across all
  clients with a gateway-owned request-id space. (Optional per-session
  isolation in `--stateful`.)
- **Unix process-group supervision** signals child process groups and reaps
  backends on session end or gateway shutdown.
- **Resource limits** cover fan-out channels, line lengths, requests, and
  session counts.

## Install

```sh
git clone https://github.com/L92-Labs/mcpbridge.git
cd mcpbridge
cargo install --locked --path . --bin mcpbridge
```

Build the minimal container with `docker build -t mcpbridge .`. This image
can bridge remote servers directly. For an image that includes `uvx`,
build the `x86_64-unknown-linux-musl` binary and run
`docker build -f Dockerfile.uvx -t mcpbridge-uvx .`.

## Usage

Serve a local stdio MCP server over Streamable HTTP (stateless — one child
shared by all clients):

```sh
mcpbridge --stdio "npx -y @modelcontextprotocol/server-filesystem ." \
          --outputTransport streamableHttp --host 127.0.0.1 --port 8000
```

Legacy SSE transport, with per-connection children and an API key:

```sh
mcpbridge --stdio "uvx mcp-server-git" --outputTransport sse \
          --port 8000 --apiKey "$MCP_API_KEY"
```

Remote server → local stdio (for Claude Desktop / Cursor / CLI clients):

```sh
mcpbridge --streamableHttp https://mcp.example.com/mcp \
          --oauth2Bearer "$UPSTREAM_TOKEN"

mcpbridge --sse https://mcp.example.com/sse --header "X-Tenant: acme"
```

Remote → remote re-serve (new transport or new auth in front of a remote):

```sh
mcpbridge --streamableHttp https://upstream/mcp --oauth2Bearer "$UP" \
          --outputTransport sse --port 8001 --apiKey "$DOWN"
```

Claude Desktop / Cursor config:

```json
{
  "mcpServers": {
    "remote": {
      "command": "mcpbridge",
      "args": ["--streamableHttp", "https://mcp.example.com/mcp",
               "--oauth2Bearer", "YOUR_TOKEN"]
    }
  }
}
```

### Config file

```jsonc
{
  // one port, every server — the file Claude Desktop already uses
  "port": 8000,
  "mcpServers": {
    "git":  { "command": "uvx", "args": ["mcp-server-git"] },
    "fs":   { "stdio": "npx -y @modelcontextprotocol/server-filesystem .",
              "outputTransport": "streamableHttp", "toolPrefix": "fs_" },
    "docs": { "url": "https://docs.example.com/mcp", "type": "http",
              "oauth2Bearer": "${DOCS_TOKEN}" },
    // several backends behind one URL
    "dev":  {
      "outputTransport": "streamableHttp",
      "mcpServers": {
        "gh": { "stdio": "npx -y @modelcontextprotocol/server-github", "toolPrefix": "gh_" },
        "db": { "stdio": "uvx mcp-server-postgres", "toolPrefix": "db_" }
      }
    }
  }
}
```

```sh
mcpbridge --config servers.json            # git on /git, fs on /fs, dev on /dev
mcpbridge --config servers.json --checkConfig
mcpbridge --config servers.json --printConfig   # secrets masked
```

A server with `"outputTransport": "stdio"` is relayed on the gateway's own
stdin/stdout instead of the port — one desktop-client entry, everything else
still reachable over HTTP.

### Flags

Input (one required): `--stdio "cmd"`, `--sse URL`, `--streamableHttp URL`.

Output: `--outputTransport sse|ws|streamableHttp|stdio`
(default: `sse` with `--stdio`, `stdio` with a remote URL).

Serving: `--port`, `--host`, `--baseUrl`, `--ssePath`, `--messagePath`,
`--streamableHttpPath`, `--stateful`, `--sessionTimeout ms`, `--cors
[origin|/regex/]...`, `--healthEndpoint` (repeatable), `--healthCheck
gateway|server`, `--apiKey` (repeatable) / `--apiKeyFile` / env
`SUPERGATEWAY_API_KEY(_FILE)`.

Headers: `--header "K: V"` (repeatable) and `--oauth2Bearer T` — sent to the
remote server in remote modes, attached to gateway responses with a local
server.

Tool shaping (all modes): `--toolPrefix p` renames every listed tool (and
un-renames `tools/call`); `--tools a b` exposes only those tools and refuses
others with `-32602`.

Lifecycle: `--exitWithProcess pid`, `--requestTimeout ms`, stdin-close
detection (a piped stdin closing stops the gateway; a TTY or `/dev/null`
stdin keeps it running).

Logging (stderr only): `--logLevel debug|info|none`, `--logFormat text|json`.

`--help` for the full text. Run the bundled `mock-mcp-server` binary to try
any of this without a real MCP server.

## Behavior notes

- **Stateless streamable HTTP** (default): one shared backend. The first
  client `initialize` is forwarded (and its result cached & replayed for later
  clients); `notifications/initialized` is forwarded once. Responses arrive as
  `application/json`; when the backend emitted server-initiated traffic while
  a request was in flight (sampling, progress…), the answer is streamed as
  `text/event-stream` instead. The standalone `GET /mcp` stream is 405 in this
  mode.
- **Stateful streamable HTTP** (`--stateful`): `Mcp-Session-Id` per client,
  one backend per session, `GET /mcp` push streams, `DELETE` reaps the child,
  idle sessions reaped by `--sessionTimeout`, hard cap of 256 sessions.
- **Server→client requests** (sampling/roots/elicitation) are passed through:
  bundled with the triggering response, or delivered live on the SSE/WS/GET
  stream; the client's reply POST is routed back to the backend.
- Backend death propagates instantly: pending requests fail with a JSON-RPC
  error instead of hanging to the timeout.
- Protocol versions are pass-through (the backend answers `initialize`); the
  gateway initializes shared backends with the version from
  `--protocolVersion` (default `2024-11-05`) when clients don't name one.
- **`--config servers.json`**: one port, many servers — each at `/<name>`
  (or a custom `path`). Accepts the same `mcpServers` file Claude Desktop
  uses (plus a `stdio` shell-line shorthand), with JSONC comments, trailing
  commas and `${VAR}` / `${VAR:-default}` / `${env:VAR}` expansion. Per-server
  options: `outputTransport`, `stateful`, `sessionTimeout`, `cors`, `headers`,
  `oauth2Bearer`, `apiKey`, `healthEndpoint`, `toolPrefix`, `tools`,
  `protocolVersion`, `path`, `env`, `cwd`, `disabled`. Validate with
  `--checkConfig`; preview with `--printConfig` (secrets masked). CLI
  gateway-global flags (`--port`, `--host`, `--logLevel`, `--apiKey`, ...)
  override the file; server-specific flags are refused.
- **Combined servers**: a nested `mcpServers` inside an entry serves several
  backends behind one URL. `initialize` is merged (lowest protocol version,
  union capabilities, instructions joined per server); tools/prompts/resources
  lists are merged first-wins with conflicts hidden (log says so) — set
  per-server `toolPrefix` to keep both; calls route to the owning server
  (by list ownership or prefix); a server that fails to start or dies drops
  out while the rest keep serving.
- **Resilience**: remote SSE upstreams reconnect automatically (1s → 30s
  capped backoff); the Streamable-HTTP push stream retries forever with
  backoff; our SSE and `GET /mcp` streams support `Last-Event-ID` resumption
  from a bounded replay buffer.
- **`--childIdleTimeout ms`**: stop the shared backend after idle time and
  respawn on demand — zero steady-state cost for quiet boxes. Initialize
  cache is invalidated on respawn.
- **`--metrics`**: Prometheus endpoint (requests, errors, active sessions,
  child processes, RSS, uptime).
- **SIGHUP**: drop backends so the next request respawns them from current
  configuration (config file edits picked up without changing routes).

## Development

```sh
cargo test            # 14 end-to-end tests + 45 unit tests, against the real binaries
cargo build --release
```

Tests spawn the actual binaries and speak MCP over the wire — streamable
(stateless + stateful), SSE, WebSocket, reverse bridge, auth, tool shaping,
and health checks. See [CONTRIBUTING.md](CONTRIBUTING.md) for the layout and
conventions.

## Security

Please report vulnerabilities privately — see [SECURITY.md](SECURITY.md).

## Changelog

See [CHANGELOG.md](CHANGELOG.md).

## License

[MIT](LICENSE)

## Container releases

Stable release tags such as `v1.2.3` trigger a build of `ghcr.io/l92-labs/mcpbridge:1.2.3`. Check [published versions](https://github.com/L92-Labs/mcpbridge/releases) before pulling an image.

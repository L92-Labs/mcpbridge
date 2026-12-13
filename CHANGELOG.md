# Changelog

All notable changes to mcpbridge are documented here.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/);
versions follow [SemVer](https://semver.org/).

## [Unreleased]

No changes yet.

## [0.2.1] — 2026-12-13

### Fixed

- Build the static Linux executable separately from Rust host tools so the Alpine container build can compile procedural macros. CI now runs the packaged executable in the final scratch image.

## [0.2.0] — 2026-10-24

First public release.

### Added

- **Transport bridging**: serve a local stdio MCP server over Streamable
  HTTP (stateless shared backend, or `--stateful` per-session children),
  legacy SSE (2024-11-05), or WebSocket — and the reverse (remote server →
  local stdio, for Claude Desktop / Cursor / CLI clients), plus
  remote → remote re-serving.
- **One shared backend process** in stateless mode, multiplexed across all
  clients with a gateway-owned request-id space; initialize result cached
  and replayed.
- **Strict process-group supervision**: every child in its own session,
  killed as a whole group (SIGTERM → grace → SIGKILL) and explicitly reaped,
  with a final backstop sweep at exit.
- **Bounded everything**: fixed-capacity fan-out channels, capped line
  lengths, request timeouts, session count limits.
- **Config file mode** (`--config servers.json`): one port, many servers,
  each at `/<name>`. Accepts the same `mcpServers` file Claude Desktop uses,
  with JSONC comments, trailing commas, and `${VAR}` / `${VAR:-default}` /
  `${env:VAR}` expansion. `--checkConfig` validates; `--printConfig` prints
  with secrets masked.
- **Combined servers**: a nested `mcpServers` inside one entry serves
  several backends behind a single URL — merged `initialize`, merged
  tool/prompt/resource lists (first-wins, conflicts hidden), calls routed to
  the owning server.
- **Resilience**: automatic reconnection for remote SSE upstreams (1s→30s
  capped backoff), retrying Streamable-HTTP push streams, and
  `Last-Event-ID` resumption on our SSE and `GET /mcp` streams from a
  bounded replay buffer. Backend death propagates instantly to pending
  requests.
- **`--childIdleTimeout`**: stop the shared backend after idle time and
  respawn on demand; initialize cache invalidated on respawn.
- **`--metrics`**: Prometheus endpoint (requests, errors, active sessions,
  child processes, RSS, uptime).
- **SIGHUP**: drop backends so the next request respawns them from current
  configuration.
- Server→client requests (sampling / roots / elicitation) passed through in
  all modes.
- Auth (`--apiKey`, `--apiKeyFile`, `SUPERGATEWAY_API_KEY`), outbound
  headers (`--header`, `--oauth2Bearer`), CORS, health endpoints,
  `--toolPrefix` / `--tools` tool shaping, `--exitWithProcess`,
  `--requestTimeout`, stdin-close detection, text/JSON logging.
- Release binaries for linux (musl, x86_64 + aarch64), macOS (x86_64 +
  aarch64) and Windows (MSVC), with SHA256SUMS, plus an install script and
  Dockerfiles (scratch and uvx variants).
- Test suites: 45 unit tests and 14 end-to-end wire tests; cargo-mutants
  run on the pure-logic modules at 100% kill rate.

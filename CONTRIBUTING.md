# Contributing to mcpbridge

Thanks for your interest! mcpbridge is intentionally small — the goal is a
lean, memory-safe transport gateway, not a feature-maximal one. Keeping the
core tiny is a feature.

## Development setup

Rust stable is the only requirement.

```sh
cargo test            # 14 end-to-end tests + 45 unit tests
cargo clippy --all-targets -- -W clippy::all
cargo build --release
```

The end-to-end tests spawn the real `mcpbridge` and `mock-mcp-server`
binaries and speak MCP over the wire (streamable HTTP stateless + stateful,
legacy SSE, WebSocket, reverse bridging, auth, tool shaping, multi-server
config, idle respawn, metrics). They are the source of truth for behavior.

## Project layout

| Path | What it is |
|---|---|
| `src/main.rs` | entry point, mode dispatch |
| `src/args.rs` | CLI parsing, config-file wiring |
| `src/config.rs` | JSONC config parsing, env expansion, secret masking |
| `src/jsonrpc.rs` | JSON-RPC envelope classification, id canonicalization |
| `src/intercept.rs` | tool prefixing / allowlisting |
| `src/backend.rs`, `src/child.rs` | backend lifecycle, process-group supervision |
| `src/srv_http.rs`, `src/srv_sse.rs`, `src/srv_ws.rs`, `src/srv_stdio.rs` | the four serving transports |
| `src/cli_http.rs`, `src/cli_sse.rs` | remote upstream clients |
| `src/combine.rs`, `src/multi.rs` | combined servers, config-file routing |
| `src/httpx.rs` | CORS, health endpoints, shared HTTP helpers |
| `src/metrics.rs`, `src/reload.rs` | Prometheus endpoint, SIGHUP reload |
| `src/log.rs` | text/JSON logging |
| `tests/gateway.rs` | end-to-end wire tests |

## Ground rules

- **All tests must pass** (`cargo test --locked`), in debug and release.
- **New behavior needs a test.** Transport behavior gets an end-to-end test
  in `tests/gateway.rs`; pure logic (parsing, classification, CORS, config)
  gets unit tests next to the code.
- **No unbounded resources.** Queues get caps, children get timeouts and
  process-group supervision, sessions get limits. If you add a path that can
  grow with client behavior, bound it.
- **Logs go to stderr, protocol to stdout.** Never write anything else to
  stdout.
- **`cargo clippy` stays clean.**
- **Docs follow behavior.** If a flag or config key changes, update the
  README's flags/behavior sections in the same PR.

## Submitting

1. Fork, create a branch.
2. Make the change with tests.
3. `cargo test --locked && cargo clippy --all-targets -- -W clippy::all`
4. Open a pull request with a short description of the behavior change.

For behavior-affecting changes, describe what a client observes (status
codes, JSON-RPC errors, process lifecycle) — that's what the project
optimizes for.

## Reporting bugs

Open a [GitHub issue](https://github.com/L92-Labs/mcpbridge/issues) with:
mcpbridge version, the exact command line or config file, and the gateway's
stderr log (`--logLevel debug`) trimmed to the failure. Please redact tokens
and URLs you don't own.

Security issues: do **not** open a public issue — see
[SECURITY.md](SECURITY.md).

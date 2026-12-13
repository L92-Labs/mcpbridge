# Security Policy

## Supported versions

| Version | Supported |
|---|---|
| `main` | Supported |

## Reporting a vulnerability

Please report privately via
[GitHub Security Advisories → Report a vulnerability](https://github.com/L92-Labs/mcpbridge/security/advisories/new).

Do **not** open a public issue for anything security-relevant.

Include: version or commit, the command line / config file used (with
secrets redacted), and gateway stderr (`--logLevel debug`) if available.
You'll get an acknowledgement within a few days and a fix or mitigation
timeline once the report is triaged.

## Scope

Especially welcome (but not limited to):

- **Process supervision escapes** — children surviving gateway exit or
  session teardown, wrong process killed, signal/grace handling.
- **Session isolation** — stateless-mode cross-talk between clients,
  `Mcp-Session-Id` handling in `--stateful`, request-id routing.
- **Auth bypasses** — `--apiKey` / `--apiKeyFile` enforcement, header
  forwarding to the wrong hop.
- **CORS** — origin matching and the sensitivity-aware `Vary` masking.
- **Secret exposure** — `--printConfig` masking, `${VAR}` expansion paths,
  logs leaking credentials.
- **Resource exhaustion** — anything that lets a client grow memory,
  file descriptors, or child-process count without bound.

## Design invariants

- On Unix, the gateway signals each child's process group on shutdown.
- The gateway caps its queues, line buffers, and HTTP session counts.
- Secrets are masked in `--printConfig` output.

Reports showing these invariants don't hold are highest priority.

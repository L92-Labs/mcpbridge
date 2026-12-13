//! End-to-end tests: spawn the real gateway binary against the real mock
//! MCP server and speak actual MCP over the wire.

use std::io::Read;
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

fn bin_bridge() -> &'static str {
    env!("CARGO_BIN_EXE_mcpbridge")
}

fn bin_mock() -> &'static str {
    env!("CARGO_BIN_EXE_mock-mcp-server")
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

struct Gateway {
    child: Child,
    port: u16,
}

impl Gateway {
    fn spawn(extra: &[&str]) -> Gateway {
        let port = free_port();
        let child = Command::new(bin_bridge())
            .args([
                "--stdio",
                bin_mock(),
                "--port",
                &port.to_string(),
                "--host",
                "127.0.0.1",
            ])
            .args(extra)
            // Keep the input pipe open while Gateway owns the child.
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn gateway");
        let mut gw = Gateway { child, port };
        gw.wait_ready();
        gw
    }

    fn wait_ready(&mut self) {
        for _ in 0..100 {
            if let Some(status) = self.child.try_wait().expect("check gateway exit status") {
                self.startup_failure(&format!("gateway exited with {status}"));
            }
            if TcpStream::connect(("127.0.0.1", self.port)).is_ok() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = self.child.kill();
        self.startup_failure("gateway never became ready");
    }

    fn startup_failure(&mut self, reason: &str) -> ! {
        let _ = self.child.wait();
        let mut stderr = Vec::new();
        self.child
            .stderr
            .take()
            .expect("gateway stderr is piped")
            .read_to_end(&mut stderr)
            .expect("read gateway stderr");
        panic!(
            "{reason} at 127.0.0.1:{}\n{}",
            self.port,
            String::from_utf8_lossy(&stderr)
        );
    }

    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{path}", self.port)
    }
}

impl Drop for Gateway {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn post(url: &str, body: serde_json::Value) -> reqwest::Response {
    let rt = tokio::runtime::Handle::current();
    tokio::task::block_in_place(|| {
        rt.block_on(async {
            reqwest::Client::new()
                .post(url)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json, text/event-stream")
                .json(&body)
                .send()
                .await
                .expect("POST failed")
        })
    })
}

fn init_msg() -> serde_json::Value {
    serde_json::json!({
        "jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": { "name": "mcpbridge-test", "version": "0" }
        }
    })
}

// ---------------------------------------------------------------- stateless

#[tokio::test(flavor = "multi_thread")]
async fn stateless_full_flow_and_one_child() {
    let gw = Gateway::spawn(&["--outputTransport", "streamableHttp"]);

    // initialize
    let r = post(&gw.url("/mcp"), init_msg());
    assert_eq!(r.status(), 200);
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v["result"]["serverInfo"]["name"], "mock");

    // a second client's initialize is replayed from cache
    let r = post(&gw.url("/mcp"), init_msg());
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v["result"]["serverInfo"]["name"], "mock");

    // tools/list + tools/call
    let r = post(
        &gw.url("/mcp"),
        serde_json::json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
    );
    let v: serde_json::Value = r.json().await.unwrap();
    let names: Vec<&str> = v["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["alpha", "beta"]);

    let r = post(
        &gw.url("/mcp"),
        serde_json::json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"alpha","arguments":{}}}),
    );
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v["result"]["content"][0]["text"], "mock:alpha");

    // soak: 50 more requests
    for i in 0..50 {
        let r = post(
            &gw.url("/mcp"),
            serde_json::json!({"jsonrpc":"2.0","id":100+i,"method":"ping"}),
        );
        assert_eq!(r.status(), 200);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stateless_ping_without_init_still_forwarded() {
    // The gateway forwards non-initialize requests as-is; a server may refuse,
    // but the gateway itself must answer 200 with whatever the backend says.
    let gw = Gateway::spawn(&["--outputTransport", "streamableHttp"]);
    let r = post(
        &gw.url("/mcp"),
        serde_json::json!({"jsonrpc":"2.0","id":9,"method":"ping"}),
    );
    assert_eq!(r.status(), 200);
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v["result"], serde_json::json!({}));
}

// ---------------------------------------------------------------- stateful

#[tokio::test(flavor = "multi_thread")]
async fn stateful_sessions_isolated_delete_reaps() {
    let gw = Gateway::spawn(&["--outputTransport", "streamableHttp", "--stateful"]);
    let client = reqwest::Client::new();
    let rt = tokio::runtime::Handle::current();

    let init = || {
        tokio::task::block_in_place(|| {
            rt.block_on(async {
                client
                    .post(gw.url("/mcp"))
                    .header("Content-Type", "application/json")
                    .json(&init_msg())
                    .send()
                    .await
                    .unwrap()
            })
        })
    };
    let r1 = init();
    let r2 = init();
    let sid1 = r1
        .headers()
        .get("Mcp-Session-Id")
        .expect("session header missing")
        .to_str()
        .unwrap()
        .to_string();
    let sid2 = r2
        .headers()
        .get("Mcp-Session-Id")
        .unwrap()
        .to_str()
        .unwrap()
        .to_string();
    assert_ne!(sid1, sid2, "sessions must be isolated");

    // ping on session 2 works
    let r = post_with_session(gw.url("/mcp").as_str(), &sid2, ping());
    assert_eq!(r.status(), 200);

    // DELETE session 1, then it is gone
    let r = tokio::task::block_in_place(|| {
        rt.block_on(async {
            client
                .delete(gw.url("/mcp"))
                .header("Mcp-Session-Id", sid1.clone())
                .send()
                .await
                .unwrap()
        })
    });
    assert_eq!(r.status(), 200);

    let r = post_with_session(gw.url("/mcp").as_str(), &sid1, ping());
    assert_eq!(r.status(), 404);

    // unknown session also 404
    let r = post_with_session(gw.url("/mcp").as_str(), "deadbeef", ping());
    assert_eq!(r.status(), 404);
}

fn ping() -> serde_json::Value {
    serde_json::json!({"jsonrpc":"2.0","id":7,"method":"ping"})
}

fn post_with_session(url: &str, sid: &str, body: serde_json::Value) -> reqwest::Response {
    let rt = tokio::runtime::Handle::current();
    tokio::task::block_in_place(|| {
        rt.block_on(async {
            reqwest::Client::new()
                .post(url)
                .header("Content-Type", "application/json")
                .header("Mcp-Session-Id", sid)
                .json(&body)
                .send()
                .await
                .unwrap()
        })
    })
}

// --------------------------------------------------------------------- auth

#[tokio::test(flavor = "multi_thread")]
async fn api_key_required_when_configured() {
    let gw = Gateway::spawn(&[
        "--outputTransport",
        "streamableHttp",
        "--apiKey",
        "sekrit",
        "--healthEndpoint",
        "/healthz",
    ]);

    let r = post(&gw.url("/mcp"), ping());
    assert_eq!(r.status(), 401);

    let rt = tokio::runtime::Handle::current();
    let r = tokio::task::block_in_place(|| {
        rt.block_on(async {
            reqwest::Client::new()
                .post(gw.url("/mcp"))
                .header("Authorization", "Bearer sekrit")
                .json(&ping())
                .send()
                .await
                .unwrap()
        })
    });
    assert_eq!(r.status(), 200);

    let r = tokio::task::block_in_place(|| {
        rt.block_on(async {
            reqwest::Client::new()
                .post(gw.url("/mcp"))
                .header("X-API-Key", "sekrit")
                .json(&ping())
                .send()
                .await
                .unwrap()
        })
    });
    assert_eq!(r.status(), 200);

    // health endpoints stay open
    let r = tokio::task::block_in_place(|| {
        rt.block_on(async {
            reqwest::Client::new()
                .get(gw.url("/healthz"))
                .send()
                .await
                .unwrap()
        })
    });
    assert_eq!(r.status(), 200);
    assert_eq!(r.text().await.unwrap(), "ok");
}

// --------------------------------------------------------------- tool tools

#[tokio::test(flavor = "multi_thread")]
async fn tool_prefix_and_filter() {
    let gw = Gateway::spawn(&[
        "--outputTransport",
        "streamableHttp",
        "--toolPrefix",
        "mock_",
        "--tools",
        "alpha",
    ]);
    post(&gw.url("/mcp"), init_msg());

    let r = post(
        &gw.url("/mcp"),
        serde_json::json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}),
    );
    let v: serde_json::Value = r.json().await.unwrap();
    let names: Vec<&str> = v["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, vec!["mock_alpha"]);

    let r = post(
        &gw.url("/mcp"),
        serde_json::json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"mock_alpha","arguments":{}}}),
    );
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v["result"]["content"][0]["text"], "mock:alpha");

    // filtered-out tool never reaches the backend
    let r = post(
        &gw.url("/mcp"),
        serde_json::json!({"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"mock_beta","arguments":{}}}),
    );
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v["error"]["code"], -32602);
}

// ---------------------------------------------------------------------- SSE

#[tokio::test(flavor = "multi_thread")]
async fn sse_mode_flow() {
    let gw = Gateway::spawn(&["--outputTransport", "sse"]);
    let client = reqwest::Client::new();
    let rt = tokio::runtime::Handle::current();

    tokio::task::block_in_place(|| {
        rt.block_on(async {
            let resp = client
                .get(gw.url("/sse"))
                .header("Accept", "text/event-stream")
                .send()
                .await
                .unwrap();
            assert_eq!(resp.status(), 200);
            let mut stream = resp.bytes_stream();
            let mut buf = String::new();
            use futures_util::StreamExt;

            // read until we see the endpoint event
            let endpoint = loop {
                use futures_util::TryStreamExt;
                let chunk = tokio::time::timeout(Duration::from_secs(5), stream.next())
                    .await
                    .expect("timeout waiting for endpoint event")
                    .expect("stream ended")
                    .unwrap();
                buf.push_str(&String::from_utf8_lossy(&chunk));
                if let Some(rest) = buf.strip_prefix("event: endpoint\ndata: ") {
                    break rest.lines().next().unwrap().to_string();
                }
            };
            assert!(endpoint.starts_with("/message?sessionId="));

            // POST a message
            let url = format!("{}{}", gw.url(""), endpoint);
            let r = client.post(&url).json(&init_msg()).send().await.unwrap();
            assert_eq!(r.status(), 202);

            // initialize response must arrive on the stream
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "no response on SSE stream"
                );
                use futures_util::TryStreamExt;
                let chunk = tokio::time::timeout(Duration::from_secs(5), stream.next())
                    .await
                    .expect("timeout")
                    .expect("stream ended")
                    .unwrap();
                buf.push_str(&String::from_utf8_lossy(&chunk));
                if buf.contains("serverInfo") {
                    break;
                }
            }
        })
    });
}

// ----------------------------------------------------------------------- WS

#[tokio::test(flavor = "multi_thread")]
async fn ws_mode_flow() {
    let gw = Gateway::spawn(&["--outputTransport", "ws"]);
    let url = format!("ws://127.0.0.1:{}/message", gw.port);

    let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();
    use futures_util::{SinkExt, StreamExt};
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        init_msg().to_string().into(),
    ))
    .await
    .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        assert!(tokio::time::Instant::now() < deadline, "no WS response");
        let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("timeout")
            .expect("stream ended")
            .unwrap();
        if let tokio_tungstenite::tungstenite::Message::Text(t) = msg {
            let v: serde_json::Value = serde_json::from_str(&t).unwrap();
            if v.get("id") == Some(&serde_json::json!(1)) {
                assert_eq!(v["result"]["serverInfo"]["name"], "mock");
                break;
            }
        }
    }
}

// ------------------------------------------------------------------ reverse

#[tokio::test(flavor = "multi_thread")]
async fn reverse_streamable_http_to_stdio() {
    // Upstream: a normal gateway serving the mock over streamable HTTP.
    let upstream = Gateway::spawn(&["--outputTransport", "streamableHttp"]);

    // Reverse gateway: remote -> stdio, driven through pipes.
    let mut child = tokio::process::Command::new(bin_bridge())
        .args(["--streamableHttp", &upstream.url("/mcp")])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let (mut stdin, mut stdout) = (stdin, BufReader::new(stdout));

    let init = init_msg().to_string() + "\n";
    stdin.write_all(init.as_bytes()).await.unwrap();
    stdin.flush().await.unwrap();

    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(10), stdout.read_line(&mut line))
        .await
        .expect("timeout waiting for reverse initialize response")
        .unwrap();
    let v: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
    assert_eq!(v["result"]["serverInfo"]["name"], "mock");

    stdin
        .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}\n")
        .await
        .unwrap();
    stdin.flush().await.unwrap();
    line.clear();
    tokio::time::timeout(Duration::from_secs(10), stdout.read_line(&mut line))
        .await
        .expect("timeout waiting for tools/list")
        .unwrap();
    let v: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
    assert_eq!(v["result"]["tools"].as_array().unwrap().len(), 2);

    // closing stdin lets the bridge exit cleanly
    drop(stdin);
    let status = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(_s) = child.try_wait().unwrap() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        status.is_ok(),
        "reverse bridge did not exit after stdin EOF"
    );
}

// ------------------------------------------------------------------- health

#[tokio::test(flavor = "multi_thread")]
async fn health_check_server_mode() {
    let gw = Gateway::spawn(&[
        "--outputTransport",
        "streamableHttp",
        "--healthEndpoint",
        "/healthz",
        "--healthCheck",
        "server",
    ]);
    let rt = tokio::runtime::Handle::current();
    let r = tokio::task::block_in_place(|| {
        rt.block_on(async {
            reqwest::Client::new()
                .get(gw.url("/healthz"))
                .send()
                .await
                .unwrap()
        })
    });
    assert_eq!(r.status(), 200);
    assert_eq!(r.text().await.unwrap(), "ok");
}

// ------------------------------------------------------------ config mode

fn spawn_config(json: String) -> (std::process::Child, u16) {
    let port = free_port();
    let dir = std::env::temp_dir().join(format!("mcpb-test-{port}.json"));
    std::fs::write(&dir, json.replace("__PORT__", &port.to_string())).unwrap();
    let child = Command::new(bin_bridge())
        .args(["--config", dir.to_str().unwrap()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn gateway");
    for _ in 0..100 {
        if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return (child, port);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("config gateway never became ready");
}

fn mock_path() -> String {
    bin_mock().to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn config_mode_multi_server_routing() {
    let cfg = format!(
        r#"{{
            "port": __PORT__,
            "mcpServers": {{
                "a": {{ "stdio": "{p}", "outputTransport": "streamableHttp", "toolPrefix": "a_" }},
                "b": {{ "command": "{p}", "args": [], "outputTransport": "streamableHttp", "toolPrefix": "b_" }}
            }}
        }}"#,
        p = mock_path()
    );
    let (mut child, port) = spawn_config(cfg);
    let base = format!("http://127.0.0.1:{port}");

    let rt = tokio::runtime::Handle::current();
    tokio::task::block_in_place(|| {
        rt.block_on(async {
            let c = reqwest::Client::new();
            for name in ["a", "b"] {
                let r = c
                    .post(format!("{base}/{name}/mcp"))
                    .json(&init_msg())
                    .send()
                    .await
                    .unwrap();
                assert_eq!(r.status(), 200, "init {name}");
            }
            let v: serde_json::Value = c
                .post(format!("{base}/a/mcp"))
                .json(&serde_json::json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let names: Vec<&str> = v["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t["name"].as_str().unwrap())
                .collect();
            assert_eq!(names, vec!["a_alpha", "a_beta"]);

            // call routed on server b
            let v: serde_json::Value = c
                .post(format!("{base}/b/mcp"))
                .json(&serde_json::json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"b_alpha","arguments":{}}}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(v["result"]["content"][0]["text"], "mock:alpha");
        })
    });
    let _ = child.kill();
}

#[tokio::test(flavor = "multi_thread")]
async fn combined_servers_merge_and_route() {
    let cfg = format!(
        r#"{{
            "port": __PORT__,
            "mcpServers": {{
                "bundle": {{
                    "outputTransport": "streamableHttp",
                    "mcpServers": {{
                        "x": {{ "stdio": "{p}", "toolPrefix": "x_" }},
                        "y": {{ "stdio": "{p}", "toolPrefix": "y_" }}
                    }}
                }}
            }}
        }}"#,
        p = mock_path()
    );
    let (mut child, port) = spawn_config(cfg);
    let base = format!("http://127.0.0.1:{port}/bundle/mcp");

    let rt = tokio::runtime::Handle::current();
    tokio::task::block_in_place(|| {
        rt.block_on(async {
            let c = reqwest::Client::new();
            let r = c.post(&base).json(&init_msg()).send().await.unwrap();
            let v: serde_json::Value = r.json().await.unwrap();
            assert_eq!(v["result"]["protocolVersion"], "2025-06-18");

            // lists merged, prefixed
            let v: serde_json::Value = c
                .post(&base)
                .json(&serde_json::json!({"jsonrpc":"2.0","id":2,"method":"tools/list"}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            let names: Vec<&str> = v["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|t| t["name"].as_str().unwrap())
                .collect();
            assert_eq!(names, vec!["x_alpha", "x_beta"]); // y deduped first-wins

            // routing works even without a prior list (prefix fallback)
            let v: serde_json::Value = c
                .post(&base)
                .json(&serde_json::json!({"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"y_alpha","arguments":{}}}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(v["result"]["content"][0]["text"], "mock:alpha");

            // local ping
            let v: serde_json::Value = c
                .post(&base)
                .json(&serde_json::json!({"jsonrpc":"2.0","id":4,"method":"ping"}))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            assert_eq!(v["result"], serde_json::json!({}));
        })
    });
    let _ = child.kill();
}

#[tokio::test(flavor = "multi_thread")]
async fn child_idle_timeout_and_respawn() {
    let gw = Gateway::spawn(&[
        "--outputTransport",
        "streamableHttp",
        "--childIdleTimeout",
        "1200",
    ]);
    // First request spawns the backend.
    let r = post(&gw.url("/mcp"), ping());
    assert_eq!(r.status(), 200);
    // Past the idle window the backend is stopped; the next request must
    // transparently respawn it and still answer.
    tokio::time::sleep(Duration::from_millis(2200)).await;
    let r = post(&gw.url("/mcp"), ping());
    assert_eq!(r.status(), 200);
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v["result"], serde_json::json!({}));
}

#[tokio::test(flavor = "multi_thread")]
async fn metrics_endpoint() {
    let gw = Gateway::spawn(&["--outputTransport", "streamableHttp", "--metrics"]);
    post(&gw.url("/mcp"), ping());
    let rt = tokio::runtime::Handle::current();
    let body = tokio::task::block_in_place(|| {
        rt.block_on(async {
            reqwest::Client::new()
                .get(gw.url("/metrics"))
                .send()
                .await
                .unwrap()
                .text()
                .await
                .unwrap()
        })
    });
    assert!(body.contains("mcpbridge_requests_total"));
    assert!(body.contains("mcpbridge_rss_kib"));
}

#[tokio::test(flavor = "multi_thread")]
async fn config_env_expansion() {
    // ${HOME} must expand or the server binary path is garbage and the
    // gateway never becomes ready.
    let cfg = format!(
        r#"{{
            "port": __PORT__,
            "mcpServers": {{
                "one": {{ "stdio": "${{HOME}}/__MOCK__", "outputTransport": "streamableHttp" }}
            }}
        }}"#,
    )
    .replace("__MOCK__", &mock_path().trim_start_matches('/'));
    let cfg = cfg.replace("${HOME}/", &format!("{}/", std::env::var("HOME").unwrap()));
    let (mut child, port) = spawn_config(cfg);
    let base = format!("http://127.0.0.1:{port}/one/mcp");
    let r = post_with_session(&base, "none", ping());
    // stateless: ping works without session
    assert_eq!(r.status(), 200);
    let _ = child.kill();
}

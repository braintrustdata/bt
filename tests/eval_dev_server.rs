mod common;
use common::{bt_binary_path, ensure_python_env};

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

/// Parsed SSE event from the streaming response.
#[derive(Debug)]
struct SseEvent {
    event: String,
    data: String,
}

fn find_header_terminator(bytes: &[u8]) -> Option<usize> {
    bytes
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .map(|pos| pos + 4)
}

fn parse_content_length(headers: &str) -> usize {
    headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if !name.eq_ignore_ascii_case("content-length") {
                return None;
            }
            value.trim().parse::<usize>().ok()
        })
        .unwrap_or(0)
}

fn read_http_request(stream: &mut TcpStream) -> Option<String> {
    let mut request = Vec::new();
    let mut buf = [0u8; 8192];
    let mut expected_len: Option<usize> = None;

    loop {
        let n = stream.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        request.extend_from_slice(&buf[..n]);

        if expected_len.is_none() {
            let Some(header_end) = find_header_terminator(&request) else {
                continue;
            };
            let headers = std::str::from_utf8(&request[..header_end]).ok()?;
            let content_length = parse_content_length(headers);
            expected_len = Some(header_end + content_length);
        }

        if request.len() >= expected_len.unwrap_or(0) {
            break;
        }
    }

    String::from_utf8(request).ok()
}

/// Start a minimal HTTP server that always responds with a valid Braintrust
/// login payload so that the dev server's `authenticate_dev_request` succeeds.
fn start_mock_auth_server() -> (u16, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock auth server");
    let port = listener.local_addr().unwrap().port();
    listener
        .set_nonblocking(false)
        .expect("set mock listener blocking");

    let handle = thread::spawn(move || {
        let response_body =
            r#"{"org_info": [{"id":"00000000-0000-4000-8000-000000000010","name": "test-org"}]}"#;
        let http_response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            response_body.len(),
            response_body,
        );
        for stream in listener.incoming() {
            let mut stream = match stream {
                Ok(s) => s,
                Err(_) => break,
            };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let _ = read_http_request(&mut stream);
            let _ = stream.write_all(http_response.as_bytes());
            let _ = stream.flush();
        }
    });

    (port, handle)
}

type CapturedRequests = Arc<Mutex<Vec<serde_json::Value>>>;

/// Mock API server that handles auth, experiment registration, hosted evals, and log ingestion.
/// Counts the number of log rows received via the `/logs3` endpoint so that
/// tests can verify all SDK log events were flushed before a given point.
fn start_mock_api_server() -> (
    u16,
    Arc<AtomicUsize>,
    CapturedRequests,
    thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock api server");
    let port = listener.local_addr().unwrap().port();
    listener
        .set_nonblocking(false)
        .expect("set mock api listener blocking");

    let log_row_count = Arc::new(AtomicUsize::new(0));
    let count_clone = Arc::clone(&log_row_count);
    let experiments = Arc::new(Mutex::new(Vec::new()));
    let experiments_clone = Arc::clone(&experiments);

    let handle = thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = match stream {
                Ok(s) => s,
                Err(_) => break,
            };
            let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
            let request = match read_http_request(&mut stream) {
                Some(request) => request,
                None => continue,
            };

            // Extract first line to determine the method + path.
            let first_line = request.lines().next().unwrap_or("");
            let body = request
                .find("\r\n\r\n")
                .map(|pos| &request[pos + 4..])
                .unwrap_or("");

            if first_line.starts_with("POST /v1/eval ") {
                experiments_clone
                    .lock()
                    .unwrap()
                    .push(serde_json::from_str(body).unwrap());
                let events = concat!(
                    "event: summary\ndata: ",
                    r#"{"projectName":"test-project","experimentName":"test-run","scores":{"exact":{"name":"exact","score":1}}}"#,
                    "\n\nevent: done\ndata: \n\n",
                );
                write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{events}", events.len()).unwrap();
                continue;
            }

            let response_body = if first_line.contains("/logs3") {
                if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(body) {
                    if let Some(arr) = parsed.get("rows").and_then(|r| r.as_array()) {
                        count_clone.fetch_add(arr.len(), Ordering::SeqCst);
                    }
                }
                r#"{}"#.to_string()
            } else if first_line.contains("/apikey") || first_line.contains("/login") {
                format!(
                    r#"{{"org_info": [{{"name": "test-org", "id": "org-test", "api_url": "http://127.0.0.1:{port}", "proxy_url": "http://127.0.0.1:{port}"}}]}}"#
                )
            } else if first_line.contains("/v1/project") {
                r#"{"id":"proj-test","name":"test-project"}"#.to_string()
            } else if first_line.contains("/v1/experiment") && !first_line.contains("/summarize") {
                if first_line.starts_with("POST ") {
                    experiments_clone
                        .lock()
                        .unwrap()
                        .push(serde_json::from_str(body).expect("experiment body"));
                }
                r#"{"id":"exp-test","name":"test-experiment","project_id":"proj-test"}"#.to_string()
            } else if first_line.contains("/experiment/register") {
                experiments_clone
                    .lock()
                    .unwrap()
                    .push(serde_json::from_str(body).expect("experiment body"));
                r#"{"project": {"id": "proj-test", "name": "test"}, "experiment": {"id": "exp-test", "name": "test"}}"#.to_string()
            } else {
                r#"{}"#.to_string()
            };

            let http_response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response_body.len(),
                response_body,
            );
            let _ = stream.write_all(http_response.as_bytes());
            let _ = stream.flush();
        }
    });

    (port, log_row_count, experiments, handle)
}

#[test]
fn hosted_yaml_submits_the_job_with_relative_files_and_streams_the_result() {
    let (port, _, requests, _) = start_mock_api_server();
    let url = format!("http://127.0.0.1:{port}");
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir(root.join(".git")).unwrap();
    std::fs::create_dir(root.join("jobs")).unwrap();
    std::fs::write(root.join("questions.json"), r#"[{"input":"./literal.ts"}]"#).unwrap();
    std::fs::write(root.join("jobs/data.jsonl"), "1\n2\n").unwrap();
    std::fs::write(
        root.join("jobs/score.ts"),
        "export default (): number => 1;",
    )
    .unwrap();
    std::fs::write(
        root.join("jobs/test.eval.yaml"),
        r#"
job_name: test-job
project: test-project
agents: [{name: codex}]
datasets:
  - name: test-data
    data: ../questions.json
  - ref: braintrust://datasets/test-saved
scores:
  - name: exact
    inline_context: {runtime: node, version: "22", sdk_major_version: 4}
    code: ./score.ts
world:
  read_only: true
  services:
    example:
      service: braintrust://services/test-service
      seed:
        source: ./data.jsonl
"#,
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_bt"))
        .current_dir(root)
        .args([
            "eval",
            "jobs/test.eval.yaml",
            "--jsonl",
            "--project",
            "test-override",
        ])
        .env("BRAINTRUST_API_KEY", "test-key")
        .env("BRAINTRUST_APP_URL", &url)
        .env("BRAINTRUST_API_URL", &url)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let summary: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(summary["scores"]["exact"]["score"], 1.0);
    let requests = requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0]["stream"], true);
    let job = &requests[0]["job"];
    assert_eq!(job["project"], "test-override");
    assert_eq!(job["datasets"][0]["data"][0]["input"], "./literal.ts");
    assert_eq!(
        job["datasets"][1]["ref"],
        "braintrust://datasets/test-saved"
    );
    assert_eq!(job["scores"][0]["code"], "export default (): number => 1;");
    assert_eq!(
        job["world"]["services"]["example"]["seed"]["source"],
        serde_json::json!({"type":"inline","items":[1,2]})
    );
}

/// Find an available TCP port.
fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind for free port");
    listener.local_addr().unwrap().port()
}

/// Parse SSE events from a text body (after stripping HTTP chunked encoding).
fn parse_sse_events(body: &str) -> Vec<SseEvent> {
    let mut events = Vec::new();
    let mut current_event = String::new();
    let mut current_data = Vec::<String>::new();

    for line in body.lines() {
        if let Some(stripped) = line.strip_prefix("event: ") {
            current_event = stripped.to_string();
        } else if let Some(stripped) = line.strip_prefix("data: ") {
            current_data.push(stripped.to_string());
        } else if line.is_empty() && !current_event.is_empty() {
            events.push(SseEvent {
                event: std::mem::take(&mut current_event),
                data: current_data.join("\n"),
            });
            current_data.clear();
        }
    }

    // Trailing event without a blank line terminator.
    if !current_event.is_empty() {
        events.push(SseEvent {
            event: current_event,
            data: current_data.join("\n"),
        });
    }

    events
}

fn spawn_output_collector<R: Read + Send + 'static>(
    reader: R,
    output: Arc<Mutex<String>>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let mut buffered = BufReader::new(reader);
        let mut line = String::new();
        loop {
            line.clear();
            match buffered.read_line(&mut line) {
                Ok(0) => break,
                Ok(_) => {
                    let mut guard = output.lock().expect("output lock");
                    guard.push_str(&line);
                }
                Err(_) => break,
            }
        }
    })
}

fn wait_for_output(
    child: &mut Child,
    output: &Arc<Mutex<String>>,
    needle: &str,
    timeout: Duration,
) {
    let started = Instant::now();
    loop {
        if output.lock().expect("lock").contains(needle) {
            return;
        }
        if let Some(status) = child.try_wait().expect("try_wait") {
            let captured = output.lock().expect("lock").clone();
            panic!(
                "process exited early with status {status} while waiting for '{needle}'.\n{captured}"
            );
        }
        if started.elapsed() > timeout {
            let captured = output.lock().expect("lock").clone();
            panic!("timed out waiting for '{needle}'.\n{captured}");
        }
        thread::sleep(Duration::from_millis(100));
    }
}

/// Use curl to make an HTTP request and return the response body.
/// This handles chunked transfer encoding and other HTTP details.
fn curl_get(url: &str, headers: &[(&str, &str)]) -> String {
    let mut cmd = Command::new("curl");
    cmd.args(["-s", "--max-time", "60", url]);
    for (key, value) in headers {
        cmd.arg("-H").arg(format!("{key}: {value}"));
    }
    let output = cmd.output().expect("run curl");
    assert!(
        output.status.success(),
        "curl GET {url} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).to_string()
}

fn curl_post(url: &str, headers: &[(&str, &str)], body: &str) -> String {
    curl_post_with_status(url, headers, body).1
}

fn curl_post_with_status(url: &str, headers: &[(&str, &str)], body: &str) -> (u16, String) {
    let mut cmd = Command::new("curl");
    cmd.args(["-s", "--max-time", "60", "--data-binary", "@-", url]);
    cmd.args(["--write-out", "\n%{http_code}"]);
    for (key, value) in headers {
        cmd.arg("-H").arg(format!("{key}: {value}"));
    }
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start curl");
    child
        .stdin
        .take()
        .expect("curl stdin")
        .write_all(body.as_bytes())
        .expect("write request body");
    let output = child.wait_with_output().expect("run curl");
    assert!(
        output.status.success(),
        "curl POST {url} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let response = String::from_utf8_lossy(&output.stdout);
    let (body, status) = response
        .rsplit_once('\n')
        .expect("curl POST response status");
    (status.parse().expect("parse HTTP status"), body.to_owned())
}

#[test]
fn eval_dev_server_streams_python_events() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fixtures_root = root.join("tests").join("evals");
    let fixture_dir = fixtures_root.join("py").join("streaming");

    assert!(
        fixture_dir.join("fixture.json").is_file(),
        "dev-server fixture is missing"
    );

    let python = match ensure_python_env(&fixtures_root.join("py")) {
        Some(python) => python,
        None => {
            eprintln!("Skipping eval_dev_server_streams_python_events (python/uv not available).");
            return;
        }
    };

    let bt_path = bt_binary_path(&root);

    // 1. Start mock auth server.
    let (mock_auth_port, _mock_handle) = start_mock_auth_server();

    // 2. Start bt eval --dev on the streaming fixture.
    let dev_port = free_port();
    let max_body_bytes = 512 * 1024;
    let mut child = common::TestChild(
        Command::new(&bt_path)
            .args([
                "eval",
                "--dev",
                "--dev-port",
                &dev_port.to_string(),
                "--dev-max-body-bytes",
                &max_body_bytes.to_string(),
                "--no-send-logs",
                "eval_streaming.py",
            ])
            .current_dir(&fixture_dir)
            .env(
                "BRAINTRUST_APP_URL",
                format!("http://127.0.0.1:{mock_auth_port}"),
            )
            .env("BRAINTRUST_API_KEY", "test-key")
            .env("BRAINTRUST_EVAL_PYTHON_RUNNER", &python)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn bt eval --dev"),
    );

    let output = Arc::new(Mutex::new(String::new()));
    let mut threads = Vec::new();
    if let Some(stdout) = child.stdout.take() {
        threads.push(spawn_output_collector(stdout, Arc::clone(&output)));
    }
    if let Some(stderr) = child.stderr.take() {
        threads.push(spawn_output_collector(stderr, Arc::clone(&output)));
    }

    // Wait for the dev server to be ready.
    wait_for_output(
        &mut child,
        &output,
        "Starting eval dev server",
        Duration::from_secs(60),
    );
    // Give the server a moment to bind the port.
    thread::sleep(Duration::from_millis(500));

    let base_url = format!("http://127.0.0.1:{dev_port}");
    let auth_headers: Vec<(&str, &str)> = vec![
        ("x-bt-auth-token", "test-key"),
        ("x-bt-org-name", "test-org"),
    ];

    // 3. Health check.
    let health = curl_get(&base_url, &[]);
    assert!(
        health.contains("Hello"),
        "health check should return greeting, got: {health}"
    );

    // Authentication failures must not start an evaluator.
    let unauthorized = curl_get(&format!("{base_url}/list"), &[]);
    assert!(unauthorized.contains("Unauthorized"), "{unauthorized}");
    let missing_org = curl_get(
        &format!("{base_url}/list"),
        &[("x-bt-auth-token", "test-key")],
    );
    assert!(
        missing_org.contains("Missing x-bt-org-name"),
        "{missing_org}"
    );

    // 4. List evaluators.
    let list_body = curl_get(&format!("{base_url}/list"), &auth_headers);
    let list_json: serde_json::Value =
        serde_json::from_str(&list_body).expect("parse /list JSON response");
    assert!(
        list_json.get("cli-streaming").is_some(),
        "/list should include 'cli-streaming' evaluator, got: {list_body}"
    );

    // 5. Streaming eval.
    let eval_body = serde_json::json!({
        "name": "cli-streaming",
        "data": {
            "data": [
                {"input": "hello", "expected": "hello"},
                {"input": "world", "expected": "world"}
            ]
        },
        "stream": true
    })
    .to_string();

    let mut post_headers = auth_headers.clone();
    post_headers.push(("Content-Type", "application/json"));
    let sse_response = curl_post(&format!("{base_url}/eval"), &post_headers, &eval_body);

    let events = parse_sse_events(&sse_response);

    // Collect event names.
    let event_names: Vec<&str> = events.iter().map(|e| e.event.as_str()).collect();

    // Should have one progress event per data row.
    let progress_events: Vec<&SseEvent> = events.iter().filter(|e| e.event == "progress").collect();
    assert_eq!(
        progress_events.len(),
        2,
        "expected one progress event per data row (2), got {}: {event_names:?}\nfull response:\n{sse_response}",
        progress_events.len()
    );

    // Each progress event should carry a json_delta payload.
    for pe in &progress_events {
        let parsed: serde_json::Value =
            serde_json::from_str(&pe.data).expect("parse progress event data");
        assert_eq!(
            parsed.get("event").and_then(|v| v.as_str()),
            Some("json_delta"),
            "progress event should have event=json_delta, got: {}",
            pe.data
        );
    }

    // Should have exactly one summary event.
    let summary_events: Vec<&SseEvent> = events.iter().filter(|e| e.event == "summary").collect();
    assert_eq!(
        summary_events.len(),
        1,
        "expected exactly one summary event, got events: {event_names:?}"
    );

    // Summary should contain scores.
    let summary: serde_json::Value =
        serde_json::from_str(&summary_events[0].data).expect("parse summary data");
    assert!(
        summary.get("scores").is_some(),
        "summary should contain scores, got: {}",
        summary_events[0].data
    );

    // Should have exactly one done event, and it should be last.
    let done_events: Vec<&SseEvent> = events.iter().filter(|e| e.event == "done").collect();
    assert_eq!(
        done_events.len(),
        1,
        "expected exactly one done event, got events: {event_names:?}"
    );
    assert_eq!(
        events.last().unwrap().event,
        "done",
        "done should be the last event, got events: {event_names:?}"
    );

    // Summary should come before done.
    let summary_idx = events.iter().position(|e| e.event == "summary").unwrap();
    let done_idx = events.iter().position(|e| e.event == "done").unwrap();
    assert!(
        summary_idx < done_idx,
        "summary should come before done, got events: {event_names:?}"
    );

    // 6. A trial count in the request runs each row that many times.
    let mut trial_body = serde_json::json!({
        "name": "cli-streaming",
        "data": {
            "data": [
                {"input": "hello", "expected": "hello"},
                {"input": "world", "expected": "world"}
            ]
        },
        "trial_count": 2,
        "stream": true
    });
    let trial_response = curl_post(
        &format!("{base_url}/eval"),
        &post_headers,
        &trial_body.to_string(),
    );
    let trial_progress_count = parse_sse_events(&trial_response)
        .iter()
        .filter(|e| e.event == "progress")
        .count();
    assert_eq!(
        trial_progress_count, 4,
        "expected one progress event per row and trial (4), full response:\n{trial_response}"
    );

    trial_body["trial_count"] = serde_json::json!(0);
    let (status, invalid_trial_response) = curl_post_with_status(
        &format!("{base_url}/eval"),
        &post_headers,
        &trial_body.to_string(),
    );
    assert_eq!(
        status, 400,
        "invalid trial count response: {invalid_trial_response}"
    );
    let error: serde_json::Value =
        serde_json::from_str(&invalid_trial_response).expect("parse trial count error");
    assert_eq!(error["error"], "trial_count must be a positive integer");

    // Exercise the HTTP limit and runner transport through the same route.
    let large_input = "x".repeat(150 * 1024);
    let mut large_body = serde_json::json!({
        "name": "cli-streaming",
        "data": {"data": [{"input": large_input, "expected": large_input}]},
        "stream": false
    })
    .to_string();
    large_body.push_str(&" ".repeat(max_body_bytes - large_body.len()));
    let (status, response) =
        curl_post_with_status(&format!("{base_url}/eval"), &post_headers, &large_body);
    assert_eq!(status, 200, "large eval response: {response}");
    let summary: serde_json::Value = serde_json::from_str(&response).expect("parse eval summary");
    assert_eq!(summary["scores"]["exact_match"]["score"], 1.0);

    large_body.push(' ');
    let (status, response) =
        curl_post_with_status(&format!("{base_url}/eval"), &post_headers, &large_body);
    assert_eq!(status, 413, "oversized eval response: {response}");

    // 7. Clean up.
    let _ = child.kill();
    let _ = child.wait();
    for handle in threads {
        let _ = handle.join();
    }
}

#[test]
fn eval_dev_server_registers_javascript_experiment_details() {
    if !common::command_exists("node") {
        return;
    }
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fixture_dir = root.join("tests/evals/js/eval-esm");
    if !fixture_dir.join("node_modules/braintrust").exists() {
        let (program, args): (&str, &[&str]) = if common::command_exists("pnpm") {
            ("pnpm", &["install", "--ignore-scripts", "--no-lockfile"])
        } else {
            ("npm", &["install", "--ignore-scripts", "--no-package-lock"])
        };
        assert!(Command::new(program)
            .args(args)
            .current_dir(&fixture_dir)
            .status()
            .expect("install JS dependencies")
            .success());
    }
    let (mock_api_port, _, experiments, _mock_handle) = start_mock_api_server();
    let dev_port = free_port();
    let mut child = common::TestChild(
        Command::new(bt_binary_path(&root))
            .args([
                "eval",
                "--dev",
                "--dev-port",
                &dev_port.to_string(),
                "tests/basic.eval.mjs",
            ])
            .current_dir(&fixture_dir)
            .env(
                "BRAINTRUST_APP_URL",
                format!("http://127.0.0.1:{mock_api_port}"),
            )
            .env(
                "BRAINTRUST_API_URL",
                format!("http://127.0.0.1:{mock_api_port}"),
            )
            .env("BRAINTRUST_API_KEY", "test-key")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn JS dev server"),
    );
    let output = Arc::new(Mutex::new(String::new()));
    let stdout = spawn_output_collector(child.stdout.take().unwrap(), Arc::clone(&output));
    let stderr = spawn_output_collector(child.stderr.take().unwrap(), Arc::clone(&output));
    wait_for_output(
        &mut child,
        &output,
        "Starting eval dev server",
        Duration::from_secs(60),
    );
    thread::sleep(Duration::from_millis(500));
    let body = serde_json::json!({
        "name": "test-cli-eval-esm [experimentName=Basic Test]",
        "data": {"data": [{"input": "hello", "expected": "hello"}]},
        "metadata": {"environment": "test", "nested": {"run": 1}},
        "tags": ["test-tag"],
        "repo_info": {"branch": "test-branch", "commit": "fake-commit", "dirty": true},
        "stream": true
    });
    let response = curl_post(
        &format!("http://127.0.0.1:{dev_port}/eval"),
        &[
            ("x-bt-auth-token", "test-key"),
            ("x-bt-org-name", "test-org"),
            ("Content-Type", "application/json"),
        ],
        &body.to_string(),
    );
    let experiments = experiments.lock().unwrap();
    let experiment = experiments.first().unwrap_or_else(|| {
        panic!(
            "experiment was not registered; response: {response}; output: {}",
            output.lock().unwrap()
        )
    });
    assert_eq!(experiment["metadata"], body["metadata"]);
    assert_eq!(experiment["tags"], body["tags"]);
    assert_eq!(experiment["repo_info"], body["repo_info"]);
    drop(experiments);
    let _ = child.kill();
    let _ = child.wait();
    let _ = stdout.join();
    let _ = stderr.join();
}

#[cfg(unix)]
#[test]
fn eval_dev_server_forwards_experiment_details_to_go_runners() {
    use std::os::unix::fs::PermissionsExt;

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fixture_dir = tempfile::tempdir().expect("fixture directory");
    std::fs::write(fixture_dir.path().join("main.go"), "package main\n").unwrap();
    let forwarded_request_path = fixture_dir.path().join("forwarded-request.json");
    let runner = fixture_dir.path().join("runner.sh");
    std::fs::write(
        &runner,
        "#!/bin/sh\nif [ -n \"$BT_EVAL_DEV_REQUEST_FILE\" ]; then\n  cat \"$BT_EVAL_DEV_REQUEST_FILE\" > forwarded-request.json\nelse\n  printf '%s' \"$BT_EVAL_DEV_REQUEST_JSON\" > forwarded-request.json\nfi\n",
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&runner).unwrap().permissions();
    permissions.set_mode(0o755);
    std::fs::set_permissions(&runner, permissions).unwrap();
    let (mock_auth_port, _mock_handle) = start_mock_auth_server();
    let dev_port = free_port();
    let mut child = common::TestChild(
        Command::new(bt_binary_path(&root))
            .args([
                "eval",
                "--dev",
                "--dev-port",
                &dev_port.to_string(),
                "--language",
                "go",
                "--runner",
                "./runner.sh",
                "main.go",
            ])
            .current_dir(fixture_dir.path())
            .env(
                "BRAINTRUST_APP_URL",
                format!("http://127.0.0.1:{mock_auth_port}"),
            )
            .env("BRAINTRUST_API_KEY", "test-key")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn Go dev server"),
    );
    let output = Arc::new(Mutex::new(String::new()));
    let stdout = spawn_output_collector(child.stdout.take().unwrap(), Arc::clone(&output));
    let stderr = spawn_output_collector(child.stderr.take().unwrap(), Arc::clone(&output));
    wait_for_output(
        &mut child,
        &output,
        "Starting eval dev server",
        Duration::from_secs(60),
    );
    thread::sleep(Duration::from_millis(500));
    let body = serde_json::json!({
        "name": "test-eval",
        "data": {"data": []},
        "metadata": {"environment": "test", "nested": {"run": 1}},
        "tags": ["test-tag"],
        "repo_info": {"branch": "test-branch", "commit": "fake-commit", "dirty": true}
    });
    let (status, response) = curl_post_with_status(
        &format!("http://127.0.0.1:{dev_port}/eval"),
        &[
            ("x-bt-auth-token", "test-key"),
            ("x-bt-org-name", "test-org"),
            ("Content-Type", "application/json"),
        ],
        &body.to_string(),
    );
    assert_ne!(status, 400, "{response}");
    let forwarded_request: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(&forwarded_request_path).expect("runner should get the request"),
    )
    .expect("forwarded request should be JSON");
    for field in ["metadata", "tags", "repo_info"] {
        assert_eq!(forwarded_request[field], body[field], "{field}");
    }
    let _ = child.kill();
    let _ = child.wait();
    let _ = stdout.join();
    let _ = stderr.join();
}

struct StreamingEvalResult {
    events: Vec<SseEvent>,
    marker_existed_at_done: bool,
    log_rows_at_done: usize,
}

fn streaming_eval_post(
    base_url: &str,
    body: &str,
    marker_path: &Path,
    log_row_count: &AtomicUsize,
) -> StreamingEvalResult {
    let mut curl = Command::new("curl")
        .args(["-s", "-N", "--max-time", "120", "-X", "POST"])
        .arg("-d")
        .arg(body)
        .arg("-H")
        .arg("Content-Type: application/json")
        .arg("-H")
        .arg("x-bt-auth-token: test-key")
        .arg("-H")
        .arg("x-bt-org-name: test-org")
        .arg(format!("{base_url}/eval"))
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn streaming curl");

    let stdout = curl.stdout.take().unwrap();
    let reader = BufReader::new(stdout);

    let mut events = Vec::new();
    let mut current_event = String::new();
    let mut current_data = Vec::<String>::new();
    let mut marker_existed_at_done = false;
    let mut log_rows_at_done = 0;

    for line_result in reader.lines() {
        let line = match line_result {
            Ok(l) => l,
            Err(_) => break,
        };
        if let Some(stripped) = line.strip_prefix("event: ") {
            current_event = stripped.to_string();
        } else if let Some(stripped) = line.strip_prefix("data: ") {
            current_data.push(stripped.to_string());
        } else if line.is_empty() && !current_event.is_empty() {
            let event = SseEvent {
                event: std::mem::take(&mut current_event),
                data: current_data.join("\n"),
            };
            if event.event == "done" {
                marker_existed_at_done = marker_path.exists();
                log_rows_at_done = log_row_count.load(Ordering::SeqCst);
            }
            events.push(event);
            current_data.clear();
        }
    }

    let _ = curl.wait();

    StreamingEvalResult {
        events,
        marker_existed_at_done,
        log_rows_at_done,
    }
}

/// Verify that the `done` SSE event is only delivered to the client after the
/// eval-runner process has fully exited (including atexit handlers) and all SDK
/// log events have been flushed to the API.
///
/// The eval fixture registers an atexit handler that sleeps 1 second then writes
/// a marker file. A streaming HTTP client checks for the marker at the instant
/// it receives the `done` event. Without the fix (deferring `done` until after
/// process exit), the marker will not yet exist.
#[test]
fn eval_dev_server_done_deferred_until_process_exit() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fixtures_root = root.join("tests").join("evals");
    let fixture_dir = fixtures_root.join("py").join("atexit_flush");

    assert!(
        fixture_dir.join("fixture.json").is_file(),
        "dev-server fixture is missing"
    );

    let python = match ensure_python_env(&fixtures_root.join("py")) {
        Some(python) => python,
        None => {
            eprintln!("Skipping (python/uv not available).");
            return;
        }
    };

    let bt_path = bt_binary_path(&root);
    let (mock_api_port, log_row_count, experiments, _mock_handle) = start_mock_api_server();

    let marker_dir = tempfile::tempdir().expect("create temp dir");
    let marker_path = marker_dir.path().join("atexit_marker");

    let dev_port = free_port();
    let mut child = common::TestChild(
        Command::new(&bt_path)
            .args([
                "eval",
                "--dev",
                "--dev-port",
                &dev_port.to_string(),
                "eval_atexit.py",
            ])
            .current_dir(&fixture_dir)
            .env(
                "BRAINTRUST_APP_URL",
                format!("http://127.0.0.1:{mock_api_port}"),
            )
            .env(
                "BRAINTRUST_API_URL",
                format!("http://127.0.0.1:{mock_api_port}"),
            )
            .env("BRAINTRUST_API_KEY", "test-key")
            .env("BRAINTRUST_EVAL_PYTHON_RUNNER", &python)
            .env("ATEXIT_MARKER_FILE", marker_path.to_string_lossy().as_ref())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn bt eval --dev"),
    );

    let output = Arc::new(Mutex::new(String::new()));
    let mut threads = Vec::new();
    if let Some(stdout) = child.stdout.take() {
        threads.push(spawn_output_collector(stdout, Arc::clone(&output)));
    }
    if let Some(stderr) = child.stderr.take() {
        threads.push(spawn_output_collector(stderr, Arc::clone(&output)));
    }

    wait_for_output(
        &mut child,
        &output,
        "Starting eval dev server",
        Duration::from_secs(60),
    );
    thread::sleep(Duration::from_millis(500));

    let base_url = format!("http://127.0.0.1:{dev_port}");

    let eval_body = serde_json::json!({
        "name": "cli-atexit-flush",
        "metadata": {"environment": "test", "nested": {"run": 1}},
        "tags": ["test-tag"],
        "repo_info": {"branch": "test-branch", "commit": "fake-commit", "dirty": true},
        "data": {
            "data": [
                {"input": "hello", "expected": "hello"},
                {"input": "world", "expected": "world"}
            ]
        },
        "stream": true
    })
    .to_string();

    let result = streaming_eval_post(&base_url, &eval_body, &marker_path, &log_row_count);
    let experiments = experiments.lock().unwrap();
    let experiment = experiments.first().unwrap_or_else(|| {
        panic!(
            "experiment was not registered; events: {:?}; output: {}",
            result.events,
            output.lock().unwrap()
        )
    });
    assert_eq!(
        experiment["metadata"],
        serde_json::json!({"environment": "test", "nested": {"run": 1}})
    );
    assert_eq!(experiment["tags"], serde_json::json!(["test-tag"]));
    assert_eq!(experiment["repo_info"]["branch"], "test-branch");
    assert_eq!(experiment["repo_info"]["commit"], "fake-commit");
    assert_eq!(experiment["repo_info"]["dirty"], true);
    drop(experiments);

    let event_names: Vec<&str> = result.events.iter().map(|e| e.event.as_str()).collect();

    // The done event must only arrive after the process has fully exited,
    // which means the atexit handler (with its 1s sleep) has completed.
    assert!(
        result.marker_existed_at_done,
        "atexit marker should exist when done event arrives, proving done \
         is deferred until after process exit. Events: {event_names:?}"
    );

    // All SDK log rows must have been flushed to the mock API before done.
    let final_log_rows = log_row_count.load(Ordering::SeqCst);
    assert!(
        final_log_rows > 0,
        "mock API should have received log rows, got 0; output: {}",
        output.lock().unwrap()
    );
    assert_eq!(
        result.log_rows_at_done, final_log_rows,
        "all log rows should be flushed before done event: \
         {} at done vs {} final",
        result.log_rows_at_done, final_log_rows,
    );

    // Verify all expected SSE events are present.
    assert!(
        result.events.iter().any(|e| e.event == "summary"),
        "expected at least one summary event, got: {event_names:?}"
    );
    assert_eq!(
        result.events.last().map(|e| e.event.as_str()),
        Some("done"),
        "done should be the last event, got: {event_names:?}"
    );
    assert_eq!(
        result.events.iter().filter(|e| e.event == "done").count(),
        1,
        "expected exactly one done event, got: {event_names:?}"
    );

    let _ = child.kill();
    let _ = child.wait();
    for handle in threads {
        let _ = handle.join();
    }
}

/// Verify that when a `parent` is included in the eval request, the eval
/// completes successfully and no error events are emitted. Parented spans can
/// cause SDK traffic even in local mode, so both API and login use a mock server.
#[test]
fn eval_dev_server_parent_accepted() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fixtures_root = root.join("tests").join("evals");
    let fixture_dir = fixtures_root.join("py").join("streaming");

    assert!(
        fixture_dir.join("fixture.json").is_file(),
        "dev-server fixture is missing"
    );

    let python = match ensure_python_env(&fixtures_root.join("py")) {
        Some(python) => python,
        None => {
            eprintln!("Skipping eval_dev_server_parent_accepted (python/uv not available).");
            return;
        }
    };

    let bt_path = bt_binary_path(&root);
    let (mock_api_port, _log_row_count, _experiments, _mock_handle) = start_mock_api_server();

    let dev_port = free_port();
    let mut child = common::TestChild(
        Command::new(&bt_path)
            .args([
                "eval",
                "--dev",
                "--dev-port",
                &dev_port.to_string(),
                "--no-send-logs",
                "eval_streaming.py",
            ])
            .current_dir(&fixture_dir)
            .env(
                "BRAINTRUST_APP_URL",
                format!("http://127.0.0.1:{mock_api_port}"),
            )
            .env(
                "BRAINTRUST_API_URL",
                format!("http://127.0.0.1:{mock_api_port}"),
            )
            .env("BRAINTRUST_API_KEY", "test-key")
            .env("BRAINTRUST_EVAL_PYTHON_RUNNER", &python)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn bt eval --dev"),
    );

    let output = Arc::new(Mutex::new(String::new()));
    let mut threads = Vec::new();
    if let Some(stdout) = child.stdout.take() {
        threads.push(spawn_output_collector(stdout, Arc::clone(&output)));
    }
    if let Some(stderr) = child.stderr.take() {
        threads.push(spawn_output_collector(stderr, Arc::clone(&output)));
    }

    wait_for_output(
        &mut child,
        &output,
        "Starting eval dev server",
        Duration::from_secs(60),
    );
    thread::sleep(Duration::from_millis(500));

    let base_url = format!("http://127.0.0.1:{dev_port}");

    // SpanComponentsV3: object_type=PLAYGROUND_LOGS, object_id=00000000-...-000042
    let parent_str = "AwMBAQAAAAAAAAAAAAAAAAAAAEI=";

    let eval_body = serde_json::json!({
        "name": "cli-streaming",
        "data": {
            "data": [
                {"input": "hello", "expected": "hello"},
                {"input": "world", "expected": "world"}
            ]
        },
        "parent": parent_str,
        "stream": true
    })
    .to_string();

    let post_headers = vec![
        ("x-bt-auth-token", "test-key"),
        ("x-bt-org-name", "test-org"),
        ("Content-Type", "application/json"),
    ];
    let sse_response = curl_post(&format!("{base_url}/eval"), &post_headers, &eval_body);
    let events = parse_sse_events(&sse_response);
    let event_names: Vec<&str> = events.iter().map(|e| e.event.as_str()).collect();

    assert!(
        !events.iter().any(|e| e.event == "error"),
        "expected no error events when parent is provided, got: {events:?}"
    );
    assert!(
        events.iter().any(|e| e.event == "summary"),
        "expected a summary event, got: {event_names:?}"
    );
    assert_eq!(
        events.last().map(|e| e.event.as_str()),
        Some("done"),
        "expected done as last event, got: {event_names:?}"
    );

    let _ = child.kill();
    let _ = child.wait();
    for handle in threads {
        let _ = handle.join();
    }
}

/// Verify that when `parent` is provided as a dict (the format the playground
/// sends), the eval runner correctly parses it via `parse_parent` and completes
/// successfully. Previously, non-string parents were silently discarded.
#[test]
fn eval_dev_server_parent_dict_accepted() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let fixtures_root = root.join("tests").join("evals");
    let fixture_dir = fixtures_root.join("py").join("streaming");

    assert!(
        fixture_dir.join("fixture.json").is_file(),
        "dev-server fixture is missing"
    );

    let python = match ensure_python_env(&fixtures_root.join("py")) {
        Some(python) => python,
        None => {
            eprintln!("Skipping eval_dev_server_parent_dict_accepted (python/uv not available).");
            return;
        }
    };

    let bt_path = bt_binary_path(&root);
    let (mock_api_port, _log_row_count, _experiments, _mock_handle) = start_mock_api_server();

    let dev_port = free_port();
    let mut child = common::TestChild(
        Command::new(&bt_path)
            .args([
                "eval",
                "--dev",
                "--dev-port",
                &dev_port.to_string(),
                "--no-send-logs",
                "eval_streaming.py",
            ])
            .current_dir(&fixture_dir)
            .env(
                "BRAINTRUST_APP_URL",
                format!("http://127.0.0.1:{mock_api_port}"),
            )
            .env(
                "BRAINTRUST_API_URL",
                format!("http://127.0.0.1:{mock_api_port}"),
            )
            .env("BRAINTRUST_API_KEY", "test-key")
            .env("BRAINTRUST_EVAL_PYTHON_RUNNER", &python)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn bt eval --dev"),
    );

    let output = Arc::new(Mutex::new(String::new()));
    let mut threads = Vec::new();
    if let Some(stdout) = child.stdout.take() {
        threads.push(spawn_output_collector(stdout, Arc::clone(&output)));
    }
    if let Some(stderr) = child.stderr.take() {
        threads.push(spawn_output_collector(stderr, Arc::clone(&output)));
    }

    wait_for_output(
        &mut child,
        &output,
        "Starting eval dev server",
        Duration::from_secs(60),
    );
    thread::sleep(Duration::from_millis(500));

    let base_url = format!("http://127.0.0.1:{dev_port}");

    // Send parent as a dict — this is the format the playground actually uses.
    let eval_body = serde_json::json!({
        "name": "cli-streaming",
        "data": {
            "data": [
                {"input": "hello", "expected": "hello"},
                {"input": "world", "expected": "world"}
            ]
        },
        "parent": {
            "object_type": "playground_logs",
            "object_id": "00000000-0000-0000-0000-000000000042",
            "row_ids": {
                "id": "00000000-0000-0000-0000-000000000001",
                "span_id": "00000000-0000-0000-0000-000000000002",
                "root_span_id": "00000000-0000-0000-0000-000000000003"
            }
        },
        "stream": true
    })
    .to_string();

    let post_headers = vec![
        ("x-bt-auth-token", "test-key"),
        ("x-bt-org-name", "test-org"),
        ("Content-Type", "application/json"),
    ];
    let sse_response = curl_post(&format!("{base_url}/eval"), &post_headers, &eval_body);
    let events = parse_sse_events(&sse_response);
    let event_names: Vec<&str> = events.iter().map(|e| e.event.as_str()).collect();

    assert!(
        !events.iter().any(|e| e.event == "error"),
        "expected no error events when dict parent is provided, got: {events:?}"
    );
    assert!(
        events.iter().any(|e| e.event == "summary"),
        "expected a summary event, got: {event_names:?}"
    );
    assert_eq!(
        events.last().map(|e| e.event.as_str()),
        Some("done"),
        "expected done as last event, got: {event_names:?}"
    );

    let _ = child.kill();
    let _ = child.wait();
    for handle in threads {
        let _ = handle.join();
    }
}

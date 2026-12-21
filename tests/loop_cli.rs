use std::io::Write as _;
use std::net::TcpListener;
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex};

use actix_web::{web, App, HttpRequest, HttpResponse, HttpServer};
use serde_json::{json, Value};

const PROJECT: &str = "00000000-0000-4000-8000-000000000001";
const ORG: &str = "00000000-0000-4000-8000-000000000002";
const AGENT: &str = "00000000-0000-4000-8000-000000000003";
const THREAD: &str = "00000000-0000-4000-8000-000000000004";
const TURN: &str = "00000000-0000-4000-8000-000000000005";
const SESSION: &str = "00000000-0000-4000-8000-000000000006";
const MISSING: &str = "00000000-0000-4000-8000-000000000007";

#[derive(Clone, Copy)]
enum Scenario {
    Reconnect,
    Fails,
    Approval,
    Canceled,
    Timeout,
    Rejected,
    Models,
    Attachments,
    ReplayedPage,
    BrokenWatch,
    MalformedWatch,
    OversizedWatch,
    TraceProject,
    WatchDenied,
}

struct Fixture {
    scenario: Scenario,
    base_url: String,
    requests: Mutex<Vec<(String, String, Value)>>,
    observed: Condvar,
    dashboard_resolved: AtomicBool,
}

fn thread() -> Value {
    json!({"id": THREAD, "name": "Test thread", "slug": "test-thread", "latest_event_id": "before-turn"})
}

fn event(id: &str, data: Value) -> Value {
    json!({
        "id": id,
        "thread_id": THREAD,
        "turn_id": TURN,
        "session_id": SESSION,
        "created_at": "2026-01-01T00:00:00Z",
        "data": data,
    })
}

fn message(id: &str, role: &str, text: &str) -> Value {
    event(
        id,
        json!({"type": "messages", "messages": [{"role": role, "content": text}]}),
    )
}

fn page(events: Vec<Value>) -> HttpResponse {
    HttpResponse::Ok()
        .json(json!({"cursor": events.last().map(|event| &event["id"]), "events": events}))
}

async fn serve(req: HttpRequest, bytes: web::Bytes, fixture: web::Data<Fixture>) -> HttpResponse {
    let method = req.method().as_str();
    let path = req.path();
    let query = req.query_string();
    if path == "/api/apikey/login" {
        return HttpResponse::Ok().json(json!({
            "org_info": [{"id": ORG, "name": "test-org", "api_url": fixture.base_url}]
        }));
    }
    if path == "/v1/project" {
        return HttpResponse::Ok().json(json!({
            "objects": [{"id": PROJECT, "name": "test-project", "org_id": ORG}]
        }));
    }
    if matches!(fixture.scenario, Scenario::Models) {
        match path {
            "/api/actions/getUserContext" => {
                return HttpResponse::Ok().json(json!({
                    "orgs": {"test-org": {"can_use_built_in_models": true}}
                }))
            }
            "/api/actions/queryPromptModels" => return HttpResponse::Ok().json(json!([])),
            "/api/models/model_list.json" => {
                return HttpResponse::Ok().json(json!({"braintrust/gpt-5.6-sol": {}}))
            }
            "/version" => return HttpResponse::Ok().json(json!({"ff_version": 0})),
            _ => {}
        }
    }
    if path == "/attachment-object" && method == "PUT" {
        assert!(req.headers().get("authorization").is_none());
        assert_eq!(&bytes[..], b"attachment fixture");
        return HttpResponse::Ok().finish();
    }
    assert_eq!(
        req.headers().get("authorization").unwrap(),
        "Bearer test-api-key"
    );
    let data = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).expect("JSON request")
    };
    let mut requests = fixture.requests.lock().expect("requests");
    requests.push((method.into(), req.uri().to_string(), data.clone()));
    fixture.observed.notify_all();
    if matches!(fixture.scenario, Scenario::Attachments) {
        if path == "/attachment" && method == "POST" {
            assert_eq!(data["filename"], "sample.txt");
            assert_eq!(data["content_type"], "text/plain");
            assert_eq!(data["org_id"], ORG);
            return HttpResponse::Ok()
                .json(json!({"signedUrl": format!("{}/attachment-object", fixture.base_url)}));
        }
        if path == "/attachment/status" && method == "POST" {
            assert_eq!(data["org_id"], ORG);
            assert_eq!(data["status"]["upload_status"], "done");
            return HttpResponse::NoContent().finish();
        }
    }
    let agent = json!({"id": AGENT, "name": "Loop", "slug": "loop-chat"});
    let threads = format!("/loop/runtime/agent/{AGENT}/thread");
    let thread_path = format!("{threads}/{THREAD}");

    if path == "/loop/runtime/agent" && method == "GET" {
        assert_eq!(query, format!("project_id={PROJECT}&slug=loop-chat"));
        return HttpResponse::Ok().json(json!({"agents": [agent]}));
    }
    if path == threads && method == "GET" {
        return if query.contains("cursor=next-list-page") {
            HttpResponse::Ok().json(json!({"agent": agent, "threads": [], "next_cursor": null}))
        } else {
            HttpResponse::Ok().json(
                json!({"agent": agent, "threads": [thread()], "next_cursor": "next-list-page"}),
            )
        };
    }
    if path == threads && method == "POST" {
        let model = if matches!(fixture.scenario, Scenario::Models) {
            "braintrust/gpt-5.6-sol"
        } else {
            "test-model"
        };
        assert_eq!(
            data,
            json!({"thread_name": "Smoke thread", "visibility": "owner", "model": model})
        );
        return HttpResponse::Ok()
            .json(json!({"agent": agent, "thread": thread(), "harness": "codex"}));
    }
    if path == format!("{threads}/{MISSING}/turn") && method == "POST" {
        return HttpResponse::NotFound().body("thread not found");
    }
    if path == format!("{thread_path}/turn") && method == "POST" {
        if matches!(fixture.scenario, Scenario::Rejected) {
            return HttpResponse::Forbidden().body("Loop disabled");
        }
        assert_eq!(data["origin_channel"], "api");
        assert_eq!(data["input"][0]["role"], "user");
        if !matches!(fixture.scenario, Scenario::Models) {
            assert_eq!(data["model"], "test-model");
        }
        assert!(data.get("harness").is_none());
        if matches!(fixture.scenario, Scenario::TraceProject) {
            assert_eq!(data["parent"], format!("project_id:{PROJECT}"));
        } else {
            assert!(data.get("parent").is_none());
        }
        return HttpResponse::Accepted().json(json!({
            "agent": agent, "thread": thread(),
            "turn": {"id": TURN, "session_id": SESSION}, "harness": "codex",
        }));
    }
    let end = event("event-3", json!({"type": "turn_ended"}));
    if path == format!("{thread_path}/event") && method == "GET" {
        if matches!(fixture.scenario, Scenario::Models) && query.contains("event_type=") {
            return page(vec![event(
                "model",
                json!({"type": "custom", "event_type": "thread_model_config", "payload": {"action":"set","model":"saved-model","endpoint_name":"saved-endpoint"}}),
            )]);
        }
        if query.contains("direction=desc") {
            return if query.contains("after=older") {
                page(vec![message("oldest", "user", "Earlier question")])
            } else {
                page(vec![
                    message("newest", "assistant", "Recent answer"),
                    message("older", "user", "Recent question"),
                ])
            };
        }
        assert!(query.contains(&format!("turn_id={TURN}")));
        if query.contains("after=event-3") {
            return page(vec![]);
        }
        return match fixture.scenario {
            Scenario::Reconnect if query.contains("after=event-1") => {
                if requests
                    .iter()
                    .filter(|(_, uri, _)| uri.contains("/event/watch"))
                    .count()
                    >= 2
                {
                    page(vec![
                        message("partial", "assistant", "Earlier assistant message"),
                        message("event-2", "assistant", "Complete answer"),
                        end,
                    ])
                } else {
                    page(vec![])
                }
            }
            Scenario::Reconnect => page(vec![message("event-1", "user", "Synthetic prompt")]),
            Scenario::Fails => page(vec![
                event(
                    "event-2",
                    json!({"type": "error", "message": "test failure"}),
                ),
                end,
            ]),
            Scenario::Approval => {
                let approval = event(
                    "event-1",
                    json!({
                        "type": "custom", "event_type": "agent_runtime.approval_requested",
                        "payload": {"approval_id": "test-approval", "tool_name": "test-tool",
                                    "message": "Review the test operation", "request": {"secret": "omit-this"}},
                    }),
                );
                if fixture.dashboard_resolved.load(Ordering::Acquire) {
                    page(vec![
                        event(
                            "event-2",
                            json!({
                                "type": "custom", "event_type": "agent_runtime.approval_response",
                                "payload": {"approval_id": "test-approval", "approved": true},
                            }),
                        ),
                        end,
                    ])
                } else if query.contains("after=event-1") {
                    page(vec![])
                } else {
                    page(vec![approval])
                }
            }
            Scenario::Canceled => page(vec![
                event(
                    "event-1",
                    json!({"type": "custom", "event_type": "agent_runtime.turn_canceled", "payload": null}),
                ),
                event("event-2", json!({"type": "error", "message": "canceled"})),
                end,
            ]),
            Scenario::ReplayedPage => page(
                (0..100)
                    .map(|index| {
                        message(&format!("repeat-{index}"), "assistant", "Synthetic reply")
                    })
                    .collect(),
            ),
            Scenario::BrokenWatch | Scenario::MalformedWatch | Scenario::OversizedWatch
                if requests
                    .iter()
                    .filter(|(_, uri, _)| uri.contains("/event?"))
                    .count()
                    >= 4 =>
            {
                page(vec![message("event-2", "assistant", "Durable reply"), end])
            }
            Scenario::BrokenWatch
            | Scenario::MalformedWatch
            | Scenario::OversizedWatch
            | Scenario::WatchDenied => page(vec![]),
            Scenario::TraceProject | Scenario::Models | Scenario::Attachments => page(vec![end]),
            Scenario::Timeout | Scenario::Rejected => page(vec![]),
        };
    }
    if path == format!("{thread_path}/event/watch") && method == "GET" {
        if matches!(fixture.scenario, Scenario::BrokenWatch) {
            return HttpResponse::Ok()
                .content_type("text/html")
                .body("<html>Watch unavailable</html>");
        }
        if matches!(fixture.scenario, Scenario::WatchDenied) {
            return HttpResponse::Forbidden().finish();
        }
        let mut response = HttpResponse::Ok();
        response.content_type("text/event-stream; charset=utf-8");
        if matches!(fixture.scenario, Scenario::MalformedWatch) {
            return response.body("event: exo_event\ndata: {\n\n");
        }
        if matches!(fixture.scenario, Scenario::OversizedWatch) {
            return response.body(format!("data: {}\n\n", "x".repeat(8 * 1024 * 1024)));
        }
        if matches!(fixture.scenario, Scenario::Reconnect) {
            assert_eq!(query, "after=event-1");
            if requests
                .iter()
                .filter(|(_, uri, _)| uri.contains("/event/watch"))
                .count()
                >= 2
            {
                return response.body(format!(
                    "event: exo_event\r\ndata: {}\r\n\r\n",
                    message("event-2", "assistant", "Complete answer")
                ));
            }
        }
        return response.body(": disconnected\n\n");
    }
    HttpResponse::NotFound().body("unexpected fixture route")
}

fn with_fixture(scenario: Scenario, run: impl FnOnce(&FixtureRunner) + Send + 'static) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind fixture");
    let base_url = format!("http://{}", listener.local_addr().expect("fixture address"));
    let fixture = web::Data::new(Fixture {
        scenario,
        base_url,
        requests: Mutex::new(Vec::new()),
        observed: Condvar::new(),
        dashboard_resolved: AtomicBool::new(false),
    });
    let server_state = fixture.clone();
    let system = actix_web::rt::System::new();
    system.block_on(async {
        let server = HttpServer::new(move || {
            App::new()
                .app_data(server_state.clone())
                .default_service(web::to(serve))
        })
        .workers(1)
        .listen(listener)
        .expect("listen")
        .run();
        let handle = server.handle();
        actix_web::rt::spawn(server);
        let result = tokio::task::spawn_blocking(move || {
            let runner = FixtureRunner {
                fixture,
                config: tempfile::tempdir().expect("config"),
            };
            run(&runner);
        })
        .await;
        handle.stop(false).await;
        result.expect("fixture assertions");
    });
}

struct FixtureRunner {
    fixture: web::Data<Fixture>,
    config: tempfile::TempDir,
}

impl FixtureRunner {
    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_bt"));
        command
            .current_dir(self.config.path())
            .env_remove("BRAINTRUST_PROFILE")
            .env_remove("BRAINTRUST_DEFAULT_PROJECT")
            .env_remove("BRAINTRUST_LOOP_HARNESS")
            .env("BRAINTRUST_LOOP_MODEL", "test-model")
            .env_remove("BRAINTRUST_LOOP_ENDPOINT")
            .env("XDG_CONFIG_HOME", self.config.path())
            .env("APPDATA", self.config.path())
            .env("BRAINTRUST_API_KEY", "test-api-key")
            .env("BRAINTRUST_API_URL", &self.fixture.base_url)
            .env("BRAINTRUST_APP_URL", &self.fixture.base_url)
            .env("BRAINTRUST_ORG_NAME", "test-org")
            .args(["loop", "--project", "test-project", "--no-input", "--json"])
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        command
    }

    fn run(&self, args: &[&str], stdin: Option<&str>) -> Output {
        let mut command = self.command(args);
        let mut child = command.spawn().expect("spawn bt");
        if let Some(stdin) = stdin {
            child
                .stdin
                .take()
                .expect("stdin")
                .write_all(stdin.as_bytes())
                .expect("write stdin");
        }
        child.wait_with_output().expect("bt")
    }

    fn request_count(&self, method: &str, suffix: &str) -> usize {
        self.fixture
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(verb, uri, _)| {
                verb == method && uri.split('?').next().unwrap().ends_with(suffix)
            })
            .count()
    }
}

fn result(output: Output, success: bool) -> Value {
    assert_eq!(
        output.status.success(),
        success,
        "stdout={} stderr={}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("one JSON result")
}

#[test]
fn list_history_and_send_use_canonical_thread_routes() {
    with_fixture(Scenario::Reconnect, |fixture| {
        let list = result(fixture.run(&["list"], None), true);
        assert_eq!(list["threads"][0]["id"], THREAD);
        let next = list["next_cursor"].as_str().unwrap();
        assert_eq!(
            result(fixture.run(&["list", "--cursor", next], None), true)["threads"],
            json!([])
        );
        let view = result(fixture.run(&["view", THREAD, "--limit", "3"], None), true);
        assert_eq!(view["messages"][1]["text"], "Recent answer");
        let cursor = view["next_cursor"].as_str().unwrap();
        assert_eq!(
            result(
                fixture.run(&["view", THREAD, "--cursor", cursor], None),
                true
            )["messages"][0]["text"],
            "Earlier question"
        );

        let report = result(
            fixture.run(
                &[
                    "send",
                    "--thread-name",
                    "Smoke thread",
                    "--message-file",
                    "-",
                    "--timeout",
                    "4s",
                ],
                Some("Synthetic prompt\nsecond line\n"),
            ),
            true,
        );
        assert_eq!(
            report,
            json!({"thread_id": THREAD, "turn_id": TURN, "status": "completed", "answer": "Complete answer"})
        );
        assert_eq!(fixture.request_count("POST", "/thread"), 1);
        assert_eq!(fixture.request_count("POST", "/turn"), 1);
        assert_eq!(fixture.request_count("GET", "/event/watch"), 2);
        let requests = fixture.fixture.requests.lock().unwrap();
        let (_, _, turn) = requests
            .iter()
            .find(|(method, uri, _)| method == "POST" && uri.ends_with("/turn"))
            .unwrap();
        assert_eq!(
            turn["input"][0]["content"],
            "Synthetic prompt\nsecond line\n"
        );
    });
}

#[test]
fn exact_resume_does_not_create_a_thread_and_failed_turn_exits_nonzero() {
    with_fixture(Scenario::Fails, |fixture| {
        result(
            fixture.run(
                &["send", "--thread", MISSING, "test", "--timeout", "2s"],
                None,
            ),
            false,
        );
        let report = result(
            fixture.run(
                &["send", "--thread", THREAD, "test", "--timeout", "2s"],
                None,
            ),
            false,
        );
        assert_eq!(report["thread_id"], THREAD);
        assert_eq!(report["turn_id"], TURN);
        assert_eq!(report["status"], "failed");
        assert!(report["error"].as_str().unwrap().contains("test failure"));
        assert_eq!(fixture.request_count("POST", "/thread"), 0);
    });
}

#[test]
fn unattended_send_blocks_until_the_dashboard_resolves_approval() {
    with_fixture(Scenario::Approval, |runner| {
        let mut child = runner
            .command(&["send", "--thread", THREAD, "test", "--timeout", "12s"])
            .spawn()
            .expect("spawn bt");
        let requests = runner.fixture.requests.lock().expect("requests");
        let (requests, waited) = runner
            .fixture
            .observed
            .wait_timeout_while(requests, std::time::Duration::from_secs(5), |requests| {
                !requests
                    .iter()
                    .any(|(_, uri, _)| uri.contains("/event/watch?after=event-1"))
            })
            .expect("wait for approval pause");
        drop(requests);
        assert!(
            !waited.timed_out(),
            "send did not continue watching after approval was requested"
        );
        assert!(child.try_wait().expect("status").is_none());
        assert_eq!(runner.request_count("POST", "/approval-response"), 0);

        runner
            .fixture
            .dashboard_resolved
            .store(true, Ordering::Release);
        let output = child.wait_with_output().expect("bt");
        let note = String::from_utf8_lossy(&output.stderr);
        assert!(note.contains(&format!("/app/test-org/p/test-project/loop/{THREAD}")));
        assert!(!note.contains("omit-this"));
        let report = result(output, true);
        assert_eq!(report["status"], "completed");
        assert_eq!(report["answer"], "");
        assert_eq!(report["turn_id"], TURN);
        assert_eq!(runner.request_count("POST", "/turn"), 1);
        assert_eq!(runner.request_count("POST", "/approval-response"), 0);
    });
}

#[test]
fn command_line_cannot_approve_wait_or_cancel_a_turn() {
    with_fixture(Scenario::Rejected, |runner| {
        for command in ["approve", "wait", "cancel"] {
            let output = runner.run(&[command], None);
            assert_eq!(output.status.code(), Some(2));
            assert!(String::from_utf8_lossy(&output.stderr).contains("unrecognized subcommand"));
        }
        assert!(runner.fixture.requests.lock().unwrap().is_empty());
    });
}

#[test]
fn remote_cancellation_and_local_timeout_are_distinct() {
    with_fixture(Scenario::Canceled, |runner| {
        let report = result(
            runner.run(&["send", "--thread", THREAD, "test"], None),
            false,
        );
        assert_eq!(report["status"], "canceled");
        assert_eq!(runner.request_count("POST", "/cancel"), 0);
    });
    with_fixture(Scenario::Timeout, |fixture| {
        let report = result(
            fixture.run(
                &["send", "--thread", THREAD, "test", "--timeout", "1s"],
                None,
            ),
            false,
        );
        assert_eq!(report["status"], "timed_out");
        assert_eq!(report["turn_id"], TURN);
        assert_eq!(report["answer"], "");
        assert_eq!(fixture.request_count("POST", "/turn"), 1);
        assert_eq!(fixture.request_count("POST", "/cancel"), 0);
    });
}

#[test]
fn rejected_submission_exits_before_watching() {
    with_fixture(Scenario::Rejected, |fixture| {
        let report = result(
            fixture.run(&["send", "--thread", THREAD, "test"], None),
            false,
        );
        assert!(report.get("turn_id").is_none());
        assert_eq!(fixture.request_count("GET", "/event/watch"), 0);
    });
}

#[cfg(unix)]
#[test]
fn ctrl_c_detaches_without_canceling_the_accepted_turn() {
    with_fixture(Scenario::Timeout, |runner| {
        let child = runner
            .command(&["send", "--thread", THREAD, "test", "--timeout", "10s"])
            .spawn()
            .expect("spawn bt");
        let requests = runner.fixture.requests.lock().expect("requests");
        let (requests, waited) = runner
            .fixture
            .observed
            .wait_timeout_while(requests, std::time::Duration::from_secs(5), |requests| {
                !requests
                    .iter()
                    .any(|(_, uri, _)| uri.contains("/event/watch"))
            })
            .expect("watch readiness");
        drop(requests);
        assert!(!waited.timed_out(), "wait never opened the event stream");
        assert!(Command::new("kill")
            .args(["-INT", &child.id().to_string()])
            .status()
            .expect("signal bt")
            .success());
        let report = result(child.wait_with_output().expect("bt"), false);
        assert_eq!(report["status"], "detached");
        assert_eq!(report["turn_id"], TURN);
        assert_eq!(runner.request_count("POST", "/cancel"), 0);
    });
}

#[test]
fn missing_model_fails_before_creating_a_thread() {
    with_fixture(Scenario::Rejected, |runner| {
        let output = runner
            .command(&["send", "test"])
            .env_remove("BRAINTRUST_LOOP_MODEL")
            .output()
            .expect("bt");
        let error = result(output, false);
        assert!(error["error"]["message"]
            .as_str()
            .unwrap()
            .contains("--model"));
        assert_eq!(runner.request_count("POST", "/thread"), 0);
    });
}

#[test]
fn watch_failure_falls_back_to_durable_reads_but_authorization_failure_stops() {
    for scenario in [
        Scenario::BrokenWatch,
        Scenario::MalformedWatch,
        Scenario::OversizedWatch,
    ] {
        with_fixture(scenario, |runner| {
            let report = result(
                runner.run(
                    &["send", "--thread", THREAD, "--timeout", "4s", "test"],
                    None,
                ),
                true,
            );
            assert_eq!(report["answer"], "Durable reply");
            assert_eq!(runner.request_count("GET", "/event/watch"), 1);
        });
    }
    with_fixture(Scenario::WatchDenied, |runner| {
        let report = result(
            runner.run(
                &["send", "--thread", THREAD, "--timeout", "4s", "test"],
                None,
            ),
            false,
        );
        assert_eq!(report["status"], "incomplete");
        assert!(report["error"].as_str().unwrap().contains("403"));
        assert_eq!(runner.request_count("GET", "/event/watch"), 1);
    });
}

#[test]
fn replayed_event_page_is_rejected_before_watching() {
    with_fixture(Scenario::ReplayedPage, |runner| {
        let report = result(
            runner.run(
                &["send", "--thread", THREAD, "--timeout", "4s", "test"],
                None,
            ),
            false,
        );
        assert_eq!(report["status"], "incomplete");
        assert!(report["error"]
            .as_str()
            .unwrap()
            .contains("cursor did not advance"));
        assert_eq!(runner.request_count("GET", "/event/watch"), 0);
    });
}

#[test]
fn unattended_approval_can_return_an_accepted_event_and_exit() {
    with_fixture(Scenario::Approval, |runner| {
        let output = runner.run(
            &[
                "send",
                "--thread",
                THREAD,
                "--idempotency-key",
                "test-retry",
                "--print-accepted",
                "--fail-on-approval",
                "--quiet",
                "--timeout",
                "4s",
                "test",
            ],
            None,
        );
        let stderr = String::from_utf8(output.stderr.clone()).unwrap();
        let accepted: Value = serde_json::from_str(
            stderr
                .lines()
                .find(|line| line.contains("\"event\":\"accepted\""))
                .unwrap(),
        )
        .unwrap();
        assert_eq!(accepted["turn_id"], TURN);
        assert!(stderr.contains("waiting for human review"));
        let report = result(output, false);
        assert_eq!(report["status"], "approval_required");
        assert_eq!(report["dashboard_url"], accepted["dashboard_url"]);
        assert_eq!(runner.request_count("POST", "/approval-response"), 0);
        let requests = runner.fixture.requests.lock().unwrap();
        assert!(requests.iter().any(|(method, uri, body)| method == "POST"
            && uri.ends_with("/turn")
            && body["idempotency_key"] == "test-retry"));
    });
}

#[test]
fn trace_project_is_passed_to_the_runtime_without_local_span_writes() {
    with_fixture(Scenario::TraceProject, |runner| {
        let report = result(
            runner.run(
                &[
                    "send",
                    "--thread",
                    THREAD,
                    "--trace-parent",
                    "project_name:test-project",
                    "test",
                ],
                None,
            ),
            true,
        );
        assert_eq!(report["status"], "completed");
        assert_eq!(runner.request_count("POST", "/logs3"), 0);
    });
}

#[test]
fn model_listing_and_implicit_send_use_org_and_thread_defaults() {
    with_fixture(Scenario::Models, |runner| {
        let catalog = result(runner.run(&["models"], None), true);
        assert_eq!(catalog["default"], catalog["choices"][0]);
        assert_eq!(catalog["default"]["model"], "braintrust/gpt-5.6-sol");
        for args in [
            vec!["send", "--thread-name", "Smoke thread", "test"],
            vec!["send", "--thread", THREAD, "test"],
        ] {
            let output = runner
                .command(&args)
                .env_remove("BRAINTRUST_LOOP_MODEL")
                .output()
                .unwrap();
            assert_eq!(result(output, true)["status"], "completed");
        }
        let requests = runner.fixture.requests.lock().unwrap();
        let turns: Vec<_> = requests
            .iter()
            .filter(|(method, url, _)| method == "POST" && url.ends_with("/turn"))
            .map(|(_, _, body)| body)
            .collect();
        assert_eq!(turns[0]["model"], "braintrust/gpt-5.6-sol");
        assert_eq!(turns[1]["model"], "saved-model");
        assert_eq!(turns[1]["endpoint_name"], "saved-endpoint");
    });
}

#[test]
fn headless_send_uploads_files_before_submitting_a_structured_message() {
    with_fixture(Scenario::Attachments, |runner| {
        std::fs::write(
            runner.config.path().join("sample.txt"),
            "attachment fixture",
        )
        .unwrap();
        let report = result(
            runner.run(
                &[
                    "send",
                    "--thread",
                    THREAD,
                    "--attach",
                    "sample.txt",
                    "Review this",
                ],
                None,
            ),
            true,
        );
        assert_eq!(report["status"], "completed");
        let requests = runner.fixture.requests.lock().unwrap();
        let upload = requests
            .iter()
            .find(|(_, url, _)| url == "/attachment")
            .unwrap();
        let status = requests
            .iter()
            .position(|(_, url, _)| url == "/attachment/status")
            .unwrap();
        let turn = requests
            .iter()
            .position(|(method, url, _)| method == "POST" && url.ends_with("/turn"))
            .unwrap();
        assert!(status < turn);
        let content = &requests[turn].2["input"][0]["content"];
        assert_eq!(content[0], json!({"type":"text","text":"Review this"}));
        assert_eq!(content[1]["type"], "file");
        assert_eq!(content[1]["data"]["type"], "braintrust_attachment");
        assert_eq!(content[1]["data"]["key"], upload.2["key"]);
    });
}

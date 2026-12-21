mod common;

use actix_web::{web, App, HttpRequest, HttpResponse, HttpServer};
use serde_json::{json, Value};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};

const PROJECT: &str = "00000000-0000-4000-8000-000000000001"; // synthetic

#[derive(Default)]
struct State {
    queries: Mutex<Vec<Value>>,
    uploads: Mutex<Vec<Value>>,
    fail_next: Mutex<bool>,
    fail_query_at: Mutex<Option<usize>>,
    transient_query_at: Mutex<Option<usize>>,
    repeat_cursor: Mutex<bool>,
}

async fn login(req: HttpRequest) -> HttpResponse {
    let base = format!("http://{}", req.connection_info().host());
    HttpResponse::Ok()
        .json(json!({"org_info": [{"id": "00000000-0000-4000-8000-000000000010", "name": "test-org", "api_url": base}]}))
}

async fn projects() -> HttpResponse {
    HttpResponse::Ok().json(
        json!({"objects": [{"id": PROJECT, "name": "test-project", "org_id": "00000000-0000-4000-8000-000000000010"}]}),
    )
}

async fn query(state: web::Data<Arc<State>>, body: web::Json<Value>) -> HttpResponse {
    let mut queries = state.queries.lock().unwrap();
    queries.push(body.into_inner());
    if *state.fail_query_at.lock().unwrap() == Some(queries.len()) {
        return HttpResponse::BadRequest().body("test query failure");
    }
    if *state.transient_query_at.lock().unwrap() == Some(queries.len()) {
        return HttpResponse::ServiceUnavailable()
            .insert_header(("retry-after", "0"))
            .body("test transient query error");
    }
    let query = queries.last().unwrap()["query"].as_str().unwrap();
    if query.contains("test-cursor") {
        HttpResponse::Ok().json(json!({"data": [{"id": "test-row-2", "span_id": "test-span-2", "root_span_id": "test-root-2"}], "cursor": if *state.repeat_cursor.lock().unwrap() { Some("test-cursor") } else { None }}))
    } else {
        HttpResponse::Ok().json(json!({"data": [{"id": "test-row-1", "span_id": "test-span-1", "root_span_id": "test-root-1"}], "cursor": "test-cursor"}))
    }
}

async fn upload(state: web::Data<Arc<State>>, body: web::Json<Value>) -> HttpResponse {
    state.uploads.lock().unwrap().push(body.into_inner());
    if std::mem::take(&mut *state.fail_next.lock().unwrap()) {
        return HttpResponse::BadRequest().body("test upload failure");
    }
    HttpResponse::Ok().json(json!({}))
}

struct Server {
    url: String,
    state: Arc<State>,
    handle: actix_web::dev::ServerHandle,
}

impl Server {
    async fn start() -> Self {
        let state = Arc::new(State::default());
        let data = web::Data::new(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = HttpServer::new(move || {
            App::new()
                .app_data(data.clone())
                .route("/api/apikey/login", web::post().to(login))
                .route("/v1/project", web::get().to(projects))
                .route("/btql", web::post().to(query))
                .route("/logs3", web::post().to(upload))
                .route(
                    "/version",
                    web::get().to(|| async { HttpResponse::Ok().json(json!({})) }),
                )
        })
        .workers(1)
        .listen(listener)
        .unwrap()
        .run();
        let handle = server.handle();
        tokio::spawn(server);
        Self { url, state, handle }
    }

    fn command(&self, root: &Path) -> Command {
        let mut cmd = Command::new(common::bt_binary_path(root));
        // Isolate credentials/config and keep every request on the mock server.
        for (key, _) in std::env::vars_os() {
            if key.to_string_lossy().starts_with("BRAINTRUST_") {
                cmd.env_remove(key);
            }
        }
        cmd.env("HOME", root)
            .env("XDG_CONFIG_HOME", root)
            .env("BRAINTRUST_API_KEY", "test-key")
            .env("BRAINTRUST_APP_URL", &self.url)
            .env("BRAINTRUST_API_URL", &self.url);
        cmd
    }

    async fn run(&self, root: &Path, args: &[&str]) -> Output {
        let mut cmd = self.command(root);
        cmd.args(["sync", "--json"])
            .args(args)
            .arg("--root")
            .arg(root.join("sync"));
        tokio::task::spawn_blocking(move || cmd.output().unwrap())
            .await
            .unwrap()
    }
}

fn success(output: &Output) -> Value {
    assert!(
        output.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).expect("sync JSON output")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_paginates_and_completed_run_does_not_fetch_again() {
    let server = Server::start().await;
    let root = tempfile::tempdir().unwrap();
    let object = format!("project_logs:{PROJECT}");
    let args = [
        "pull",
        &object,
        "--spans",
        "2",
        "--page-size",
        "1",
        "--window",
        "1h",
    ];
    let result = success(&server.run(root.path(), &args).await);
    assert_eq!(server.state.queries.lock().unwrap().len(), 2);
    let spec_dir = result["spec_dir"].as_str().unwrap();
    let state: Value =
        serde_json::from_slice(&std::fs::read(Path::new(spec_dir).join("state.json")).unwrap())
            .unwrap();
    assert_eq!(state["items_done"], 2);
    assert_eq!(state["status"], "completed");
    success(&server.run(root.path(), &args).await);
    assert_eq!(server.state.queries.lock().unwrap().len(), 2);
    server.handle.stop(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_failure_can_be_resumed() {
    let server = Server::start().await;
    *server.state.fail_query_at.lock().unwrap() = Some(2);
    let root = tempfile::tempdir().unwrap();
    let object = format!("project_logs:{PROJECT}");
    let args = [
        "pull",
        &object,
        "--spans",
        "2",
        "--page-size",
        "1",
        "--window",
        "1h",
    ];
    let failed = server.run(root.path(), &args).await;
    assert!(!failed.status.success());
    assert_eq!(server.state.queries.lock().unwrap().len(), 2);
    success(&server.run(root.path(), &args).await);
    let queries = server.state.queries.lock().unwrap().clone();
    assert!(queries[2]["query"]
        .as_str()
        .unwrap()
        .contains("test-cursor"));
    assert_eq!(server.state.queries.lock().unwrap().len(), 3);
    server.handle.stop(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_failure_does_not_checkpoint_unacknowledged_rows() {
    let server = Server::start().await;
    *server.state.fail_next.lock().unwrap() = true;
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("rows.jsonl");
    std::fs::write(
        &input,
        "{\"id\":\"test-row\",\"span_id\":\"test-span\",\"root_span_id\":\"test-root\"}\n",
    )
    .unwrap();
    let object = format!("project_logs:{PROJECT}");
    let args = [
        "push",
        &object,
        "--in",
        input.to_str().unwrap(),
        "--spans",
        "1",
    ];
    assert!(!server.run(root.path(), &args).await.status.success());
    success(&server.run(root.path(), &args).await);
    let uploads = server.state.uploads.lock().unwrap().clone();
    assert_eq!(uploads.len(), 2);
    assert_eq!(uploads[0]["rows"], uploads[1]["rows"]);
    success(&server.run(root.path(), &args).await);
    assert_eq!(server.state.uploads.lock().unwrap().len(), 2);
    server.handle.stop(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_retries_a_transient_query_without_losing_the_page() {
    let server = Server::start().await;
    *server.state.transient_query_at.lock().unwrap() = Some(1);
    let root = tempfile::tempdir().unwrap();
    let object = format!("project_logs:{PROJECT}");
    let args = [
        "pull",
        &object,
        "--spans",
        "2",
        "--page-size",
        "1",
        "--window",
        "1h",
    ];
    success(&server.run(root.path(), &args).await);
    let queries = server.state.queries.lock().unwrap().clone();
    assert_eq!(queries.len(), 3);
    assert_eq!(queries[0], queries[1]);
    server.handle.stop(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_rejects_repeated_cursors_before_fetching_duplicate_rows() {
    let server = Server::start().await;
    *server.state.repeat_cursor.lock().unwrap() = true;
    let root = tempfile::tempdir().unwrap();
    let object = format!("project_logs:{PROJECT}");
    let args = [
        "pull",
        &object,
        "--spans",
        "3",
        "--page-size",
        "1",
        "--window",
        "1h",
    ];
    let result = server.run(root.path(), &args).await;
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stdout).contains("pagination loop detected"));
    assert_eq!(server.state.queries.lock().unwrap().len(), 2);
    server.handle.stop(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn atif_import_previews_and_replays_shared_fixture() {
    let server = Server::start().await;
    let root = tempfile::tempdir().unwrap();
    let fixture = root.path().join("consolidated.jsonl");
    std::fs::write(
        &fixture,
        include_bytes!("trace-fixtures/trajectory.atif.jsonl"),
    )
    .unwrap();

    let mut dry_run = server.command(root.path());
    dry_run
        .env_remove("BRAINTRUST_API_KEY")
        .args([
            "trace",
            "import",
            "file",
            "--dry-run",
            "--json",
            "--no-input",
        ])
        .arg(&fixture);
    let preview = success(&dry_run.output().unwrap());
    assert_eq!(preview["dry_run"], true);
    assert_eq!(preview["span_count"], 11);
    assert_eq!(preview["trajectory_count"], 3);
    assert_eq!(preview["step_count"], 6);
    assert_eq!(preview["action_count"], 2);
    assert_eq!(preview["uploaded_span_count"], 0);
    assert!(server.state.uploads.lock().unwrap().is_empty());

    let import = |file: &Path| {
        let mut command = server.command(root.path());
        command
            .args([
                "trace",
                "import",
                "file",
                "--json",
                "--no-input",
                "-p",
                "test-project",
            ])
            .arg(file);
        tokio::task::spawn_blocking(move || command.output().unwrap())
    };

    *server.state.fail_next.lock().unwrap() = true;
    let failed = import(&fixture).await.unwrap();
    assert!(!failed.status.success());
    let summary = success(&import(&fixture).await.unwrap());
    assert_eq!(summary["project"]["id"], PROJECT);
    assert_eq!(summary["uploaded_span_count"], 11);
    assert_eq!(preview["root_span_ids"], summary["root_span_ids"]);

    let renamed = root.path().join("same-source.txt");
    let source = include_str!("trace-fixtures/trajectory.atif.jsonl");
    let mut lines: Vec<_> = source.lines().collect();
    lines[1..].reverse();
    std::fs::write(&renamed, lines.join("\n")).unwrap();
    success(&import(&renamed).await.unwrap());
    let uploads = server.state.uploads.lock().unwrap().clone();
    assert_eq!(uploads.len(), 3);
    assert_eq!(uploads[0]["rows"], uploads[1]["rows"]);
    assert_eq!(uploads[1]["rows"], uploads[2]["rows"]);

    let rows = uploads[1]["rows"].as_array().unwrap();
    assert!(rows
        .iter()
        .all(|row| row["project_id"] == PROJECT && row["log_id"] == "g"));
    let trajectory = |id| {
        rows.iter()
            .find(|row| {
                let atif = &row["metadata"]["atif"];
                atif["trajectory_id"] == id && atif.get("step_id").is_none()
            })
            .unwrap()
    };
    let main = trajectory("main");
    assert_eq!(main["input"], "Read the fixture.");
    assert_eq!(main["output"], "The fixture was read.");
    assert!(main["metrics"].get("tokens").is_none());
    assert_eq!(
        main["metadata"]["atif"]["final_metrics"]["total_input_tokens"],
        35
    );
    assert_eq!(
        trajectory("retry")["metadata"]["atif"]["parent_reason"],
        "retry"
    );
    assert!(trajectory("retry").get("output").is_none());

    let action = |id| {
        rows.iter()
            .find(|row| row["metadata"]["atif"]["action_id"] == id)
            .unwrap()
    };
    let read = action("read");
    assert_eq!(read["input"], json!({"path": "fixture.txt"}));
    assert_eq!(read["output"], "fixture contents");
    assert_eq!(read["metrics"]["start"].as_f64(), Some(1767225603.0));
    assert_eq!(read["metrics"]["end"].as_f64(), Some(1767225605.0));
    let helper = trajectory("helper");
    assert_eq!(
        helper["span_parents"],
        json!([action("inspect")["span_id"]])
    );
    assert_eq!(helper["root_span_id"], main["span_id"]);

    let step = |trajectory_id, id| {
        rows.iter()
            .find(|row| {
                let atif = &row["metadata"]["atif"];
                atif["trajectory_id"] == trajectory_id
                    && atif["step_id"] == id
                    && atif.get("action_id").is_none()
            })
            .unwrap()
    };
    let model = step("main", 2);
    assert_eq!(model["metrics"]["prompt_tokens"], 20);
    assert_eq!(model["metrics"]["completion_tokens"], 6);
    assert_eq!(model["metrics"]["tokens"], 26);
    assert_eq!(model["metrics"]["prompt_cached_tokens"], 8);
    assert_eq!(model["metrics"]["prompt_cache_creation_tokens"], 3);
    assert_eq!(model["metrics"]["completion_reasoning_tokens"], 2);
    assert_eq!(model["metrics"]["start"].as_f64(), Some(1767225602.0));
    assert_eq!(step("main", 3)["metrics"]["tokens"], 19);
    assert_eq!(
        step("main", 3)["input"],
        json!([
            {"role": "tool", "tool_call_id": "read", "content": "fixture contents"},
            {"role": "tool", "tool_call_id": "inspect", "content": "inspection complete"}
        ])
    );
    assert_eq!(
        step("helper", 1)["metadata"]["atif"]["original_trajectory_id"],
        "main"
    );

    server.handle.stop(true).await;
}

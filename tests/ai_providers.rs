use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::sync::Mutex;

use actix_web::{web, App, HttpRequest, HttpResponse, HttpServer};
use serde_json::{json, Value};

const PROVIDER_ID: &str = "00000000-0000-4000-8000-000000000001";
const ORG_ID: &str = "00000000-0000-4000-8000-000000000002";
const PROJECT_ID: &str = "00000000-0000-4000-8000-000000000003";
const PROVIDER_NAME: &str = "test-provider";

async fn check_metadata_update(
    project: bool,
    endpoint: &'static str,
    provider: Value,
    expected: Value,
) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock server");
    let base_url = format!(
        "http://{}",
        listener.local_addr().expect("mock server addr")
    );
    let login = json!({"org_info": [{"id": ORG_ID, "name": "test-org", "api_url": base_url}]});
    let requests = web::Data::new(Mutex::new(Vec::<Value>::new()));
    let observed = requests.clone();

    let server = HttpServer::new(move || {
        let login = login.clone();
        let provider_list = provider.clone();
        let provider_update = provider.clone();
        App::new()
            .app_data(requests.clone())
            .route(
                "/api/apikey/login",
                web::post().to(move || {
                    let login = login.clone();
                    async move { HttpResponse::Ok().json(login) }
                }),
            )
            .route(
                endpoint,
                web::get().to(move |request: HttpRequest| {
                    let objects = if request
                        .query_string()
                        .split('&')
                        .any(|param| param.starts_with("starting_after="))
                    {
                        vec![]
                    } else {
                        vec![provider_list.clone()]
                    };
                    async move { HttpResponse::Ok().json(json!({"objects": objects})) }
                }),
            )
            .route(
                &format!("{endpoint}/{PROVIDER_ID}"),
                web::patch().to(
                    move |body: web::Json<Value>, requests: web::Data<Mutex<Vec<Value>>>| {
                        requests
                            .lock()
                            .expect("request lock")
                            .push(body.into_inner());
                        let provider = provider_update.clone();
                        async move { HttpResponse::Ok().json(provider) }
                    },
                ),
            )
    })
    .workers(1)
    .listen(listener)
    .expect("listen mock server")
    .run();
    let handle = server.handle();
    tokio::spawn(server);

    let output = tokio::task::spawn_blocking(move || {
        let temp = tempfile::tempdir().expect("tempdir");
        let metadata = temp.path().join("metadata.json");
        std::fs::write(&metadata, r#"{"test_setting":"updated"}"#).expect("write metadata");

        let mut command = Command::new(env!("CARGO_BIN_EXE_bt"));
        command
            .current_dir(temp.path())
            .env("XDG_CONFIG_HOME", temp.path())
            .env("APPDATA", temp.path())
            .env("BRAINTRUST_API_KEY", "test-key")
            .env("BRAINTRUST_ORG_NAME", "test-org")
            .env("BRAINTRUST_API_URL", &base_url)
            .env("BRAINTRUST_APP_URL", &base_url)
            .env("BRAINTRUST_NO_INPUT", "1")
            .env_remove("BRAINTRUST_PROFILE")
            .env_remove("BRAINTRUST_DEFAULT_PROJECT")
            .stdin(Stdio::null())
            .arg("ai-providers");
        if project {
            command.args([
                "--project-id",
                PROJECT_ID,
                "update",
                PROVIDER_ID,
                "--id",
                ORG_ID,
            ]);
        } else {
            command.args(["update", "--id", PROVIDER_ID]);
        }
        command
            .arg("--metadata-file")
            .arg(metadata)
            .output()
            .expect("run bt ai-providers update")
    })
    .await
    .expect("join bt command");
    handle.stop(true).await;

    assert!(
        output.status.success(),
        "update failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(*observed.lock().expect("request lock"), [expected]);
}

#[tokio::test]
async fn organization_metadata_update_omits_secret() {
    check_metadata_update(
        false,
        "/v1/ai_secret",
        json!({"id": PROVIDER_ID, "name": PROVIDER_NAME, "org_id": ORG_ID}),
        json!({"metadata": {"test_setting": "updated"}}),
    )
    .await;
}

#[tokio::test]
async fn project_metadata_update_omits_value() {
    check_metadata_update(
        true,
        "/v1/env_var",
        json!({
            "id": PROVIDER_ID,
            "name": PROVIDER_NAME,
            "object_id": PROJECT_ID,
            "object_type": "project",
            "secret_category": "ai_provider"
        }),
        json!({"name": PROVIDER_NAME, "metadata": {"test_setting": "updated"}}),
    )
    .await;
}

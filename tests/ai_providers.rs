use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::sync::Mutex;

use actix_web::{web, App, HttpRequest, HttpResponse, HttpServer};
use serde_json::{json, Value};

const PROVIDER_ID: &str = "00000000-0000-4000-8000-000000000001";
const ORG_ID: &str = "00000000-0000-4000-8000-000000000002";
const PROJECT_ID: &str = "00000000-0000-4000-8000-000000000003";
const PROJECT_NAME: &str = "test-project";
const PROVIDER_NAME: &str = "test-provider";

async fn check_provider_mutation(
    args: &'static [&'static str],
    switch_project: bool,
    endpoint: &'static str,
    provider: Value,
    expected_body: Option<Value>,
) {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind mock server");
    let base_url = format!(
        "http://{}",
        listener.local_addr().expect("mock server addr")
    );
    let login = json!({"org_info": [{"id": ORG_ID, "name": "test-org", "api_url": base_url}]});
    let requests = web::Data::new(Mutex::new(Vec::<Option<Value>>::new()));
    let observed = requests.clone();
    let queries = web::Data::new(Mutex::new(Vec::<String>::new()));
    let observed_queries = queries.clone();

    let server = HttpServer::new(move || {
        let login = login.clone();
        let provider_list = provider.clone();
        let provider_update = provider.clone();
        let provider_delete = provider.clone();
        App::new()
            .app_data(requests.clone())
            .app_data(queries.clone())
            .route(
                "/api/apikey/login",
                web::post().to(move || {
                    let login = login.clone();
                    async move { HttpResponse::Ok().json(login) }
                }),
            )
            .route(
                "/v1/project",
                web::get().to(|| async {
                    HttpResponse::Ok().json(json!({"objects": [{
                        "id": PROJECT_ID,
                        "name": PROJECT_NAME,
                        "org_id": ORG_ID
                    }]}))
                }),
            )
            .route(
                endpoint,
                web::get().to(
                    move |request: HttpRequest, queries: web::Data<Mutex<Vec<String>>>| {
                        queries
                            .lock()
                            .expect("query lock")
                            .push(request.query_string().to_owned());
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
                    },
                ),
            )
            .route(
                &format!("{endpoint}/{PROVIDER_ID}"),
                web::patch().to(
                    move |body: web::Json<Value>,
                          requests: web::Data<Mutex<Vec<Option<Value>>>>| {
                        requests
                            .lock()
                            .expect("request lock")
                            .push(Some(body.into_inner()));
                        let provider = provider_update.clone();
                        async move { HttpResponse::Ok().json(provider) }
                    },
                ),
            )
            .route(
                &format!("{endpoint}/{PROVIDER_ID}"),
                web::delete().to(move |requests: web::Data<Mutex<Vec<Option<Value>>>>| {
                    requests.lock().expect("request lock").push(None);
                    let provider = provider_delete.clone();
                    async move { HttpResponse::Ok().json(provider) }
                }),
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

        let bt = || {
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
                .stdin(Stdio::null());
            command
        };
        if switch_project {
            let output = bt()
                .args(["switch", "--global", PROJECT_NAME])
                .output()
                .expect("save project with bt switch");
            assert!(
                output.status.success(),
                "switch failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        let mut command = bt();
        command.arg("ai-providers").args(args);
        if args.contains(&"update") {
            command.arg("--metadata-file").arg(metadata);
        }
        command.output().expect("run bt ai-providers mutation")
    })
    .await
    .expect("join bt command");
    handle.stop(true).await;

    assert!(
        output.status.success(),
        "provider mutation failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(*observed.lock().expect("request lock"), [expected_body]);
    let queries = observed_queries.lock().expect("query lock");
    if args.contains(&PROVIDER_NAME) {
        let name_param = if endpoint == "/v1/env_var" {
            "env_var_name"
        } else {
            "ai_secret_name"
        };
        assert!(
            queries.iter().any(|query| {
                query
                    .split('&')
                    .any(|param| param == format!("{name_param}={PROVIDER_NAME}"))
            }),
            "expected a name-filtered request, got {queries:?}"
        );
    }
}

#[tokio::test]
async fn organization_metadata_update_omits_secret() {
    check_provider_mutation(
        &["update", "--name", PROVIDER_NAME],
        false,
        "/v1/ai_secret",
        json!({"id": PROVIDER_ID, "name": PROVIDER_NAME, "org_id": ORG_ID}),
        Some(json!({"metadata": {"test_setting": "updated"}})),
    )
    .await;
}

#[tokio::test]
async fn saved_project_metadata_update_omits_value() {
    check_provider_mutation(
        &["update", PROVIDER_NAME, "--name", "unused-name"],
        true,
        "/v1/env_var",
        json!({
            "id": PROVIDER_ID,
            "name": PROVIDER_NAME,
            "object_id": PROJECT_ID,
            "object_type": "project",
            "secret_category": "ai_provider"
        }),
        Some(json!({"name": PROVIDER_NAME, "metadata": {"test_setting": "updated"}})),
    )
    .await;
}

#[tokio::test]
async fn organization_scope_overrides_saved_project() {
    check_provider_mutation(
        &["update", "--org-scope", "--id", PROVIDER_ID],
        true,
        "/v1/ai_secret",
        json!({"id": PROVIDER_ID, "name": PROVIDER_NAME, "org_id": ORG_ID}),
        Some(json!({"metadata": {"test_setting": "updated"}})),
    )
    .await;
}

#[tokio::test]
async fn delete_by_name_uses_the_selected_project() {
    check_provider_mutation(
        &[
            "delete",
            PROVIDER_NAME,
            "--project",
            PROJECT_NAME,
            "--force",
        ],
        false,
        "/v1/env_var",
        json!({
            "id": PROVIDER_ID,
            "name": PROVIDER_NAME,
            "object_id": PROJECT_ID,
            "object_type": "project",
            "secret_category": "ai_provider"
        }),
        None,
    )
    .await;
}

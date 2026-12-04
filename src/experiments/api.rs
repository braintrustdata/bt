use crate::http::ApiClient;
use anyhow::Result;
pub use braintrust_sdk_rust::api::types::{Experiment, MetricSummary, ScoreSummary};

pub(super) async fn list_experiments(
    client: &ApiClient,
    project: &str,
    metadata: Option<&super::Metadata>,
) -> Result<Vec<Experiment>> {
    let metadata = metadata
        .map(|filter| serde_json::to_string(&filter.0))
        .transpose()?;
    let response = client
        .run(|| {
            let mut request = client
                .generated()
                .get_experiment_builder()
                .org_name(client.org_name())
                .project_name(project);
            if let Some(metadata) = &metadata {
                request = request.metadata(metadata);
            }
            request.send()
        })
        .await?;
    Ok(response.objects)
}

pub async fn list_experiments_by_project_id(
    client: &ApiClient,
    project_id: &str,
) -> Result<Vec<Experiment>> {
    let response = client
        .run(|| {
            client
                .generated()
                .get_experiment_builder()
                .org_name(client.org_name())
                .project_id(project_id)
                .send()
        })
        .await?;
    Ok(response.objects)
}

pub async fn get_experiment_by_name(
    client: &ApiClient,
    project: &str,
    name: &str,
) -> Result<Option<Experiment>> {
    let response = client
        .run(|| {
            client
                .generated()
                .get_experiment_builder()
                .org_name(client.org_name())
                .project_name(project)
                .experiment_name(name)
                .send()
        })
        .await?;
    Ok(response.objects.into_iter().next())
}

pub async fn delete_experiment(client: &ApiClient, experiment_id: &str) -> Result<()> {
    client
        .run(|| client.generated().delete_experiment_id(experiment_id))
        .await?;
    Ok(())
}

pub async fn create_experiment(
    client: &ApiClient,
    project_id: &str,
    name: &str,
) -> Result<Experiment> {
    let mut request = braintrust_sdk_rust::api::types::CreateExperiment::new(project_id.parse()?);
    request.name = Some(Some(name.to_owned()));
    client
        .run(|| client.generated().post_experiment(request.clone()))
        .await
}

pub use braintrust_sdk_rust::api::types::SummarizeExperimentResponse as ExperimentSummary;

pub async fn summarize_experiment(
    client: &ApiClient,
    experiment_id: &str,
    comparison_experiment_id: Option<&str>,
) -> Result<ExperimentSummary> {
    let result = client
        .run(|| {
            let mut request = client
                .generated()
                .get_experiment_id_summarize_builder(experiment_id)
                .summarize_scores("true");
            if let Some(id) = comparison_experiment_id {
                request = request.comparison_experiment_id(id);
            }
            request.send()
        })
        .await?;
    Ok(result)
}

pub(super) async fn update_metadata(
    client: &ApiClient,
    id: &str,
    metadata: super::Metadata,
) -> Result<Experiment> {
    use braintrust_sdk_rust::api::types::{PatchExperiment, PatchExperimentMetadata};
    let mut fields = PatchExperimentMetadata::default();
    fields.additional_properties = metadata.0;
    let mut request = PatchExperiment::default();
    request.metadata = Some(Some(fields));
    client
        .run(|| {
            client
                .generated()
                .patch_experiment_id(id, Some(request.clone()))
        })
        .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::LoginContext;
    use actix_web::{dev::ServerHandle, web, App, HttpResponse, HttpServer};
    use braintrust_sdk_rust::LoginState;
    use serde_json::json;
    use std::{collections::BTreeMap, net::TcpListener};

    fn mock_api(
        configure: impl Fn(&mut web::ServiceConfig) + Send + Clone + 'static,
    ) -> (ApiClient, ServerHandle) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock API");
        let api_url = format!("http://{}", listener.local_addr().expect("mock address"));
        let server = HttpServer::new(move || App::new().configure(configure.clone()))
            .workers(1)
            .listen(listener)
            .expect("start mock API")
            .run();
        let handle = server.handle();
        tokio::spawn(server);

        let login = LoginState::new();
        login.set(
            "test-key".into(),
            "test-org-id".into(),
            "test-org".into(),
            api_url.clone(),
            api_url.clone(),
        );
        let client = ApiClient::new(&LoginContext {
            login,
            app_url: api_url.clone(),
            api_url,
            profile: None,
        })
        .expect("build API client");
        (client, handle)
    }

    #[tokio::test]
    async fn list_sends_metadata_filter_with_project_scope() {
        let (client, handle) = mock_api(|config| {
            config.route(
                "/v1/experiment",
                web::get().to(|query: web::Query<BTreeMap<String, String>>| async move {
                    let metadata = query
                        .get("metadata")
                        .and_then(|value| serde_json::from_str::<serde_json::Value>(value).ok());
                    if metadata != Some(json!({"config": {"label": "a & b", "enabled": true}}))
                        || query.get("project_name").map(String::as_str) != Some("test-project")
                        || query.get("org_name").map(String::as_str) != Some("test-org")
                    {
                        return HttpResponse::BadRequest().finish();
                    }
                    HttpResponse::Ok().json(json!({"objects": []}))
                }),
            );
        });
        let filter = r#"{"config":{"label":"a & b","enabled":true}}"#
            .parse()
            .expect("parse metadata filter");
        let response = list_experiments(&client, "test-project", Some(&filter)).await;
        handle.stop(false).await;
        assert!(response.expect("server accepted filter").is_empty());
    }

    #[tokio::test]
    async fn update_patches_only_metadata_for_the_selected_experiment() {
        const EXPERIMENT_ID: &str = "00000000-0000-4000-8000-000000000001";
        let expected = json!({"config": {"enabled": true, "label": "test"}});
        let request_metadata = expected.clone();
        let (client, handle) = mock_api(move |config| {
            let request_metadata = request_metadata.clone();
            config.route(
                "/v1/experiment/{id}",
                web::patch().to(
                    move |id: web::Path<String>, body: web::Json<serde_json::Value>| {
                        let request_metadata = request_metadata.clone();
                        async move {
                            if id.as_str() != EXPERIMENT_ID
                                || body.into_inner() != json!({"metadata": request_metadata})
                            {
                                return HttpResponse::BadRequest().finish();
                            }
                            HttpResponse::Ok().json(json!({
                                "id": EXPERIMENT_ID,
                                "project_id": "00000000-0000-4000-8000-000000000002",
                                "name": "test-experiment",
                                "public": false,
                                "metadata": request_metadata,
                            }))
                        }
                    },
                ),
            );
        });

        let metadata = expected.to_string().parse().expect("parse update metadata");
        let response = update_metadata(&client, EXPERIMENT_ID, metadata).await;
        handle.stop(false).await;
        let experiment = response.expect("server accepted the metadata patch");
        assert_eq!(experiment.id.to_string(), EXPERIMENT_ID);
        assert_eq!(experiment.name, "test-experiment");
        let metadata = experiment.metadata.flatten().expect("updated metadata");
        assert_eq!(serde_json::to_value(metadata).unwrap(), expected);
    }
}

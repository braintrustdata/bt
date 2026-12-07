use anyhow::{bail, Context, Result};
use braintrust_sdk_rust::api::types::{
    AISecret, EnvVar, EnvVarObjectType, EnvVarSecretCategory, EnvVarSecretCategoryEnvVar,
};
use serde::Serialize;

use crate::http::ApiClient;

/// Display only fields known to be safe to print.
#[derive(Serialize)]
pub(super) struct Provider {
    pub(super) id: uuid::Uuid,
    pub(super) name: String,
    pub(super) provider_type: Option<String>,
}

impl From<AISecret> for Provider {
    fn from(row: AISecret) -> Self {
        Self {
            id: row.id,
            name: row.name,
            provider_type: row.r#type.flatten(),
        }
    }
}

impl From<EnvVar> for Provider {
    fn from(row: EnvVar) -> Self {
        Self {
            id: row.id,
            name: row.name,
            provider_type: row.secret_type.flatten(),
        }
    }
}

pub(super) async fn list(client: &ApiClient, project: Option<uuid::Uuid>) -> Result<Vec<Provider>> {
    if let Some(project) = project {
        let project = project.to_string();
        let response = client
            .run(|| {
                client
                    .generated()
                    .get_env_var_builder(EnvVarObjectType::Project, &project)
                    .secret_category(EnvVarSecretCategory::AiProvider)
                    .send()
            })
            .await?;
        return Ok(response
            .objects
            .into_iter()
            .filter(|row| row.secret_category == Some(EnvVarSecretCategoryEnvVar::AiProvider))
            .map(Provider::from)
            .collect());
    }
    let mut all = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let page = client
            .run(|| {
                let mut request = client
                    .generated()
                    .get_ai_secret_builder()
                    .org_name(client.org_name())
                    .limit("100");
                if let Some(cursor) = &cursor {
                    request = request.starting_after(cursor);
                }
                request.send()
            })
            .await?;
        let Some(last) = page.objects.last() else {
            break;
        };
        let next = last.id.to_string();
        if cursor.as_ref() == Some(&next) {
            bail!("AI provider pagination did not advance");
        }
        cursor = Some(next);
        all.extend(page.objects.into_iter().map(Provider::from));
    }
    Ok(all)
}

pub(super) async fn find(
    client: &ApiClient,
    project: Option<uuid::Uuid>,
    id: uuid::Uuid,
) -> Result<Provider> {
    list(client, project)
        .await?
        .into_iter()
        .find(|provider| provider.id == id)
        .with_context(|| format!("AI provider {id} not found in the selected scope"))
}

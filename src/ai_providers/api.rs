use anyhow::{bail, Context, Result};
use braintrust_sdk_rust::api::types::{
    AISecret, EnvVar, EnvVarObjectType, EnvVarSecretCategory, EnvVarSecretCategoryEnvVar,
};
use serde::Serialize;
use uuid::Uuid;

use crate::http::ApiClient;

/// Display only fields known to be safe to print.
#[derive(Serialize)]
pub(super) struct Provider {
    pub(super) id: Uuid,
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

#[derive(Clone, Copy)]
pub(super) enum ProviderTarget<'a> {
    Name(&'a str),
    Id(Uuid),
}

pub(super) async fn list(client: &ApiClient, project: Option<Uuid>) -> Result<Vec<Provider>> {
    list_matching(client, project, None).await
}

async fn list_matching(
    client: &ApiClient,
    project: Option<Uuid>,
    target: Option<ProviderTarget<'_>>,
) -> Result<Vec<Provider>> {
    if let Some(project) = project {
        let project = project.to_string();
        let response = client
            .run(|| {
                let request = client
                    .generated()
                    .get_env_var_builder(EnvVarObjectType::Project, &project)
                    .secret_category(EnvVarSecretCategory::AiProvider);
                match target {
                    Some(ProviderTarget::Name(name)) => request.env_var_name(name),
                    Some(ProviderTarget::Id(id)) => request.ids(id.to_string()),
                    None => request,
                }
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
                match target {
                    Some(ProviderTarget::Name(name)) => request.ai_secret_name(name),
                    Some(ProviderTarget::Id(id)) => request.ids(id.to_string()),
                    None => request,
                }
                .send()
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
    project: Option<Uuid>,
    target: ProviderTarget<'_>,
) -> Result<Provider> {
    let mut matches = list_matching(client, project, Some(target))
        .await?
        .into_iter()
        .filter(|provider| match target {
            ProviderTarget::Name(name) => provider.name == name,
            ProviderTarget::Id(id) => provider.id == id,
        });
    let label = match target {
        ProviderTarget::Name(name) => format!("named '{name}'"),
        ProviderTarget::Id(id) => id.to_string(),
    };
    let provider = matches
        .next()
        .with_context(|| format!("AI provider {label} not found in the selected scope"))?;
    if matches.next().is_some() {
        bail!("Multiple matches for AI provider {label} in the selected scope. Use --id to choose a provider by UUID.");
    }
    Ok(provider)
}

use anyhow::{Context, Result};
use braintrust_sdk_rust::api::types::{
    CreateAISecret, CreateAISecretMetadata, PostEnvVarRequest, PostEnvVarRequestMetadata,
    PostEnvVarRequestObjectType, PostEnvVarRequestSecretCategory,
};
use clap::Args;

use crate::{args::BaseArgs, auth::login};

use super::{connect, print_outcome, settings::Settings, ScopeArgs};

#[derive(Debug, Clone, Args)]
pub(super) struct CreateArgs {
    /// Provider name
    #[arg(value_name = "NAME", required_unless_present = "name_flag")]
    name: Option<String>,
    /// Provider name (alternative to the positional argument)
    #[arg(long = "name", value_name = "NAME", conflicts_with = "name")]
    name_flag: Option<String>,
    /// Provider type
    #[arg(long)]
    provider_type: String,
    #[command(flatten)]
    settings: Settings,
}

pub(super) async fn run(base: BaseArgs, scope: ScopeArgs, args: CreateArgs) -> Result<()> {
    let CreateArgs {
        name,
        name_flag,
        provider_type,
        settings,
    } = args;
    let name = name.or(name_flag).context("missing provider name")?;
    let (client, project) = connect(&base, scope, login(&base).await?).await?;
    let (secret, metadata) = settings.read(true)?;

    let secret = secret.context("missing provider secret")?;
    let provider = if let Some(project) = project {
        let mut request =
            PostEnvVarRequest::new(name, project, PostEnvVarRequestObjectType::Project, secret);
        request.secret_category = Some(PostEnvVarRequestSecretCategory::AiProvider);
        request.secret_type = Some(Some(provider_type));
        request.metadata = metadata.map(|fields| {
            let mut metadata = PostEnvVarRequestMetadata::default();
            metadata.additional_properties = fields;
            Some(metadata)
        });
        client
            .run(|| client.generated().post_env_var(request.clone()))
            .await?
            .into()
    } else {
        let mut request = CreateAISecret::new(name);
        request.r#type = Some(Some(provider_type));
        request.org_name = Some(Some(client.org_name().to_owned()));
        request.secret = Some(Some(secret));
        request.metadata = metadata.map(|fields| {
            let mut metadata = CreateAISecretMetadata::default();
            metadata.additional_properties = fields;
            Some(metadata)
        });
        client
            .run(|| client.generated().post_ai_secret(request.clone()))
            .await?
            .into()
    };
    print_outcome(&provider, base.json, "Created")
}

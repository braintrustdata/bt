use anyhow::Result;
use braintrust_sdk_rust::api::types::{
    PatchAISecret, PatchAISecretMetadata, PatchEnvVarIdRequest, PatchEnvVarIdRequestMetadata,
};
use clap::{ArgGroup, Args};

use crate::{args::BaseArgs, auth::login};

use super::{api, connect, print_outcome, settings::Settings, ProviderSelector, ScopeArgs};

#[derive(Debug, Clone, Args)]
#[command(group(ArgGroup::new("change")
    .required(true)
    .multiple(true)
    .args(["provider_type", "metadata_file", "secret_stdin"])))]
pub(super) struct UpdateArgs {
    #[command(flatten)]
    provider: ProviderSelector,
    /// New provider type
    #[arg(long)]
    provider_type: Option<String>,
    #[command(flatten)]
    settings: Settings,
}

pub(super) async fn run(base: BaseArgs, scope: ScopeArgs, args: UpdateArgs) -> Result<()> {
    let UpdateArgs {
        provider,
        provider_type,
        settings,
    } = args;
    let target = provider.target()?;
    let (client, project) = connect(&base, scope, login(&base).await?).await?;
    let (secret, metadata) = settings.read(false)?;

    let current = api::find(&client, project, target).await?;
    let id = current.id.to_string();
    let provider = if project.is_some() {
        let mut request = PatchEnvVarIdRequest::new(current.name);
        request.secret_type = provider_type.map(Some);
        request.value = secret.map(Some);
        request.metadata = metadata.map(|fields| {
            let mut metadata = PatchEnvVarIdRequestMetadata::default();
            metadata.additional_properties = fields;
            Some(metadata)
        });
        client
            .run(|| client.generated().patch_env_var_id(&id, request.clone()))
            .await?
            .into()
    } else {
        let mut request = PatchAISecret::default();
        request.r#type = provider_type.map(Some);
        request.secret = secret.map(Some);
        request.metadata = metadata.map(|fields| {
            let mut metadata = PatchAISecretMetadata::default();
            metadata.additional_properties = fields;
            Some(metadata)
        });
        client
            .run(|| {
                client
                    .generated()
                    .patch_ai_secret_id(&id, Some(request.clone()))
            })
            .await?
            .into()
    };
    print_outcome(&provider, base.json, "Updated")
}

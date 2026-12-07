use anyhow::{Context, Result};
use braintrust_sdk_rust::api::types::{
    PatchAISecret, PatchAISecretMetadata, PatchEnvVarIdRequest, PatchEnvVarIdRequestMetadata,
};
use clap::{ArgGroup, Args};
use uuid::Uuid;

use crate::{args::BaseArgs, auth::login};

use super::{api, connect, print_outcome, settings::Settings};

#[derive(Debug, Clone, Args)]
#[command(group(ArgGroup::new("change")
    .required(true)
    .multiple(true)
    .args(["provider_type", "metadata_file", "secret_stdin"])))]
pub(super) struct UpdateArgs {
    /// Provider UUID
    #[arg(value_name = "ID", required_unless_present = "id_flag")]
    id: Option<Uuid>,
    /// Provider UUID (alternative to the positional argument)
    #[arg(long = "id", value_name = "ID")]
    id_flag: Option<Uuid>,
    /// New provider type
    #[arg(long)]
    provider_type: Option<String>,
    #[command(flatten)]
    settings: Settings,
}

pub(super) async fn run(base: BaseArgs, project_id: Option<Uuid>, args: UpdateArgs) -> Result<()> {
    let UpdateArgs {
        id,
        id_flag,
        provider_type,
        settings,
    } = args;
    let id = id.or(id_flag).context("missing provider id")?;
    let (client, project) = connect(&base, project_id, login(&base).await?).await?;
    let (secret, metadata) = settings.read(false)?;

    let current = api::find(&client, project, id).await?;
    let id = id.to_string();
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

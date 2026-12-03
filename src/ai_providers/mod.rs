use std::{
    collections::BTreeMap,
    io::{IsTerminal, Read},
    path::PathBuf,
};

use anyhow::{bail, Context, Result};
use braintrust_sdk_rust::api::types::{
    CreateAISecret, CreateAISecretMetadata, EnvVarObjectType, EnvVarSecretCategory, PatchAISecret,
    PatchAISecretMetadata, PatchEnvVarIdRequest, PatchEnvVarIdRequestMetadata,
};
use clap::{Args, Subcommand};
use serde::Serialize;
use serde_json::Value;

use crate::{
    args::BaseArgs,
    auth::{login, login_read_only},
    http::ApiClient,
    ui,
};

type Metadata = BTreeMap<String, Value>;

#[derive(Debug, Clone, Args)]
pub struct ProviderArgs {
    /// Scope to this project UUID. Without a project, use the current organization.
    #[arg(long, global = true, conflicts_with = "project")]
    project_id: Option<uuid::Uuid>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Clone, Subcommand)]
enum Command {
    /// List providers in the selected scope
    List,
    /// Create a provider
    Create {
        name: String,
        #[arg(long)]
        provider_type: String,
        #[command(flatten)]
        settings: Settings,
    },
    /// Update a provider by UUID
    Update {
        id: uuid::Uuid,
        #[arg(long)]
        provider_type: Option<String>,
        #[command(flatten)]
        settings: Settings,
    },
    /// Delete a provider by UUID
    Delete {
        id: uuid::Uuid,
        #[arg(long)]
        force: bool,
    },
}

#[derive(Debug, Clone, Args)]
struct Settings {
    /// JSON file with provider metadata such as base URL, models and headers
    #[arg(long)]
    metadata_file: Option<PathBuf>,
    /// Read the secret from standard input
    #[arg(long)]
    secret_stdin: bool,
}

impl Settings {
    fn read(&self, creating: bool) -> Result<(Option<String>, Option<Metadata>)> {
        let metadata = self
            .metadata_file
            .as_ref()
            .map(|path| -> Result<Metadata> {
                serde_json::from_reader(std::fs::File::open(path)?)
                    .context("provider metadata must be a JSON object")
            })
            .transpose()?;
        let secret = if self.secret_stdin {
            if std::io::stdin().is_terminal() {
                bail!("pipe the provider secret into --secret-stdin");
            }
            let mut value = String::new();
            std::io::stdin().read_to_string(&mut value)?;
            Some(value.trim_end_matches(['\r', '\n']).to_owned())
        } else if creating && ui::is_interactive() {
            Some(
                dialoguer::Password::new()
                    .with_prompt("Provider secret")
                    .interact()?,
            )
        } else if creating {
            bail!("provide the secret on standard input with --secret-stdin");
        } else {
            None
        };
        if secret.as_deref() == Some("") {
            bail!("the provider secret cannot be empty");
        }
        Ok((secret, metadata))
    }
}

/// Display only fields known to be safe to print.
#[derive(Serialize)]
struct Provider {
    id: uuid::Uuid,
    name: String,
    provider_type: Option<String>,
}

impl From<braintrust_sdk_rust::api::types::AISecret> for Provider {
    fn from(row: braintrust_sdk_rust::api::types::AISecret) -> Self {
        Self {
            id: row.id,
            name: row.name,
            provider_type: row.r#type.flatten(),
        }
    }
}

impl From<braintrust_sdk_rust::api::types::EnvVar> for Provider {
    fn from(row: braintrust_sdk_rust::api::types::EnvVar) -> Self {
        Self {
            id: row.id,
            name: row.name,
            provider_type: row.secret_type.flatten(),
        }
    }
}

async fn providers(client: &ApiClient, project: Option<uuid::Uuid>) -> Result<Vec<Provider>> {
    if let Some(project) = project {
        let project = project.to_string();
        let response = client
            .run(|| {
                client
                    .generated()
                    .get_env_var_builder()
                    .object_type(EnvVarObjectType::Project)
                    .object_id(&project)
                    .send()
            })
            .await?;
        return Ok(response
            .objects
            .into_iter()
            .filter(|row| row.secret_category == Some(EnvVarSecretCategory::AiProvider))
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

pub async fn run(base: BaseArgs, args: ProviderArgs) -> Result<()> {
    let login_context = if matches!(args.command, Command::List) {
        login_read_only(&base).await?
    } else {
        login(&base).await?
    };
    let client = ApiClient::new(&login_context)?;
    let project = match (args.project_id, base.project.as_deref()) {
        (Some(id), _) => Some(id),
        (None, Some(name)) => Some(
            crate::projects::api::get_project_by_name(&client, name)
                .await?
                .with_context(|| format!("project '{name}' not found"))?
                .id,
        ),
        (None, None) => None,
    };
    match args.command {
        Command::List => {
            let rows = providers(&client, project).await?;
            if base.json {
                println!("{}", serde_json::to_string(&rows)?);
            } else {
                let mut table = ui::styled_table();
                table.set_header(vec![
                    ui::header("ID"),
                    ui::header("Name"),
                    ui::header("Type"),
                ]);
                for row in rows {
                    table.add_row([
                        row.id.to_string(),
                        row.name,
                        row.provider_type.unwrap_or_default(),
                    ]);
                }
                ui::print_with_pager(&format!("{table}\n"))?;
            }
        }
        Command::Create {
            name,
            provider_type,
            settings,
        } => {
            let (secret, metadata) = settings.read(true)?;
            let secret = secret.context("missing provider secret")?;
            let provider = if let Some(project) = project {
                client
                    .create_project_ai_provider(
                        project,
                        &name,
                        &provider_type,
                        &secret,
                        metadata.as_ref(),
                    )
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
            print_provider(&provider, base.json, "Created")?;
        }
        Command::Update {
            id,
            provider_type,
            settings,
        } => {
            let (secret, metadata) = settings.read(false)?;
            if secret.is_none() && metadata.is_none() && provider_type.is_none() {
                bail!("provide --provider-type, --metadata-file or --secret-stdin to update");
            }
            let current = find_provider(&client, project, id).await?;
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
            print_provider(&provider, base.json, "Updated")?;
        }
        Command::Delete { id, force } => {
            let current = find_provider(&client, project, id).await?;
            if !force {
                if !ui::is_interactive() {
                    bail!("use --force to delete a provider non-interactively");
                }
                if !dialoguer::Confirm::new()
                    .with_prompt(format!("Delete provider '{}'?", current.name))
                    .default(false)
                    .interact()?
                {
                    return Ok(());
                }
            }
            let id = id.to_string();
            if project.is_some() {
                client
                    .run(|| client.generated().delete_env_var_id(&id))
                    .await?;
            } else {
                client
                    .run(|| client.generated().delete_ai_secret_id(&id))
                    .await?;
            }
            print_provider(&current, base.json, "Deleted")?;
        }
    }
    Ok(())
}

async fn find_provider(
    client: &ApiClient,
    project: Option<uuid::Uuid>,
    id: uuid::Uuid,
) -> Result<Provider> {
    providers(client, project)
        .await?
        .into_iter()
        .find(|provider| provider.id == id)
        .with_context(|| format!("AI provider {id} not found in the selected scope"))
}

fn print_provider(provider: &Provider, json: bool, action: &str) -> Result<()> {
    if json {
        println!("{}", serde_json::to_string(provider)?);
    } else {
        ui::print_command_status(
            ui::CommandStatus::Success,
            &format!("{action} {} ({})", provider.name, provider.id),
        );
    }
    Ok(())
}

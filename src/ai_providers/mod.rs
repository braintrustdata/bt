use anyhow::{Context, Result};
use clap::{Args, Subcommand};
use uuid::Uuid;

use crate::{args::BaseArgs, auth::LoginContext, http::ApiClient, ui};

mod api;
mod create;
mod delete;
mod list;
mod settings;
mod update;

#[derive(Debug, Clone, Args)]
pub struct ProviderArgs {
    /// Scope to this project UUID. Without a project, use the current organization.
    #[arg(long, global = true, conflicts_with = "project")]
    project_id: Option<Uuid>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Clone, Subcommand)]
enum Command {
    /// List providers in the selected scope
    List,
    /// Create a provider
    Create(create::CreateArgs),
    /// Update a provider by UUID
    Update(update::UpdateArgs),
    /// Delete a provider by UUID
    Delete(delete::DeleteArgs),
}

pub async fn run(base: BaseArgs, args: ProviderArgs) -> Result<()> {
    match args.command {
        None | Some(Command::List) => list::run(base, args.project_id).await,
        Some(Command::Create(command)) => create::run(base, args.project_id, command).await,
        Some(Command::Update(command)) => update::run(base, args.project_id, command).await,
        Some(Command::Delete(command)) => delete::run(base, args.project_id, command).await,
    }
}

async fn connect(
    base: &BaseArgs,
    project_id: Option<Uuid>,
    login: LoginContext,
) -> Result<(ApiClient, Option<Uuid>)> {
    let client = ApiClient::new(&login)?;
    let project = match (project_id, base.project.as_deref()) {
        (Some(id), _) => Some(id),
        (None, Some(name)) => Some(
            crate::projects::api::get_project_by_name(&client, name)
                .await?
                .with_context(|| format!("project '{name}' not found"))?
                .id,
        ),
        (None, None) => None,
    };
    Ok((client, project))
}

fn print_outcome(provider: &api::Provider, json: bool, action: &str) -> Result<()> {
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

#[cfg(test)]
mod tests {
    use clap::{error::ErrorKind, Parser};

    use crate::Cli;

    #[test]
    fn update_requires_a_change_at_parse_time() {
        let args = [
            "bt",
            "ai-providers",
            "update",
            "00000000-0000-4000-8000-000000000001",
        ];

        let error = Cli::try_parse_from(args).expect_err("update requires a change");
        assert_eq!(error.kind(), ErrorKind::MissingRequiredArgument);
        for flags in [
            &["--metadata-file", "provider.json"][..],
            &["--secret-stdin"],
            &["--provider-type", "custom", "--secret-stdin"],
        ] {
            Cli::try_parse_from(args.into_iter().chain(flags.iter().copied()))
                .expect("an update can specify one or more changes");
        }
    }
}

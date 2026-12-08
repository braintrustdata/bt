use anyhow::{Context, Result};
use clap::{Args, Subcommand};
use uuid::Uuid;

use crate::{
    args::BaseArgs, auth::LoginContext, http::ApiClient, project_context::resolve_project_optional,
    ui,
};

mod api;
mod create;
mod delete;
mod list;
mod settings;
mod update;

#[derive(Debug, Clone, Args)]
pub struct ProviderArgs {
    #[command(flatten)]
    scope: ScopeArgs,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Clone, Args)]
struct ScopeArgs {
    /// Use the current organization even when a project is saved
    #[arg(long, global = true, conflicts_with = "project")]
    org_scope: bool,
}

#[derive(Debug, Clone, Args)]
struct ProviderSelector {
    /// Provider name
    #[arg(value_name = "NAME", required_unless_present_any = ["name_flag", "id"])]
    name: Option<String>,
    /// Provider name (alternative to the positional argument)
    #[arg(long = "name", value_name = "NAME", conflicts_with = "name")]
    name_flag: Option<String>,
    /// Select a provider by UUID
    #[arg(long, conflicts_with_all = ["name", "name_flag"])]
    id: Option<Uuid>,
}

impl ProviderSelector {
    fn target(&self) -> Result<api::ProviderTarget<'_>> {
        if let Some(name) = self.name.as_deref().or(self.name_flag.as_deref()) {
            return Ok(api::ProviderTarget::Name(name));
        }
        self.id
            .map(api::ProviderTarget::Id)
            .context("missing provider name or --id")
    }
}

#[derive(Debug, Clone, Subcommand)]
enum Command {
    /// List providers in the selected scope
    List,
    /// Create a provider
    Create(create::CreateArgs),
    /// Update a provider
    Update(update::UpdateArgs),
    /// Delete a provider
    Delete(delete::DeleteArgs),
}

pub async fn run(base: BaseArgs, args: ProviderArgs) -> Result<()> {
    match args.command {
        None | Some(Command::List) => list::run(base, args.scope).await,
        Some(Command::Create(command)) => create::run(base, args.scope, command).await,
        Some(Command::Update(command)) => update::run(base, args.scope, command).await,
        Some(Command::Delete(command)) => delete::run(base, args.scope, command).await,
    }
}

async fn connect(
    base: &BaseArgs,
    scope: ScopeArgs,
    login: LoginContext,
) -> Result<(ApiClient, Option<Uuid>)> {
    let client = ApiClient::new(&login)?;
    let project = if scope.org_scope {
        None
    } else {
        resolve_project_optional(base, &client, false)
            .await?
            .map(|project| project.id)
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
    fn provider_name_forms_conflict() {
        for (command, required_flags) in [
            ("create", &["--provider-type", "custom"][..]),
            ("update", &["--secret-stdin"][..]),
            ("delete", &[][..]),
        ] {
            let args = ["bt", "ai-providers", command]
                .into_iter()
                .chain(required_flags.iter().copied());

            for name in [&["test-provider"][..], &["--name", "test-provider"][..]] {
                Cli::try_parse_from(args.clone().chain(name.iter().copied()))
                    .expect("either provider name form is accepted");
            }

            let error =
                Cli::try_parse_from(args.chain(["test-provider", "--name", "other-provider"]))
                    .expect_err("positional and named provider names are mutually exclusive");
            assert_eq!(error.kind(), ErrorKind::ArgumentConflict, "{command}");
        }
    }

    #[test]
    fn update_requires_a_change_at_parse_time() {
        let args = ["bt", "ai-providers", "update", "test-provider"];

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

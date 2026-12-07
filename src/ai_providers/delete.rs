use anyhow::{bail, Result};
use clap::Args;

use crate::{args::BaseArgs, auth::login, ui};

use super::{api, connect, print_outcome, ProviderSelector, ScopeArgs};

#[derive(Debug, Clone, Args)]
pub(super) struct DeleteArgs {
    #[command(flatten)]
    provider: ProviderSelector,
    /// Skip confirmation
    #[arg(long)]
    force: bool,
}

pub(super) async fn run(base: BaseArgs, scope: ScopeArgs, args: DeleteArgs) -> Result<()> {
    let DeleteArgs { provider, force } = args;
    let target = provider.target()?;
    let (client, project) = connect(&base, scope, login(&base).await?).await?;
    let current = api::find(&client, project, target).await?;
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
    let id = current.id.to_string();
    if project.is_some() {
        client
            .run(|| client.generated().delete_env_var_id(&id))
            .await?;
    } else {
        client
            .run(|| client.generated().delete_ai_secret_id(&id))
            .await?;
    }
    print_outcome(&current, base.json, "Deleted")
}

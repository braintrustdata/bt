use anyhow::{bail, Result};
use clap::Args;
use uuid::Uuid;

use crate::{args::BaseArgs, auth::login, ui};

use super::{api, connect, print_outcome};

#[derive(Debug, Clone, Args)]
pub(super) struct DeleteArgs {
    /// Provider UUID
    id: Uuid,
    /// Skip confirmation
    #[arg(long)]
    force: bool,
}

pub(super) async fn run(base: BaseArgs, project_id: Option<Uuid>, args: DeleteArgs) -> Result<()> {
    let (client, project) = connect(&base, project_id, login(&base).await?).await?;
    let DeleteArgs { id, force } = args;
    let current = api::find(&client, project, id).await?;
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
    print_outcome(&current, base.json, "Deleted")
}

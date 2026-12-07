use anyhow::{bail, Context, Result};
use clap::Args;
use uuid::Uuid;

use crate::{args::BaseArgs, auth::login, ui};

use super::{api, connect, print_outcome};

#[derive(Debug, Clone, Args)]
pub(super) struct DeleteArgs {
    /// Provider UUID
    #[arg(value_name = "ID", required_unless_present = "id_flag")]
    id: Option<Uuid>,
    /// Provider UUID (alternative to the positional argument)
    #[arg(long = "id", value_name = "ID")]
    id_flag: Option<Uuid>,
    /// Skip confirmation
    #[arg(long)]
    force: bool,
}

pub(super) async fn run(base: BaseArgs, project_id: Option<Uuid>, args: DeleteArgs) -> Result<()> {
    let DeleteArgs { id, id_flag, force } = args;
    let id = id.or(id_flag).context("missing provider id")?;
    let (client, project) = connect(&base, project_id, login(&base).await?).await?;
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

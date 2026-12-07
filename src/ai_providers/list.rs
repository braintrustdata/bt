use anyhow::Result;

use crate::{args::BaseArgs, auth::login_read_only, ui};

use super::{api, connect, ScopeArgs};

pub(super) async fn run(base: BaseArgs, scope: ScopeArgs) -> Result<()> {
    let (client, project) = connect(&base, scope, login_read_only(&base).await?).await?;
    let rows = api::list(&client, project).await?;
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
    Ok(())
}

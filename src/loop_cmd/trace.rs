use anyhow::{anyhow, bail, Context, Result};

use crate::project_context::ProjectContext;
use crate::projects::api::get_project_by_name;

pub(super) async fn resolve(ctx: &ProjectContext, parent: Option<&str>) -> Result<Option<String>> {
    let Some(parent) = parent.map(str::trim) else {
        return Ok(None);
    };
    if parent.is_empty() {
        bail!("--trace-parent must not be empty");
    }
    if let Some((kind, name)) = parent.split_once(':') {
        if kind.trim().eq_ignore_ascii_case("project_name") {
            let name = name.trim();
            if name.is_empty() {
                bail!("--trace-parent project_name: value must not be empty");
            }
            let project = get_project_by_name(&ctx.client, name)
                .await
                .with_context(|| format!("failed to load trace parent project '{name}'"))?
                .ok_or_else(|| anyhow!("trace parent project '{name}' not found"))?;
            // The runtime creates and finishes the trace in this project.
            return Ok(Some(format!("project_id:{}", project.id)));
        }
    }
    Ok(Some(parent.to_owned()))
}

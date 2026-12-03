use std::fmt::Write as _;

use anyhow::Result;
use dialoguer::console;

use crate::{
    ui::{apply_column_padding, header, print_with_pager, styled_table, truncate, with_spinner},
    utils::pluralize,
};

use super::{api, ResolvedContext};

pub(super) async fn run(
    ctx: &ResolvedContext,
    json: bool,
    metadata: Option<&super::Metadata>,
) -> Result<()> {
    let project_name = &ctx.project.name;
    let mut experiments = with_spinner(
        "Loading experiments...",
        api::list_experiments(&ctx.client, project_name),
    )
    .await?;

    if let Some(filter) = metadata {
        experiments.retain(|experiment| {
            filter.0.iter().all(|(key, expected)| {
                experiment
                    .metadata
                    .as_ref()
                    .and_then(Option::as_ref)
                    .and_then(|metadata| metadata.additional_properties.get(key))
                    == Some(expected)
            })
        });
    }

    if json {
        println!("{}", serde_json::to_string(&experiments)?);
        return Ok(());
    }

    let mut output = String::new();
    let count = format!(
        "{} {}",
        experiments.len(),
        pluralize(experiments.len(), "experiment", None)
    );
    writeln!(
        output,
        "{} found in {} {} {}\n",
        console::style(count),
        console::style(ctx.client.org_name()).bold(),
        console::style("/").dim().bold(),
        console::style(project_name).bold()
    )?;

    let mut table = styled_table();
    table.set_header(vec![
        header("Name"),
        header("Description"),
        header("Created"),
        header("Commit"),
    ]);
    apply_column_padding(&mut table, (0, 6));

    for exp in &experiments {
        let desc = exp
            .description
            .as_ref()
            .and_then(|value| value.as_deref())
            .filter(|s| !s.is_empty())
            .map(|s| truncate(s, 60))
            .unwrap_or_else(|| "-".to_string());
        let created = exp
            .created
            .flatten()
            .map(|c| truncate(&c.to_rfc3339(), 10))
            .unwrap_or_else(|| "-".to_string());
        let commit = exp
            .commit
            .as_ref()
            .and_then(|value| value.as_deref())
            .map(|c| truncate(c, 7))
            .unwrap_or_else(|| "-".to_string());
        table.add_row(vec![&exp.name, &desc, &created, &commit]);
    }

    write!(output, "{table}")?;
    print_with_pager(&output)?;
    Ok(())
}

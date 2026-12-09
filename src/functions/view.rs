use std::fmt::Write as _;

use anyhow::{anyhow, bail, Result};
use dialoguer::console;

use crate::ui::prompt_render::{
    render_code_lines, render_content_lines, render_options, render_prompt_block,
};
use crate::ui::{
    is_interactive, print_command_status, print_with_pager, with_spinner, CommandStatus,
};
use crate::utils::{app_project_url_with_encoded_path, app_url_with_selected_version};
use crate::{http::ApiClient, projects::api as projects_api};

use super::{api, build_web_path_parts, label, label_plural, select_function_interactive};
use super::{AuthContext, FunctionTypeFilter, ResolvedContext};

#[derive(Debug, Clone, Copy)]
pub(crate) struct ViewOptions<'a> {
    pub version: Option<&'a str>,
    pub environment: Option<&'a str>,
    pub json: bool,
    pub web: bool,
    pub verbose: bool,
}

pub async fn run(
    ctx: &ResolvedContext,
    slug: Option<&str>,
    options: ViewOptions<'_>,
    ft: Option<FunctionTypeFilter>,
) -> Result<()> {
    let version = options.version;
    let environment = options.environment;
    let project_id = &ctx.project.id.to_string();
    let function = match slug {
        Some(s) => with_spinner(
            &format!("Loading {}...", label(ft)),
            api::get_function_by_slug(&ctx.client, project_id, s, version, environment),
        )
        .await?
        .ok_or_else(|| anyhow!("{} with slug '{s}' not found", label(ft)))?,
        None => {
            if !is_interactive() {
                bail!(
                    "{} slug required. Use: bt {} view <slug>",
                    label(ft),
                    label_plural(ft),
                );
            }
            let selected = select_function_interactive(&ctx.client, project_id, ft).await?;
            if version.is_some() || environment.is_some() {
                with_spinner(
                    &format!("Loading {}...", label(ft)),
                    api::get_function_by_slug(
                        &ctx.client,
                        project_id,
                        &selected.slug,
                        version,
                        environment,
                    ),
                )
                .await?
                .ok_or_else(|| {
                    let selector = version
                        .map(|version| format!("version {version}"))
                        .or_else(|| {
                            environment.map(|environment| format!("environment {environment}"))
                        })
                        .unwrap_or_default();
                    anyhow!(
                        "{} with slug '{}' not found at {selector}",
                        label(ft),
                        selected.slug
                    )
                })?
            } else {
                api::get_function_by_slug(&ctx.client, project_id, &selected.slug, None, None)
                    .await?
                    .ok_or_else(|| anyhow!("function not found"))?
            }
        }
    };

    render_function(
        &ctx.client,
        &ctx.app_public_url,
        Some(&ctx.project.name),
        &function,
        options,
    )
    .await
}

pub async fn run_by_id(
    ctx: &AuthContext,
    id: &str,
    options: ViewOptions<'_>,
    ft: Option<FunctionTypeFilter>,
) -> Result<()> {
    let version = options.version;
    let environment = options.environment;
    let function = with_spinner(
        &format!("Loading {}...", label(ft)),
        api::get_function_by_id(&ctx.client, id, version, environment),
    )
    .await?
    .ok_or_else(|| anyhow!("{} with id '{id}' not found", label(ft)))?;

    render_function(&ctx.client, &ctx.app_public_url, None, &function, options).await
}

async fn render_function(
    client: &ApiClient,
    app_url: &str,
    project_name: Option<&str>,
    function: &api::Function,
    options: ViewOptions<'_>,
) -> Result<()> {
    let requested_version = options.version;
    let environment = options.environment;
    if options.web {
        let path = build_web_path_parts(
            &function.id.to_string(),
            function
                .function_type
                .as_ref()
                .and_then(|v| v.as_ref())
                .map(|v| v.as_str()),
            function.prompt_data.as_ref().is_some_and(|v| v.is_some()),
            &function.xact_id,
        );
        let project_name = match project_name {
            Some(project_name) => project_name.to_string(),
            None => resolve_project_name(client, &function.project_id.to_string()).await?,
        };
        let mut url =
            app_project_url_with_encoded_path(app_url, client.org_name(), &project_name, &path);
        url = app_url_with_selected_version(
            url,
            requested_version,
            environment,
            Some(function.xact_id.as_str()),
        );
        open::that(&url)?;
        print_command_status(CommandStatus::Success, &format!("Opened {url} in browser"));
        return Ok(());
    }

    if options.json {
        println!("{}", serde_json::to_string(&function)?);
        return Ok(());
    }

    let mut output = String::new();
    writeln!(output, "Viewing {}", console::style(&function.name).bold())?;
    writeln!(
        output,
        "{} {}",
        console::style("Slug:").dim(),
        function.slug
    )?;
    if let Some(environment) = environment {
        writeln!(
            output,
            "{} {}",
            console::style("Environment:").dim(),
            environment
        )?;
    }
    if requested_version.is_some() || environment.is_some() {
        if let Some(version) = Some(function.xact_id.as_str()).or(requested_version) {
            writeln!(output, "{} {}", console::style("Version:").dim(), version)?;
        }
    }

    if let Some(Some(ft)) = &function.function_type {
        writeln!(output, "{} {}", console::style("Type:").dim(), ft)?;
    }
    if let Some(Some(desc)) = &function.description {
        if !desc.is_empty() {
            writeln!(output, "{} {}", console::style("Description:").dim(), desc)?;
        }
    }

    let prompt_value = function
        .prompt_data
        .as_ref()
        .and_then(|v| v.as_ref())
        .map(serde_json::to_value)
        .transpose()?;
    if let Some(pd) = &prompt_value {
        let prompt_options = pd.get("options");
        if let Some(model) = prompt_options
            .and_then(|o| o.get("model"))
            .and_then(|m| m.as_str())
        {
            writeln!(output, "{} {}", console::style("Model:").dim(), model)?;
        }
        if options.verbose {
            if let Some(opts) = prompt_options {
                render_options(&mut output, opts)?;
            }
        }
        writeln!(output)?;

        if let Some(prompt_block) = pd.get("prompt") {
            render_prompt_block(&mut output, prompt_block)?;
        }
    }

    let data_value = serde_json::to_value(&function.function_data)?;
    {
        let fd = &data_value;
        if let Some(fd_type) = fd.get("type").and_then(|t| t.as_str()) {
            match fd_type {
                "code" => {
                    if let Some(data) = fd.get("data") {
                        let data_type = data.get("type").and_then(|t| t.as_str());

                        if let Some(runtime_context) = data.get("runtime_context") {
                            render_runtime_context(&mut output, runtime_context)?;
                        }

                        match data_type {
                            Some("inline") => {
                                if let Some(code) = data.get("code").and_then(|c| c.as_str()) {
                                    if !code.is_empty() {
                                        writeln!(output)?;
                                        writeln!(output, "{}", console::style("Code:").dim())?;
                                        render_code_lines(&mut output, code)?;
                                    }
                                }
                            }
                            Some("bundle") => {
                                match data.get("preview").and_then(|p| p.as_str()) {
                                    Some(p) if !p.is_empty() => {
                                        writeln!(output)?;
                                        writeln!(
                                            output,
                                            "{}",
                                            console::style("Code (preview):").dim()
                                        )?;
                                        render_code_lines(&mut output, p)?;
                                    }
                                    _ => {
                                        writeln!(
                                            output,
                                            "  {}",
                                            console::style("Code bundle — preview not available")
                                                .dim()
                                        )?;
                                    }
                                }

                                if options.verbose {
                                    if let Some(bid) =
                                        data.get("bundle_id").and_then(|b| b.as_str())
                                    {
                                        writeln!(
                                            output,
                                            "  {} {}",
                                            console::style("Bundle ID:").dim(),
                                            bid
                                        )?;
                                    }
                                    if let Some(loc) = data.get("location") {
                                        let loc_str = match loc.get("type").and_then(|t| t.as_str())
                                        {
                                            Some("experiment") => {
                                                let eval_name = loc
                                                    .get("eval_name")
                                                    .and_then(|e| e.as_str())
                                                    .unwrap_or("?");
                                                let pos_type = loc
                                                    .get("position")
                                                    .and_then(|p| p.get("type"))
                                                    .and_then(|t| t.as_str())
                                                    .unwrap_or("?");
                                                format!("experiment/{eval_name}/{pos_type}")
                                            }
                                            Some("function") => {
                                                let index = loc
                                                    .get("index")
                                                    .and_then(|i| i.as_u64())
                                                    .map(|i| i.to_string())
                                                    .unwrap_or_else(|| "?".to_string());
                                                format!("function/{index}")
                                            }
                                            Some(other) => other.to_string(),
                                            None => "?".to_string(),
                                        };
                                        writeln!(
                                            output,
                                            "  {} {}",
                                            console::style("Location:").dim(),
                                            loc_str
                                        )?;
                                    }
                                }
                            }
                            _ => {
                                writeln!(output, "{} code", console::style("Function:").dim())?;
                            }
                        }
                    }
                }
                "global" => {
                    writeln!(
                        output,
                        "{} global (built-in)",
                        console::style("Function:").dim()
                    )?;
                    if let Some(name) = fd.get("name").and_then(|n| n.as_str()) {
                        writeln!(output, "  {} {}", console::style("Name:").dim(), name)?;
                    }
                }
                "facet" => {
                    if let Some(model) = fd.get("model").and_then(|m| m.as_str()) {
                        writeln!(output, "{} {}", console::style("Model:").dim(), model)?;
                    }
                    if let Some(prompt) = fd.get("prompt").and_then(|p| p.as_str()) {
                        writeln!(output)?;
                        writeln!(output, "{}", console::style("Prompt:").dim())?;
                        render_content_lines(&mut output, prompt)?;
                    }
                    if let Some(pp) = fd.get("preprocessor") {
                        let name = pp.get("name").and_then(|n| n.as_str()).unwrap_or("?");
                        let pp_type = pp.get("type").and_then(|t| t.as_str()).unwrap_or("?");
                        writeln!(
                            output,
                            "{} {} ({})",
                            console::style("Preprocessor:").dim(),
                            name,
                            pp_type
                        )?;
                    }
                }
                "topic_map" => {
                    if let Some(facet) = fd.get("source_facet").and_then(|f| f.as_str()) {
                        writeln!(
                            output,
                            "{} {}",
                            console::style("Source facet:").dim(),
                            facet
                        )?;
                    }
                    if let Some(model) = fd.get("embedding_model").and_then(|m| m.as_str()) {
                        writeln!(
                            output,
                            "{} {}",
                            console::style("Embedding model:").dim(),
                            model
                        )?;
                    }
                    if let Some(topics) = fd.get("topic_names").and_then(|t| t.as_object()) {
                        let mut names: Vec<&str> = topics
                            .iter()
                            .filter(|(k, _)| k.as_str() != "noise")
                            .filter_map(|(_, v)| v.as_str())
                            .collect();
                        names.sort();
                        writeln!(
                            output,
                            "{} {}",
                            console::style("Topics:").dim(),
                            names.len()
                        )?;
                        for name in &names {
                            writeln!(output, "  {name}")?;
                        }
                    }
                    let path = build_web_path_parts(
                        &function.id.to_string(),
                        function
                            .function_type
                            .as_ref()
                            .and_then(|v| v.as_ref())
                            .map(|v| v.as_str()),
                        function.prompt_data.as_ref().is_some_and(|v| v.is_some()),
                        &function.xact_id,
                    );
                    let project_name = match project_name {
                        Some(project_name) => project_name.to_string(),
                        None => {
                            resolve_project_name(client, &function.project_id.to_string()).await?
                        }
                    };
                    let url = app_project_url_with_encoded_path(
                        app_url,
                        client.org_name(),
                        &project_name,
                        &path,
                    );
                    writeln!(
                        output,
                        "\n{} {}",
                        console::style("View in browser:").dim(),
                        console::style(&url).underlined()
                    )?;
                }
                "parameters" => {
                    render_parameters(&mut output, fd)?;
                }
                "prompt" => {}
                other => {
                    writeln!(output, "{} {}", console::style("Function:").dim(), other)?;
                }
            }
        }
    }

    if options.verbose {
        if let Some(Some(tags)) = &function.tags {
            if !tags.is_empty() {
                writeln!(
                    output,
                    "\n{} {}",
                    console::style("Tags:").dim(),
                    tags.join(", ")
                )?;
            }
        }
        if let Some(Some(meta)) = &function.metadata {
            {
                if !meta.additional_properties.is_empty() {
                    writeln!(
                        output,
                        "{} {}",
                        console::style("Metadata:").dim(),
                        serde_json::to_string_pretty(meta).unwrap_or_default()
                    )?;
                }
            }
        }
    }

    print_with_pager(&output)?;
    Ok(())
}

async fn resolve_project_name(client: &ApiClient, project_id: &str) -> Result<String> {
    let projects = with_spinner("Loading project...", projects_api::list_projects(client)).await?;
    projects
        .into_iter()
        .find(|project| project.id.to_string() == project_id)
        .map(|project| project.name)
        .ok_or_else(|| anyhow!("project '{project_id}' not found for function"))
}

fn render_runtime_context(output: &mut String, runtime_context: &serde_json::Value) -> Result<()> {
    if let Some(runtime) = runtime_context.get("runtime").and_then(|r| r.as_str()) {
        let version = runtime_context
            .get("version")
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let runtime = if version.is_empty() {
            runtime.to_string()
        } else {
            format!("{runtime} {version}")
        };
        writeln!(output, "{} {}", console::style("Runtime:").dim(), runtime)?;
    }
    if let Some(sdk_major_version) = runtime_context
        .get("sdk_major_version")
        .and_then(|v| v.as_f64())
    {
        writeln!(
            output,
            "{} {}",
            console::style("SDK version:").dim(),
            sdk_major_version
        )?;
    }
    Ok(())
}

fn render_prompt_value(output: &mut String, val: &serde_json::Value) -> Result<()> {
    if let Some(model) = val
        .get("options")
        .and_then(|o| o.get("model"))
        .and_then(|m| m.as_str())
    {
        writeln!(output, "    {} {}", console::style("Model:").dim(), model)?;
    }

    let mut prompt_buf = String::new();
    if let Some(prompt_block) = val.get("prompt") {
        render_prompt_block(&mut prompt_buf, prompt_block)?;
    }

    for line in prompt_buf.lines() {
        writeln!(output, "    {line}")?;
    }
    Ok(())
}

fn render_parameters(output: &mut String, fd: &serde_json::Value) -> Result<()> {
    let schema = fd.get("__schema");
    let data = fd.get("data");
    let properties = schema
        .and_then(|s| s.get("properties"))
        .and_then(|p| p.as_object());
    let required: Vec<&str> = schema
        .and_then(|s| s.get("required"))
        .and_then(|r| r.as_array())
        .map(|arr| arr.iter().filter_map(|v| v.as_str()).collect())
        .unwrap_or_default();

    let Some(props) = properties else {
        return Ok(());
    };

    writeln!(output)?;
    writeln!(output, "{}", console::style("Fields:").dim())?;

    for (name, prop) in props {
        let type_label = prop
            .get("x-bt-type")
            .or_else(|| prop.get("type"))
            .and_then(|t| t.as_str())
            .unwrap_or("unknown");
        let is_required = required.contains(&name.as_str());
        let tag = if is_required { "required" } else { "optional" };

        writeln!(
            output,
            "  {} {} {}",
            console::style(name).bold(),
            console::style(format!("({type_label})")).dim(),
            console::style(format!("[{tag}]")).dim(),
        )?;

        if let Some(desc) = prop.get("description").and_then(|d| d.as_str()) {
            writeln!(output, "    {desc}")?;
        }

        if let Some(val) = data.and_then(|d| d.get(name)) {
            if type_label == "prompt" {
                render_prompt_value(output, val)?;
            } else {
                let display = match val {
                    serde_json::Value::String(s) => s.clone(),
                    serde_json::Value::Number(n) => n.to_string(),
                    serde_json::Value::Bool(b) => b.to_string(),
                    serde_json::Value::Null => "null".to_string(),
                    other => serde_json::to_string(other).unwrap_or_default(),
                };
                writeln!(output, "    {} {}", console::style("Value:").dim(), display)?;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_runtime_context_includes_sdk_major_version() {
        let function: api::Function = serde_json::from_value(serde_json::json!({
            "id": "00000000-0000-4000-8000-000000000003",
            "name": "Test scorer",
            "slug": "test-scorer",
            "project_id": "00000000-0000-4000-8000-000000000001",
            "org_id": "00000000-0000-4000-8000-000000000002",
            "log_id": "p",
            "function_type": "scorer",
            "function_data": {
                "type": "code",
                "data": {
                    "type": "inline",
                    "runtime_context": { "runtime": "node", "version": "22", "sdk_major_version": 4 },
                    "code": "export default defineScorer(() => 1);"
                }
            },
            "_xact_id": "0000000000000001"
        }))
        .expect("decode function");
        let function_data =
            serde_json::to_value(&function.function_data).expect("serialize function data");

        let mut output = String::new();
        render_runtime_context(&mut output, &function_data["data"]["runtime_context"])
            .expect("render runtime context");

        assert_eq!(
            console::strip_ansi_codes(&output),
            "Runtime: node 22\nSDK version: 4\n"
        );
    }
}

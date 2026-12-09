use std::path::PathBuf;

use anyhow::{bail, Result};
use clap::{builder::BoolishValueParser, Args, Subcommand, ValueEnum};

use crate::{
    args::BaseArgs,
    auth::{login, AvailableOrg},
    http::ApiClient,
    project_context::{resolve_project_optional, resolve_required_project},
    projects::api::Project,
    ui::{self, with_spinner},
};

pub(crate) mod api;
pub(crate) mod create;
mod delete;
mod invoke;
mod list;
pub(crate) mod prompt_config;
mod pull;
mod push;
pub(crate) mod report;
mod view;

use api::FunctionRow as Function;

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum FunctionTypeFilter {
    Llm,
    Scorer,
    Task,
    Tool,
    CustomView,
    Preprocessor,
    Facet,
    Classifier,
    Tag,
    Parameters,
}

impl FunctionTypeFilter {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Llm => "llm",
            Self::Scorer => "scorer",
            Self::Task => "task",
            Self::Tool => "tool",
            Self::CustomView => "custom_view",
            Self::Preprocessor => "preprocessor",
            Self::Facet => "facet",
            Self::Classifier => "classifier",
            Self::Tag => "tag",
            Self::Parameters => "parameters",
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Llm => "LLM",
            Self::CustomView => "custom view",
            _ => self.as_str(),
        }
    }

    fn plural(&self) -> &'static str {
        match self {
            Self::Llm => "LLMs",
            Self::Scorer => "scorers",
            Self::Task => "tasks",
            Self::Tool => "tools",
            Self::CustomView => "custom views",
            Self::Preprocessor => "preprocessors",
            Self::Facet => "facets",
            Self::Classifier => "classifiers",
            Self::Tag => "tags",
            Self::Parameters => "parameters",
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum IfExistsMode {
    Error,
    Replace,
    Ignore,
}

impl IfExistsMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Error => "error",
            Self::Replace => "replace",
            Self::Ignore => "ignore",
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum, PartialEq, Eq)]
pub enum FunctionsLanguage {
    Typescript,
    Python,
}

#[derive(Debug, Clone, Copy, ValueEnum, PartialEq, Eq)]
pub enum PushLanguage {
    Auto,
    #[value(name = "javascript")]
    JavaScript,
    Python,
}

fn build_web_path_parts(
    id: &str,
    function_type: Option<&str>,
    has_prompt_data: bool,
    xact_id: &str,
) -> String {
    match function_type {
        Some("tool") => format!("tools?pr={}", urlencoding::encode(id)),
        Some("scorer") => format!("scorers/{}", urlencoding::encode(id)),
        Some("classifier") if has_prompt_data => format!("scorers/{}", urlencoding::encode(id)),
        Some("classifier") => format!(
            "topics?topicMapId={}&topicMapVersion={}",
            urlencoding::encode(id),
            urlencoding::encode(xact_id)
        ),
        Some("parameters") => format!("parameters/{}", urlencoding::encode(id)),
        _ => format!("functions/{}", urlencoding::encode(id)),
    }
}
#[cfg(test)]
fn build_web_path(function: &Function) -> String {
    build_web_path_parts(
        &function.id,
        function.function_type.as_deref(),
        function.prompt_data.is_some(),
        function._xact_id.as_deref().unwrap_or(""),
    )
}

fn label(ft: Option<FunctionTypeFilter>) -> &'static str {
    ft.map_or("function", |f| f.label())
}

fn label_plural(ft: Option<FunctionTypeFilter>) -> &'static str {
    ft.map_or("functions", |f| f.plural())
}

#[derive(Debug, Clone, Args)]
struct SlugArgs {
    /// Function slug
    #[arg(value_name = "SLUG")]
    slug_positional: Option<String>,
    /// Function slug
    #[arg(long = "slug", short = 's', conflicts_with = "slug_positional")]
    slug_flag: Option<String>,
}

impl SlugArgs {
    fn slug(&self) -> Option<&str> {
        self.slug_positional
            .as_deref()
            .or(self.slug_flag.as_deref())
    }

    fn slug_positional(&self) -> Option<&str> {
        self.slug_positional.as_deref()
    }

    fn slug_flag(&self) -> Option<&str> {
        self.slug_flag.as_deref()
    }
}

#[derive(Debug, Clone, Args)]
#[command(after_help = "\
Examples:
  bt tools list
  bt tools view my-tool
  bt tools view fn_123
  bt tools view --id fn_123
  bt scorers list
  bt scorers delete my-scorer
")]
pub struct FunctionArgs {
    #[command(subcommand)]
    command: Option<FunctionCommands>,
}

#[derive(Debug, Clone, Subcommand)]
pub(crate) enum FunctionCommands {
    /// List all in the current project
    List,
    /// View details
    View(ViewArgs),
    /// Delete by slug
    Delete(DeleteArgs),
    /// Invoke by slug
    Invoke(invoke::InvokeArgs),
}

#[derive(Debug, Clone, Args)]
#[command(after_help = "\
Examples:
  bt functions list
  bt functions view my-function
  bt functions view fn_123
  bt functions view --id fn_123
  bt functions invoke my-function --input '{\"key\":\"value\"}'
  bt functions push --file ./functions
  bt functions pull --output-dir ./braintrust
")]
pub struct FunctionsArgs {
    /// Filter by function type
    #[arg(long = "type", short = 't', value_enum)]
    function_type: Option<FunctionTypeFilter>,

    #[command(subcommand)]
    command: Option<FunctionsCommands>,
}

#[derive(Debug, Clone, Subcommand)]
enum FunctionsCommands {
    /// List functions in the current project
    List(FunctionsListArgs),
    /// View function details
    View(FunctionsViewArgs),
    /// Delete a function
    Delete(FunctionsDeleteArgs),
    /// Invoke a function
    Invoke(FunctionsInvokeArgs),
    /// Push local function definitions
    Push(PushArgs),
    /// Pull remote prompts and inline code scorers
    Pull(PullArgs),
}

#[derive(Debug, Clone, Args)]
struct FunctionsListArgs {
    /// Filter by function type
    #[arg(long = "type", short = 't', value_enum)]
    function_type: Option<FunctionTypeFilter>,
}

#[derive(Debug, Clone, Args)]
struct FunctionsViewArgs {
    #[command(flatten)]
    inner: ViewArgs,
    /// Filter by function type (for interactive selection)
    #[arg(long = "type", short = 't', value_enum)]
    function_type: Option<FunctionTypeFilter>,
}

#[derive(Debug, Clone, Args)]
struct FunctionsDeleteArgs {
    #[command(flatten)]
    slug: SlugArgs,
    /// Skip confirmation
    #[arg(long, short = 'f')]
    force: bool,
    /// Filter by function type (for interactive selection)
    #[arg(long = "type", short = 't', value_enum)]
    function_type: Option<FunctionTypeFilter>,
}

impl FunctionsDeleteArgs {
    fn slug(&self) -> Option<&str> {
        self.slug.slug()
    }
}

#[derive(Debug, Clone, Args)]
struct FunctionsInvokeArgs {
    #[command(flatten)]
    inner: invoke::InvokeArgs,
    /// Filter by function type (for interactive selection)
    #[arg(long = "type", short = 't', value_enum)]
    function_type: Option<FunctionTypeFilter>,
}

#[derive(Debug, Clone, Args)]
pub(crate) struct PushArgs {
    /// File or directory path(s) to scan for function definitions.
    #[arg(value_name = "PATH")]
    pub files: Vec<PathBuf>,

    /// File or directory path(s) to scan for function definitions.
    #[arg(
        long = "file",
        env = "BRAINTRUST_FUNCTIONS_PUSH_FILES",
        value_name = "PATH",
        value_delimiter = ','
    )]
    pub file_flag: Vec<PathBuf>,

    /// Behavior when a function with the same slug already exists.
    #[arg(
        long = "if-exists",
        env = "BRAINTRUST_FUNCTIONS_PUSH_IF_EXISTS",
        value_enum,
        default_value = "error"
    )]
    pub if_exists: IfExistsMode,

    /// Stop after the first hard failure.
    #[arg(
        long,
        env = "BRAINTRUST_FUNCTIONS_PUSH_TERMINATE_ON_FAILURE",
        default_value_t = false,
        value_parser = BoolishValueParser::new()
    )]
    pub terminate_on_failure: bool,

    /// Create referenced projects automatically when they do not exist.
    #[arg(
        long = "create-missing-projects",
        env = "BRAINTRUST_FUNCTIONS_PUSH_CREATE_MISSING_PROJECTS",
        default_value_t = true,
        value_parser = BoolishValueParser::new()
    )]
    pub create_missing_projects: bool,

    /// Override runner binary (e.g. tsx, vite-node, deno, python).
    #[arg(long, env = "BRAINTRUST_FUNCTIONS_PUSH_RUNNER", value_name = "RUNNER")]
    pub runner: Option<String>,

    /// Force runtime language selection.
    #[arg(
        long = "language",
        env = "BRAINTRUST_FUNCTIONS_PUSH_LANGUAGE",
        value_enum,
        default_value = "auto"
    )]
    pub language: PushLanguage,

    /// Optional Python requirements file.
    #[arg(
        long,
        env = "BRAINTRUST_FUNCTIONS_PUSH_REQUIREMENTS",
        value_name = "PATH"
    )]
    pub requirements: Option<PathBuf>,

    /// Directory Python imports resolve from; module names and bundle paths are relative to it (defaults to the current directory).
    #[arg(
        long,
        env = "BRAINTRUST_FUNCTIONS_PUSH_PYTHON_ROOT",
        value_name = "PATH"
    )]
    pub python_root: Option<PathBuf>,

    /// Target platform for Python dependency wheels (uv platform syntax, defaults to linux).
    #[arg(
        long,
        env = "BRAINTRUST_FUNCTIONS_PUSH_PYTHON_PLATFORM",
        value_name = "PLATFORM",
        value_parser = clap::builder::NonEmptyStringValueParser::new()
    )]
    pub python_platform: Option<String>,

    /// Optional tsconfig path for JS runner and bundler.
    #[arg(long, env = "BRAINTRUST_FUNCTIONS_PUSH_TSCONFIG", value_name = "PATH")]
    pub tsconfig: Option<PathBuf>,

    /// Additional packages to mark external during JS bundling.
    /// SDK dependencies (for example `braintrust`) are bundled by default.
    #[arg(
        long = "external-packages",
        env = "BRAINTRUST_FUNCTIONS_PUSH_EXTERNAL_PACKAGES",
        num_args = 1..,
        value_delimiter = ',',
        value_name = "PACKAGE"
    )]
    pub external_packages: Vec<String>,

    /// Skip confirmation prompt.
    #[arg(long, short = 'y')]
    pub yes: bool,
}

impl PushArgs {
    fn resolved_python_platform(&self) -> std::borrow::Cow<'_, str> {
        if let Some(platform) = self.python_platform.as_deref() {
            return platform.into();
        }
        // Preserve the internal override for callers using the old build setting.
        match std::env::var("BRAINTRUST_INTERNAL_PY_BUNDLE_PLATFORM_OVERRIDE") {
            Ok(platform) => platform.into(),
            Err(_) => "linux".into(),
        }
    }

    pub fn resolved_files(&self) -> Vec<PathBuf> {
        let mut all = self.files.clone();
        all.extend(self.file_flag.iter().cloned());
        if all.is_empty() {
            vec![PathBuf::from(".")]
        } else {
            all
        }
    }
}

#[derive(Debug, Clone, Args)]
pub(crate) struct PullArgs {
    /// Function slug(s) to pull.
    #[arg(value_name = "SLUG")]
    pub slugs: Vec<String>,

    /// Function slug(s) to pull.
    #[arg(
        long = "slug",
        short = 's',
        env = "BRAINTRUST_FUNCTIONS_PULL_SLUG",
        value_delimiter = ','
    )]
    pub slug_flag: Vec<String>,

    /// Destination directory for generated files.
    #[arg(
        long,
        env = "BRAINTRUST_FUNCTIONS_PULL_OUTPUT_DIR",
        default_value = "./braintrust",
        value_name = "PATH"
    )]
    pub output_dir: PathBuf,

    /// Output language for prompt definitions. Inline scorers keep their source language.
    #[arg(
        long = "language",
        env = "BRAINTRUST_FUNCTIONS_PULL_LANGUAGE",
        value_enum,
        default_value = "typescript"
    )]
    pub language: FunctionsLanguage,

    /// Project id filter.
    #[arg(long, env = "BRAINTRUST_FUNCTIONS_PULL_PROJECT_ID")]
    pub project_id: Option<String>,

    /// Function id selector.
    #[arg(long, env = "BRAINTRUST_FUNCTIONS_PULL_ID")]
    pub id: Option<String>,

    /// Version selector.
    #[arg(long, env = "BRAINTRUST_FUNCTIONS_PULL_VERSION")]
    pub version: Option<String>,

    /// Overwrite targets even when dirty.
    #[arg(
        long,
        env = "BRAINTRUST_FUNCTIONS_PULL_FORCE",
        default_value_t = false,
        value_parser = BoolishValueParser::new()
    )]
    pub force: bool,
}

impl PullArgs {
    pub fn resolved_slugs(&self) -> Vec<String> {
        let mut seen = std::collections::BTreeSet::new();
        let mut result = Vec::new();
        for s in self.slugs.iter().chain(self.slug_flag.iter()) {
            if seen.insert(s.clone()) {
                result.push(s.clone());
            }
        }
        result
    }
}

#[derive(Debug, Clone, Args)]
pub struct ViewArgs {
    #[command(flatten)]
    slug: SlugArgs,
    /// Function id
    #[arg(long = "id", env = "BRAINTRUST_FUNCTIONS_VIEW_ID")]
    id: Option<String>,
    /// Function version identifier (for example, a transaction ID)
    #[arg(
        long,
        env = "BRAINTRUST_FUNCTIONS_VIEW_VERSION",
        conflicts_with = "environment"
    )]
    version: Option<String>,
    /// Environment slug whose assigned function version should be shown
    #[arg(long, env = "BRAINTRUST_FUNCTIONS_VIEW_ENVIRONMENT")]
    environment: Option<String>,
    /// Open in browser
    #[arg(long)]
    web: bool,
}

impl ViewArgs {
    fn options(&self, base: &BaseArgs) -> view::ViewOptions<'_> {
        view::ViewOptions {
            version: self.version.as_deref(),
            environment: self.environment.as_deref(),
            json: base.json,
            web: self.web,
            verbose: base.verbose,
        }
    }

    fn selector(&self) -> Result<ViewSelector<'_>> {
        match (
            self.id.as_deref(),
            self.slug.slug_positional(),
            self.slug.slug_flag(),
        ) {
            (Some(_), Some(_), _) | (Some(_), _, Some(_)) => {
                bail!("use either --id or a slug, not both")
            }
            (None, Some(_), Some(_)) => bail!("use either a positional slug or --slug, not both"),
            (Some(id), None, None) => Ok(ViewSelector::Id(id)),
            (None, Some(positional), None) if is_likely_function_id(positional) => {
                Ok(ViewSelector::Id(positional))
            }
            (None, positional, flag) => Ok(ViewSelector::Slug(positional.or(flag))),
        }
    }
}

fn is_likely_function_id(value: &str) -> bool {
    value.starts_with("fn_") || value.starts_with("func_") || uuid::Uuid::parse_str(value).is_ok()
}

#[derive(Debug)]
enum ViewSelector<'a> {
    Id(&'a str),
    Slug(Option<&'a str>),
}

#[derive(Debug, Clone, Args)]
pub struct DeleteArgs {
    #[command(flatten)]
    slug: SlugArgs,
    /// Skip confirmation
    #[arg(long, short = 'f')]
    force: bool,
}

impl DeleteArgs {
    fn slug(&self) -> Option<&str> {
        self.slug.slug()
    }
}

pub(crate) struct AuthContext {
    pub client: ApiClient,
    pub app_public_url: String,
    pub org_id: String,
}

pub(crate) use crate::project_context::ProjectContext as ResolvedContext;

pub(crate) async fn resolve_auth_context(base: &BaseArgs) -> Result<AuthContext> {
    let ctx = login(base).await?;
    let client = ApiClient::new(&ctx)?;
    let app_public_url = base.resolved_app_public_url(&ctx.app_url).to_string();
    Ok(AuthContext {
        client,
        app_public_url,
        org_id: ctx.login.org_id().unwrap_or_default(),
    })
}

pub(crate) fn current_org_label(auth_ctx: &AuthContext) -> String {
    if auth_ctx.client.org_name().trim().is_empty() {
        auth_ctx.org_id.clone()
    } else {
        auth_ctx.client.org_name().to_string()
    }
}

pub(crate) fn validate_explicit_org_selection(
    base: &BaseArgs,
    available_orgs: &[AvailableOrg],
) -> Result<()> {
    let Some(explicit_org) = base
        .org_name
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Ok(());
    };

    let exists = available_orgs
        .iter()
        .any(|org| org.name == explicit_org || org.name.eq_ignore_ascii_case(explicit_org));
    if exists {
        return Ok(());
    }

    let available = available_orgs
        .iter()
        .map(|org| org.name.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    bail!("org '{explicit_org}' is not available for this credential. Available: {available}");
}

pub(crate) async fn resolve_project_context(
    base: &BaseArgs,
    auth_ctx: &AuthContext,
) -> Result<Project> {
    resolve_required_project(base, &auth_ctx.client, true).await
}

pub(crate) async fn resolve_project_context_optional(
    base: &BaseArgs,
    auth_ctx: &AuthContext,
    allow_interactive_selection: bool,
) -> Result<Option<Project>> {
    resolve_project_optional(base, &auth_ctx.client, allow_interactive_selection).await
}

async fn resolve_context(base: &BaseArgs) -> Result<ResolvedContext> {
    let auth_ctx = resolve_auth_context(base).await?;
    let project = resolve_project_context(base, &auth_ctx).await?;
    Ok(ResolvedContext {
        client: auth_ctx.client,
        app_public_url: auth_ctx.app_public_url,
        project,
    })
}

fn function_selection_label(function: &Function, ft: Option<FunctionTypeFilter>) -> String {
    let slug_suffix = if function.slug == function.name {
        String::new()
    } else {
        format!(" [slug: {}]", function.slug)
    };

    match ft {
        Some(_) => format!("{}{}", function.name, slug_suffix),
        None => {
            let t = function.function_type.as_deref().unwrap_or("?");
            format!("{}{} ({})", function.name, slug_suffix, t)
        }
    }
}

pub(crate) async fn select_function_interactive(
    client: &ApiClient,
    project_id: &str,
    ft: Option<FunctionTypeFilter>,
) -> Result<Function> {
    let function_type = ft.map(|f| f.as_str());
    let mut functions = with_spinner(
        &format!("Loading {}...", label_plural(ft)),
        api::list_functions(client, project_id, function_type),
    )
    .await?;

    if functions.is_empty() {
        bail!("no {} found", label_plural(ft));
    }

    functions.sort_by(|a, b| a.name.cmp(&b.name));

    let names: Vec<String> = functions
        .iter()
        .map(|f| function_selection_label(f, ft))
        .collect();

    let selection = ui::fuzzy_select(&format!("Select {}", label(ft)), &names, 0)?;
    Ok(functions[selection].clone())
}

pub async fn run_typed(base: BaseArgs, args: FunctionArgs, kind: FunctionTypeFilter) -> Result<()> {
    run_typed_command(base, args.command, kind).await
}

pub(crate) async fn run_typed_command(
    base: BaseArgs,
    command: Option<FunctionCommands>,
    kind: FunctionTypeFilter,
) -> Result<()> {
    let ft = Some(kind);
    match command {
        None | Some(FunctionCommands::List) => {
            let ctx =
                crate::project_context::resolve_project_command_context_with_auth_mode(&base, true)
                    .await?;
            list::run(&ctx, base.json, ft).await
        }

        Some(FunctionCommands::View(v)) => match v.selector()? {
            ViewSelector::Id(id) => {
                let auth_ctx = resolve_auth_context(&base).await?;
                view::run_by_id(&auth_ctx, id, v.options(&base), ft).await
            }
            ViewSelector::Slug(slug) => {
                let ctx = resolve_context(&base).await?;
                view::run(&ctx, slug, v.options(&base), ft).await
            }
        },
        command => {
            let ctx = resolve_context(&base).await?;
            match command {
                None | Some(FunctionCommands::List) => list::run(&ctx, base.json, ft).await,
                Some(FunctionCommands::Delete(d)) => delete::run(&ctx, d.slug(), d.force, ft).await,
                Some(FunctionCommands::Invoke(i)) => invoke::run(&ctx, &i, base.json, ft).await,
                Some(FunctionCommands::View(_)) => {
                    unreachable!("handled before context resolution")
                }
            }
        }
    }
}

pub(crate) async fn run_scorer_create(base: BaseArgs, args: create::CreateArgs) -> Result<()> {
    let json_output = base.json;
    let ctx = resolve_context(&base).await?;
    create::run(&ctx, &args, json_output).await
}

pub async fn run(base: BaseArgs, args: FunctionsArgs) -> Result<()> {
    let function_type = args.function_type;
    match args.command {
        None => {
            let ctx =
                crate::project_context::resolve_project_command_context_with_auth_mode(&base, true)
                    .await?;
            list::run(&ctx, base.json, function_type).await
        }
        Some(FunctionsCommands::List(la)) => {
            let ctx =
                crate::project_context::resolve_project_command_context_with_auth_mode(&base, true)
                    .await?;
            list::run(&ctx, base.json, la.function_type.or(function_type)).await
        }

        Some(FunctionsCommands::Push(push_args)) => push::run(base, push_args).await,
        Some(FunctionsCommands::Pull(pull_args)) => pull::run(base, pull_args).await,
        Some(FunctionsCommands::View(v)) => {
            let ft = v.function_type.or(function_type);
            match v.inner.selector()? {
                ViewSelector::Id(id) => {
                    let auth_ctx = resolve_auth_context(&base).await?;
                    view::run_by_id(&auth_ctx, id, v.inner.options(&base), ft).await
                }
                ViewSelector::Slug(slug) => {
                    let ctx = resolve_context(&base).await?;
                    view::run(&ctx, slug, v.inner.options(&base), ft).await
                }
            }
        }
        command => {
            let ctx = resolve_context(&base).await?;
            match command {
                None => list::run(&ctx, base.json, function_type).await,
                Some(FunctionsCommands::List(la)) => {
                    list::run(&ctx, base.json, la.function_type.or(function_type)).await
                }
                Some(FunctionsCommands::Delete(d)) => {
                    delete::run(&ctx, d.slug(), d.force, d.function_type.or(function_type)).await
                }
                Some(FunctionsCommands::Invoke(i)) => {
                    invoke::run(&ctx, &i.inner, base.json, i.function_type.or(function_type)).await
                }
                Some(FunctionsCommands::Push(_))
                | Some(FunctionsCommands::Pull(_))
                | Some(FunctionsCommands::View(_)) => {
                    unreachable!("handled before context resolution")
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn view_rejects_positional_and_flag_slugs() {
        let _guard = test_lock();
        let err = parse(&["functions", "view", "test-slug", "--slug", "other-slug"]).unwrap_err();
        assert!(err.to_string().contains("cannot be used with"));
    }

    use std::sync::{Mutex, MutexGuard, OnceLock};

    use clap::{Parser, Subcommand};

    use super::*;

    #[derive(Debug, Parser)]
    struct CliHarness {
        #[command(subcommand)]
        command: Commands,
    }

    #[derive(Debug, Subcommand)]
    enum Commands {
        Functions(FunctionsArgs),
    }

    fn parse(args: &[&str]) -> anyhow::Result<FunctionsArgs> {
        let mut argv = vec!["bt"];
        argv.extend_from_slice(args);
        let parsed = CliHarness::try_parse_from(argv)?;
        match parsed.command {
            Commands::Functions(args) => Ok(args),
        }
    }

    fn test_lock() -> MutexGuard<'static, ()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    #[test]
    fn push_rejects_legacy_type_flag() {
        let _guard = test_lock();
        let err = parse(&["functions", "push", "--type", "tool"]).expect_err("should fail");
        let msg = err.to_string();
        assert!(msg.contains("--type"));
    }

    #[test]
    fn top_level_type_flag_still_parses_for_functions_namespace() {
        let _guard = test_lock();
        let parsed = parse(&["functions", "--type", "tool"]).expect("parse functions");
        assert!(matches!(
            parsed.function_type,
            Some(FunctionTypeFilter::Tool)
        ));
    }

    #[test]
    fn push_file_env_uses_delimiter() {
        let _guard = test_lock();
        unsafe {
            std::env::set_var("BRAINTRUST_FUNCTIONS_PUSH_FILES", "a.ts,b.ts");
        }
        let parsed = parse(&["functions", "push"]).expect("parse push");
        unsafe {
            std::env::remove_var("BRAINTRUST_FUNCTIONS_PUSH_FILES");
        }

        let FunctionsCommands::Push(push) = parsed.command.expect("subcommand") else {
            panic!("expected push command");
        };

        assert_eq!(
            push.file_flag,
            vec![PathBuf::from("a.ts"), PathBuf::from("b.ts")]
        );
    }

    #[test]
    fn push_boolish_flag_from_env() {
        let _guard = test_lock();
        unsafe {
            std::env::set_var("BRAINTRUST_FUNCTIONS_PUSH_TERMINATE_ON_FAILURE", "true");
        }
        let parsed = parse(&["functions", "push"]).expect("parse push");
        unsafe {
            std::env::remove_var("BRAINTRUST_FUNCTIONS_PUSH_TERMINATE_ON_FAILURE");
        }

        let FunctionsCommands::Push(push) = parsed.command.expect("subcommand") else {
            panic!("expected push command");
        };
        assert!(push.terminate_on_failure);
    }

    #[test]
    fn push_repeated_file_flags_append_in_order() {
        let _guard = test_lock();
        let parsed = parse(&[
            "functions",
            "push",
            "--file",
            "a.ts",
            "--file",
            "b.ts",
            "--file",
            "c.ts",
        ])
        .expect("parse push");

        let FunctionsCommands::Push(push) = parsed.command.expect("subcommand") else {
            panic!("expected push command");
        };
        assert_eq!(
            push.file_flag,
            vec![
                PathBuf::from("a.ts"),
                PathBuf::from("b.ts"),
                PathBuf::from("c.ts")
            ]
        );
    }

    #[test]
    fn push_language_from_env() {
        let _guard = test_lock();
        unsafe {
            std::env::set_var("BRAINTRUST_FUNCTIONS_PUSH_LANGUAGE", "python");
        }
        let parsed = parse(&["functions", "push"]).expect("parse push");
        unsafe {
            std::env::remove_var("BRAINTRUST_FUNCTIONS_PUSH_LANGUAGE");
        }

        let FunctionsCommands::Push(push) = parsed.command.expect("subcommand") else {
            panic!("expected push command");
        };
        assert_eq!(push.language, PushLanguage::Python);
    }

    #[test]
    fn push_requirements_from_env() {
        let _guard = test_lock();
        unsafe {
            std::env::set_var("BRAINTRUST_FUNCTIONS_PUSH_REQUIREMENTS", "requirements.txt");
        }
        let parsed = parse(&["functions", "push"]).expect("parse push");
        unsafe {
            std::env::remove_var("BRAINTRUST_FUNCTIONS_PUSH_REQUIREMENTS");
        }

        let FunctionsCommands::Push(push) = parsed.command.expect("subcommand") else {
            panic!("expected push command");
        };
        assert_eq!(push.requirements, Some(PathBuf::from("requirements.txt")));
    }

    #[test]
    fn push_resolves_python_platform() -> anyhow::Result<()> {
        const EXPECTED: &str = "BT_TEST_EXPECTED_PYTHON_PLATFORM";
        const PLATFORM_ENV: &str = "BRAINTRUST_FUNCTIONS_PUSH_PYTHON_PLATFORM";
        const INTERNAL_ENV: &str = "BRAINTRUST_INTERNAL_PY_BUNDLE_PLATFORM_OVERRIDE";
        if let Ok(expected) = std::env::var(EXPECTED) {
            let mut argv = vec!["functions", "push"];
            let platform_flag = std::env::var("BT_TEST_PYTHON_PLATFORM_FLAG").ok();
            if let Some(platform) = platform_flag.as_deref() {
                argv.extend(["--python-platform", platform]);
            }
            let FunctionsCommands::Push(push) = parse(&argv)?.command.expect("subcommand") else {
                panic!("expected push command");
            };
            assert_eq!(push.resolved_python_platform(), expected);
            return Ok(());
        }

        // Clap reads the environment during parsing. Give each case a clean
        // child environment without changing variables in the test process.
        for (flag, public_env, internal_env, expected) in [
            (None, None, None, "linux"),
            (
                None,
                None,
                Some("x86_64-manylinux_2_28"),
                "x86_64-manylinux_2_28",
            ),
            (
                None,
                Some("aarch64-manylinux_2_28"),
                Some("linux"),
                "aarch64-manylinux_2_28",
            ),
            (
                Some("aarch64-manylinux_2_28"),
                Some("linux"),
                Some("linux"),
                "aarch64-manylinux_2_28",
            ),
        ] {
            let mut command = std::process::Command::new(std::env::current_exe()?);
            command.args(["--exact", "functions::tests::push_resolves_python_platform"]);
            for (name, value) in [
                ("BT_TEST_PYTHON_PLATFORM_FLAG", flag),
                (PLATFORM_ENV, public_env),
                (INTERNAL_ENV, internal_env),
            ] {
                command.env_remove(name);
                if let Some(value) = value {
                    command.env(name, value);
                }
            }
            let output = command.env(EXPECTED, expected).output()?;
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{stdout}"
            );
        }
        Ok(())
    }

    #[test]
    fn push_external_packages_flag_accepts_space_separated_values() {
        let _guard = test_lock();
        let parsed = parse(&[
            "functions",
            "push",
            "--external-packages",
            "sqlite3",
            "fsevents",
            "@mapbox/node-pre-gyp",
        ])
        .expect("parse push");

        let FunctionsCommands::Push(push) = parsed.command.expect("subcommand") else {
            panic!("expected push command");
        };
        assert_eq!(
            push.external_packages,
            vec!["sqlite3", "fsevents", "@mapbox/node-pre-gyp"]
        );
    }

    #[test]
    fn push_external_packages_flag_accepts_comma_delimited_values() {
        let _guard = test_lock();
        let parsed = parse(&[
            "functions",
            "push",
            "--external-packages",
            "sqlite3,fsevents,@mapbox/node-pre-gyp",
        ])
        .expect("parse push");

        let FunctionsCommands::Push(push) = parsed.command.expect("subcommand") else {
            panic!("expected push command");
        };
        assert_eq!(
            push.external_packages,
            vec!["sqlite3", "fsevents", "@mapbox/node-pre-gyp"]
        );
    }

    #[test]
    fn pull_language_from_env() {
        let _guard = test_lock();
        unsafe {
            std::env::set_var("BRAINTRUST_FUNCTIONS_PULL_LANGUAGE", "python");
        }
        let parsed = parse(&["functions", "pull"]).expect("parse pull");
        unsafe {
            std::env::remove_var("BRAINTRUST_FUNCTIONS_PULL_LANGUAGE");
        }

        let FunctionsCommands::Pull(pull) = parsed.command.expect("subcommand") else {
            panic!("expected pull command");
        };
        assert_eq!(pull.language, FunctionsLanguage::Python);
    }

    #[test]
    fn pull_language_defaults_to_typescript() {
        let _guard = test_lock();
        unsafe {
            std::env::remove_var("BRAINTRUST_FUNCTIONS_PULL_LANGUAGE");
        }
        let parsed = parse(&["functions", "pull"]).expect("parse pull");
        let FunctionsCommands::Pull(pull) = parsed.command.expect("subcommand") else {
            panic!("expected pull command");
        };
        assert_eq!(pull.language, FunctionsLanguage::Typescript);
    }

    #[test]
    fn pull_rejects_invalid_language() {
        let _guard = test_lock();
        let err = parse(&["functions", "pull", "--language", "ruby"]).expect_err("should fail");
        assert!(err.to_string().contains("ruby"));
    }

    #[test]
    fn push_rejects_invalid_language() {
        let _guard = test_lock();
        let err =
            parse(&["functions", "push", "--language", "typescript"]).expect_err("should fail");
        assert!(err.to_string().contains("typescript"));
    }

    #[test]
    fn pull_conflicts_id_and_slug_flag() {
        let _guard = test_lock();
        let parsed =
            parse(&["functions", "pull", "--id", "f1", "--slug", "slug"]).expect("parse pull");
        let FunctionsCommands::Pull(pull) = parsed.command.expect("subcommand") else {
            panic!("expected pull");
        };
        assert_eq!(pull.id.as_deref(), Some("f1"));
        assert_eq!(pull.resolved_slugs(), vec!["slug"]);
    }

    #[test]
    fn pull_conflicts_id_and_positional_slug() {
        let _guard = test_lock();
        let parsed = parse(&["functions", "pull", "--id", "f1", "my-slug"]).expect("parse pull");
        let FunctionsCommands::Pull(pull) = parsed.command.expect("subcommand") else {
            panic!("expected pull");
        };
        assert_eq!(pull.id.as_deref(), Some("f1"));
        assert_eq!(pull.resolved_slugs(), vec!["my-slug"]);
    }

    #[test]
    fn pull_positional_slugs_parse() {
        let _guard = test_lock();
        let parsed = parse(&["functions", "pull", "slug-a", "slug-b"]).expect("parse pull");
        let FunctionsCommands::Pull(pull) = parsed.command.expect("subcommand") else {
            panic!("expected pull");
        };
        assert_eq!(pull.resolved_slugs(), vec!["slug-a", "slug-b"]);
    }

    #[test]
    fn pull_slug_flag_repeats() {
        let _guard = test_lock();
        let parsed =
            parse(&["functions", "pull", "--slug", "a", "--slug", "b"]).expect("parse pull");
        let FunctionsCommands::Pull(pull) = parsed.command.expect("subcommand") else {
            panic!("expected pull");
        };
        assert_eq!(pull.resolved_slugs(), vec!["a", "b"]);
    }

    #[test]
    fn pull_merges_positional_and_flag_slugs() {
        let _guard = test_lock();
        let parsed =
            parse(&["functions", "pull", "pos-slug", "--slug", "flag-slug"]).expect("parse pull");
        let FunctionsCommands::Pull(pull) = parsed.command.expect("subcommand") else {
            panic!("expected pull");
        };
        assert_eq!(pull.resolved_slugs(), vec!["pos-slug", "flag-slug"]);
    }

    #[test]
    fn pull_deduplicates_slugs() {
        let _guard = test_lock();
        let parsed = parse(&["functions", "pull", "same", "--slug", "same"]).expect("parse pull");
        let FunctionsCommands::Pull(pull) = parsed.command.expect("subcommand") else {
            panic!("expected pull");
        };
        assert_eq!(pull.resolved_slugs(), vec!["same"]);
    }

    #[test]
    fn pull_slug_env_uses_delimiter() {
        let _guard = test_lock();
        unsafe {
            std::env::set_var("BRAINTRUST_FUNCTIONS_PULL_SLUG", "a,b,c");
        }
        let parsed = parse(&["functions", "pull"]).expect("parse pull");
        unsafe {
            std::env::remove_var("BRAINTRUST_FUNCTIONS_PULL_SLUG");
        }

        let FunctionsCommands::Pull(pull) = parsed.command.expect("subcommand") else {
            panic!("expected pull command");
        };
        assert_eq!(pull.slug_flag, vec!["a", "b", "c"]);
    }

    #[test]
    fn view_accepts_environment_selector() {
        let _guard = test_lock();
        let parsed = parse(&[
            "functions",
            "view",
            "test-function",
            "--environment",
            "production",
        ])
        .expect("parse view");
        let FunctionsCommands::View(view) = parsed.command.expect("subcommand") else {
            panic!("expected view command");
        };
        assert_eq!(view.inner.environment.as_deref(), Some("production"));
    }

    #[test]
    fn view_rejects_version_with_environment() {
        let _guard = test_lock();
        let err = parse(&[
            "functions",
            "view",
            "test-function",
            "--version",
            "1234",
            "--environment",
            "production",
        ])
        .expect_err("selectors should conflict");
        assert!(err.to_string().contains("cannot be used with"));
    }

    #[test]
    fn view_accepts_id_selector() {
        let _guard = test_lock();
        let parsed = parse(&["functions", "view", "--id", "f1"]).expect("parse view");
        let FunctionsCommands::View(view) = parsed.command.expect("subcommand") else {
            panic!("expected view command");
        };
        match view.inner.selector().expect("view selector") {
            ViewSelector::Id(id) => assert_eq!(id, "f1"),
            ViewSelector::Slug(_) => panic!("expected id selector"),
        }
    }

    #[test]
    fn view_auto_detects_positional_function_id() {
        let _guard = test_lock();
        for value in ["fn_123", "func_123", "00000000-0000-4000-8000-000000000003"] {
            let parsed = parse(&["functions", "view", value]).expect("parse view");
            let FunctionsCommands::View(view) = parsed.command.expect("subcommand") else {
                panic!("expected view command");
            };
            match view.inner.selector().expect("view selector") {
                ViewSelector::Id(id) => assert_eq!(id, value),
                ViewSelector::Slug(_) => panic!("expected id selector for {value}"),
            }
        }
    }

    #[test]
    fn view_slug_flag_forces_slug_even_when_value_looks_like_id() {
        let _guard = test_lock();
        let parsed = parse(&["functions", "view", "--slug", "fn_123"]).expect("parse view");
        let FunctionsCommands::View(view) = parsed.command.expect("subcommand") else {
            panic!("expected view command");
        };
        match view.inner.selector().expect("view selector") {
            ViewSelector::Slug(Some(slug)) => assert_eq!(slug, "fn_123"),
            other => panic!("expected slug selector, got {other:?}"),
        }
    }

    #[test]
    fn view_rejects_id_and_slug_together() {
        let _guard = test_lock();
        let parsed = parse(&["functions", "view", "--id", "f1", "slug"]).expect("parse view");
        let FunctionsCommands::View(view) = parsed.command.expect("subcommand") else {
            panic!("expected view command");
        };
        let err = view.inner.selector().expect_err("id and slug conflict");
        assert!(err.to_string().contains("either --id or a slug"));
    }

    #[test]
    fn prompt_classifier_web_path_uses_scorers_page() {
        let function = Function {
            id: "fn_test_classifier".to_string(),
            name: "Test classifier".to_string(),
            slug: "test-classifier".to_string(),
            project_id: "test-project".to_string(),
            description: None,
            function_type: Some("classifier".to_string()),
            prompt_data: Some(serde_json::json!({"parser": {"choice": ["a", "b"]}})),
            function_data: Some(serde_json::json!({"type": "prompt"})),
            tags: None,
            function_schema: None,
            metadata: None,
            created: None,
            _xact_id: None,
        };

        assert_eq!(build_web_path(&function), "scorers/fn_test_classifier");
    }

    #[test]
    fn function_selection_label_includes_slug_when_name_differs() {
        let function = Function {
            id: "id".to_string(),
            name: "Display name".to_string(),
            slug: "display-name".to_string(),
            project_id: "project".to_string(),
            description: None,
            function_type: Some("classifier".to_string()),
            prompt_data: None,
            function_data: None,
            tags: None,
            function_schema: None,
            metadata: None,
            created: None,
            _xact_id: None,
        };

        assert_eq!(
            function_selection_label(&function, None),
            "Display name [slug: display-name] (classifier)"
        );
        assert_eq!(
            function_selection_label(&function, Some(FunctionTypeFilter::Classifier)),
            "Display name [slug: display-name]"
        );
    }

    #[test]
    fn function_selection_label_avoids_duplicate_slug_when_equal_to_name() {
        let function = Function {
            id: "id".to_string(),
            name: "same".to_string(),
            slug: "same".to_string(),
            project_id: "project".to_string(),
            description: None,
            function_type: Some("tool".to_string()),
            prompt_data: None,
            function_data: None,
            tags: None,
            function_schema: None,
            metadata: None,
            created: None,
            _xact_id: None,
        };

        assert_eq!(function_selection_label(&function, None), "same (tool)");
        assert_eq!(
            function_selection_label(&function, Some(FunctionTypeFilter::Tool)),
            "same"
        );
    }

    #[derive(Debug, Parser)]
    struct FunctionArgsHarness {
        #[command(flatten)]
        args: FunctionArgs,
    }

    #[derive(Debug, Parser)]
    struct FunctionsArgsHarness {
        #[command(flatten)]
        args: FunctionsArgs,
    }

    fn function_command_is_read_only(command: Option<&FunctionCommands>) -> bool {
        matches!(
            command,
            None | Some(FunctionCommands::List) | Some(FunctionCommands::View(_))
        )
    }

    fn functions_command_is_read_only(command: Option<&FunctionsCommands>) -> bool {
        matches!(
            command,
            None | Some(FunctionsCommands::List(_)) | Some(FunctionsCommands::View(_))
        )
    }

    #[test]
    fn typed_function_commands_map_to_expected_auth_mode() {
        let _guard = test_lock();
        let parsed = FunctionArgsHarness::try_parse_from(["bt-tools"]).expect("parse");
        assert!(function_command_is_read_only(parsed.args.command.as_ref()));

        let parsed = FunctionArgsHarness::try_parse_from(["bt-tools", "list"]).expect("parse");
        assert!(function_command_is_read_only(parsed.args.command.as_ref()));

        let parsed = FunctionArgsHarness::try_parse_from(["bt-tools", "view", "--slug", "my-tool"])
            .expect("parse");
        assert!(function_command_is_read_only(parsed.args.command.as_ref()));

        let parsed = FunctionArgsHarness::try_parse_from([
            "bt-tools", "delete", "--slug", "my-tool", "--force",
        ])
        .expect("parse");
        assert!(!function_command_is_read_only(parsed.args.command.as_ref()));

        let parsed =
            FunctionArgsHarness::try_parse_from(["bt-tools", "invoke", "--slug", "my-tool"])
                .expect("parse");
        assert!(!function_command_is_read_only(parsed.args.command.as_ref()));
    }

    #[test]
    fn functions_commands_map_to_expected_auth_mode() {
        let _guard = test_lock();
        let parsed = FunctionsArgsHarness::try_parse_from(["bt-functions"]).expect("parse");
        assert!(functions_command_is_read_only(parsed.args.command.as_ref()));

        let parsed = FunctionsArgsHarness::try_parse_from(["bt-functions", "list"]).expect("parse");
        assert!(functions_command_is_read_only(parsed.args.command.as_ref()));

        let parsed =
            FunctionsArgsHarness::try_parse_from(["bt-functions", "view", "--slug", "my-fn"])
                .expect("parse");
        assert!(functions_command_is_read_only(parsed.args.command.as_ref()));

        let parsed = FunctionsArgsHarness::try_parse_from([
            "bt-functions",
            "delete",
            "--slug",
            "my-fn",
            "--force",
        ])
        .expect("parse");
        assert!(!functions_command_is_read_only(
            parsed.args.command.as_ref()
        ));

        let parsed =
            FunctionsArgsHarness::try_parse_from(["bt-functions", "invoke", "--slug", "my-fn"])
                .expect("parse");
        assert!(!functions_command_is_read_only(
            parsed.args.command.as_ref()
        ));
    }
}

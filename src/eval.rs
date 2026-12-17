use std::collections::{BTreeSet, HashMap, VecDeque};
use std::ffi::{OsStr, OsString};
use std::io::IsTerminal;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use actix_web::dev::Service;
use actix_web::http::header::{
    HeaderName, HeaderValue, ACCESS_CONTROL_ALLOW_CREDENTIALS, ACCESS_CONTROL_ALLOW_HEADERS,
    ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN, ACCESS_CONTROL_EXPOSE_HEADERS,
    ACCESS_CONTROL_MAX_AGE, AUTHORIZATION, CACHE_CONTROL, CONNECTION, CONTENT_TYPE, ORIGIN, VARY,
};
use actix_web::{guard, web, App, HttpMessage, HttpRequest, HttpResponse, HttpServer};
use anyhow::{Context, Result};
use braintrust_sdk_rust::api::backend::BackendConnection;
use clap::{Args, ValueEnum};
use crossterm::style::Stylize;
use futures_util::stream;
use indicatif::{MultiProgress, ProgressBar, ProgressDrawTarget, ProgressStyle};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::mpsc;

use crate::args::BaseArgs;
use crate::auth::{resolve_auth, resolved_runner_env};
use crate::go_runner;
use crate::js_runner;
use crate::python_runner;
use crate::runner_sse;
use crate::ui::{
    animations_enabled, box_with_title, is_quiet, render_experiment_summary_table,
    summary_metric_unit, SummaryExperimentColumn, SummaryMetricCell, SummaryMetricKind,
    SummaryMetricRow, SummaryTableOptions,
};

const DEFAULT_DEV_MAX_BODY_BYTES: usize = 4 * 1024 * 1024;
const DEV_REQUEST_FILE_ENV: &str = "BT_EVAL_DEV_REQUEST_FILE";
const LEGACY_DEV_REQUEST_JSON_ENV: &str = "BT_EVAL_DEV_REQUEST_JSON";

const MAX_NAME_LENGTH: usize = 40;
const WATCH_POLL_INTERVAL: Duration = Duration::from_millis(500);
const MAIN_ORIGIN: &str = "https://www.braintrust.dev";
const BRAINTRUSTDATA_ORIGIN: &str = "https://www.braintrustdata.com";
const CORS_METHODS: &str = "GET, PATCH, POST, PUT, DELETE, OPTIONS";
const CORS_ALLOWED_HEADERS: &str = "Content-Type, X-Amz-Date, Authorization, X-Api-Key, X-Amz-Security-Token, x-bt-auth-token, x-bt-parent, x-bt-org-name, x-bt-project-id, x-bt-stream-fmt, x-bt-use-cache, x-bt-use-gateway, x-stainless-os, x-stainless-lang, x-stainless-package-version, x-stainless-runtime, x-stainless-runtime-version, x-stainless-arch";
const CORS_EXPOSED_HEADERS: &str =
    "x-bt-cursor, x-bt-found-existing-experiment, x-bt-span-id, x-bt-span-export, x-bt-request-id";
const HEADER_BT_AUTH_TOKEN: &str = "x-bt-auth-token";
const HEADER_BT_ORG_NAME: &str = "x-bt-org-name";
const HEADER_CORS_REQ_PRIVATE_NETWORK: &str = "access-control-request-private-network";
const HEADER_CORS_ALLOW_PRIVATE_NETWORK: &str = "access-control-allow-private-network";
const EVAL_NODE_MAX_OLD_SPACE_SIZE_MB: usize = 8192;
const MAX_DEFERRED_EVAL_ERRORS: usize = 8;
const DEFAULT_EVAL_SAMPLE_SEED: u64 = 0;
const EVAL_SPINNER_TICK_STRINGS: &[&str] = &["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏", " "];
// UI-only smoothing knobs for adaptive totals.
// We intentionally smooth in the CLI renderer (not the runner protocol) so
// non-CLI consumers still receive truthful progress events.
// `EVAL_TOTAL_SMOOTH_INTERVAL` roughly matches perceptible terminal updates.
// `EVAL_TOTAL_SMOOTH_DELTA_DIVISOR` + `EVAL_TOTAL_SMOOTH_MIN_STEP` avoid redrawing
// for tiny len changes while still applying meaningful jumps immediately.
const EVAL_TOTAL_SMOOTH_INTERVAL: Duration = Duration::from_millis(100);
const EVAL_TOTAL_SMOOTH_DELTA_DIVISOR: u64 = 50;
const EVAL_TOTAL_SMOOTH_MIN_STEP: u64 = 2;
const EVAL_MIN_DETERMINATE_TOTAL: u64 = 2;
const DEV_RUNNER_STDERR_EXCERPT_MAX_BYTES: usize = 8 * 1024;
const HEADER_BT_REQUEST_ID: &str = "x-bt-request-id";

fn parse_positive_usize(value: &str) -> std::result::Result<usize, String> {
    let parsed = value
        .parse::<usize>()
        .map_err(|_| format!("invalid positive integer '{value}'"))?;
    if parsed == 0 {
        return Err("value must be greater than 0".to_string());
    }
    Ok(parsed)
}
struct EvalRunOutput {
    status: ExitStatus,
    dependencies: Vec<PathBuf>,
}

struct EvalRunnerProcess {
    child: tokio::process::Child,
    rx: mpsc::UnboundedReceiver<EvalEvent>,
    sse_task: tokio::task::JoinHandle<()>,
    sse_connected: Arc<AtomicBool>,
    _sse_guard: runner_sse::SseListenerGuard,
}

struct EvalProcessOutput {
    status: ExitStatus,
    dependency_files: Vec<String>,
    error_messages: Vec<String>,
    stderr_lines: Vec<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RetryPolicy {
    Allow,
    Disallow,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum JsMode {
    Auto,
    ForceEsm,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConsolePolicy {
    Forward,
    BufferStderr,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RunnerKind {
    Tsx,
    ViteNode,
    Deno,
    Bun,
    Other,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EvalRequest {
    name: String,
    #[serde(default)]
    parameters: Option<Value>,
    data: Value,
    #[serde(default)]
    scores: Option<Vec<EvalScore>>,
    #[serde(default)]
    experiment_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    metadata: Option<serde_json::Map<String, Value>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tags: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    repo_info: Option<serde_json::Map<String, Value>>,
    #[serde(default)]
    project_id: Option<String>,
    #[serde(default)]
    trial_count: Option<u32>,
    #[serde(default)]
    parent: Option<Value>,
    #[serde(default)]
    stream: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct EvalScore {
    name: String,
    function_id: Value,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum DatasetIdField {
    String(String),
    Other(Value),
}

#[derive(Debug, Clone, Deserialize)]
struct DatasetEvalDataInput {
    #[serde(default)]
    dataset_id: Option<DatasetIdField>,
    #[serde(default)]
    _internal_btql: Option<Value>,
}

#[derive(Debug, Clone, Serialize)]
struct ResolvedDatasetEvalData {
    project_id: String,
    dataset_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    _internal_btql: Option<Value>,
}

#[derive(Clone)]
struct DevServerState {
    base: BaseArgs,
    language_override: Option<EvalLanguage>,
    runner_override: Option<String>,
    files: Vec<String>,
    no_send_logs: bool,
    options: EvalRunOptions,
    host: String,
    port: u16,
    max_body_bytes: usize,
    allowed_org_name: Option<String>,
    allowed_origins: Vec<String>,
    app_url: String,
    api_connection: BackendConnection,
}

#[derive(Debug)]
struct DevAuthContext {
    token: String,
    org_name: String,
    api_url: Option<String>,
}

#[derive(Clone)]
struct DevRequestId(String);

#[derive(Clone)]
struct DevEvalName(String);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct RunnerFilter {
    path: Vec<String>,
    pattern: String,
}

// vite-node's CLI has a unique lifecycle: it `await runner.executeFile(file)`
// and then immediately `await server.close()`. `executeFile` resolves the
// moment vite-node's async wrapper around the entry body resolves — which is
// immediately if the body uses fire-and-forget. Any in-flight dynamic imports
// inside `main()` then race against `server.close()` and throw
// ERR_CLOSED_SERVER. Every other supported runner (tsx, bun, deno, ts-node,
// plain Node) has Node-style event-loop semantics where fire-and-forget at the
// top level is the natural pattern.
//
// So bt ships two entry shapes:
//
//   eval-runner.ts       — default. Standalone: the full `eval-runner-impl.ts`
//                          body plus a fire-and-forget `main().catch(...)`
//                          appended. Generated at materialization time so the
//                          impl source stays the single point of truth.
//   eval-runner-vite-node.mts
//                        — vite-node only. Two-line wrapper that imports
//                          `main` from a sibling `eval-runner-impl.ts` and
//                          awaits it via top-level await, keeping vite-node's
//                          wrapper pending until the work is done.
//
// The default `.ts` is standalone (no import) because a shared impl file would
// force a cross-runner import-extension conflict: Deno requires explicit `.ts`
// extensions in import paths, while ts-node 10.x rejects them by default
// (TS5097 unless `allowImportingTsExtensions`). With the impl appended inline
// for non-vite-node runners, the import only exists in the vite-node `.mts`,
// where we control the loader.
const JS_RUNNER_DEFAULT_FILE: &str = "eval-runner.ts";
const JS_RUNNER_VITE_NODE_FILE: &str = "eval-runner-vite-node.mts";
const JS_RUNNER_IMPL_FILE: &str = "eval-runner-impl.ts";
const PY_RUNNER_FILE: &str = "eval-runner.py";
const JS_RUNNER_VITE_NODE_SOURCE: &str = include_str!("../scripts/eval-runner-vite-node.mts");
const JS_RUNNER_IMPL_SOURCE: &str = include_str!("../scripts/eval-runner-impl.ts");
const PY_RUNNER_SOURCE: &str = include_str!("../scripts/eval-runner.py");
// Appended to the impl source to produce the standalone default `.ts` entry.
// `main` is `export async function main()` in the impl, but it's still callable
// from within the same file via the local binding.
const JS_RUNNER_FIRE_AND_FORGET_ENTRY: &str =
    "\nmain().catch((err) => {\n  console.error(err);\n  process.exit(1);\n});\n";
const PYTHON_INTERPRETER_ENV_OVERRIDES: &[&str] =
    &["BRAINTRUST_EVAL_PYTHON_RUNNER", "BRAINTRUST_EVAL_PYTHON"];
const GO_TOOLCHAIN_ENV_OVERRIDES: &[&str] = &["BRAINTRUST_EVAL_GO_BIN", "BRAINTRUST_EVAL_GO"];

#[derive(Debug, Copy, Clone, Eq, PartialEq, ValueEnum)]
pub enum EvalLanguage {
    #[value(alias = "js")]
    JavaScript,
    #[value(alias = "py")]
    Python,
    #[value(alias = "golang")]
    Go,
}

#[derive(Debug, Clone, Args)]
#[command(after_help = "\
Examples:
  bt eval my.eval.ts
  bt eval --no-send-logs --runner tsx my.eval.ts
  bt eval --language python my_eval.py
  bt eval ./cmd/evals
  bt eval --runner ./bin/evals
")]
pub struct EvalArgs {
    /// Eval files, directories, or glob patterns to execute (e.g. foo.eval.ts, tests/, "**/*.eval.ts").
    /// Defaults to the current directory.
    #[arg(value_name = "FILE")]
    pub files: Vec<String>,

    /// Eval runner binary (e.g. tsx, bun, ts-node, deno, python, or a prebuilt Go eval binary). Defaults to tsx for JS files.
    #[arg(
        long,
        short = 'r',
        env = "BRAINTRUST_EVAL_RUNNER",
        value_name = "RUNNER"
    )]
    pub runner: Option<String>,

    /// Force eval language instead of inferring from file extensions.
    #[arg(
        long,
        short = 'l',
        env = "BRAINTRUST_EVAL_LANGUAGE",
        value_enum,
        value_name = "LANGUAGE"
    )]
    pub language: Option<EvalLanguage>,

    /// Run evals locally (do not send logs to Braintrust).
    #[arg(
        long,
        alias = "no-send-logs",
        env = "BRAINTRUST_EVAL_LOCAL",
        value_parser = clap::builder::BoolishValueParser::new()
    )]
    pub no_send_logs: bool,

    /// Output one JSON summary per evaluator.
    #[arg(
        long,
        env = "BRAINTRUST_EVAL_JSONL",
        value_parser = clap::builder::BoolishValueParser::new(),
        default_value_t = false
    )]
    pub jsonl: bool,

    /// Stop after the first failing evaluator.
    #[arg(
        long,
        env = "BRAINTRUST_EVAL_TERMINATE_ON_FAILURE",
        value_parser = clap::builder::BoolishValueParser::new(),
        default_value_t = false
    )]
    pub terminate_on_failure: bool,

    /// Maximum number of evaluators to run concurrently.
    #[arg(
        long,
        env = "BRAINTRUST_EVAL_MAX_CONCURRENCY",
        value_name = "COUNT",
        value_parser = parse_positive_usize,
        conflicts_with = "dev"
    )]
    pub max_concurrency: Option<usize>,

    /// Number of worker threads for Python eval execution.
    #[arg(long, env = "BRAINTRUST_EVAL_NUM_WORKERS", value_name = "COUNT")]
    pub num_workers: Option<usize>,

    /// List evaluators without executing them.
    #[arg(
        long,
        env = "BRAINTRUST_EVAL_LIST",
        value_parser = clap::builder::BoolishValueParser::new(),
        default_value_t = false
    )]
    pub list: bool,

    /// Filter expression(s) used to select which evaluators to run.
    #[arg(
        long,
        env = "BRAINTRUST_EVAL_FILTER",
        value_name = "FILTER",
        value_delimiter = ','
    )]
    pub filter: Vec<String>,

    /// Run only the first N dataset records. Marks the run as non-final.
    #[arg(
        long,
        env = "BRAINTRUST_EVAL_FIRST",
        value_name = "N",
        value_parser = parse_positive_usize,
        conflicts_with = "sample"
    )]
    pub first: Option<usize>,

    /// Run a deterministic random sample of N dataset records. Marks the run as non-final.
    #[arg(
        long,
        env = "BRAINTRUST_EVAL_SAMPLE",
        value_name = "N",
        value_parser = parse_positive_usize,
        conflicts_with = "first"
    )]
    pub sample: Option<usize>,

    /// Seed used with --sample.
    #[arg(
        long = "sample-seed",
        env = "BRAINTRUST_EVAL_SAMPLE_SEED",
        value_name = "SEED",
        requires = "sample"
    )]
    pub sample_seed: Option<u64>,
    /// Re-run evals when input files change.
    #[arg(
        long,
        short = 'w',
        env = "BRAINTRUST_EVAL_WATCH",
        value_parser = clap::builder::BoolishValueParser::new(),
        default_value_t = false
    )]
    pub watch: bool,

    /// Override one or more evaluator parameters for this run.
    /// Accepts key=value pairs where the value is JSON (e.g. --param model='"gpt-4o"' --param enabled=true),
    /// or a single JSON object (e.g. --param '{"model":"gpt-4o"}').
    /// Repeat the flag to set multiple parameters.
    #[arg(
        long,
        value_name = "KEY=JSON_VALUE | JSON_OBJECT",
        allow_hyphen_values = true
    )]
    pub param: Vec<String>,

    /// Run the selected eval once per combination of matrix values.
    /// Two value formats are supported:
    ///   key=v1,v2,v3          comma-separated (each value parsed as JSON, falling back to string)
    ///   key=[JSON_ARRAY]      JSON array, e.g. --matrix-param model='["gpt-4","hello, world"]'
    ///                         Use the JSON array form when values must contain commas.
    /// Repeat the flag to sweep multiple keys; the Cartesian product of all values is run.
    /// Requires exactly one eval after filters; multiple evals error out.
    #[arg(
        long = "matrix-param",
        value_name = "KEY=V1,V2,... | KEY=[JSON_ARRAY]",
        allow_hyphen_values = true
    )]
    pub matrix_param: Vec<String>,

    /// Arguments forwarded to the eval file via process.argv (everything after `--`).
    /// Example: bt eval foo.eval.ts -- --description "Prod" --shard=1/4
    #[arg(last = true, value_name = "ARG")]
    pub extra_args: Vec<String>,

    /// Disable automatic instrumentation of supported JavaScript LLM SDKs.
    #[arg(
        long,
        env = "BRAINTRUST_EVAL_NO_AUTO_INSTRUMENTATION",
        value_parser = clap::builder::BoolishValueParser::new(),
        default_value_t = false
    )]
    pub no_auto_instrumentation: bool,

    /// Start the eval dev web server.
    #[arg(
        long,
        env = "BRAINTRUST_EVAL_DEV",
        value_parser = clap::builder::BoolishValueParser::new(),
        default_value_t = false
    )]
    pub dev: bool,

    /// Host interface for eval dev server.
    #[arg(long, env = "BRAINTRUST_EVAL_DEV_HOST", default_value = "localhost")]
    pub dev_host: String,

    /// Port for eval dev server.
    #[arg(long, env = "BRAINTRUST_EVAL_DEV_PORT", default_value_t = 8300)]
    pub dev_port: u16,

    /// Maximum POST /eval request body size in bytes.
    #[arg(
        long,
        env = "BRAINTRUST_EVAL_DEV_MAX_BODY_BYTES",
        default_value_t = DEFAULT_DEV_MAX_BODY_BYTES,
        value_parser = parse_positive_usize,
        value_name = "BYTES"
    )]
    pub dev_max_body_bytes: usize,

    /// Restrict eval dev server access to a specific org name.
    #[arg(long, env = "BRAINTRUST_EVAL_DEV_ORG_NAME")]
    pub dev_org_name: Option<String>,

    /// Additional allowed browser origin(s) for eval dev server CORS checks.
    /// Repeat this flag or set BRAINTRUST_EVAL_DEV_ALLOWED_ORIGIN as a comma-separated list.
    #[arg(
        long = "dev-allowed-origin",
        env = "BRAINTRUST_EVAL_DEV_ALLOWED_ORIGIN",
        value_name = "ORIGIN",
        value_delimiter = ','
    )]
    pub dev_allowed_origin: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EvalSamplingMode {
    Full,
    First { count: usize },
    Sample { count: usize, seed: u64 },
}

#[derive(Debug, Clone)]
struct EvalRunOptions {
    jsonl: bool,
    terminate_on_failure: bool,
    max_concurrency: Option<usize>,
    num_workers: Option<usize>,
    list: bool,
    filter: Vec<String>,
    sampling: EvalSamplingMode,
    verbose: bool,
    extra_args: Vec<String>,
    auto_instrumentation: bool,
    params: Vec<String>,
    matrix_axes: Vec<(String, Vec<serde_json::Value>)>,
}

pub async fn run(base: BaseArgs, args: EvalArgs) -> Result<()> {
    if args.dev && args.watch {
        anyhow::bail!("--watch is not supported with --dev.");
    }
    // A prebuilt Go binary is the whole program and ignores argv, so there is
    // nothing to discover -- and discovery would demand a Go toolchain.
    let (language, files) =
        if is_prebuilt_go_runner(args.runner.as_deref(), args.language, &args.files) {
            (Some(EvalLanguage::Go), Vec::new())
        } else {
            let bare = args.files.is_empty();
            let inputs: Vec<String> = if bare {
                vec![".".to_string()]
            } else {
                args.files.clone()
            };
            let files = expand_eval_file_globs_for_language(&inputs, args.language, bare)?;
            validate_eval_input_files(&files)?;
            (args.language, files)
        };

    let sampling = if let Some(first) = args.first {
        EvalSamplingMode::First { count: first }
    } else if let Some(sample) = args.sample {
        EvalSamplingMode::Sample {
            count: sample,
            seed: args.sample_seed.unwrap_or(DEFAULT_EVAL_SAMPLE_SEED),
        }
    } else {
        EvalSamplingMode::Full
    };

    let matrix_axes = if args.matrix_param.is_empty() {
        Vec::new()
    } else {
        if args.watch || args.dev || args.list {
            anyhow::bail!("--matrix-param cannot be combined with --watch, --dev, or --list");
        }
        parse_matrix_params(&args.matrix_param)?
    };

    let options = EvalRunOptions {
        jsonl: args.jsonl,
        terminate_on_failure: args.terminate_on_failure,
        max_concurrency: args.max_concurrency,
        num_workers: args.num_workers,
        list: args.list,
        filter: args.filter,
        verbose: base.verbose,
        sampling,
        extra_args: args.extra_args,
        auto_instrumentation: !args.no_auto_instrumentation,
        params: args.param,
        matrix_axes,
    };

    if args.dev {
        let language = detect_eval_language(&files, language)?;
        let app_url = resolve_auth(&base)
            .await
            .context("failed to resolve eval dev server authentication")?
            .app_url
            .unwrap_or_else(|| "https://www.braintrust.dev".to_string());
        let state = DevServerState {
            base: base.clone(),
            language_override: Some(language),
            runner_override: args.runner.clone(),
            files,
            no_send_logs: args.no_send_logs,
            options,
            host: args.dev_host.clone(),
            port: args.dev_port,
            max_body_bytes: args.dev_max_body_bytes,
            allowed_org_name: args.dev_org_name.clone(),
            allowed_origins: collect_allowed_dev_origins(&args.dev_allowed_origin, &app_url),
            app_url,
            api_connection: BackendConnection::new(
                crate::http::DEFAULT_HTTP_TIMEOUT,
                crate::http::BT_USER_AGENT,
            )
            .context("failed to create dev server HTTP client")?,
        };
        return run_dev_server(state).await;
    }

    if args.watch {
        run_eval_files_watch(
            &base,
            language,
            args.runner.as_deref(),
            &files,
            args.no_send_logs,
            &options,
        )
        .await
    } else {
        let output = run_eval_files_once(
            &base,
            language,
            args.runner.as_deref(),
            &files,
            args.no_send_logs,
            &options,
            false,
        )
        .await?;
        if !output.status.success() {
            anyhow::bail!("eval runner exited with status {}", output.status);
        }
        Ok(())
    }
}

async fn run_eval_files_watch(
    base: &BaseArgs,
    language_override: Option<EvalLanguage>,
    runner_override: Option<&str>,
    files: &[String],
    no_send_logs: bool,
    options: &EvalRunOptions,
) -> Result<()> {
    let mut input_watch_paths = resolve_watch_paths(files)?;
    if let Some(runner) = runner_override {
        if build_eval_plan(files, language_override, runner_override)?.language == EvalLanguage::Go
        {
            let binary = go_prebuilt_runner_watch_paths(runner)?;
            input_watch_paths = merge_watch_paths(&input_watch_paths, &binary);
        }
    }
    let mut active_watch_paths = input_watch_paths.clone();
    let mut watch_state = snapshot_watch_state(&active_watch_paths)?;

    eprintln!(
        "Watch mode enabled for {} path(s). Press Ctrl-C to stop.",
        active_watch_paths.len()
    );

    loop {
        match run_eval_files_once(
            base,
            language_override,
            runner_override,
            files,
            no_send_logs,
            options,
            true,
        )
        .await
        {
            Ok(output) => {
                let merged_paths = merge_watch_paths(&input_watch_paths, &output.dependencies);
                update_watch_targets(&mut active_watch_paths, &mut watch_state, merged_paths)?;
                if output.status.success() {
                    eprintln!(
                        "Eval run completed. Watching {} path(s). Waiting for changes...",
                        active_watch_paths.len()
                    );
                } else {
                    eprintln!(
                        "Eval run failed: eval runner exited with status {}",
                        output.status
                    );
                    eprintln!(
                        "Watching {} path(s). Waiting for changes...",
                        active_watch_paths.len()
                    );
                }
            }
            Err(err) => {
                eprintln!("Eval run failed: {err:#}");
                eprintln!("Waiting for changes...");
            }
        }

        let changed = wait_for_watch_changes(&active_watch_paths, &mut watch_state).await?;
        eprintln!(
            "Detected changes in {}. Re-running evals.\n",
            format_watch_paths(&changed)
        );
    }
}

struct EvalPlan<'a> {
    language: EvalLanguage,
    files: &'a [String],
    runner_override: Option<&'a str>,
    show_js_hint: bool,
    retry_policy: RetryPolicy,
}

struct EvalAttemptOutput {
    status: ExitStatus,
    dependency_files: Vec<String>,
    error_messages: Vec<String>,
    stderr_lines: Vec<String>,
    runner_kind: RunnerKind,
}

fn build_eval_plan<'a>(
    files: &'a [String],
    language_override: Option<EvalLanguage>,
    runner_override: Option<&'a str>,
) -> Result<EvalPlan<'a>> {
    let language = detect_eval_language(files, language_override)?;
    let show_js_hint = language == EvalLanguage::JavaScript && runner_override.is_none();
    let has_ts_files = language == EvalLanguage::JavaScript && has_ts_eval_files(files);
    let retry_policy = if show_js_hint && has_ts_files {
        RetryPolicy::Allow
    } else {
        RetryPolicy::Disallow
    };

    Ok(EvalPlan {
        language,
        files,
        runner_override,
        show_js_hint,
        retry_policy,
    })
}

async fn run_eval_files_once(
    base: &BaseArgs,
    language_override: Option<EvalLanguage>,
    runner_override: Option<&str>,
    files: &[String],
    no_send_logs: bool,
    options: &EvalRunOptions,
    collect_dependencies: bool,
) -> Result<EvalRunOutput> {
    let plan = build_eval_plan(files, language_override, runner_override)?;
    let console_policy = match plan.retry_policy {
        RetryPolicy::Allow => ConsolePolicy::BufferStderr,
        RetryPolicy::Disallow => ConsolePolicy::Forward,
    };

    let mut output = run_eval_attempt(
        base,
        &plan,
        no_send_logs,
        options,
        &[],
        JsMode::Auto,
        console_policy,
    )
    .await?;

    if !output.status.success() && should_retry_esm(&plan, &output) {
        let first_attempt_stderr = std::mem::take(&mut output.stderr_lines);
        eprintln!("Eval failed with ESM/CJS interop error. Retrying in ESM mode...");
        output = run_eval_attempt(
            base,
            &plan,
            no_send_logs,
            options,
            &[],
            JsMode::ForceEsm,
            ConsolePolicy::Forward,
        )
        .await?;

        if !output.status.success() {
            eprintln!("\nFirst attempt (CJS mode) error:");
            report_buffered_stderr(&first_attempt_stderr, options.verbose);
        }
    } else if matches!(plan.retry_policy, RetryPolicy::Allow) {
        report_buffered_stderr(&output.stderr_lines, options.verbose);
    }

    if !output.status.success() && plan.show_js_hint && should_retry_esm(&plan, &output) {
        eprintln!("Hint: If this eval uses ESM features (like top-level await), try `--runner vite-node`.");
    }

    if let Some(message) = missing_vite_node_retry_message(&output) {
        anyhow::bail!(message);
    }

    let dependencies = if collect_dependencies {
        let mut dependencies =
            normalize_watch_paths(output.dependency_files.into_iter().map(PathBuf::from))?;
        match plan.language {
            EvalLanguage::JavaScript => {
                let static_dependencies = collect_js_static_dependencies(files)?;
                dependencies = merge_watch_paths(&dependencies, &static_dependencies);
            }
            EvalLanguage::Go => {
                let static_dependencies = match plan.runner_override {
                    Some(runner) => go_prebuilt_runner_watch_paths(runner)?,
                    None => collect_go_static_dependencies(files)?,
                };
                dependencies = merge_watch_paths(&dependencies, &static_dependencies);
            }
            // Python runners report their own dependencies over SSE.
            EvalLanguage::Python => {}
        }
        dependencies
    } else {
        Vec::new()
    };

    Ok(EvalRunOutput {
        status: output.status,
        dependencies,
    })
}

async fn run_eval_attempt(
    base: &BaseArgs,
    plan: &EvalPlan<'_>,
    no_send_logs: bool,
    options: &EvalRunOptions,
    extra_env: &[(&str, OsString)],
    js_mode: JsMode,
    console_policy: ConsolePolicy,
) -> Result<EvalAttemptOutput> {
    let spawned = spawn_eval_runner(
        base,
        plan.language,
        plan.runner_override,
        plan.files,
        no_send_logs,
        options,
        extra_env,
        js_mode,
    )
    .await?;
    let mut ui = EvalUi::new(
        options.jsonl,
        options.list,
        options.verbose,
        base.profile.clone(),
    );
    let output =
        drive_eval_runner(spawned.process, console_policy, |event| ui.handle(event)).await?;
    ui.finish();

    Ok(EvalAttemptOutput {
        status: output.status,
        dependency_files: output.dependency_files,
        error_messages: output.error_messages,
        stderr_lines: output.stderr_lines,
        runner_kind: spawned.runner_kind,
    })
}

struct EvalSpawned {
    process: EvalRunnerProcess,
    runner_kind: RunnerKind,
}

#[allow(clippy::too_many_arguments)]
async fn spawn_eval_runner(
    base: &BaseArgs,
    language: EvalLanguage,
    runner_override: Option<&str>,
    files: &[String],
    no_send_logs: bool,
    options: &EvalRunOptions,
    extra_env: &[(&str, OsString)],
    js_mode: JsMode,
) -> Result<EvalSpawned> {
    if language != EvalLanguage::Python && options.num_workers.is_some() {
        anyhow::bail!("--num-workers is only supported for Python evals.");
    }
    // The JS/Python runner scripts are materialized lazily, inside the language
    // arms below: Go needs neither, and --dev spawns per HTTP request.
    let force_esm = matches!(js_mode, JsMode::ForceEsm);

    let (listener, sse_guard) = runner_sse::bind_sse_listener("bt-eval")?;
    let (tx, rx) = mpsc::unbounded_channel();
    let sse_connected = Arc::new(AtomicBool::new(false));

    let tx_sse = tx.clone();
    let sse_connected_for_task = Arc::clone(&sse_connected);
    let sse_task = tokio::spawn(async move {
        if let Err(err) = runner_sse::accept_and_read_sse_stream(
            listener,
            || {
                sse_connected_for_task.store(true, Ordering::Relaxed);
            },
            |event, data| {
                handle_sse_event(event, data, &tx_sse);
            },
        )
        .await
        {
            let _ = tx_sse.send(EvalEvent::Error {
                message: format!("SSE stream error: {err}"),
                stack: None,
                status: None,
            });
        }
    });

    let (mut cmd, runner_kind) = match language {
        EvalLanguage::Python => {
            let (_, py_runner) = prepare_eval_runners()?;
            (
                build_python_command(runner_override, &py_runner, files)?,
                RunnerKind::Other,
            )
        }
        EvalLanguage::JavaScript => {
            let (js_runner, _) = prepare_eval_runners()?;
            if force_esm {
                (
                    build_vite_node_fallback_command(&js_runner, files)?,
                    RunnerKind::ViteNode,
                )
            } else {
                let plan = build_js_plan(runner_override, &js_runner, files)?;
                (plan.cmd, plan.kind)
            }
        }
        // Go has no bt-supplied runner script: the user's package or prebuilt
        // binary is the runner, so nothing is materialized to disk.
        EvalLanguage::Go => (build_go_command(runner_override, files)?, RunnerKind::Other),
    };
    if language == EvalLanguage::JavaScript && should_set_node_heap_size(runner_kind) {
        set_node_heap_size_env(&mut cmd);
    }

    cmd.envs(resolved_runner_env(base).await?);
    cmd.env_remove(DEV_REQUEST_FILE_ENV);
    cmd.env_remove(LEGACY_DEV_REQUEST_JSON_ENV);
    for (key, value) in extra_env {
        cmd.env(key, value);
    }
    if no_send_logs {
        cmd.env("BT_EVAL_NO_SEND_LOGS", "1");
        cmd.env("BT_EVAL_LOCAL", "1");
    }
    if options.jsonl {
        cmd.env("BT_EVAL_JSONL", "1");
    }
    if options.terminate_on_failure {
        cmd.env("BT_EVAL_TERMINATE_ON_FAILURE", "1");
    }
    if let Some(max_concurrency) = options.max_concurrency {
        cmd.env("BT_EVAL_MAX_CONCURRENCY", max_concurrency.to_string());
    }
    if options.list {
        cmd.env("BT_EVAL_LIST", "1");
    }
    if let Some(num_workers) = options.num_workers {
        cmd.env("BT_EVAL_NUM_WORKERS", num_workers.to_string());
    }
    if !options.filter.is_empty() {
        let parsed = parse_eval_filter_expressions(&options.filter)?;
        let serialized =
            serde_json::to_string(&parsed).context("failed to serialize eval filters")?;
        cmd.env("BT_EVAL_FILTER_PARSED", serialized);
    }
    match options.sampling {
        EvalSamplingMode::Full => {}
        EvalSamplingMode::First { count } => {
            cmd.env("BT_EVAL_FIRST", count.to_string());
        }
        EvalSamplingMode::Sample { count, seed } => {
            cmd.env("BT_EVAL_SAMPLE", count.to_string());
            cmd.env("BT_EVAL_SAMPLE_SEED", seed.to_string());
        }
    }
    if language == EvalLanguage::JavaScript && force_esm {
        cmd.env("BT_EVAL_FORCE_ESM", "1");
    }
    if language == EvalLanguage::JavaScript {
        let runner_name = match runner_kind {
            RunnerKind::Tsx => "tsx",
            RunnerKind::ViteNode => "vite-node",
            RunnerKind::Deno => "deno",
            RunnerKind::Bun => "bun",
            RunnerKind::Other => "other",
        };
        cmd.env("BT_EVAL_RUNNER_KIND", runner_name);
        if !options.auto_instrumentation {
            cmd.env("BT_EVAL_NO_AUTO_INSTRUMENTATION", "1");
        }
    }
    if !options.extra_args.is_empty() {
        let serialized =
            serde_json::to_string(&options.extra_args).context("failed to serialize extra args")?;
        cmd.env("BT_EVAL_EXTRA_ARGS_JSON", serialized);
    }
    if !options.params.is_empty() {
        let parsed = parse_eval_params(&options.params)?;
        let serialized =
            serde_json::to_string(&parsed).context("failed to serialize eval params")?;
        cmd.env("BT_EVAL_PARAMS_JSON", serialized);
    }
    if !options.matrix_axes.is_empty() {
        let payload: Vec<serde_json::Value> = options
            .matrix_axes
            .iter()
            .map(|(key, values)| {
                serde_json::json!({
                    "key": key,
                    "values": values,
                })
            })
            .collect();
        let serialized =
            serde_json::to_string(&payload).context("failed to serialize matrix axes")?;
        cmd.env("BT_EVAL_MATRIX_JSON", serialized);
    }
    let (sse_env_name, sse_env_value) = sse_guard.env("BT_EVAL_SSE_SOCK", "BT_EVAL_SSE_ADDR");
    cmd.env(sse_env_name, sse_env_value);
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());

    let mut child = cmd.spawn().context("failed to start eval runner")?;

    let stdout = child.stdout.take();
    let stderr = child.stderr.take();

    if let Some(stdout) = stdout {
        let tx_stdout = tx.clone();
        tokio::spawn(async move {
            if let Err(err) = runner_sse::forward_stream(stdout, "stdout", |stream, message| {
                let _ = tx_stdout.send(EvalEvent::Console {
                    stream: stream.to_string(),
                    message,
                });
            })
            .await
            {
                eprintln!("Failed to read eval stdout: {err}");
            }
        });
    }

    if let Some(stderr) = stderr {
        let tx_stderr = tx.clone();
        tokio::spawn(async move {
            if let Err(err) = runner_sse::forward_stream(stderr, "stderr", |stream, message| {
                let _ = tx_stderr.send(EvalEvent::Console {
                    stream: stream.to_string(),
                    message,
                });
            })
            .await
            {
                eprintln!("Failed to read eval stderr: {err}");
            }
        });
    }

    drop(tx);

    Ok(EvalSpawned {
        process: EvalRunnerProcess {
            child,
            rx,
            sse_task,
            sse_connected,
            _sse_guard: sse_guard,
        },
        runner_kind,
    })
}

async fn drive_eval_runner<F>(
    process: EvalRunnerProcess,
    console_policy: ConsolePolicy,
    mut on_event: F,
) -> Result<EvalProcessOutput>
where
    F: FnMut(EvalEvent),
{
    let EvalRunnerProcess {
        mut child,
        rx,
        mut sse_task,
        sse_connected,
        _sse_guard,
    } = process;
    let mut dependency_files: Vec<String> = Vec::new();
    let mut error_messages: Vec<String> = Vec::new();
    let mut stderr_lines: Vec<String> = Vec::new();
    let wait = Box::pin(async { child.wait().await.context("eval runner process failed") });
    let status = runner_sse::drive_runner_events(
        rx,
        wait,
        &mut sse_task,
        &sse_connected,
        "eval runner process exited without a status",
        |event| match event {
            EvalEvent::Dependencies { files } => {
                dependency_files.extend(files.clone());
                on_event(EvalEvent::Dependencies { files });
            }
            EvalEvent::Error {
                message,
                stack,
                status,
            } => {
                error_messages.push(message.clone());
                if let Some(stack) = stack.as_ref() {
                    error_messages.push(stack.clone());
                }
                on_event(EvalEvent::Error {
                    message,
                    stack,
                    status,
                });
            }
            EvalEvent::Console { stream, message } => {
                if stream == "stderr"
                    && (!message.starts_with("Warning:")
                        || matches!(console_policy, ConsolePolicy::Forward))
                {
                    stderr_lines.push(message.clone());
                }
                if stream != "stderr"
                    || message.starts_with("Warning:")
                    || matches!(console_policy, ConsolePolicy::Forward)
                {
                    on_event(EvalEvent::Console { stream, message });
                }
            }
            event => on_event(event),
        },
    )
    .await?;

    Ok(EvalProcessOutput {
        status,
        dependency_files,
        error_messages,
        stderr_lines,
    })
}

fn flush_stderr(lines: &[String]) {
    for line in lines {
        eprintln!("{line}");
    }
}

fn report_buffered_stderr(lines: &[String], verbose: bool) {
    if lines.is_empty() {
        return;
    }
    if verbose {
        flush_stderr(lines);
    } else {
        eprintln!(
            "Suppressed {} stderr line(s). Re-run with `bt eval --verbose ...` to inspect details.",
            lines.len()
        );
    }
}

fn should_retry_esm(plan: &EvalPlan<'_>, output: &EvalAttemptOutput) -> bool {
    if matches!(plan.retry_policy, RetryPolicy::Disallow) {
        return false;
    }
    if output.runner_kind != RunnerKind::Tsx {
        return false;
    }
    output
        .stderr_lines
        .iter()
        .chain(&output.error_messages)
        .any(|line| is_esm_interop_error(line))
}

fn missing_vite_node_retry_message(output: &EvalAttemptOutput) -> Option<&'static str> {
    if output.runner_kind != RunnerKind::ViteNode {
        return None;
    }

    let missing_runner = output
        .stderr_lines
        .iter()
        .chain(&output.error_messages)
        .any(|line| line.contains("vite-node: command not found"));
    let exited_with_command_not_found = output.status.code() == Some(127);
    if !missing_runner && !exited_with_command_not_found {
        return None;
    }

    Some(
        "The eval could not be retried in ESM mode. The initial `tsx` load hit an ESM/CJS interop error while loading the eval (for example an ESM-only dependency), and the `vite-node` fallback exited before the eval started. This usually means `vite-node` is not installed in this workspace or available on PATH. Install `vite-node` in the eval workspace, for example `pnpm add -D vite-node`, then rerun `bt eval`.",
    )
}

fn has_ts_eval_files(files: &[String]) -> bool {
    files.iter().any(|file| {
        let ext = Path::new(file)
            .extension()
            .and_then(|ext| ext.to_str())
            .unwrap_or("");
        matches!(ext.to_ascii_lowercase().as_str(), "ts" | "tsx")
    })
}

fn is_esm_interop_error(message: &str) -> bool {
    const PATTERNS: &[&str] = &[
        "ERR_REQUIRE_ESM",
        "ERR_PACKAGE_PATH_NOT_EXPORTED",
        "No \"exports\" main defined",
        "Cannot use import statement outside a module",
        "ERR_UNKNOWN_FILE_EXTENSION",
    ];

    PATTERNS.iter().any(|pattern| message.contains(pattern))
}

fn app_origin_from_url(url: &str) -> Option<String> {
    reqwest::Url::parse(url).ok().and_then(|parsed| {
        let origin = parsed.origin();
        if origin.is_tuple() {
            Some(origin.ascii_serialization())
        } else {
            None
        }
    })
}

fn collect_allowed_dev_origins(explicit: &[String], app_url: &str) -> Vec<String> {
    let mut deduped = BTreeSet::new();
    for origin in explicit {
        let trimmed = origin.trim();
        if !trimmed.is_empty() {
            deduped.insert(trimmed.to_string());
        }
    }
    if let Some(origin) = app_origin_from_url(app_url) {
        deduped.insert(origin);
    }
    deduped.into_iter().collect()
}

fn json_error_response(status: actix_web::http::StatusCode, message: &str) -> HttpResponse {
    HttpResponse::build(status).json(json!({ "error": message }))
}

fn parse_auth_token(req: &HttpRequest) -> Option<String> {
    if let Some(token) = req.headers().get(HEADER_BT_AUTH_TOKEN) {
        if let Ok(value) = token.to_str() {
            if !value.trim().is_empty() {
                return Some(value.trim().to_string());
            }
        }
    }

    let auth = req.headers().get(AUTHORIZATION)?;
    let auth = auth.to_str().ok()?.trim();
    if auth.is_empty() {
        return None;
    }
    if let Some(token) = auth.strip_prefix("Bearer ") {
        let token = token.trim();
        if token.is_empty() {
            None
        } else {
            Some(token.to_string())
        }
    } else {
        Some(auth.to_string())
    }
}

async fn authenticate_dev_request(
    req: &HttpRequest,
    state: &DevServerState,
) -> std::result::Result<DevAuthContext, HttpResponse> {
    let token = match parse_auth_token(req) {
        Some(token) if !token.eq_ignore_ascii_case("null") => token,
        _ => {
            return Err(json_error_response(
                actix_web::http::StatusCode::UNAUTHORIZED,
                "Unauthorized",
            ));
        }
    };

    let org_name = match req
        .headers()
        .get(HEADER_BT_ORG_NAME)
        .and_then(|value| value.to_str().ok())
    {
        Some(value) if !value.trim().is_empty() => value.trim().to_string(),
        _ => {
            return Err(json_error_response(
                actix_web::http::StatusCode::BAD_REQUEST,
                &format!("Missing {HEADER_BT_ORG_NAME} header"),
            ));
        }
    };

    if let Some(allowed_org_name) = state.allowed_org_name.as_ref() {
        if allowed_org_name != &org_name {
            let message = format!(
                "Org '{org_name}' is not allowed. Only org '{allowed_org_name}' is allowed."
            );
            return Err(json_error_response(
                actix_web::http::StatusCode::FORBIDDEN,
                &message,
            ));
        }
    }

    let client = state
        .api_connection
        .client(&state.app_url, &state.app_url, &token)
        .map_err(|_| {
            json_error_response(actix_web::http::StatusCode::UNAUTHORIZED, "Unauthorized")
        })?;
    let payload = client.login().await.map_err(|_| {
        json_error_response(actix_web::http::StatusCode::UNAUTHORIZED, "Unauthorized")
    })?;
    let matched_org = payload
        .org_info
        .iter()
        .find(|org| org.name == org_name)
        .ok_or_else(|| {
            json_error_response(actix_web::http::StatusCode::UNAUTHORIZED, "Unauthorized")
        })?;
    Ok(DevAuthContext {
        token,
        org_name,
        api_url: matched_org.api_url.clone(),
    })
}

async fn resolve_dataset_ref_for_eval_request(
    state: &DevServerState,
    auth: &DevAuthContext,
    eval_request: &mut EvalRequest,
) -> std::result::Result<(), HttpResponse> {
    let input = match serde_json::from_value::<DatasetEvalDataInput>(eval_request.data.clone()) {
        Ok(value) => value,
        Err(_) => return Ok(()),
    };

    let dataset_id = match input.dataset_id {
        Some(DatasetIdField::String(dataset_id)) => dataset_id,
        Some(DatasetIdField::Other(value)) => {
            let received_type = match value {
                Value::Null => "null",
                Value::Bool(_) => "boolean",
                Value::Number(_) => "number",
                Value::String(_) => "string",
                Value::Array(_) => "array",
                Value::Object(_) => "object",
            };
            return Err(json_error_response(
                actix_web::http::StatusCode::BAD_REQUEST,
                &format!("Invalid dataset_id: expected a string, got {received_type}."),
            ));
        }
        None => {
            return Ok(());
        }
    };
    if dataset_id.trim().is_empty() {
        return Err(json_error_response(
            actix_web::http::StatusCode::BAD_REQUEST,
            "Invalid dataset_id: expected a non-empty string.",
        ));
    }

    let client = state
        .api_connection
        .client(&state.app_url, &state.app_url, &auth.token)
        .map_err(|err| {
            json_error_response(actix_web::http::StatusCode::BAD_REQUEST, &err.to_string())
        })?;
    let datasets = client
        .lookup_dataset(&dataset_id, &auth.org_name)
        .await
        .map_err(|err| {
            json_error_response(
                actix_web::http::StatusCode::BAD_REQUEST,
                &format!("Failed to load dataset '{dataset_id}': {err}"),
            )
        })?;
    let Some(dataset) = datasets.first() else {
        return Err(json_error_response(
            actix_web::http::StatusCode::BAD_REQUEST,
            &format!("Dataset '{dataset_id}' not found."),
        ));
    };

    let resolved = ResolvedDatasetEvalData {
        project_id: dataset.project_id.clone(),
        dataset_name: dataset.name.clone(),
        _internal_btql: input._internal_btql,
    };
    eval_request.data = serde_json::to_value(resolved).map_err(|err| {
        json_error_response(
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
            &format!("Failed to serialize resolved dataset reference: {err}"),
        )
    })?;
    Ok(())
}

fn select_effective_dev_api_url<'a>(
    configured: Option<&'a str>,
    authenticated_org: Option<&'a str>,
) -> Option<(&'a str, &'static str)> {
    configured
        .map(|url| (url, "--api-url/BRAINTRUST_API_URL"))
        .or_else(|| authenticated_org.map(|url| (url, "authenticated org")))
}

fn effective_dev_api_url<'a>(
    state: &'a DevServerState,
    auth: &'a DevAuthContext,
) -> Option<(&'a str, &'static str)> {
    select_effective_dev_api_url(state.base.api_url.as_deref(), auth.api_url.as_deref())
}

fn api_url_for_log(url: &str) -> String {
    reqwest::Url::parse(url)
        .ok()
        .and_then(|parsed| {
            let origin = parsed.origin();
            origin.is_tuple().then(|| origin.ascii_serialization())
        })
        .unwrap_or_else(|| "<invalid URL>".to_string())
}

fn log_dev_api_url(request_id: &str, state: &DevServerState, auth: &DevAuthContext) {
    match effective_dev_api_url(state, auth) {
        Some((api_url, source)) => eprintln!(
            "[remote-eval request_id={request_id} config] api_url={} source={source:?}",
            api_url_for_log(api_url)
        ),
        None => eprintln!(
            "[remote-eval request_id={request_id} config] api_url=<SDK discovery/default> source=\"SDK\""
        ),
    }
}

fn make_dev_mode_env(
    auth: &DevAuthContext,
    state: &DevServerState,
    dev_mode: &str,
) -> Vec<(&'static str, OsString)> {
    let mut env = vec![
        ("BRAINTRUST_API_KEY", auth.token.as_str().into()),
        ("BRAINTRUST_ORG_NAME", auth.org_name.as_str().into()),
        ("BRAINTRUST_APP_URL", state.app_url.as_str().into()),
        ("BT_EVAL_DEV_MODE", dev_mode.into()),
    ];
    if let Some(app_public_url) = &state.base.app_public_url {
        env.push(("BRAINTRUST_APP_PUBLIC_URL", app_public_url.as_str().into()));
    }
    if let Some((api_url, _source)) = effective_dev_api_url(state, auth) {
        env.push(("BRAINTRUST_API_URL", api_url.into()));
    }
    env
}

async fn prepare_dev_request(
    request: &EvalRequest,
    language: EvalLanguage,
    env: &mut Vec<(&'static str, OsString)>,
) -> Result<Option<tempfile::TempPath>> {
    let json = serde_json::to_string(request).context("failed to serialize eval request")?;

    // Go runners are built against the user's SDK version. Keep the legacy
    // transport for requests that fit, with room for the key and terminator.
    // Linux bounds individual exec strings. On macOS, budget against the
    // 256 KiB aggregate limit on supported hosts, with room for argv and the
    // rest of the environment.
    let legacy_limit = if cfg!(target_os = "macos") {
        224 * 1024
    } else if cfg!(windows) {
        32 * 1024 - 1
    } else {
        128 * 1024
    };
    if language == EvalLanguage::Go
        && json.len() + LEGACY_DEV_REQUEST_JSON_ENV.len() + 2 <= legacy_limit
    {
        env.push((LEGACY_DEV_REQUEST_JSON_ENV, json.into()));
        return Ok(None);
    }

    let (file, path) = tempfile::Builder::new()
        .prefix("bt-eval-request-")
        .tempfile()
        .context("failed to create eval request file")?
        .into_parts();
    let mut file = tokio::fs::File::from_std(file);
    file.write_all(json.as_bytes())
        .await
        .context("failed to write eval request file")?;
    file.flush()
        .await
        .context("failed to flush eval request file")?;
    env.push((DEV_REQUEST_FILE_ENV, path.as_os_str().to_owned()));
    Ok(Some(path))
}

fn update_legacy_go_request_error(event: EvalEvent, uses_request_file: bool) -> EvalEvent {
    if uses_request_file
        && matches!(&event, EvalEvent::Error { message, .. }
            if message == "BT_EVAL_DEV_REQUEST_JSON is not set")
    {
        return EvalEvent::Error {
            message: "This Go runner needs a newer Braintrust Go SDK to accept large eval requests. Update the SDK and rebuild the runner.".to_string(),
            stack: None,
            status: Some(422),
        };
    }
    event
}

fn serialize_sse_event(event: &str, data: &str) -> String {
    format!("event: {event}\ndata: {data}\n\n")
}

fn dev_request_id(req: &HttpRequest) -> String {
    req.extensions()
        .get::<DevRequestId>()
        .map(|value| value.0.clone())
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
}

fn log_dev_runner_console(request_id: &str, stream: &str, message: &str) {
    for line in message.lines() {
        eprintln!("[remote-eval request_id={request_id} runner_{stream}] {line}");
    }
    if stream == "stderr" && message.contains("Warning: no data rows found for evaluator") {
        eprintln!(
            "[remote-eval request_id={request_id} hint] Braintrust datasets are fetched by the remote eval runner. Verify that --api-url / BRAINTRUST_API_URL points to your data-plane API (see the request's config log above)."
        );
    }
}

fn log_dev_runner_error(request_id: &str, message: &str, stack: Option<&str>) {
    eprintln!("[remote-eval request_id={request_id} runner_error] {message}");
    if let Some(stack) = stack {
        for line in stack.lines() {
            eprintln!("[remote-eval request_id={request_id} runner_error] {line}");
        }
    }
}

fn bounded_stderr_excerpt(lines: &[String]) -> Option<String> {
    let stderr = lines.join("\n");
    if stderr.is_empty() {
        return None;
    }
    if stderr.len() <= DEV_RUNNER_STDERR_EXCERPT_MAX_BYTES {
        return Some(stderr);
    }

    let mut start = stderr.len() - DEV_RUNNER_STDERR_EXCERPT_MAX_BYTES;
    while !stderr.is_char_boundary(start) {
        start += 1;
    }
    Some(format!("…[stderr truncated]\n{}", &stderr[start..]))
}

fn unstructured_runner_error(status: ExitStatus, stderr_lines: &[String]) -> String {
    let mut message = format!("Eval runner exited with {status}.");
    if let Some(stderr) = bounded_stderr_excerpt(stderr_lines) {
        message.push_str("\nRunner stderr:\n");
        message.push_str(&stderr);
    }
    message
}

enum DevListManifestOutput {
    Line { index: usize, manifest: Value },
    Joined(Value),
}

fn parse_dev_list_manifest(stdout_lines: &[String]) -> Option<DevListManifestOutput> {
    for (index, line) in stdout_lines.iter().enumerate().rev() {
        if let Ok(manifest) = serde_json::from_str::<Value>(line) {
            return Some(DevListManifestOutput::Line { index, manifest });
        }
    }

    serde_json::from_str::<Value>(&stdout_lines.join("\n"))
        .ok()
        .map(DevListManifestOutput::Joined)
}

fn is_eval_progress_payload(progress: &SseProgressEventData) -> bool {
    serde_json::from_str::<EvalProgressData>(&progress.data)
        .map(|payload| payload.kind_type == "eval_progress")
        .unwrap_or(false)
}

fn encode_eval_event_for_http(event: &EvalEvent) -> Option<String> {
    match event {
        EvalEvent::Processing(payload) => serde_json::to_string(payload)
            .ok()
            .map(|data| serialize_sse_event("processing", &data)),
        EvalEvent::Start(start) => serde_json::to_string(start)
            .ok()
            .map(|data| serialize_sse_event("start", &data)),
        EvalEvent::Summary(summary) => serde_json::to_string(summary)
            .ok()
            .map(|data| serialize_sse_event("summary", &data)),
        EvalEvent::Progress(progress) => {
            if is_eval_progress_payload(progress) {
                None
            } else {
                serde_json::to_string(progress)
                    .ok()
                    .map(|data| serialize_sse_event("progress", &data))
            }
        }
        EvalEvent::Dependencies { .. } => None,
        EvalEvent::Done => Some(serialize_sse_event("done", "")),
        EvalEvent::Error {
            message,
            stack,
            status,
        } => serde_json::to_string(&json!({
            "message": message,
            "stack": stack,
            "status": status,
        }))
        .ok()
        .map(|data| serialize_sse_event("error", &data)),
        EvalEvent::Console { .. } => None,
    }
}

async fn dev_server_index() -> HttpResponse {
    HttpResponse::Ok().body("Hello, world!")
}

async fn dev_server_options() -> HttpResponse {
    HttpResponse::Ok().finish()
}

fn is_allowed_preview_origin(origin: &str) -> bool {
    origin.starts_with("https://") && origin.ends_with(".preview.braintrust.dev")
}

fn is_allowed_origin(origin: &str, allowed_origins: &[String]) -> bool {
    if origin == MAIN_ORIGIN || origin == BRAINTRUSTDATA_ORIGIN || is_allowed_preview_origin(origin)
    {
        return true;
    }
    allowed_origins.iter().any(|value| value == origin)
}

fn apply_cors_headers(
    headers: &mut actix_web::http::header::HeaderMap,
    request_origin: Option<&str>,
    allow_private_network: bool,
    allowed_origins: &[String],
) {
    if let Some(origin) = request_origin {
        if is_allowed_origin(origin, allowed_origins) {
            if let Ok(origin_value) = HeaderValue::from_str(origin) {
                headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin_value);
                headers.insert(
                    ACCESS_CONTROL_ALLOW_METHODS,
                    HeaderValue::from_static(CORS_METHODS),
                );
                headers.insert(
                    ACCESS_CONTROL_ALLOW_HEADERS,
                    HeaderValue::from_static(CORS_ALLOWED_HEADERS),
                );
                headers.insert(
                    ACCESS_CONTROL_EXPOSE_HEADERS,
                    HeaderValue::from_static(CORS_EXPOSED_HEADERS),
                );
                headers.insert(
                    ACCESS_CONTROL_ALLOW_CREDENTIALS,
                    HeaderValue::from_static("true"),
                );
                headers.insert(ACCESS_CONTROL_MAX_AGE, HeaderValue::from_static("86400"));
                headers.insert(VARY, HeaderValue::from_static("Origin"));
            }
        }
    }

    if allow_private_network {
        headers.insert(
            HeaderName::from_static(HEADER_CORS_ALLOW_PRIVATE_NETWORK),
            HeaderValue::from_static("true"),
        );
    }
}

async fn dev_server_list(state: web::Data<DevServerState>, req: HttpRequest) -> HttpResponse {
    let request_id = dev_request_id(&req);
    let auth = match authenticate_dev_request(&req, &state).await {
        Ok(auth) => auth,
        Err(response) => return response,
    };
    log_dev_api_url(&request_id, &state, &auth);
    let extra_env = make_dev_mode_env(&auth, &state, "list");

    let language = match detect_eval_language(&state.files, state.language_override) {
        Ok(language) => language,
        Err(err) => {
            return json_error_response(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                &format!("{err:#}"),
            );
        }
    };
    let spawned = match spawn_eval_runner(
        &state.base,
        language,
        state.runner_override.as_deref(),
        &state.files,
        state.no_send_logs,
        &state.options,
        &extra_env,
        JsMode::Auto,
    )
    .await
    {
        Ok(value) => value,
        Err(err) => {
            return json_error_response(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                &format!("{err:#}"),
            );
        }
    };

    let mut stdout_lines = Vec::new();
    let mut errors: Vec<(String, Option<u16>)> = Vec::new();
    let output =
        match drive_eval_runner(
            spawned.process,
            ConsolePolicy::Forward,
            |event| match event {
                EvalEvent::Console { stream, message } => {
                    if stream == "stdout" {
                        // Defer stdout logging until the evaluator manifest has
                        // been identified. The manifest can contain parameter
                        // defaults and is protocol output, not a user log.
                        stdout_lines.push(message);
                    } else {
                        log_dev_runner_console(&request_id, &stream, &message);
                    }
                }
                EvalEvent::Error {
                    message,
                    stack,
                    status,
                } => {
                    log_dev_runner_error(&request_id, &message, stack.as_deref());
                    errors.push((message, status));
                }
                _ => {}
            },
        )
        .await
        {
            Ok(output) => output,
            Err(err) => {
                return json_error_response(
                    actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                    &format!("{err:#}"),
                );
            }
        };

    let parsed_manifest = if output.status.success() && errors.is_empty() {
        parse_dev_list_manifest(&stdout_lines)
    } else {
        None
    };
    for (index, line) in stdout_lines.iter().enumerate() {
        let is_manifest = matches!(
            &parsed_manifest,
            Some(DevListManifestOutput::Line {
                index: manifest_index,
                ..
            }) if index == *manifest_index
        ) || matches!(&parsed_manifest, Some(DevListManifestOutput::Joined(_)));
        if !is_manifest {
            log_dev_runner_console(&request_id, "stdout", line);
        }
    }

    if let Some((message, status)) = errors.first() {
        let status = status
            .and_then(|status| actix_web::http::StatusCode::from_u16(status).ok())
            .unwrap_or(actix_web::http::StatusCode::INTERNAL_SERVER_ERROR);
        return json_error_response(status, message);
    }
    if !output.status.success() {
        return json_error_response(
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
            &unstructured_runner_error(output.status, &output.stderr_lines),
        );
    }

    match parsed_manifest {
        Some(DevListManifestOutput::Line { manifest, .. })
        | Some(DevListManifestOutput::Joined(manifest)) => HttpResponse::Ok()
            .append_header((CACHE_CONTROL, "no-store"))
            .json(manifest),
        None => json_error_response(
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to parse evaluator manifest from runner output.",
        ),
    }
}

async fn dev_server_eval(
    state: web::Data<DevServerState>,
    req: HttpRequest,
    body: web::Bytes,
) -> HttpResponse {
    let request_id = dev_request_id(&req);
    let auth = match authenticate_dev_request(&req, &state).await {
        Ok(auth) => auth,
        Err(response) => return response,
    };

    log_dev_api_url(&request_id, &state, &auth);
    let mut eval_request: EvalRequest = match serde_json::from_slice(&body) {
        Ok(eval_request) => eval_request,
        Err(err) => {
            return json_error_response(actix_web::http::StatusCode::BAD_REQUEST, &err.to_string());
        }
    };
    if eval_request.trial_count == Some(0) {
        return json_error_response(
            actix_web::http::StatusCode::BAD_REQUEST,
            "trial_count must be a positive integer",
        );
    }
    req.extensions_mut()
        .insert(DevEvalName(eval_request.name.clone()));
    if let Err(response) =
        resolve_dataset_ref_for_eval_request(&state, &auth, &mut eval_request).await
    {
        return response;
    }
    let stream_requested = eval_request.stream.unwrap_or(false);
    let language = match detect_eval_language(&state.files, state.language_override) {
        Ok(language) => language,
        Err(err) => {
            return json_error_response(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                &format!("{err:#}"),
            );
        }
    };
    let mut extra_env = make_dev_mode_env(&auth, &state, "eval");
    let request_file = match prepare_dev_request(&eval_request, language, &mut extra_env).await {
        Ok(file) => file,
        Err(err) => {
            return json_error_response(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                &format!("{err:#}"),
            );
        }
    };
    let go_request_file = language == EvalLanguage::Go && request_file.is_some();
    let spawned = match spawn_eval_runner(
        &state.base,
        language,
        state.runner_override.as_deref(),
        &state.files,
        state.no_send_logs,
        &state.options,
        &extra_env,
        JsMode::Auto,
    )
    .await
    {
        Ok(value) => value,
        Err(err) => {
            return json_error_response(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                &format!("{err:#}"),
            );
        }
    };

    if stream_requested {
        let (tx, rx) = mpsc::unbounded_channel::<String>();
        tokio::spawn(async move {
            let _request_file = request_file;
            let mut saw_error = false;
            let mut stderr_lines: Vec<String> = Vec::new();
            let output = drive_eval_runner(spawned.process, ConsolePolicy::Forward, |event| {
                let event = update_legacy_go_request_error(event, go_request_file);
                if let EvalEvent::Error {
                    ref message,
                    ref stack,
                    ..
                } = event
                {
                    saw_error = true;
                    log_dev_runner_error(&request_id, message, stack.as_deref());
                }
                if matches!(event, EvalEvent::Done) {
                    return;
                }
                if let EvalEvent::Console {
                    ref stream,
                    ref message,
                } = event
                {
                    log_dev_runner_console(&request_id, stream, message);
                    for line in message.lines() {
                        let _ = tx.send(format!(": [{stream}] {line}\n"));
                    }
                    if stream == "stderr" {
                        stderr_lines.push(message.clone());
                    }
                    return;
                }
                if let Some(encoded) = encode_eval_event_for_http(&event) {
                    let _ = tx.send(encoded);
                }
            })
            .await;

            match output {
                Ok(output) => {
                    if !output.status.success() && !saw_error {
                        let detail = unstructured_runner_error(output.status, &stderr_lines);
                        let error =
                            serialize_sse_event("error", &json!({ "message": detail }).to_string());
                        let _ = tx.send(error);
                    }
                }
                Err(err) => {
                    let error = serialize_sse_event(
                        "error",
                        &json!({ "message": format!("{err:#}") }).to_string(),
                    );
                    let _ = tx.send(error);
                }
            }

            let _ = tx.send(serialize_sse_event("done", ""));
        });

        let response_stream = stream::unfold(rx, |mut rx| async {
            rx.recv()
                .await
                .map(|chunk| (Ok::<_, actix_web::Error>(web::Bytes::from(chunk)), rx))
        });
        return HttpResponse::Ok()
            .append_header((CONTENT_TYPE, "text/event-stream"))
            .append_header((CACHE_CONTROL, "no-cache"))
            .append_header((CONNECTION, "keep-alive"))
            .streaming(response_stream);
    }

    let mut summary: Option<ExperimentSummary> = None;
    let mut errors: Vec<(String, Option<u16>)> = Vec::new();
    let output = match drive_eval_runner(spawned.process, ConsolePolicy::Forward, |event| {
        match update_legacy_go_request_error(event, go_request_file) {
            EvalEvent::Summary(current) => summary = Some(*current),
            EvalEvent::Console { stream, message } => {
                log_dev_runner_console(&request_id, &stream, &message);
            }
            EvalEvent::Error {
                message,
                stack,
                status,
            } => {
                log_dev_runner_error(&request_id, &message, stack.as_deref());
                errors.push((message, status));
            }
            _ => {}
        }
    })
    .await
    {
        Ok(output) => output,
        Err(err) => {
            return json_error_response(
                actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
                &format!("{err:#}"),
            );
        }
    };

    if let Some((message, status)) = errors.first() {
        let status = status
            .and_then(|status| actix_web::http::StatusCode::from_u16(status).ok())
            .unwrap_or(actix_web::http::StatusCode::INTERNAL_SERVER_ERROR);
        return json_error_response(status, message);
    }
    if let Some(summary) = summary {
        return HttpResponse::Ok().json(summary);
    }
    if !output.status.success() {
        return json_error_response(
            actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
            &unstructured_runner_error(output.status, &output.stderr_lines),
        );
    }
    json_error_response(
        actix_web::http::StatusCode::INTERNAL_SERVER_ERROR,
        "Eval runner did not return a summary.",
    )
}

async fn run_dev_server(state: DevServerState) -> Result<()> {
    println!(
        "Starting eval dev server on http://{}:{} (app URL: {})",
        state.host, state.port, state.app_url
    );
    if let Some(api_url) = state.base.api_url.as_deref() {
        println!(
            "Remote eval API URL: {} (source: --api-url/BRAINTRUST_API_URL)",
            api_url_for_log(api_url)
        );
    } else {
        println!("Remote eval API URL: discovered per request from the authenticated org");
    }
    let host = state.host.clone();
    let port = state.port;
    HttpServer::new(move || {
        let allowed_origins = state.allowed_origins.clone();
        App::new()
            .wrap_fn({
                let allowed_origins = allowed_origins.clone();
                move |req, srv| {
                    let allowed_origins = allowed_origins.clone();
                    let started = Instant::now();
                    let method = req.method().clone();
                    let route = req.path().to_string();
                    let should_log = matches!(
                        (method.as_str(), route.as_str()),
                        ("GET", "/list") | ("POST", "/eval")
                    );
                    let request_id = uuid::Uuid::new_v4().to_string();
                    req.extensions_mut().insert(DevRequestId(request_id.clone()));
                    let org_name = req
                        .headers()
                        .get(HEADER_BT_ORG_NAME)
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned);
                    let request_origin = req
                        .headers()
                        .get(ORIGIN)
                        .and_then(|value| value.to_str().ok())
                        .map(str::to_owned);
                    let allow_private_network =
                        req.headers().contains_key(HEADER_CORS_REQ_PRIVATE_NETWORK);
                    let fut = srv.call(req);
                    async move {
                        let mut res = fut.await?;
                        apply_cors_headers(
                            res.headers_mut(),
                            request_origin.as_deref(),
                            allow_private_network,
                            &allowed_origins,
                        );
                        if let Ok(value) = HeaderValue::from_str(&request_id) {
                            res.headers_mut()
                                .insert(HeaderName::from_static(HEADER_BT_REQUEST_ID), value);
                        }
                        if should_log {
                            let eval_name = res
                                .request()
                                .extensions()
                                .get::<DevEvalName>()
                                .map(|value| value.0.clone());
                            eprintln!(
                                "[remote-eval request_id={request_id}] method={method} route={route} status={} duration_ms={} org={:?} eval={:?}",
                                res.status().as_u16(),
                                started.elapsed().as_millis(),
                                org_name,
                                eval_name,
                            );
                        }
                        Ok::<_, actix_web::Error>(res)
                    }
                }
            })
            .app_data(web::Data::new(state.clone()))
            .route("/", web::get().to(dev_server_index))
            .route(
                "/",
                web::route().guard(guard::Options()).to(dev_server_options),
            )
            .route("/list", web::get().to(dev_server_list))
            .route(
                "/list",
                web::route().guard(guard::Options()).to(dev_server_options),
            )
            .service(
                web::resource("/eval")
                    .guard(guard::Post())
                    .app_data(web::PayloadConfig::new(state.max_body_bytes))
                    .to(dev_server_eval),
            )
            .route(
                "/eval",
                web::route().guard(guard::Options()).to(dev_server_options),
            )
    })
    .bind((host.as_str(), port))
    .with_context(|| format!("failed to bind eval dev server on {host}:{port}"))?
    .run()
    .await
    .context("eval dev server exited unexpectedly")
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct WatchEntry {
    modified: Option<SystemTime>,
    len: u64,
}

type WatchState = HashMap<PathBuf, Option<WatchEntry>>;

fn resolve_watch_paths(files: &[String]) -> Result<Vec<PathBuf>> {
    normalize_watch_paths(files.iter().map(PathBuf::from))
}

fn parse_eval_params(params: &[String]) -> Result<serde_json::Map<String, serde_json::Value>> {
    let mut result = serde_json::Map::new();
    for param in params {
        let trimmed = param.trim();
        if trimmed.starts_with('{') {
            let parsed: serde_json::Map<String, serde_json::Value> = serde_json::from_str(trimmed)
                .with_context(|| format!("--param value is not a valid JSON object: {param}"))?;
            result.extend(parsed);
        } else {
            let eq_pos = trimmed.find('=').ok_or_else(|| {
                anyhow::anyhow!(
                    "--param value must be in key=JSON_VALUE format or a JSON object: {param}"
                )
            })?;
            let key = &trimmed[..eq_pos];
            if key.is_empty() {
                anyhow::bail!("--param key must not be empty: {param}");
            }
            let value_str = &trimmed[eq_pos + 1..];
            let value: serde_json::Value = serde_json::from_str(value_str)
                .unwrap_or_else(|_| serde_json::Value::String(value_str.to_string()));
            result.insert(key.to_string(), value);
        }
    }
    Ok(result)
}

fn parse_matrix_params(raw: &[String]) -> Result<Vec<(String, Vec<serde_json::Value>)>> {
    let mut axes: Vec<(String, Vec<serde_json::Value>)> = Vec::new();
    for entry in raw {
        let trimmed = entry.trim();
        let eq_pos = trimmed.find('=').ok_or_else(|| {
            anyhow::anyhow!("--matrix-param value must be in key=V1,V2,... format: {entry}")
        })?;
        let key = trimmed[..eq_pos].trim();
        if key.is_empty() {
            anyhow::bail!("--matrix-param key must not be empty: {entry}");
        }
        if axes.iter().any(|(k, _)| k == key) {
            anyhow::bail!("--matrix-param key specified more than once: {key}");
        }
        let rest = &trimmed[eq_pos + 1..];
        let rest_trimmed = rest.trim();
        let values: Vec<serde_json::Value> = if rest_trimmed.starts_with('[') {
            let arr: Vec<serde_json::Value> =
                serde_json::from_str(rest_trimmed).with_context(|| {
                    format!("--matrix-param value is not a valid JSON array: {entry}")
                })?;
            if arr.is_empty() {
                anyhow::bail!("--matrix-param must have at least one value: {entry}");
            }
            arr
        } else {
            let pieces: Vec<&str> = rest.split(',').collect();
            if pieces.iter().all(|p| p.trim().is_empty()) {
                anyhow::bail!("--matrix-param must have at least one value: {entry}");
            }
            pieces
                .iter()
                .map(|piece| {
                    let s = piece.trim();
                    serde_json::from_str(s)
                        .unwrap_or_else(|_| serde_json::Value::String(s.to_string()))
                })
                .collect()
        };
        axes.push((key.to_string(), values));
    }
    Ok(axes)
}

fn parse_eval_filter_expression(expression: &str) -> Result<RunnerFilter> {
    let (path, pattern) = expression
        .split_once('=')
        .ok_or_else(|| anyhow::anyhow!("Invalid filter {expression}"))?;
    let path = path.trim();
    if path.is_empty() {
        anyhow::bail!("Invalid filter {expression}");
    }
    Ok(RunnerFilter {
        path: path.split('.').map(str::to_string).collect(),
        pattern: pattern.to_string(),
    })
}

fn parse_eval_filter_expressions(filters: &[String]) -> Result<Vec<RunnerFilter>> {
    filters
        .iter()
        .map(|filter| parse_eval_filter_expression(filter))
        .collect()
}

fn normalize_watch_paths(paths: impl IntoIterator<Item = PathBuf>) -> Result<Vec<PathBuf>> {
    let cwd = std::env::current_dir().context("failed to read current directory")?;
    let mut deduped = BTreeSet::new();

    for path in paths {
        let absolute = if path.is_absolute() {
            path
        } else {
            cwd.join(path)
        };
        deduped.insert(absolute);
    }

    Ok(deduped.into_iter().collect())
}

fn merge_watch_paths(inputs: &[PathBuf], dependencies: &[PathBuf]) -> Vec<PathBuf> {
    let mut deduped = BTreeSet::new();
    deduped.extend(inputs.iter().cloned());
    deduped.extend(dependencies.iter().cloned());
    deduped.into_iter().collect()
}

fn collect_js_static_dependencies(files: &[String]) -> Result<Vec<PathBuf>> {
    let roots = resolve_watch_paths(files)?;
    let mut queue: VecDeque<PathBuf> = roots.into_iter().collect();
    let mut visited = BTreeSet::new();
    let mut discovered = BTreeSet::new();

    while let Some(file) = queue.pop_front() {
        if !visited.insert(file.clone()) {
            continue;
        }
        discovered.insert(file.clone());

        let content = match std::fs::read_to_string(&file) {
            Ok(content) => content,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).with_context(|| format!("failed to read {}", file.display()));
            }
        };

        for specifier in extract_js_local_specifiers(&content) {
            if let Some(resolved) = resolve_js_local_specifier(&file, &specifier) {
                if !visited.contains(&resolved) {
                    queue.push_back(resolved.clone());
                }
                discovered.insert(resolved);
            }
        }
    }

    Ok(discovered.into_iter().collect())
}

fn extract_js_local_specifiers(content: &str) -> Vec<String> {
    const PATTERNS: &[(&str, char)] = &[
        ("from \"", '"'),
        ("from '", '\''),
        ("import(\"", '"'),
        ("import('", '\''),
        ("require(\"", '"'),
        ("require('", '\''),
    ];

    let mut specifiers = Vec::new();
    for (prefix, quote) in PATTERNS {
        let mut offset = 0usize;
        while let Some(start) = content[offset..].find(prefix) {
            let specifier_start = offset + start + prefix.len();
            if let Some(end_rel) = content[specifier_start..].find(*quote) {
                let specifier = &content[specifier_start..specifier_start + end_rel];
                if specifier.starts_with("./")
                    || specifier.starts_with("../")
                    || specifier.starts_with("/")
                    || specifier.starts_with("file://")
                {
                    specifiers.push(specifier.to_string());
                }
                offset = specifier_start + end_rel + 1;
            } else {
                break;
            }
        }
    }
    specifiers
}

fn resolve_js_local_specifier(base_file: &Path, specifier: &str) -> Option<PathBuf> {
    let base_dir = base_file.parent()?;
    let candidate = if specifier.starts_with("file://") {
        PathBuf::from(specifier.trim_start_matches("file://"))
    } else if specifier.starts_with('/') {
        PathBuf::from(specifier)
    } else {
        base_dir.join(specifier)
    };

    let mut candidates = vec![candidate.clone()];
    if candidate.extension().is_none() {
        for ext in ["ts", "tsx", "js", "jsx", "mjs", "cjs", "mts", "cts", "json"] {
            candidates.push(candidate.with_extension(ext));
        }
        for ext in ["ts", "tsx", "js", "jsx", "mjs", "cjs", "mts", "cts", "json"] {
            candidates.push(candidate.join(format!("index.{ext}")));
        }
    }

    candidates.into_iter().find(|path| path.is_file())
}

fn read_watch_entry(path: &Path) -> Result<Option<WatchEntry>> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(Some(WatchEntry {
            modified: metadata.modified().ok(),
            len: metadata.len(),
        })),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => {
            Err(err).with_context(|| format!("failed to read metadata for {}", path.display()))
        }
    }
}

fn snapshot_watch_state(paths: &[PathBuf]) -> Result<WatchState> {
    let mut state = HashMap::with_capacity(paths.len());
    for path in paths {
        state.insert(path.clone(), read_watch_entry(path)?);
    }
    Ok(state)
}

fn update_watch_targets(
    active_paths: &mut Vec<PathBuf>,
    state: &mut WatchState,
    next_paths: Vec<PathBuf>,
) -> Result<()> {
    let next_set: BTreeSet<PathBuf> = next_paths.into_iter().collect();
    let current_set: BTreeSet<PathBuf> = active_paths.iter().cloned().collect();
    if next_set == current_set {
        return Ok(());
    }

    state.retain(|path, _| next_set.contains(path));
    for path in &next_set {
        if !state.contains_key(path) {
            state.insert(path.clone(), read_watch_entry(path)?);
        }
    }

    *active_paths = next_set.into_iter().collect();
    Ok(())
}

fn detect_watch_changes(paths: &[PathBuf], state: &mut WatchState) -> Result<Vec<PathBuf>> {
    let mut changed = Vec::new();

    for path in paths {
        let current = read_watch_entry(path)?;
        let previous = state.get(path).cloned().unwrap_or(None);
        if current != previous {
            changed.push(path.clone());
            state.insert(path.clone(), current);
        }
    }

    Ok(changed)
}

async fn wait_for_watch_changes(paths: &[PathBuf], state: &mut WatchState) -> Result<Vec<PathBuf>> {
    loop {
        let changed = detect_watch_changes(paths, state)?;
        if !changed.is_empty() {
            return Ok(changed);
        }
        tokio::time::sleep(WATCH_POLL_INTERVAL).await;
    }
}

fn format_watch_paths(paths: &[PathBuf]) -> String {
    const MAX_DISPLAYED: usize = 3;

    let rendered = paths
        .iter()
        .take(MAX_DISPLAYED)
        .map(|path| path.display().to_string())
        .collect::<Vec<_>>();

    if paths.len() > MAX_DISPLAYED {
        format!(
            "{} and {} more path(s)",
            rendered.join(", "),
            paths.len() - MAX_DISPLAYED
        )
    } else {
        rendered.join(", ")
    }
}

fn detect_eval_language(
    files: &[String],
    language_override: Option<EvalLanguage>,
) -> Result<EvalLanguage> {
    if let Some(language) = language_override {
        return Ok(language);
    }

    let mut detected: Option<EvalLanguage> = None;
    for file in files {
        let ext = PathBuf::from(file)
            .extension()
            .and_then(|ext| ext.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        let current = match ext.as_str() {
            "py" => EvalLanguage::Python,
            "ts" | "tsx" | "js" | "mjs" | "cjs" => EvalLanguage::JavaScript,
            "go" => EvalLanguage::Go,
            _ => {
                anyhow::bail!("Unsupported eval file extension: {ext}");
            }
        };
        if let Some(existing) = detected {
            if existing != current {
                anyhow::bail!(
                    "Mixed eval file types are not supported yet (found {existing:?} and {current:?})."
                );
            }
        } else {
            detected = Some(current);
        }
    }

    detected.ok_or_else(|| anyhow::anyhow!("No eval files provided"))
}

const DEFAULT_EVAL_GLOBS: &[&str] = &[
    "**/*.eval.ts",
    "**/*.eval.js",
    "**/*.eval.mjs",
    "**/*.eval.cjs",
    "**/*.eval.py",
    "**/eval_*.py",
];

/// Directory name segments excluded during default discovery.
/// Explicit user-provided files/globs bypass this list.
const DEFAULT_EXCLUDE_DIRS: &[&str] = &[
    "node_modules",
    "site-packages",
    "dist-packages",
    "__pycache__",
    ".venv",
    "venv",
    // Vendored Go dependencies are never the user's own evals.
    "vendor",
];

fn is_excluded_by_default(path: &Path) -> bool {
    path.components().any(|c| {
        if let std::path::Component::Normal(s) = c {
            DEFAULT_EXCLUDE_DIRS.contains(&s.to_string_lossy().as_ref())
        } else {
            false
        }
    })
}

/// Expands the user's inputs without a language hint. Kept for tests and for
/// callers that have no `--language` to pass.
#[cfg(test)]
fn expand_eval_file_globs(inputs: &[String]) -> Result<Vec<String>> {
    expand_eval_file_globs_for_language(inputs, None, false)
}

/// Expands eval inputs into a list of regular files.
///
/// The language override matters here because it arrives before
/// `detect_eval_language` runs: Go's compilation unit is a package directory,
/// so `--language go ./cmd/evals` must expand to that package's .go files
/// rather than searching for conventionally-named eval files.
///
/// `exclude_default_dirs` is set for bare `bt eval`, so directory inputs skip
/// `DEFAULT_EXCLUDE_DIRS`.
fn expand_eval_file_globs_for_language(
    inputs: &[String],
    language_override: Option<EvalLanguage>,
    exclude_default_dirs: bool,
) -> Result<Vec<String>> {
    let mut expanded: Vec<String> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();

    let mut push = |path: String| {
        if seen.insert(path.clone()) {
            expanded.push(path);
        }
    };

    for input in inputs {
        let path = Path::new(input);
        if path.is_dir() {
            let dir_files = if language_override == Some(EvalLanguage::Go) {
                expand_go_package_dir(input)?
            } else {
                expand_default_eval_globs_in_dir(input, exclude_default_dirs)?
            };
            dir_files.into_iter().for_each(&mut push);
            continue;
        }
        // Treat paths that end with a separator as intended directories even if
        // they don't exist, so the error is "directory not found" rather than
        // the more confusing "file not found".
        if input.ends_with(std::path::MAIN_SEPARATOR) || input.ends_with('/') {
            anyhow::bail!("directory not found: {input}");
        }
        if !input.contains(['*', '?', '[']) {
            push(input.clone());
            continue;
        }
        let matches: Vec<PathBuf> = glob::glob(input)
            .with_context(|| format!("invalid glob pattern: {input}"))?
            .collect::<Result<_, _>>()
            .with_context(|| format!("error expanding glob: {input}"))?;
        if matches.is_empty() {
            anyhow::bail!("glob pattern matched no files: {input}");
        }
        matches
            .into_iter()
            .map(|p| p.to_string_lossy().into_owned())
            .for_each(&mut push);
    }
    Ok(expanded)
}

/// Expands the default eval globs inside a directory input.
///
/// Exclusions apply before the Go fallback check, so third-party files such as
/// a virtualenv's `openai/types/eval_*.py` can't hide a Go eval package.
fn expand_default_eval_globs_in_dir(
    input: &str,
    exclude_default_dirs: bool,
) -> Result<Vec<String>> {
    let mut dir_files: Vec<String> = Vec::new();
    for glob_suffix in DEFAULT_EVAL_GLOBS {
        let pattern = format!("{input}/{glob_suffix}");
        let matches: Vec<PathBuf> = glob::glob(&pattern)
            .with_context(|| format!("invalid glob pattern: {pattern}"))?
            .collect::<Result<_, _>>()
            .with_context(|| format!("error expanding glob: {pattern}"))?;
        dir_files.extend(
            matches
                .into_iter()
                // Match against the path below `input` so the input directory's
                // own location never triggers an exclusion.
                .filter(|p| {
                    !exclude_default_dirs
                        || !is_excluded_by_default(p.strip_prefix(input).unwrap_or(p))
                })
                .map(|p| p.to_string_lossy().into_owned()),
        );
    }
    if dir_files.is_empty() {
        // No JavaScript or Python evals here. Go has no marker filename, so ask
        // the Go toolchain whether this tree holds eval runners instead.
        match discover_go_eval_packages(input, exclude_default_dirs) {
            Ok(Some(go_files)) => return Ok(go_files),
            Ok(None) => anyhow::bail!("no eval files found in directory: {input}"),
            // The top-level error printer shows only the outermost message, so
            // fold the Go cause into it rather than attaching it as context.
            Err(err) => anyhow::bail!(
                "no eval files found in directory: {input}; no JavaScript or Python eval files matched, and Go eval discovery failed: {err:#}"
            ),
        }
    }
    Ok(dir_files)
}

/// Expands a Go package directory to the files that make up that package.
///
/// Non-recursive on purpose: a Go package is exactly one directory, and
/// sub-directories are separate packages that `go run` cannot build together.
/// Mirrors the go tool's own filtering, which skips `_`/`.`-prefixed files and
/// leaves `_test.go` files out of a normal build.
fn expand_go_package_dir(input: &str) -> Result<Vec<String>> {
    let go = require_go_toolchain()?;
    let cwd = std::env::current_dir().context("failed to read current directory")?;
    let packages = go_runner::list_packages(&go, &[input.to_string()], &cwd)?;

    let mut files: Vec<String> = packages
        .iter()
        .flat_map(go_runner::GoPackage::absolute_go_files)
        .collect();
    files.sort();

    if files.is_empty() {
        anyhow::bail!(
            "no Go files found in package directory: {input}. Point bt at the directory containing your `package main` eval (e.g. `bt eval ./cmd/evals`), or pass a prebuilt binary with --runner."
        );
    }
    Ok(files)
}

/// Finds the Go packages under `dir` that are eval runners.
///
/// Go needs no file-naming or directory-naming convention for this: an eval
/// runner is a `package main` that imports the SDK's runner package, and
/// `go list` can say which packages those are. Returns `Ok(None)` outside a Go
/// module, so non-Go projects keep their usual error. Inside one, every other
/// failure is an error naming its cause: no toolchain, a failing `go list`, or
/// no package that links the runner.
fn discover_go_eval_packages(dir: &str, exclude_default_dirs: bool) -> Result<Option<Vec<String>>> {
    let path = Path::new(dir);
    if !go_runner::in_go_module(path) {
        return Ok(None);
    }
    let go = require_go_toolchain()?;

    let packages = go_runner::list_packages(&go, &["./...".to_string()], path)?;
    let runners: Vec<&go_runner::GoPackage> =
        packages.iter().filter(|pkg| pkg.is_eval_runner()).collect();
    if runners.is_empty() {
        let found = match packages.len() {
            0 => "found no Go packages".to_string(),
            1 => "found 1 Go package".to_string(),
            n => format!("found {n} Go packages"),
        };
        anyhow::bail!(
            "{found} under {dir}, but none is a `package main` that imports {}. Register your evals with `evalrunner` and call `evalrunner.Main`, or point bt at the package that does (e.g. `bt eval --language go ./path/to/pkg`).",
            go_runner::EVAL_RUNNER_IMPORT
        );
    }

    // `./...` skips `vendor` and dot-dirs but still walks `node_modules`,
    // `venv`, `site-packages`, etc. Match below the module root, which comes
    // from the same `go list` output as `pkg.dir`.
    let (included, excluded): (Vec<_>, Vec<_>) = runners.into_iter().partition(|pkg| {
        let module_dir = pkg.module.as_ref().and_then(|m| m.dir.as_deref());
        let relative = module_dir.and_then(|root| pkg.dir.strip_prefix(root).ok());
        !exclude_default_dirs || !relative.is_some_and(is_excluded_by_default)
    });
    if included.is_empty() {
        let count = excluded.len();
        let example = display_go_package_dir(&excluded[0].dir);
        anyhow::bail!(
            "found {count} Go eval package{} under {dir}, but bare `bt eval` skips packages inside default-excluded directories ({}). Point bt at the package explicitly (e.g. `bt eval --language go {example}`).",
            if count == 1 { "" } else { "s" },
            DEFAULT_EXCLUDE_DIRS.join(", ")
        );
    }

    let mut files: Vec<String> = included
        .into_iter()
        .flat_map(go_runner::GoPackage::absolute_go_files)
        .collect();
    files.sort();
    Ok(Some(files))
}

/// Renders a package directory for a command hint: relative to the cwd when it
/// sits below it, absolute otherwise.
fn display_go_package_dir(dir: &Path) -> String {
    match std::env::current_dir() {
        Ok(cwd) => display_go_package_dir_from(dir, &cwd),
        Err(_) => dir.display().to_string(),
    }
}

/// Like [`display_go_package_dir`], relative to `cwd`.
fn display_go_package_dir_from(dir: &Path, cwd: &Path) -> String {
    // Canonicalize both sides: `go list` and the cwd can disagree about
    // symlinked prefixes such as macOS's `/tmp` -> `/private/tmp`.
    let canonical = |p: &Path| dunce::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    let Ok(relative) = canonical(dir)
        .strip_prefix(canonical(cwd))
        .map(Path::to_path_buf)
    else {
        return dir.display().to_string();
    };
    if relative.as_os_str().is_empty() {
        return dir.display().to_string();
    }
    // `go` reads `./` as a relative package path on every platform, so join with
    // `/` rather than Windows' `\`.
    let parts: Vec<_> = relative
        .components()
        .map(|c| c.as_os_str().to_string_lossy())
        .collect();
    format!("./{}", parts.join("/"))
}

fn validate_eval_input_files(files: &[String]) -> Result<()> {
    let cwd = std::env::current_dir().context("failed to read current directory")?;
    validate_eval_input_files_in_cwd(files, &cwd)
}

fn validate_eval_input_files_in_cwd(files: &[String], cwd: &Path) -> Result<()> {
    for input in files {
        let input_path = Path::new(input);
        let resolved = if input_path.is_absolute() {
            input_path.to_path_buf()
        } else {
            cwd.join(input_path)
        };

        match std::fs::metadata(&resolved) {
            Ok(metadata) => {
                if !metadata.is_file() {
                    anyhow::bail!(
                        "Eval file is not a regular file: {} (from input `{input}`).",
                        resolved.display()
                    );
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if let Some(suggested) = maybe_missing_eval_file_suggestion(input, cwd) {
                    anyhow::bail!(
                        "Eval file not found: {} (from input `{input}` in `{}`). Did you mean `bt eval {suggested}`?",
                        resolved.display(),
                        cwd.display()
                    );
                }
                anyhow::bail!(
                    "Eval file not found: {} (from input `{input}` in `{}`).",
                    resolved.display(),
                    cwd.display()
                );
            }
            Err(err) => {
                return Err(err)
                    .with_context(|| format!("failed to read eval file {}", resolved.display()));
            }
        }
    }

    Ok(())
}

fn maybe_missing_eval_file_suggestion(input: &str, cwd: &Path) -> Option<String> {
    if Path::new(input).is_absolute() {
        return None;
    }
    let cwd_name = cwd.file_name()?.to_str()?;
    let prefixed = format!("{cwd_name}/");
    let suggested = input.strip_prefix(&prefixed)?;
    if suggested.is_empty() {
        return None;
    }
    let candidate = cwd.join(suggested);
    if candidate.is_file() {
        Some(suggested.to_string())
    } else {
        None
    }
}

struct JsRunnerPlan {
    cmd: Command,
    kind: RunnerKind,
}

fn build_js_plan(
    runner_override: Option<&str>,
    runner: &Path,
    files: &[String],
) -> Result<JsRunnerPlan> {
    if let Some(explicit) = runner_override {
        let resolved_runner = resolve_js_runner_command(explicit, files);
        if is_deno_runner(explicit) || js_runner::is_deno_runner_path(resolved_runner.as_ref()) {
            let runner_script = prepare_js_runner_in_cwd()?;
            return Ok(JsRunnerPlan {
                cmd: build_deno_js_command(resolved_runner.as_os_str(), &runner_script, files),
                kind: RunnerKind::Deno,
            });
        }
        let kind = runner_kind_for_bin(resolved_runner.as_ref());
        let runner_script = select_js_runner_entrypoint(runner, resolved_runner.as_ref())?;
        let runner_script = js_runner_path_for_kind(&runner_script, kind);
        let mut command = Command::new(resolved_runner);
        command.arg(runner_script).args(files);
        return Ok(JsRunnerPlan { cmd: command, kind });
    }

    if let Some(auto_runner) = find_js_runner_binary(files) {
        if js_runner::is_deno_runner_path(&auto_runner) {
            let runner_script = prepare_js_runner_in_cwd()?;
            return Ok(JsRunnerPlan {
                cmd: build_deno_js_command(auto_runner.as_os_str(), &runner_script, files),
                kind: RunnerKind::Deno,
            });
        }
        let kind = runner_kind_for_bin(auto_runner.as_ref());
        let runner_script = select_js_runner_entrypoint(runner, auto_runner.as_ref())?;
        let runner_script = js_runner_path_for_kind(&runner_script, kind);
        let mut command = Command::new(auto_runner);
        command.arg(runner_script).args(files);
        return Ok(JsRunnerPlan { cmd: command, kind });
    }

    let mut command = Command::new(js_runner::npx_program());
    command.arg("--yes").arg("tsx").arg(runner).args(files);
    Ok(JsRunnerPlan {
        cmd: command,
        kind: RunnerKind::Tsx,
    })
}

fn build_vite_node_fallback_command(runner: &Path, files: &[String]) -> Result<Command> {
    let runner = js_runner_path_for_kind(runner, RunnerKind::ViteNode);
    if let Some(path) = find_node_module_bin_for_files("vite-node", files)
        .or_else(|| js_runner::find_binary_in_path(&["vite-node"]))
    {
        let mut command = Command::new(path);
        command.arg(&runner).args(files);
        return Ok(command);
    }

    let mut command = Command::new(js_runner::npx_program());
    command
        .arg("--yes")
        .arg("vite-node")
        .arg(runner)
        .args(files);
    Ok(command)
}

fn build_deno_js_command(
    deno_runner: impl AsRef<OsStr>,
    runner: &Path,
    files: &[String],
) -> Command {
    let mut command = Command::new(deno_runner);
    command.args(deno_js_command_args(runner, files));
    command
}

fn deno_js_command_args(runner: &Path, files: &[String]) -> Vec<OsString> {
    js_runner::deno_runner_args(runner, &files_as_paths(files))
}

fn build_python_command(
    runner_override: Option<&str>,
    runner: &Path,
    files: &[String],
) -> Result<Command> {
    let search_roots = python_runner_search_roots(files);
    let Some(python) = python_runner::resolve_python_interpreter_for_roots(
        runner_override,
        PYTHON_INTERPRETER_ENV_OVERRIDES,
        &search_roots,
    ) else {
        anyhow::bail!(
            "No Python interpreter found. Please install python, create a virtualenv, or pass --runner."
        );
    };

    let mut command = Command::new(python);
    command.arg(runner).args(files);
    Ok(command)
}

/// Builds the command for a Go eval.
///
/// Two shapes, unlike the other languages. With `--runner`, the user hands us a
/// prebuilt eval binary that is already the complete program, so it is spawned
/// with **no arguments** -- the Go runner reads everything from `BT_EVAL_*` and
/// ignores argv, and appending our file list would break a `main` that parses
/// flags. Without `--runner`, `go run` compiles and runs the package directory.
fn build_go_command(runner_override: Option<&str>, files: &[String]) -> Result<Command> {
    if let Some(explicit) = runner_override {
        return Ok(Command::new(go_runner::resolve_prebuilt_runner(explicit)?));
    }

    let package_dir = go_package_dir(files)?;
    let go = require_go_toolchain()?;
    let package = resolve_go_package(&go, &package_dir)?;

    // A package that is not `package main` cannot be run. Saying so here beats
    // letting `go run` fail with output about a missing entry point.
    if package.name != "main" {
        anyhow::bail!(
            "{} is `package {}`, not `package main`, so it cannot be run. Point bt at the directory holding your eval's `func main` (e.g. `bt eval ./cmd/evals`).",
            package.import_path,
            package.name
        );
    }

    // A `package main` that never links the runner would run, report no evals,
    // and exit 0. Discovery already skips such packages; reject them here too.
    if !package.is_eval_runner() {
        anyhow::bail!(
            "{} does not import {}, so it has no evals to run. Register your evals with `evalrunner` and call `evalrunner.Main`, or point bt at the package that does.",
            package.import_path,
            go_runner::EVAL_RUNNER_IMPORT
        );
    }

    let mut command = Command::new(go);
    command.arg("run").arg(&package.dir);

    // `go run <pkg>` only works from inside the main module. Leave the working
    // directory alone when we are already inside it, so the eval's own relative
    // paths behave as the user expects. The module root comes from `go list`,
    // which accounts for `go.work` overriding the nearest `go.mod`.
    if let Some(module_root) = package.module.as_ref().and_then(|m| m.dir.as_ref()) {
        let inside_module = std::env::current_dir()
            .map(|cwd| cwd.starts_with(module_root))
            .unwrap_or(false);
        if !inside_module {
            command.current_dir(module_root);
        }
    }

    Ok(command)
}

/// Resolves the Go toolchain, or explains how to supply one.
fn require_go_toolchain() -> Result<PathBuf> {
    go_runner::resolve_go_toolchain(GO_TOOLCHAIN_ENV_OVERRIDES).ok_or_else(go_toolchain_not_found)
}

fn go_toolchain_not_found() -> anyhow::Error {
    anyhow::anyhow!(
        "No Go toolchain found. Install Go (https://go.dev/dl/), set {}, or pass a prebuilt eval binary with --runner.",
        GO_TOOLCHAIN_ENV_OVERRIDES.join(" or ")
    )
}

/// Resolves exactly one Go package, erroring when the pattern names none or many.
fn resolve_go_package(go: &Path, package_dir: &Path) -> Result<go_runner::GoPackage> {
    let patterns = [package_dir.to_string_lossy().into_owned()];
    let pattern = &patterns[0];
    let cwd = std::env::current_dir().context("failed to read current directory")?;
    let mut packages = go_runner::list_packages(go, &patterns, &cwd)?;

    match packages.len() {
        0 => anyhow::bail!("`go list` reported no package at {pattern}."),
        1 => Ok(packages.remove(0)),
        n => anyhow::bail!("`go list` reported {n} packages at {pattern}; expected one."),
    }
}

/// Collapses the expanded file list back to the single package directory that
/// `go run` needs. Go compiles a directory, not a file list.
fn go_package_dir(files: &[String]) -> Result<PathBuf> {
    let cwd = std::env::current_dir().context("failed to read current directory")?;
    let mut dirs: BTreeSet<PathBuf> = BTreeSet::new();

    for file in files {
        let path = Path::new(file);
        let absolute = if path.is_absolute() {
            path.to_path_buf()
        } else {
            cwd.join(path)
        };
        let dir = if absolute.is_dir() {
            absolute
        } else {
            absolute
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_else(|| cwd.clone())
        };
        // Canonicalize so the same directory reached by different paths counts
        // once, and so the argument stays valid if we change the working dir.
        // `dunce` keeps Windows paths in their usual `C:\...` form rather than
        // the verbatim `\\?\C:\...` form `std` returns.
        dirs.insert(dunce::canonicalize(&dir).unwrap_or(dir));
    }

    match dirs.len() {
        0 => anyhow::bail!("No Go eval package provided."),
        1 => Ok(dirs.into_iter().next().expect("exactly one entry")),
        n => anyhow::bail!(
            "Go evals must live in a single package directory, but the inputs span {n} directories: {}. Pass one package directory (e.g. `bt eval --language go ./cmd/evals`) or a prebuilt binary with --runner.",
            dirs.iter()
                .map(|d| d.display().to_string())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// True when `--runner` names a prebuilt Go eval binary, so `run` can skip file
/// discovery, which needs a Go toolchain the binary does not.
///
/// `--language go` says so outright. Without it, the runner must be a path to a
/// Go binary that links the SDK's eval runner, and the inputs must be
/// directories (or absent): JS and Python runners (`./node_modules/.bin/tsx`,
/// `.venv/bin/python`, or a Go-built wrapper) never link it, and explicit
/// source files already select a language.
fn is_prebuilt_go_runner(
    runner_override: Option<&str>,
    language_override: Option<EvalLanguage>,
    inputs: &[String],
) -> bool {
    let Some(runner) = runner_override else {
        return false;
    };
    match language_override {
        Some(EvalLanguage::Go) => true,
        Some(_) => false,
        None => {
            inputs.iter().all(|input| Path::new(input).is_dir())
                && go_runner::runner_looks_like_path(runner)
                && go_runner::is_go_eval_runner_binary(Path::new(runner))
        }
    }
}

/// Watch set for a prebuilt Go eval binary: the binary itself. Its sources are
/// out of bt's reach, and editing them does nothing until it is rebuilt.
fn go_prebuilt_runner_watch_paths(runner: &str) -> Result<Vec<PathBuf>> {
    let binary = go_runner::resolve_prebuilt_runner(runner)?;
    // Drop `.` components so `./bin/evals` reads cleanly in watch messages.
    normalize_watch_paths([binary.components().collect()])
}

/// Derives the watch set for a Go eval.
///
/// A Go binary cannot report its own sources the way the JS and Python runners
/// do, so bt works it out statically: every buildable file in the package, plus
/// the directory itself, whose mtime changes when files are added or removed.
/// Imported packages elsewhere in the module are not followed.
fn collect_go_static_dependencies(files: &[String]) -> Result<Vec<PathBuf>> {
    let package_dir = go_package_dir(files)?;
    let go = require_go_toolchain()?;
    let package = resolve_go_package(&go, &package_dir)?;

    // Watch the directory itself as well as its files: its mtime changes when a
    // file is added or removed, which the file list alone cannot notice.
    let mut paths = vec![package.dir.clone()];
    paths.extend(package.absolute_go_files().into_iter().map(PathBuf::from));

    normalize_watch_paths(paths)
}

fn python_runner_search_roots(files: &[String]) -> Vec<PathBuf> {
    let mut search_roots = Vec::new();
    if let Ok(cwd) = std::env::current_dir() {
        search_roots.push(cwd.clone());
        for file in files {
            let path = PathBuf::from(file);
            let absolute = if path.is_absolute() {
                path
            } else {
                cwd.join(path)
            };
            if let Some(parent) = absolute.parent() {
                search_roots.push(parent.to_path_buf());
            }
        }
    }
    search_roots
}

fn find_js_runner_binary(files: &[String]) -> Option<PathBuf> {
    js_runner::find_js_runner_binary(&files_as_paths(files))
}

fn resolve_js_runner_command(runner: &str, files: &[String]) -> PathBuf {
    js_runner::resolve_js_runner_command(runner, &files_as_paths(files))
}

fn find_node_module_bin_for_files(binary: &str, files: &[String]) -> Option<PathBuf> {
    js_runner::find_node_module_bin_for_files(binary, &files_as_paths(files))
}

fn files_as_paths(files: &[String]) -> Vec<PathBuf> {
    files.iter().map(PathBuf::from).collect()
}

fn is_deno_runner(runner: &str) -> bool {
    js_runner::is_deno_runner_path(Path::new(runner))
}

fn select_js_runner_entrypoint(default_runner: &Path, runner_command: &Path) -> Result<PathBuf> {
    if js_runner::is_ts_node_runner_path(runner_command) {
        // ts-node resolves modules relative to the cwd's node_modules, so the
        // runner must live inside the project tree.
        return prepare_js_runner_in_cwd();
    }
    Ok(default_runner.to_path_buf())
}

/// vite-node's CLI tears down its dev server the moment `runner.executeFile`
/// resolves, and its module wrapper resolves the instant the entry body's
/// synchronous top-level returns. The default `.ts` entry uses fire-and-forget,
/// so under vite-node specifically we swap to the `.mts` entry that wraps
/// `main()` in top-level await and keeps the wrapper pending until the work
/// is done. See `scripts/eval-runner-vite-node.mts` for the full annotation.
fn js_runner_path_for_kind(default_path: &Path, kind: RunnerKind) -> PathBuf {
    if matches!(kind, RunnerKind::ViteNode) {
        default_path.with_file_name(JS_RUNNER_VITE_NODE_FILE)
    } else {
        default_path.to_path_buf()
    }
}

fn prepare_js_runner_in_cwd() -> Result<PathBuf> {
    let source = js_runner_default_source();
    js_runner::materialize_runner_script_in_cwd("eval-runners", JS_RUNNER_DEFAULT_FILE, &source)
}

/// Builds the standalone default entry: the impl body with a fire-and-forget
/// `main().catch(...)` appended. Used everywhere except vite-node, which gets
/// the `.mts` wrapper that uses TLA against the same impl as a sibling file.
fn js_runner_default_source() -> String {
    let mut source =
        String::with_capacity(JS_RUNNER_IMPL_SOURCE.len() + JS_RUNNER_FIRE_AND_FORGET_ENTRY.len());
    source.push_str(JS_RUNNER_IMPL_SOURCE);
    source.push_str(JS_RUNNER_FIRE_AND_FORGET_ENTRY);
    source
}

fn runner_bin_name(runner_command: &Path) -> Option<String> {
    js_runner::runner_bin_name(runner_command)
}

fn runner_kind_for_bin(runner_command: &Path) -> RunnerKind {
    match runner_bin_name(runner_command).as_deref() {
        Some("tsx") => RunnerKind::Tsx,
        Some("vite-node") => RunnerKind::ViteNode,
        Some("bun") | Some("bunx") => RunnerKind::Bun,
        _ => RunnerKind::Other,
    }
}

fn should_set_node_heap_size(runner_kind: RunnerKind) -> bool {
    !matches!(runner_kind, RunnerKind::Deno | RunnerKind::Bun)
}

fn set_node_heap_size_env(command: &mut Command) {
    let heap_option = format!("--max-old-space-size={EVAL_NODE_MAX_OLD_SPACE_SIZE_MB}");
    let existing = std::env::var("NODE_OPTIONS").unwrap_or_default();
    let has_existing_max_old_space = existing
        .split_whitespace()
        .any(|arg| arg.starts_with("--max-old-space-size"));
    let merged = if existing.trim().is_empty() {
        heap_option
    } else if has_existing_max_old_space {
        existing
    } else {
        format!("{existing} {heap_option}")
    };
    command.env("NODE_OPTIONS", merged);
}

fn eval_runner_cache_dir() -> PathBuf {
    let root = std::env::var_os("XDG_CACHE_HOME")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cache")))
        .unwrap_or_else(std::env::temp_dir);

    root.join("bt")
        .join("eval-runners")
        .join(env!("CARGO_PKG_VERSION"))
}

fn prepare_eval_runners() -> Result<(PathBuf, PathBuf)> {
    prepare_eval_runners_in_dir(&eval_runner_cache_dir())
}

fn prepare_eval_runners_in_dir(cache_dir: &Path) -> Result<(PathBuf, PathBuf)> {
    std::fs::create_dir_all(cache_dir).with_context(|| {
        format!(
            "failed to create eval runner cache dir {}",
            cache_dir.display()
        )
    })?;

    // vite-node needs the impl as a sibling file because its `.mts` wrapper
    // imports `main` from it. Every other runner uses the standalone default
    // `.ts` (impl + fire-and-forget appended). Both are materialized so the
    // runner-kind-aware path swap in `js_runner_path_for_kind` works.
    materialize_runner_script(cache_dir, JS_RUNNER_IMPL_FILE, JS_RUNNER_IMPL_SOURCE)?;
    materialize_runner_script(
        cache_dir,
        JS_RUNNER_VITE_NODE_FILE,
        JS_RUNNER_VITE_NODE_SOURCE,
    )?;
    let js_runner = materialize_runner_script(
        cache_dir,
        JS_RUNNER_DEFAULT_FILE,
        &js_runner_default_source(),
    )?;
    let py_runner = materialize_runner_script(cache_dir, PY_RUNNER_FILE, PY_RUNNER_SOURCE)?;
    Ok((js_runner, py_runner))
}

fn materialize_runner_script(cache_dir: &Path, file_name: &str, source: &str) -> Result<PathBuf> {
    js_runner::materialize_runner_script(cache_dir, file_name, source)
}

#[derive(Debug)]
enum EvalEvent {
    Processing(ProcessingEventData),
    Start(ExperimentStart),
    Summary(Box<ExperimentSummary>),
    Progress(SseProgressEventData),
    Dependencies {
        files: Vec<String>,
    },
    Done,
    Error {
        message: String,
        stack: Option<String>,
        status: Option<u16>,
    },
    Console {
        stream: String,
        message: String,
    },
}

#[derive(Debug, Deserialize, Serialize)]
struct ProcessingEventData {
    #[serde(default)]
    evaluators: usize,
}

#[derive(Debug, Deserialize, Serialize, Default)]
#[serde(rename_all = "camelCase")]
struct ExperimentStart {
    #[serde(default, alias = "project_name")]
    project_name: Option<String>,
    #[serde(default, alias = "experiment_name")]
    experiment_name: Option<String>,
    #[serde(default, alias = "project_id")]
    project_id: Option<String>,
    #[serde(default, alias = "experiment_id")]
    experiment_id: Option<String>,
    #[serde(default, alias = "project_url")]
    project_url: Option<String>,
    #[serde(default, alias = "experiment_url")]
    experiment_url: Option<String>,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct ExperimentSummary {
    project_name: String,
    experiment_name: String,
    project_id: Option<String>,
    experiment_id: Option<String>,
    project_url: Option<String>,
    experiment_url: Option<String>,
    comparison_experiment_name: Option<String>,
    // This runner payload is forwarded to machine-readable output without interpretation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    comparison: Option<Value>,
    scores: HashMap<String, ScoreSummary>,
    metrics: Option<HashMap<String, MetricSummary>>,
    #[serde(default)]
    run_mode: Option<String>,
    #[serde(default)]
    is_final: Option<bool>,
    #[serde(default)]
    run_label: Option<String>,
    #[serde(default)]
    sample_count: Option<u64>,
    #[serde(default)]
    sample_seed: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    compare_command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    compare_more: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
struct ScoreSummary {
    name: String,
    score: f64,
    diff: Option<f64>,
    #[serde(default)]
    improvements: i64,
    #[serde(default)]
    regressions: i64,
}

#[derive(Debug, Deserialize)]
struct EvalErrorPayload {
    message: String,
    stack: Option<String>,
    status: Option<u16>,
}

#[derive(Debug, Deserialize, Serialize)]
struct MetricSummary {
    name: String,
    metric: f64,
    #[serde(default)]
    unit: String,
    diff: Option<f64>,
    #[serde(default)]
    improvements: i64,
    #[serde(default)]
    regressions: i64,
}

#[allow(dead_code)]
#[derive(Debug, Deserialize, Serialize)]
struct SseProgressEventData {
    id: String,
    object_type: String,
    origin: Option<serde_json::Value>,
    format: String,
    output_type: String,
    name: String,
    event: String,
    data: String,
}

#[derive(Debug, Deserialize)]
struct EvalProgressData {
    #[serde(rename = "type")]
    kind_type: String,
    kind: String,
    total: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct SseConsoleEventData {
    stream: String,
    message: String,
}

#[derive(Debug, Deserialize)]
struct SseDependenciesEventData {
    files: Vec<String>,
}

fn handle_sse_event(event: Option<String>, data: String, tx: &mpsc::UnboundedSender<EvalEvent>) {
    let event_name = event.unwrap_or_default();
    match event_name.as_str() {
        "processing" => {
            if let Ok(payload) = serde_json::from_str::<ProcessingEventData>(&data) {
                let _ = tx.send(EvalEvent::Processing(payload));
            }
        }
        "start" => {
            if let Ok(start) = serde_json::from_str::<ExperimentStart>(&data) {
                let _ = tx.send(EvalEvent::Start(start));
            }
        }
        "summary" => {
            if let Ok(summary) = serde_json::from_str::<Box<ExperimentSummary>>(&data) {
                let _ = tx.send(EvalEvent::Summary(summary));
            }
        }
        "progress" => {
            if let Ok(progress) = serde_json::from_str::<SseProgressEventData>(&data) {
                let _ = tx.send(EvalEvent::Progress(progress));
            }
        }
        "console" => {
            if let Ok(console) = serde_json::from_str::<SseConsoleEventData>(&data) {
                let _ = tx.send(EvalEvent::Console {
                    stream: console.stream,
                    message: console.message,
                });
            }
        }
        "error" => {
            if let Ok(payload) = serde_json::from_str::<EvalErrorPayload>(&data) {
                let _ = tx.send(EvalEvent::Error {
                    message: payload.message,
                    stack: payload.stack,
                    status: payload.status,
                });
            } else {
                let _ = tx.send(EvalEvent::Error {
                    message: data,
                    stack: None,
                    status: None,
                });
            }
        }
        "dependencies" => {
            if let Ok(payload) = serde_json::from_str::<SseDependenciesEventData>(&data) {
                let _ = tx.send(EvalEvent::Dependencies {
                    files: payload.files,
                });
            }
        }
        "done" => {
            let _ = tx.send(EvalEvent::Done);
        }
        _ => {}
    }
}

struct EvalUi {
    progress: MultiProgress,
    bars: HashMap<String, EvalBarState>,
    bar_style: ProgressStyle,
    spinner_style: ProgressStyle,
    jsonl: bool,
    list: bool,
    verbose: bool,
    deferred_errors: Vec<String>,
    suppressed_stderr_lines: usize,
    finished: bool,
    profile: Option<String>,
}

struct EvalBarState {
    bar: ProgressBar,
    pending_total: Option<u64>,
    last_total_update: Option<std::time::Instant>,
}

impl EvalUi {
    fn new(jsonl: bool, list: bool, verbose: bool, profile: Option<String>) -> Self {
        let draw_target = if std::io::stderr().is_terminal() && animations_enabled() && !is_quiet()
        {
            ProgressDrawTarget::stderr_with_hz(10)
        } else {
            ProgressDrawTarget::stderr()
        };
        let progress = MultiProgress::with_draw_target(draw_target);
        let bar_style =
            ProgressStyle::with_template("{bar:10.blue} {msg} {percent}% {pos}/{len} {eta}")
                .unwrap();
        let spinner_style = ProgressStyle::default_spinner()
            .tick_strings(EVAL_SPINNER_TICK_STRINGS)
            .template("{spinner:.cyan} {msg}")
            .unwrap();
        Self {
            progress,
            bars: HashMap::new(),
            bar_style,
            spinner_style,
            jsonl,
            list,
            verbose,
            deferred_errors: Vec::new(),
            suppressed_stderr_lines: 0,
            finished: false,
            profile,
        }
    }

    fn finish(&mut self) {
        if self.finished {
            return;
        }
        for (_, state) in self.bars.drain() {
            state.bar.finish_and_clear();
        }
        let _ = self.progress.clear();
        self.progress.set_draw_target(ProgressDrawTarget::hidden());
        self.print_deferred_error_footnote();
        self.finished = true;
    }

    fn handle(&mut self, event: EvalEvent) {
        match event {
            EvalEvent::Processing(payload) => {
                self.print_persistent_line(format_processing_line(payload.evaluators));
            }
            EvalEvent::Start(start) => {
                if let Some(line) = format_start_line(&start) {
                    self.print_persistent_line(line);
                }
            }
            EvalEvent::Summary(summary) => {
                let summary = enrich_experiment_summary(*summary, self.profile.as_deref());
                if self.jsonl {
                    if let Ok(line) = serde_json::to_string(&summary) {
                        println!("{line}");
                    }
                } else {
                    let rendered = format_experiment_summary(&summary);
                    self.print_persistent_multiline(rendered);
                }
            }
            EvalEvent::Progress(progress) => {
                self.handle_progress(progress);
            }
            EvalEvent::Dependencies { .. } => {}
            EvalEvent::Console { stream, message } => {
                if stream == "stderr" && message.starts_with("Warning:") {
                    self.print_persistent_line(message);
                } else if stream == "stdout" && (self.list || self.jsonl) {
                    println!("{message}");
                } else if stream == "stderr" && !self.verbose {
                    self.suppressed_stderr_lines += 1;
                } else {
                    // `MultiProgress::println` is a no-op when stderr is not a
                    // terminal, which would drop runner output such as `go run`
                    // compile errors.
                    self.print_persistent_line(message);
                }
            }
            EvalEvent::Error { message, stack, .. } => {
                let show_hint = message.contains("Please specify an api key");
                if self.verbose {
                    self.print_persistent_line(message.as_str().red().to_string());
                    if let Some(stack) = stack {
                        for line in stack.lines() {
                            self.print_persistent_line(line.dark_grey().to_string());
                        }
                    }
                } else {
                    self.record_deferred_error(message);
                }
                if show_hint {
                    let hint = "Hint: set BRAINTRUST_API_KEY, run `bt login`/`bt login --oauth`, or use --no-send-logs for local evals.";
                    if self.verbose {
                        self.print_persistent_line(hint.dark_grey().to_string());
                    } else {
                        self.record_deferred_error(hint.to_string());
                    }
                }
            }
            EvalEvent::Done => {
                self.finish();
            }
        }
    }

    fn handle_progress(&mut self, progress: SseProgressEventData) {
        let payload = match serde_json::from_str::<EvalProgressData>(&progress.data) {
            Ok(payload) if payload.kind_type == "eval_progress" => payload,
            _ => return,
        };

        match payload.kind.as_str() {
            "start" => {
                let bar = if let Some(total) = payload.total {
                    if total >= EVAL_MIN_DETERMINATE_TOTAL {
                        let bar = self.progress.add(ProgressBar::new(total));
                        bar.set_style(self.bar_style.clone());
                        bar
                    } else {
                        let bar = self.progress.add(ProgressBar::new_spinner());
                        bar.set_style(self.spinner_style.clone());
                        if std::io::stderr().is_terminal() && animations_enabled() && !is_quiet() {
                            bar.enable_steady_tick(Duration::from_millis(80));
                        }
                        bar
                    }
                } else {
                    let bar = self.progress.add(ProgressBar::new_spinner());
                    bar.set_style(self.spinner_style.clone());
                    if std::io::stderr().is_terminal() && animations_enabled() && !is_quiet() {
                        bar.enable_steady_tick(Duration::from_millis(80));
                    }
                    bar
                };
                bar.set_message(fit_name_to_spaces(&progress.name, MAX_NAME_LENGTH));
                let last_total_update = if bar.length().is_some() {
                    Some(std::time::Instant::now())
                } else {
                    None
                };
                self.bars.insert(
                    progress.name.clone(),
                    EvalBarState {
                        bar,
                        pending_total: None,
                        last_total_update,
                    },
                );
            }
            "increment" => {
                if let Some(state) = self.bars.get_mut(&progress.name) {
                    state.bar.inc(1);
                    state
                        .bar
                        .set_message(fit_name_to_spaces(&progress.name, MAX_NAME_LENGTH));
                    Self::ensure_total_not_below_position(state, &self.bar_style);
                    Self::maybe_apply_pending_total(state, &self.bar_style, false);
                }
            }
            "set_total" => {
                if let Some(state) = self.bars.get_mut(&progress.name) {
                    if let Some(total) = payload.total {
                        let target = total.max(state.bar.position());
                        state.pending_total = Some(
                            state
                                .pending_total
                                .map_or(target, |pending| pending.max(target)),
                        );
                        let force_apply = state.bar.length().is_none();
                        Self::maybe_apply_pending_total(state, &self.bar_style, force_apply);
                    }
                }
            }
            "stop" => {
                if let Some(mut state) = self.bars.remove(&progress.name) {
                    Self::maybe_apply_pending_total(&mut state, &self.bar_style, true);
                    state.bar.finish_and_clear();
                }
            }
            _ => {}
        }
    }

    fn min_total_update_step(current_total: u64) -> u64 {
        EVAL_TOTAL_SMOOTH_MIN_STEP.max(current_total / EVAL_TOTAL_SMOOTH_DELTA_DIVISOR)
    }

    fn should_apply_total_update(state: &EvalBarState, target_total: u64) -> bool {
        let current_total = state.bar.length().unwrap_or(0);
        if current_total == 0 {
            return true;
        }
        let delta = target_total.saturating_sub(current_total);
        if delta >= Self::min_total_update_step(current_total) {
            return true;
        }
        state
            .last_total_update
            .map(|instant| instant.elapsed() >= EVAL_TOTAL_SMOOTH_INTERVAL)
            .unwrap_or(true)
    }

    fn apply_total_update(state: &mut EvalBarState, style: &ProgressStyle, total: u64) {
        let clamped = total.max(state.bar.position());
        state.bar.disable_steady_tick();
        state.bar.set_length(clamped);
        state.bar.set_style(style.clone());
        state.last_total_update = Some(std::time::Instant::now());
    }

    fn maybe_apply_pending_total(state: &mut EvalBarState, style: &ProgressStyle, force: bool) {
        let mut target_total = match state.pending_total {
            Some(total) => total,
            None => return,
        };

        target_total = target_total.max(state.bar.position());
        if state.bar.length().is_none() && target_total < EVAL_MIN_DETERMINATE_TOTAL {
            return;
        }
        let current_total = state.bar.length().unwrap_or(0);
        if target_total <= current_total {
            state.pending_total = None;
            return;
        }

        if force || Self::should_apply_total_update(state, target_total) {
            Self::apply_total_update(state, style, target_total);
            state.pending_total = None;
        }
    }

    fn ensure_total_not_below_position(state: &mut EvalBarState, style: &ProgressStyle) {
        if let Some(total) = state.bar.length() {
            let position = state.bar.position();
            if position > total {
                Self::apply_total_update(state, style, position);
                if let Some(pending_total) = state.pending_total {
                    state.pending_total = Some(pending_total.max(position));
                }
            }
        }
    }

    fn print_persistent_line(&self, line: String) {
        self.progress.suspend(|| {
            eprintln!("{line}");
        });
    }

    fn print_persistent_multiline(&self, text: String) {
        self.progress.suspend(|| {
            for line in text.lines() {
                eprintln!("{line}");
            }
        });
    }

    fn record_deferred_error(&mut self, message: String) {
        let trimmed = message.trim();
        if trimmed.is_empty() {
            return;
        }
        if self
            .deferred_errors
            .iter()
            .any(|existing| existing == trimmed)
        {
            return;
        }
        if self.deferred_errors.len() < MAX_DEFERRED_EVAL_ERRORS {
            self.deferred_errors.push(trimmed.to_string());
        }
    }

    fn print_deferred_error_footnote(&self) {
        if self.verbose {
            return;
        }
        if self.deferred_errors.is_empty() && self.suppressed_stderr_lines == 0 {
            return;
        }

        eprintln!();
        if !self.deferred_errors.is_empty() {
            let noun = if self.deferred_errors.len() == 1 {
                "error"
            } else {
                "errors"
            };
            eprintln!(
                "Encountered {} evaluator {noun}:",
                self.deferred_errors.len()
            );
            for message in &self.deferred_errors {
                eprintln!("  - {message}");
            }
        }
        if self.suppressed_stderr_lines > 0 {
            eprintln!(
                "Suppressed {} stderr line(s). Re-run with `bt eval --verbose ...` to inspect details.",
                self.suppressed_stderr_lines
            );
        }
    }
}

impl Drop for EvalUi {
    fn drop(&mut self) {
        self.finish();
    }
}

fn fit_name_to_spaces(name: &str, length: usize) -> String {
    let char_count = name.chars().count();
    if char_count < length {
        let mut padded = name.to_string();
        padded.push_str(&" ".repeat(length - char_count));
        return padded;
    }
    if char_count == length {
        return name.to_string();
    }
    if length <= 3 {
        return name.chars().take(length).collect();
    }
    if length <= 5 {
        let truncated: String = name.chars().take(length - 3).collect();
        return format!("{truncated}...");
    }

    // Keep both prefix and suffix so similarly named evaluators remain distinguishable.
    let keep_total = length - 3;
    let head_len = keep_total / 2;
    let tail_len = keep_total - head_len;
    let head: String = name.chars().take(head_len).collect();
    let tail: String = name
        .chars()
        .rev()
        .take(tail_len)
        .collect::<String>()
        .chars()
        .rev()
        .collect();
    format!("{head}...{tail}")
}

fn format_processing_line(evaluators: usize) -> String {
    let noun = if evaluators == 1 {
        "evaluator"
    } else {
        "evaluators"
    };
    format!("Processing {evaluators} {noun}...")
}

fn format_start_line(start: &ExperimentStart) -> Option<String> {
    let experiment_name = start
        .experiment_name
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let experiment_url = start
        .experiment_url
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let arrow = "▶".cyan();

    match (experiment_name, experiment_url) {
        (Some(name), Some(url)) => Some(format!(
            "{arrow} Experiment {} is running at {url}",
            name.bold()
        )),
        (Some(name), None) => Some(format!(
            "{arrow} Experiment {} is running at locally",
            name.bold()
        )),
        (None, Some(url)) => Some(format!("{arrow} Experiment is running at {url}")),
        (None, None) => None,
    }
}

fn format_experiment_summary(summary: &ExperimentSummary) -> String {
    let mut parts: Vec<String> = Vec::new();

    if let Some(run_label) = summary.run_label.as_deref() {
        let line = if summary.is_final == Some(false) {
            run_label.yellow().to_string()
        } else {
            run_label.to_string()
        };
        parts.push(line);
    }

    if let Some(comparison) = summary.comparison_experiment_name.as_deref() {
        let line = format!(
            "{baseline} {baseline_tag} ← {comparison_name} {comparison_tag}",
            baseline = comparison,
            baseline_tag = "(baseline)".dark_grey(),
            comparison_name = summary.experiment_name,
            comparison_tag = "(comparison)".dark_grey(),
        );
        parts.push(line);
    }

    let has_scores = !summary.scores.is_empty();
    let has_metrics = summary
        .metrics
        .as_ref()
        .map(|metrics| !metrics.is_empty())
        .unwrap_or(false);

    if has_scores || has_metrics {
        let has_comparison = summary.comparison_experiment_name.is_some();
        let columns = experiment_summary_columns(summary);
        let mut rows: Vec<SummaryMetricRow> = Vec::new();

        let mut score_values: Vec<_> = summary.scores.values().collect();
        score_values.sort_by(|a, b| a.name.cmp(&b.name));
        for score in score_values {
            rows.push(score_summary_row(score, has_comparison));
        }

        if let Some(metrics) = &summary.metrics {
            let mut metric_values: Vec<_> = metrics.values().collect();
            metric_values.sort_by(|a, b| a.name.cmp(&b.name));
            for metric in metric_values {
                rows.push(metric_summary_row(metric, has_comparison));
            }
        }

        parts.push(render_experiment_summary_table(
            &columns,
            &rows,
            &SummaryTableOptions {
                show_all_rows: false,
                hidden_rows_message: Some("zero/no-change rows omitted".to_string()),
            },
        ));
    }

    if let Some(url) = &summary.experiment_url {
        parts.push(format!("See results at {url}"));
    }

    if let Some(command) = format_experiment_compare_command(summary) {
        parts.push(command);
    }

    let content = parts.join("\n\n");
    box_with_title("Experiment summary", &content)
}

fn experiment_summary_columns(summary: &ExperimentSummary) -> Vec<SummaryExperimentColumn> {
    if let Some(baseline) = summary.comparison_experiment_name.as_deref() {
        vec![
            SummaryExperimentColumn {
                name: baseline.to_string(),
                role: Some("baseline".to_string()),
            },
            SummaryExperimentColumn {
                name: summary.experiment_name.clone(),
                role: Some("comparison".to_string()),
            },
        ]
    } else {
        vec![SummaryExperimentColumn {
            name: summary.experiment_name.clone(),
            role: None,
        }]
    }
}

fn score_summary_row(score: &ScoreSummary, has_comparison: bool) -> SummaryMetricRow {
    let comparison_cell = SummaryMetricCell {
        value: Some(score.score),
        delta: score.diff,
        improvements: score.improvements,
        regressions: score.regressions,
    };
    SummaryMetricRow {
        name: score.name.clone(),
        kind: SummaryMetricKind::Score,
        unit: Some("%".to_string()),
        cells: summary_cells(comparison_cell, has_comparison),
    }
}

fn metric_summary_row(metric: &MetricSummary, has_comparison: bool) -> SummaryMetricRow {
    let comparison_cell = SummaryMetricCell {
        value: Some(metric.metric),
        delta: metric.diff,
        improvements: metric.improvements,
        regressions: metric.regressions,
    };
    SummaryMetricRow {
        name: metric.name.clone(),
        kind: SummaryMetricKind::Metric,
        unit: summary_metric_unit(&metric.name, Some(&metric.unit)),
        cells: summary_cells(comparison_cell, has_comparison),
    }
}

fn summary_cells(
    comparison_cell: SummaryMetricCell,
    has_comparison: bool,
) -> Vec<SummaryMetricCell> {
    if has_comparison {
        let baseline_value = comparison_cell
            .value
            .zip(comparison_cell.delta)
            .map(|(value, delta)| value - delta);
        vec![
            SummaryMetricCell {
                value: baseline_value,
                delta: None,
                improvements: 0,
                regressions: 0,
            },
            comparison_cell,
        ]
    } else {
        vec![SummaryMetricCell {
            delta: None,
            improvements: 0,
            regressions: 0,
            ..comparison_cell
        }]
    }
}

const COMPARE_MORE_HINT: &str = "append more experiment names at the end; max 7 comparisons";

fn enrich_experiment_summary(
    mut summary: ExperimentSummary,
    profile: Option<&str>,
) -> ExperimentSummary {
    if summary.compare_command.is_none() {
        summary.compare_command = build_experiment_compare_command(&summary, profile);
    }
    if summary.compare_command.is_some() && summary.compare_more.is_none() {
        summary.compare_more = Some(COMPARE_MORE_HINT.to_string());
    }
    summary
}

fn format_experiment_compare_command(summary: &ExperimentSummary) -> Option<String> {
    let command = summary
        .compare_command
        .clone()
        .or_else(|| build_experiment_compare_command(summary, None))?;
    let compare_more = summary.compare_more.as_deref().unwrap_or(COMPARE_MORE_HINT);

    Some(format!(
        "compare_command: {command}\ncompare_more: {compare_more}"
    ))
}

fn build_experiment_compare_command(
    summary: &ExperimentSummary,
    profile: Option<&str>,
) -> Option<String> {
    let baseline = summary.comparison_experiment_name.as_deref()?.trim();
    if baseline.is_empty() {
        return None;
    }
    let project = summary.project_name.trim();
    let experiment = summary.experiment_name.trim();
    if project.is_empty() || experiment.is_empty() {
        return None;
    }

    let profile_args = profile
        .map(str::trim)
        .filter(|profile| !profile.is_empty())
        .map(|profile| format!(" --profile {}", shell_quote_arg(profile)))
        .unwrap_or_default();

    Some(format!(
        "bt experiments compare{profile_args} -p {} {} {}",
        shell_quote_arg(project),
        shell_quote_arg(baseline),
        shell_quote_arg(experiment),
    ))
}

fn shell_quote_arg(value: &str) -> String {
    if value
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.' | '/' | ':' | '='))
    {
        value.to_string()
    } else {
        format!("'{}'", value.replace('\'', "'\\''"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::{Mutex, OnceLock};
    use std::time::{SystemTime, UNIX_EPOCH};

    #[derive(Debug, Parser)]
    struct EvalArgsHarness {
        #[command(flatten)]
        eval: EvalArgs,
    }

    #[tokio::test]
    async fn large_go_dev_request_uses_file() {
        let input = "x".repeat(240 * 1024);
        let request: EvalRequest = serde_json::from_value(json!({
            "name": "test-eval",
            "data": {"data": [{"input": input}]},
        }))
        .expect("valid eval request");
        let mut env = Vec::new();

        let path = prepare_dev_request(&request, EvalLanguage::Go, &mut env)
            .await
            .expect("prepare eval request")
            .expect("large request should leave room for the rest of the environment");
        assert_eq!(
            env,
            vec![(DEV_REQUEST_FILE_ENV, path.as_os_str().to_owned())]
        );

        let stored = fs::read(&path).expect("read eval request file");
        let stored: EvalRequest = serde_json::from_slice(&stored).expect("valid eval request");
        assert!(
            stored.data == request.data,
            "request data should round-trip"
        );
    }

    fn env_test_lock() -> &'static Mutex<()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }

    fn set_env_var(key: &str, value: &str) -> Option<String> {
        let previous = std::env::var(key).ok();
        // Safe in tests because access is serialized with env_test_lock().
        unsafe { std::env::set_var(key, value) };
        previous
    }

    fn clear_env_var(key: &str) -> Option<String> {
        let previous = std::env::var(key).ok();
        // Safe in tests because access is serialized with env_test_lock().
        unsafe { std::env::remove_var(key) };
        previous
    }

    fn restore_env_var(key: &str, previous: Option<String>) {
        match previous {
            Some(value) => {
                // Safe in tests because access is serialized with env_test_lock().
                unsafe { std::env::set_var(key, value) };
            }
            None => {
                // Safe in tests because access is serialized with env_test_lock().
                unsafe { std::env::remove_var(key) };
            }
        }
    }

    #[cfg(unix)]
    fn exit_status(code: i32) -> ExitStatus {
        use std::os::unix::process::ExitStatusExt;
        ExitStatus::from_raw(code << 8)
    }

    #[cfg(windows)]
    fn exit_status(code: i32) -> ExitStatus {
        use std::os::windows::process::ExitStatusExt;
        ExitStatus::from_raw(code as u32)
    }

    fn success_status() -> ExitStatus {
        exit_status(0)
    }

    #[test]
    fn eval_request_keeps_trial_count_for_the_runner() {
        let request: EvalRequest =
            serde_json::from_str(r#"{"name":"test-eval","data":{"data":[]},"trial_count":3}"#)
                .expect("eval request should parse");

        let forwarded = serde_json::to_value(&request).expect("eval request should serialize");
        assert_eq!(forwarded["trial_count"], json!(3));
    }

    #[test]
    fn eval_request_forwards_experiment_fields_without_changing_omitted_fields() {
        let body = json!({
            "name": "test-eval",
            "data": {"data": []},
            "metadata": {"nested": {"run": 1}},
            "tags": [],
            "repo_info": {"branch": "test-branch", "dirty": true}
        });
        let request: EvalRequest = serde_json::from_value(body.clone()).unwrap();
        let forwarded = serde_json::to_value(request).unwrap();
        for key in ["metadata", "tags", "repo_info"] {
            assert_eq!(forwarded[key], body[key]);
        }

        let request: EvalRequest =
            serde_json::from_value(json!({"name": "test-eval", "data": {"data": []}})).unwrap();
        let forwarded = serde_json::to_value(request).unwrap();
        for key in ["metadata", "tags", "repo_info"] {
            assert!(forwarded.get(key).is_none());
        }
    }

    #[test]
    fn dev_runner_error_includes_stderr() {
        let error = unstructured_runner_error(
            exit_status(1),
            &["import failed".to_string(), "traceback line".to_string()],
        );
        assert!(error.contains("Eval runner exited with"));
        assert!(error.contains("Runner stderr:\nimport failed\ntraceback line"));
    }

    #[test]
    fn dev_runner_stderr_excerpt_is_bounded_and_utf8_safe() {
        let stderr = format!(
            "old details{}final traceback",
            "é".repeat(DEV_RUNNER_STDERR_EXCERPT_MAX_BYTES)
        );
        let excerpt = bounded_stderr_excerpt(&[stderr]).expect("stderr excerpt");
        assert!(excerpt.starts_with("…[stderr truncated]"));
        assert!(excerpt.ends_with("final traceback"));
        assert!(excerpt.len() <= DEV_RUNNER_STDERR_EXCERPT_MAX_BYTES + 32);
    }

    #[test]
    fn dev_api_url_logging_strips_paths_queries_and_credentials() {
        assert_eq!(
            api_url_for_log("https://user:secret@api.example.test:8443/private?token=secret"),
            "https://api.example.test:8443"
        );
        assert_eq!(api_url_for_log("not a URL"), "<invalid URL>");
    }

    #[test]
    fn configured_dev_api_url_takes_precedence_over_org_discovery() {
        assert_eq!(
            select_effective_dev_api_url(
                Some("http://internal-api.example.test"),
                Some("https://public-api.example.test"),
            ),
            Some((
                "http://internal-api.example.test",
                "--api-url/BRAINTRUST_API_URL"
            ))
        );
        assert_eq!(
            select_effective_dev_api_url(None, Some("https://public-api.example.test")),
            Some(("https://public-api.example.test", "authenticated org"))
        );
    }

    #[test]
    fn dev_list_manifest_is_identified_separately_from_user_stdout() {
        let stdout = vec![
            "user diagnostic".to_string(),
            r#"{"test-eval":{"parameters":{"default":"private-value"}}}"#.to_string(),
        ];
        let parsed = parse_dev_list_manifest(&stdout).expect("manifest");
        match parsed {
            DevListManifestOutput::Line { index, manifest } => {
                assert_eq!(index, 1);
                assert_eq!(
                    manifest["test-eval"]["parameters"]["default"],
                    "private-value"
                );
            }
            DevListManifestOutput::Joined(_) => panic!("expected a single-line manifest"),
        }
    }

    fn get_command_env(command: &Command, key: &str) -> Option<String> {
        command.as_std().get_envs().find_map(|(env_key, value)| {
            if env_key == OsStr::new(key) {
                value.map(|v| v.to_string_lossy().to_string())
            } else {
                None
            }
        })
    }

    /// Takes the environment lock, recovering from poisoning.
    ///
    /// The lock only serializes access to process environment variables, and
    /// every test that takes it saves and restores what it touches. A panic
    /// elsewhere therefore leaves nothing corrupt to guard, so recovering stops
    /// one failing test from cascading into every other env-dependent test.
    fn lock_env() -> std::sync::MutexGuard<'static, ()> {
        env_test_lock()
            .lock()
            .unwrap_or_else(|err| err.into_inner())
    }

    /// Writes an executable stub `go` that answers `list -json` with `json`.
    ///
    /// The Go path now delegates package layout to the toolchain, so exercising
    /// it needs a `go` that replies rather than merely a path that exists.
    fn write_fake_go(dir: &Path, json: &str) -> PathBuf {
        write_fake_go_with(dir, json, "", 0)
    }

    /// Writes a stub `go` that prints `stdout`, then `stderr` to stderr, and
    /// exits with `code`: a shell script on Unix, a batch file on Windows.
    fn write_fake_go_with(dir: &Path, stdout: &str, stderr: &str, code: i32) -> PathBuf {
        let stdout_path = dir.join("fake-go-stdout.txt");
        let stderr_path = dir.join("fake-go-stderr.txt");
        fs::write(&stdout_path, stdout).expect("fake go stdout written");
        fs::write(&stderr_path, stderr).expect("fake go stderr written");

        #[cfg(unix)]
        let fake_go = {
            use std::os::unix::fs::PermissionsExt;

            let fake_go = dir.join("go");
            fs::write(
                &fake_go,
                format!(
                    "#!/bin/sh\ncat '{}'\ncat '{}' >&2\nexit {code}\n",
                    stdout_path.display(),
                    stderr_path.display()
                ),
            )
            .expect("fake go written");
            fs::set_permissions(&fake_go, fs::Permissions::from_mode(0o755))
                .expect("fake go made executable");
            fake_go
        };
        #[cfg(windows)]
        let fake_go = {
            let fake_go = dir.join("go.cmd");
            fs::write(
                &fake_go,
                format!(
                    "@type \"{}\"\r\n@type \"{}\" 1>&2\r\n@exit /b {code}\r\n",
                    stdout_path.display(),
                    stderr_path.display()
                ),
            )
            .expect("fake go written");
            fake_go
        };
        fake_go
    }

    /// A single `go list -json` document for `dir` holding `files`.
    fn go_list_json(dir: &Path, name: &str, files: &[&str], deps: &[&str]) -> String {
        go_package_json(dir, "example.test/evals", name, files, deps, dir)
    }

    /// A `go list -json` document for the package at `dir` in the module at
    /// `module_dir`. Built with serde so Windows paths are escaped.
    fn go_package_json(
        dir: &Path,
        import_path: &str,
        name: &str,
        files: &[&str],
        deps: &[&str],
        module_dir: &Path,
    ) -> String {
        serde_json::json!({
            "Dir": dir,
            "ImportPath": import_path,
            "Name": name,
            "GoFiles": files,
            "Deps": deps,
            "Module": {"Path": "example.test", "Dir": module_dir},
        })
        .to_string()
    }

    fn make_temp_dir(prefix: &str) -> PathBuf {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock before unix epoch")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "bt-eval-tests-{prefix}-{}-{now}",
            std::process::id()
        ));
        fs::create_dir_all(&path).expect("create temp dir");
        path
    }

    fn eval_progress_event(name: &str, kind: &str, total: Option<u64>) -> SseProgressEventData {
        SseProgressEventData {
            id: format!("id-{kind}"),
            object_type: "task".to_string(),
            origin: None,
            format: "global".to_string(),
            output_type: "any".to_string(),
            name: name.to_string(),
            event: "progress".to_string(),
            data: serde_json::json!({
                "type": "eval_progress",
                "kind": kind,
                "total": total,
            })
            .to_string(),
        }
    }

    #[test]
    fn collect_allowed_dev_origins_includes_app_origin_and_dedupes() {
        let origins = collect_allowed_dev_origins(
            &[
                "https://example.com".to_string(),
                "https://example.com".to_string(),
            ],
            "https://app.example.dev/some/path",
        );
        assert_eq!(
            origins,
            vec![
                "https://app.example.dev".to_string(),
                "https://example.com".to_string()
            ]
        );
    }

    #[test]
    fn is_allowed_origin_accepts_configured_origin() {
        let allowed = vec!["https://example.com".to_string()];
        assert!(is_allowed_origin("https://example.com", &allowed));
        assert!(!is_allowed_origin("https://evil.example", &allowed));
    }

    #[test]
    fn materialize_runner_script_writes_and_refreshes_content() {
        let dir = make_temp_dir("materialize");
        let path = dir.join("runner.py");
        fs::write(&path, "stale").expect("stale file should be written");

        for source in ["fresh", "fresher"] {
            let written = materialize_runner_script(&dir, "runner.py", source)
                .expect("runner script should be materialized");
            assert_eq!(written, path);
            let contents = fs::read_to_string(&path).expect("runner script should be readable");
            assert_eq!(contents, source);
        }

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn prepare_eval_runners_writes_embedded_scripts() {
        let dir = make_temp_dir("embedded");
        let (js_runner, py_runner) =
            prepare_eval_runners_in_dir(&dir).expect("embedded runners should be materialized");

        let js = fs::read_to_string(&js_runner).expect("js runner should be readable");
        let py = fs::read_to_string(py_runner).expect("python runner should be readable");
        assert_eq!(js, js_runner_default_source());
        assert_eq!(py, PY_RUNNER_SOURCE);

        // The shared impl and vite-node entry are materialized alongside the
        // default entry so vite-node's `.mts` can import the impl as a sibling.
        let impl_path = dir.join(JS_RUNNER_IMPL_FILE);
        let vite_node_path = dir.join(JS_RUNNER_VITE_NODE_FILE);
        assert_eq!(
            fs::read_to_string(&impl_path).expect("impl should be readable"),
            JS_RUNNER_IMPL_SOURCE
        );
        assert_eq!(
            fs::read_to_string(&vite_node_path).expect("vite-node entry should be readable"),
            JS_RUNNER_VITE_NODE_SOURCE
        );

        // The vite-node entry sits in the same directory as the default entry,
        // which is what `js_runner_path_for_kind` relies on.
        assert_eq!(
            js_runner_path_for_kind(&js_runner, RunnerKind::ViteNode),
            vite_node_path
        );
        assert_eq!(
            js_runner_path_for_kind(&js_runner, RunnerKind::Tsx),
            js_runner
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolve_js_runner_command_finds_local_node_module_bin() {
        let dir = make_temp_dir("resolve-runner");
        let eval_dir = dir.join("evals");
        let bin_dir = dir.join("node_modules").join(".bin");
        std::fs::create_dir_all(&eval_dir).expect("eval dir should be created");
        std::fs::create_dir_all(&bin_dir).expect("bin dir should be created");
        let local_runner = bin_dir.join("vite-node");
        std::fs::write(&local_runner, "echo").expect("local runner should be written");

        let file = eval_dir.join("sample.eval.ts");
        let files = vec![file.to_string_lossy().to_string()];

        let resolved = resolve_js_runner_command("vite-node", &files);
        assert_eq!(resolved, local_runner);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn expand_eval_file_globs_expands_flat_glob() {
        let dir = make_temp_dir("glob-flat");
        fs::write(dir.join("a.eval.ts"), "").unwrap();
        fs::write(dir.join("b.eval.ts"), "").unwrap();

        let pattern = dir.join("*.eval.ts").to_string_lossy().into_owned();
        let mut result = expand_eval_file_globs(&[pattern]).expect("glob should expand");
        result.sort();

        assert_eq!(result.len(), 2);
        assert!(result[0].ends_with("a.eval.ts"));
        assert!(result[1].ends_with("b.eval.ts"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn expand_eval_file_globs_expands_recursive_glob() {
        let dir = make_temp_dir("glob-recursive");
        let sub = dir.join("sub");
        fs::create_dir_all(&sub).unwrap();
        fs::write(dir.join("a.eval.ts"), "").unwrap();
        fs::write(sub.join("b.eval.ts"), "").unwrap();

        let pattern = dir.join("**/*.eval.ts").to_string_lossy().into_owned();
        let mut result = expand_eval_file_globs(&[pattern]).expect("glob should expand");
        result.sort();

        assert_eq!(result.len(), 2);
        assert!(result[0].ends_with("a.eval.ts"));
        assert!(result[1].ends_with("b.eval.ts"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn expand_eval_file_globs_errors_on_no_matches() {
        let dir = make_temp_dir("glob-no-match");
        let pattern = dir.join("*.eval.ts").to_string_lossy().into_owned();
        let err = expand_eval_file_globs(&[pattern]).expect_err("empty glob should fail");
        assert!(format!("{err}").contains("glob pattern matched no files"));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn expand_eval_file_globs_passes_through_non_glob() {
        let result = expand_eval_file_globs(&["src/foo.eval.ts".to_string()])
            .expect("non-glob should pass through");
        assert_eq!(result, vec!["src/foo.eval.ts"]);
    }

    #[test]
    fn expand_eval_file_globs_expands_directory() {
        let dir = make_temp_dir("glob-dir");
        let sub = dir.join("sub");
        fs::create_dir_all(&sub).unwrap();
        // eval files at root and in subdirectory
        fs::write(dir.join("a.eval.ts"), "").unwrap();
        fs::write(sub.join("b.eval.py"), "").unwrap();
        // non-eval file — should NOT be included
        fs::write(dir.join("helper.ts"), "").unwrap();

        let mut result = expand_eval_file_globs(&[dir.to_string_lossy().into_owned()])
            .expect("dir should expand");
        result.sort();

        assert_eq!(
            result.len(),
            2,
            "expected only *.eval.* files, got: {result:?}"
        );
        assert!(result.iter().any(|p| p.ends_with("a.eval.ts")));
        assert!(result.iter().any(|p| p.ends_with("b.eval.py")));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn expand_eval_file_globs_directory_finds_eval_prefix_files() {
        // `bt eval .` should find eval_*.py just like the defaults do.
        let dir = make_temp_dir("glob-dir-eval-prefix");
        fs::write(dir.join("eval_foo.py"), "").unwrap();
        fs::write(dir.join("foo.eval.ts"), "").unwrap();
        fs::write(dir.join("helper.py"), "").unwrap(); // not an eval file

        let mut result =
            expand_eval_file_globs(&[dir.to_string_lossy().into_owned()]).expect("should expand");
        result.sort();

        assert_eq!(
            result.len(),
            2,
            "should find both eval_*.py and *.eval.ts: {result:?}"
        );
        assert!(result.iter().any(|p| p.ends_with("eval_foo.py")));
        assert!(result.iter().any(|p| p.ends_with("foo.eval.ts")));

        let _ = fs::remove_dir_all(&dir);
    }

    // --- Mixed inputs ---

    #[test]
    fn expand_eval_file_globs_dir_and_explicit_file() {
        let dir = make_temp_dir("glob-mixed-dir-file");
        fs::write(dir.join("a.eval.ts"), "").unwrap();
        let explicit = dir.join("explicit.eval.ts");
        fs::write(&explicit, "").unwrap();

        // Pass the dir (which finds a.eval.ts) plus the explicit file separately.
        // The explicit file also lives inside the dir, so dedup must keep it once.
        let dir_str = dir.to_string_lossy().into_owned();
        let explicit_str = explicit.to_string_lossy().into_owned();
        let result = expand_eval_file_globs(&[dir_str, explicit_str]).expect("should expand");

        assert_eq!(
            result.len(),
            2,
            "dir already covers explicit, should dedup: {result:?}"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn expand_eval_file_globs_glob_and_explicit_file() {
        let dir = make_temp_dir("glob-mixed-glob-file");
        fs::write(dir.join("a.eval.ts"), "").unwrap();
        fs::write(dir.join("b.eval.ts"), "").unwrap();
        // explicit file outside what the glob matches
        fs::write(dir.join("c.eval.py"), "").unwrap();

        let glob_pat = dir.join("*.eval.ts").to_string_lossy().into_owned();
        let explicit = dir.join("c.eval.py").to_string_lossy().into_owned();
        let mut result = expand_eval_file_globs(&[glob_pat, explicit]).expect("should expand");
        result.sort();

        assert_eq!(result.len(), 3, "glob + explicit file: {result:?}");
        assert!(result.iter().any(|p| p.ends_with("a.eval.ts")));
        assert!(result.iter().any(|p| p.ends_with("b.eval.ts")));
        assert!(result.iter().any(|p| p.ends_with("c.eval.py")));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn expand_eval_file_globs_dir_and_glob_deduplicates() {
        let dir = make_temp_dir("glob-dedup");
        fs::write(dir.join("a.eval.ts"), "").unwrap();
        fs::write(dir.join("b.eval.ts"), "").unwrap();

        // Both the directory expansion and the glob would match a.eval.ts and b.eval.ts.
        let dir_str = dir.to_string_lossy().into_owned();
        let glob_pat = dir.join("*.eval.ts").to_string_lossy().into_owned();
        let result = expand_eval_file_globs(&[dir_str, glob_pat]).expect("should expand");

        assert_eq!(
            result.len(),
            2,
            "overlapping dir + glob should dedup: {result:?}"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    // --- Default discovery exclusions ---

    #[test]
    fn is_excluded_by_default_matches_known_dirs() {
        assert!(is_excluded_by_default(Path::new(
            "node_modules/foo/bar.eval.ts"
        )));
        assert!(is_excluded_by_default(Path::new(
            "a/b/node_modules/pkg/x.eval.ts"
        )));
        assert!(is_excluded_by_default(Path::new(
            "site-packages/lib/x.eval.py"
        )));
        assert!(is_excluded_by_default(Path::new("__pycache__/x.eval.py")));
        assert!(is_excluded_by_default(Path::new(".venv/lib/x.eval.py")));
        assert!(is_excluded_by_default(Path::new("venv/lib/x.eval.py")));
    }

    #[test]
    fn is_excluded_by_default_allows_normal_paths() {
        assert!(!is_excluded_by_default(Path::new("src/foo.eval.ts")));
        assert!(!is_excluded_by_default(Path::new("tests/sub/bar.eval.py")));
        assert!(!is_excluded_by_default(Path::new(
            "my_node_modules_backup/x.eval.ts"
        )));
    }

    #[test]
    fn expand_eval_file_globs_defaults_excludes_node_modules() {
        let dir = make_temp_dir("glob-defaults-exclude");
        let nm = dir.join("node_modules").join("pkg");
        fs::create_dir_all(&nm).unwrap();
        fs::write(dir.join("a.eval.ts"), "").unwrap();
        fs::write(nm.join("b.eval.ts"), "").unwrap();

        let result =
            expand_eval_file_globs_for_language(&[dir.to_string_lossy().into_owned()], None, true)
                .expect("defaults should expand");

        assert_eq!(
            result.len(),
            1,
            "node_modules should be excluded: {result:?}"
        );
        assert!(result[0].ends_with("a.eval.ts"));

        // With only excluded matches left, discovery reports nothing found.
        fs::remove_file(dir.join("a.eval.ts")).unwrap();
        let err =
            expand_eval_file_globs_for_language(&[dir.to_string_lossy().into_owned()], None, true)
                .expect_err("only excluded matches should fail");
        assert!(format!("{err}").contains("no eval files found in directory"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn expand_eval_file_globs_explicit_does_not_exclude_node_modules() {
        let dir = make_temp_dir("glob-explicit-node-modules");
        let nm = dir.join("node_modules").join("pkg");
        fs::create_dir_all(&nm).unwrap();
        let target = nm.join("b.eval.ts");
        fs::write(&target, "").unwrap();

        let pattern = target.to_string_lossy().into_owned();
        let result = expand_eval_file_globs(&[pattern]).expect("explicit path should pass through");

        assert_eq!(
            result.len(),
            1,
            "explicit path in node_modules should not be excluded: {result:?}"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    // --- Edge cases ---

    #[test]
    fn expand_eval_file_globs_errors_on_dir_with_no_eval_files() {
        let dir = make_temp_dir("glob-empty-dir");
        fs::write(dir.join("helper.ts"), "").unwrap(); // not an eval file

        let err = expand_eval_file_globs(&[dir.to_string_lossy().into_owned()])
            .expect_err("empty dir should fail");
        assert!(format!("{err}").contains("no eval files found in directory"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn expand_eval_file_globs_errors_on_missing_directory() {
        let err = expand_eval_file_globs(&["nonexistent/".to_string()])
            .expect_err("missing dir should fail");
        assert!(format!("{err}").contains("directory not found"));
    }

    #[test]
    fn expand_eval_file_globs_missing_file_passes_through_to_validation() {
        // Non-glob, non-directory paths pass through so validate_eval_input_files
        // can produce its existing "file not found" error with suggestions.
        let result = expand_eval_file_globs(&["nonexistent.eval.ts".to_string()])
            .expect("missing file should pass through expansion");
        assert_eq!(result, vec!["nonexistent.eval.ts"]);
    }

    #[test]
    fn validate_eval_input_files_reports_missing_path_with_prefixed_directory_hint() {
        let dir = make_temp_dir("missing-file-hint");
        let eval_file = dir.join("real-world-facets.eval.ts");
        fs::write(&eval_file, "export {};").expect("eval file should be written");

        let cwd_name = dir
            .file_name()
            .and_then(|name| name.to_str())
            .expect("temp dir should have a UTF-8 name");
        let input = format!("{cwd_name}/real-world-facets.eval.ts");
        let err = validate_eval_input_files_in_cwd(&[input], &dir)
            .expect_err("duplicated cwd prefix should fail");
        let message = format!("{err:#}");

        assert!(message.contains("Eval file not found:"));
        assert!(message.contains("Did you mean `bt eval real-world-facets.eval.ts`?"));

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn validate_eval_input_files_rejects_directory_inputs() {
        let dir = make_temp_dir("directory-input");
        let child_dir = dir.join("evals");
        fs::create_dir_all(&child_dir).expect("child directory should be created");

        let err = validate_eval_input_files_in_cwd(&["evals".to_string()], &dir)
            .expect_err("directory inputs should fail");
        let message = format!("{err:#}");

        assert!(message.contains("Eval file is not a regular file:"));
        assert!(message.contains("from input `evals`"));

        let _ = fs::remove_dir_all(&dir);
    }

    /// Tests for Go eval support.
    ///
    /// Grouped so CI can run them by module path; see the eval-tests-go job.
    mod go {
        use super::*;

        /// The real toolchain, or `None` when Go is not installed or does not run
        /// (for example, a mise shim with no version selected). CI jobs that list
        /// `go` in `BT_EVAL_REQUIRED_RUNTIMES` fail instead of skipping.
        fn real_go_toolchain() -> Option<PathBuf> {
            let go = go_runner::resolve_go_toolchain(&[]).filter(|go| {
                std::process::Command::new(go)
                    .arg("version")
                    .output()
                    .is_ok_and(|output| output.status.success())
            });
            let required = std::env::var("BT_EVAL_REQUIRED_RUNTIMES")
                .unwrap_or_default()
                .split(',')
                .any(|runtime| runtime.trim().eq_ignore_ascii_case("go"));
            assert!(
                go.is_some() || !required,
                "go runtime is required but not installed"
            );
            go
        }

        // Path handling is what differs by platform, so check it against what a
        // real `go list` reports rather than hand-written JSON.
        #[test]
        fn list_packages_reads_a_real_module() {
            // Other tests clear PATH and GOROOT.
            let _guard = lock_env();
            let Some(go) = real_go_toolchain() else {
                eprintln!("skipping: no Go toolchain installed");
                return;
            };
            let module = make_temp_dir("real-module");
            fs::write(
                module.join("go.mod"),
                "module example.test/goevals\n\ngo 1.21\n",
            )
            .expect("go.mod written");
            let package = module.join("cmd").join("a");
            fs::create_dir_all(&package).expect("package dir should be created");
            fs::write(package.join("main.go"), "package main\n\nfunc main() {}\n")
                .expect("main.go written");
            fs::write(package.join("main_test.go"), "package main\n").expect("test written");

            assert!(go_runner::in_go_module(&package));
            let packages = go_runner::list_packages(&go, &["./...".to_string()], &module)
                .expect("go list should succeed");

            let canonical = |p: &Path| dunce::canonicalize(p).expect("path should canonicalize");
            assert_eq!(packages.len(), 1, "got {packages:?}");
            let pkg = &packages[0];
            assert_eq!(pkg.import_path, "example.test/goevals/cmd/a");
            assert_eq!(pkg.name, "main");
            assert!(!pkg.is_eval_runner(), "does not import the eval runner");
            assert_eq!(canonical(&pkg.dir), canonical(&package));
            let module_dir = pkg.module.as_ref().and_then(|m| m.dir.as_deref());
            assert_eq!(module_dir.map(canonical), Some(canonical(&module)));
            let files = pkg.absolute_go_files();
            assert_eq!(files.len(), 1, "test files are not build inputs: {files:?}");
            assert_eq!(
                canonical(Path::new(&files[0])),
                canonical(&package.join("main.go"))
            );

            let _ = fs::remove_dir_all(&module);
        }

        #[test]
        fn detect_eval_language_detects_go_extension() {
            let files = vec!["evals/classifier_eval.go".to_string()];
            assert_eq!(
                detect_eval_language(&files, None).expect("go should be detected"),
                EvalLanguage::Go
            );
        }

        #[test]
        fn detect_eval_language_rejects_mixed_go_and_python() {
            let files = vec!["a_eval.go".to_string(), "eval_b.py".to_string()];
            let err = detect_eval_language(&files, None).expect_err("mixed languages should fail");
            assert!(format!("{err:#}").contains("Mixed eval file types are not supported yet"));
        }

        #[test]
        fn detect_eval_language_override_wins_over_extension() {
            let files = vec!["a.eval.ts".to_string()];
            assert_eq!(
                detect_eval_language(&files, Some(EvalLanguage::Go)).expect("override should win"),
                EvalLanguage::Go
            );
        }

        // A Go eval needs no marker filename: `go list` reports the build inputs,
        // so bt takes whatever the package actually compiles.
        #[test]
        fn expand_eval_file_globs_go_language_takes_the_packages_build_inputs() {
            let _guard = lock_env();
            let dir = make_temp_dir("go-package");
            let json = go_list_json(&dir, "main", &["main.go", "classifier.go"], &[]);
            let fake_go = write_fake_go(&dir, &json);
            let previous = set_env_var(
                "BRAINTRUST_EVAL_GO_BIN",
                fake_go.to_str().expect("utf-8 path"),
            );

            let result = expand_eval_file_globs_for_language(
                &[dir.to_string_lossy().into_owned()],
                Some(EvalLanguage::Go),
                false,
            )
            .expect("package dir should expand");

            restore_env_var("BRAINTRUST_EVAL_GO_BIN", previous);

            // Sorted, absolute, and exactly what `go list` reported -- note neither
            // filename carries an `_eval.go` suffix.
            assert_eq!(result.len(), 2, "unexpected matches: {result:?}");
            assert!(result[0].ends_with("classifier.go"), "got {result:?}");
            assert!(result[1].ends_with("main.go"), "got {result:?}");

            let _ = fs::remove_dir_all(&dir);
        }

        // Build constraints and `_test.go` exclusion are the toolchain's job now, so
        // whatever `go list` leaves out of GoFiles never reaches bt.
        #[test]
        fn expand_eval_file_globs_go_language_honours_the_toolchains_file_list() {
            let _guard = lock_env();
            let dir = make_temp_dir("go-skips");
            fs::write(dir.join("main_test.go"), "package main").expect("test written");
            fs::write(dir.join("linux_only.go"), "package main").expect("constrained written");
            let json = go_list_json(&dir, "main", &["main.go"], &[]);
            let fake_go = write_fake_go(&dir, &json);
            let previous = set_env_var(
                "BRAINTRUST_EVAL_GO_BIN",
                fake_go.to_str().expect("utf-8 path"),
            );

            let result = expand_eval_file_globs_for_language(
                &[dir.to_string_lossy().into_owned()],
                Some(EvalLanguage::Go),
                false,
            )
            .expect("package dir should expand");

            restore_env_var("BRAINTRUST_EVAL_GO_BIN", previous);

            assert_eq!(result.len(), 1, "unexpected matches: {result:?}");
            assert!(result[0].ends_with("main.go"));

            let _ = fs::remove_dir_all(&dir);
        }

        #[test]
        fn expand_eval_file_globs_go_language_errors_on_dir_without_go_files() {
            let _guard = lock_env();
            let dir = make_temp_dir("go-empty");
            let fake_go = write_fake_go(&dir, "");
            let previous = set_env_var(
                "BRAINTRUST_EVAL_GO_BIN",
                fake_go.to_str().expect("utf-8 path"),
            );

            let err = expand_eval_file_globs_for_language(
                &[dir.to_string_lossy().into_owned()],
                Some(EvalLanguage::Go),
                false,
            )
            .expect_err("an empty package should fail");

            restore_env_var("BRAINTRUST_EVAL_GO_BIN", previous);
            assert!(format!("{err:#}").contains("no Go files found in package directory"));

            let _ = fs::remove_dir_all(&dir);
        }

        // The point of asking `go list`: bt finds Go evals with no naming convention
        // at all. An eval runner is a `package main` that imports the SDK runner, so
        // arbitrary filenames work and unrelated main packages are left alone.
        #[test]
        fn expand_eval_file_globs_discovers_go_evals_without_a_naming_convention() {
            let _guard = lock_env();
            let dir = make_temp_dir("go-discover");
            fs::write(dir.join("go.mod"), "module example.test\n").expect("go.mod written");

            let evals_dir = dir.join("evals");
            let cli_dir = dir.join("cmd").join("cli");
            fs::create_dir_all(&evals_dir).expect("evals dir");
            fs::create_dir_all(&cli_dir).expect("cli dir");

            // Neither eval file carries a marker suffix.
            let json = format!(
                "{}\n{}",
                go_package_json(
                    &evals_dir,
                    "example.test/evals",
                    "main",
                    &["classifier.go", "main.go"],
                    &["fmt", go_runner::EVAL_RUNNER_IMPORT],
                    &dir,
                ),
                go_package_json(
                    &cli_dir,
                    "example.test/cmd/cli",
                    "main",
                    &["main.go"],
                    &["fmt"],
                    &dir,
                )
            );
            let fake_go = write_fake_go(&dir, &json);
            let previous = set_env_var(
                "BRAINTRUST_EVAL_GO_BIN",
                fake_go.to_str().expect("utf-8 path"),
            );

            let result = expand_eval_file_globs(&[dir.to_string_lossy().into_owned()])
                .expect("go evals should be discovered");

            restore_env_var("BRAINTRUST_EVAL_GO_BIN", previous);

            assert_eq!(result.len(), 2, "unexpected matches: {result:?}");
            assert!(result[0].ends_with("classifier.go"), "got {result:?}");
            assert!(result[1].ends_with("main.go"), "got {result:?}");
            assert!(
                result.iter().all(|f| f.contains("evals")),
                "the plain cli main package must not be treated as an eval: {result:?}"
            );

            let _ = fs::remove_dir_all(&dir);
        }

        // Eval-named files in excluded folders (a virtualenv's `openai` package ships
        // `eval_*.py` files) must not stop bare `bt eval` from falling back to Go,
        // and Go eval runners inside those folders must not be picked up either.
        #[test]
        fn default_discovery_ignores_excluded_dirs_before_go_fallback() {
            let _guard = lock_env();
            let dir = make_temp_dir("go-excluded-dirs");
            fs::write(dir.join("go.mod"), "module example.test\n").expect("go.mod written");

            let eval_dir = dir.join("cmd").join("a");
            fs::create_dir_all(&eval_dir).expect("eval dir");
            for third_party in [
                ".venv/lib/python3.11/site-packages/openai/types/eval_list_params.py",
                "node_modules/x/y.eval.ts",
                "vendor/x/v.eval.py",
            ] {
                let path = dir.join(third_party);
                fs::create_dir_all(path.parent().expect("parent")).expect("parent dir");
                fs::write(&path, "").expect("third-party file written");
            }

            // `go list ./...` skips `vendor` and dot-dirs but still walks `node_modules`.
            let json = format!(
                "{}\n{}",
                go_package_json(
                    &eval_dir,
                    "example.test/cmd/a",
                    "main",
                    &["main.go"],
                    &[go_runner::EVAL_RUNNER_IMPORT],
                    &dir,
                ),
                go_package_json(
                    &dir.join("node_modules").join("x").join("cmd"),
                    "example.test/node_modules/x/cmd",
                    "main",
                    &["main.go"],
                    &[go_runner::EVAL_RUNNER_IMPORT],
                    &dir,
                )
            );
            let fake_go = write_fake_go(&dir, &json);
            let previous = set_env_var(
                "BRAINTRUST_EVAL_GO_BIN",
                fake_go.to_str().expect("utf-8 path"),
            );

            let result = expand_eval_file_globs_for_language(
                &[dir.to_string_lossy().into_owned()],
                None,
                true,
            )
            .expect("go evals should be discovered");

            restore_env_var("BRAINTRUST_EVAL_GO_BIN", previous);

            assert_eq!(result.len(), 1, "unexpected matches: {result:?}");
            assert!(
                Path::new(&result[0]).ends_with(Path::new("cmd").join("a").join("main.go")),
                "got {result:?}"
            );

            let _ = fs::remove_dir_all(&dir);
        }

        // A directory with no Go module must not pay for a `go list` spawn, and must
        // still report the ordinary discovery error.
        #[test]
        fn expand_eval_file_globs_directory_without_evals_still_errors() {
            let dir = make_temp_dir("go-no-module");
            fs::write(dir.join("notes.txt"), "not an eval").expect("file written");

            let err = expand_eval_file_globs(&[dir.to_string_lossy().into_owned()])
                .expect_err("a directory with no evals should fail");
            assert!(format!("{err:#}").contains("no eval files found in directory"));

            let _ = fs::remove_dir_all(&dir);
        }

        #[test]
        fn go_package_dir_collapses_files_in_one_directory() {
            let dir = make_temp_dir("go-collapse");
            let main = dir.join("main.go");
            let helper = dir.join("helper.go");
            fs::write(&main, "package main").expect("main written");
            fs::write(&helper, "package main").expect("helper written");

            let resolved = go_package_dir(&[
                main.to_string_lossy().into_owned(),
                helper.to_string_lossy().into_owned(),
            ])
            .expect("files in one directory should collapse");

            assert_eq!(
                resolved,
                dunce::canonicalize(&dir).unwrap_or_else(|_| dir.clone())
            );

            let _ = fs::remove_dir_all(&dir);
        }

        #[test]
        fn go_package_dir_rejects_inputs_spanning_directories() {
            let dir = make_temp_dir("go-span");
            let a = dir.join("a");
            let b = dir.join("b");
            fs::create_dir_all(&a).expect("a created");
            fs::create_dir_all(&b).expect("b created");
            fs::write(a.join("main.go"), "package main").expect("a main written");
            fs::write(b.join("main.go"), "package main").expect("b main written");

            let err = go_package_dir(&[
                a.join("main.go").to_string_lossy().into_owned(),
                b.join("main.go").to_string_lossy().into_owned(),
            ])
            .expect_err("multiple package directories should fail");
            assert!(format!("{err:#}").contains("span 2 directories"));

            let _ = fs::remove_dir_all(&dir);
        }

        // The Go runner takes everything from BT_EVAL_* and ignores argv, so a
        // prebuilt binary must be spawned bare. Appending bt's file list would
        // break any main that parses flags.
        #[test]
        fn build_go_command_with_runner_override_passes_no_args() {
            let dir = make_temp_dir("go-prebuilt");
            let binary = dir.join("evals");
            fs::write(&binary, "#!/bin/sh\n").expect("binary written");

            let cmd = build_go_command(
                Some(binary.to_str().expect("utf-8 path")),
                &["./cmd/evals".to_string()],
            )
            .expect("prebuilt runner should resolve");

            let std_cmd = cmd.as_std();
            assert_eq!(Path::new(std_cmd.get_program()), binary);
            assert_eq!(std_cmd.get_args().count(), 0, "argv must stay empty");

            let _ = fs::remove_dir_all(&dir);
        }

        #[test]
        fn build_go_command_rejects_a_missing_runner_binary() {
            let err = build_go_command(Some("./definitely/not/here"), &[])
                .expect_err("a missing runner should fail");
            assert!(format!("{err:#}").contains("--runner binary not found"));
        }

        #[test]
        fn build_go_command_runs_the_package_directory() {
            let _guard = lock_env();
            let dir = make_temp_dir("go-run");
            fs::write(dir.join("main.go"), "package main").expect("main written");
            let json = go_list_json(&dir, "main", &["main.go"], &[go_runner::EVAL_RUNNER_IMPORT]);
            let fake_go = write_fake_go(&dir, &json);
            let previous = set_env_var(
                "BRAINTRUST_EVAL_GO_BIN",
                fake_go.to_str().expect("utf-8 path"),
            );

            let cmd = build_go_command(None, &[dir.join("main.go").to_string_lossy().into_owned()])
                .expect("go run command should build");

            restore_env_var("BRAINTRUST_EVAL_GO_BIN", previous);

            let std_cmd = cmd.as_std();
            assert_eq!(Path::new(std_cmd.get_program()), fake_go);
            let args: Vec<String> = std_cmd
                .get_args()
                .map(|a| a.to_string_lossy().into_owned())
                .collect();
            assert_eq!(args.len(), 2);
            assert_eq!(args[0], "run");
            // The directory `go list` reported, not one bt assembled from paths.
            assert_eq!(Path::new(&args[1]), dir.as_path(), "got {args:?}");

            let _ = fs::remove_dir_all(&dir);
        }

        // `go run` needs `package main`, and a main that never links evalrunner
        // would run zero evals and exit 0. Both get a pointed error up front.
        #[test]
        fn build_go_command_rejects_unrunnable_packages() {
            let cases: [(&str, &str, &[&str], &[&str]); 2] = [
                ("lib", "lib.go", &[], &["not `package main`"]),
                (
                    "main",
                    "main.go",
                    &["fmt"],
                    &["does not import", go_runner::EVAL_RUNNER_IMPORT],
                ),
            ];
            for (name, file, deps, expected) in cases {
                let _guard = lock_env();
                let dir = make_temp_dir("go-unrunnable");
                fs::write(dir.join(file), format!("package {name}")).expect("source written");
                let json = go_list_json(&dir, name, &[file], deps);
                let fake_go = write_fake_go(&dir, &json);
                let previous = set_env_var(
                    "BRAINTRUST_EVAL_GO_BIN",
                    fake_go.to_str().expect("utf-8 path"),
                );

                let err = build_go_command(None, &[dir.join(file).to_string_lossy().into_owned()])
                    .expect_err("an unrunnable package should fail");

                restore_env_var("BRAINTRUST_EVAL_GO_BIN", previous);
                let message = format!("{err:#}");
                for needle in expected {
                    assert!(message.contains(needle), "package {name}: got {message}");
                }

                let _ = fs::remove_dir_all(&dir);
            }
        }

        #[test]
        fn build_go_command_errors_without_a_go_toolchain() {
            let _guard = lock_env();
            let dir = make_temp_dir("go-missing-toolchain");
            fs::write(dir.join("main.go"), "package main").expect("main written");

            let go_bin = clear_env_var("BRAINTRUST_EVAL_GO_BIN");
            let go_alt = clear_env_var("BRAINTRUST_EVAL_GO");
            let goroot = clear_env_var("GOROOT");
            let path = clear_env_var("PATH");

            let err = build_go_command(None, &[dir.join("main.go").to_string_lossy().into_owned()])
                .expect_err("no toolchain should fail");
            assert!(format!("{err:#}").contains("No Go toolchain found"));

            restore_env_var("PATH", path);
            restore_env_var("GOROOT", goroot);
            restore_env_var("BRAINTRUST_EVAL_GO", go_alt);
            restore_env_var("BRAINTRUST_EVAL_GO_BIN", go_bin);
            let _ = fs::remove_dir_all(&dir);
        }

        // A Go binary cannot report its own sources, so bt watches the package
        // directory (whose mtime changes when files come and go) plus the files
        // `go list` says the build uses.
        #[test]
        fn collect_go_static_dependencies_covers_the_package() {
            let _guard = lock_env();
            let dir = make_temp_dir("go-watch");
            fs::write(dir.join("main.go"), "package main").expect("main written");
            fs::write(dir.join("helper.go"), "package main").expect("helper written");
            fs::write(dir.join("main_test.go"), "package main").expect("test written");
            let json = go_list_json(&dir, "main", &["main.go", "helper.go"], &[]);
            let fake_go = write_fake_go(&dir, &json);
            let previous = set_env_var(
                "BRAINTRUST_EVAL_GO_BIN",
                fake_go.to_str().expect("utf-8 path"),
            );

            let deps = collect_go_static_dependencies(&[dir
                .join("main.go")
                .to_string_lossy()
                .into_owned()])
            .expect("dependencies should be collected");

            restore_env_var("BRAINTRUST_EVAL_GO_BIN", previous);

            let names: Vec<String> = deps
                .iter()
                .filter_map(|p| p.file_name().map(|n| n.to_string_lossy().into_owned()))
                .collect();
            assert!(names.iter().any(|n| n == "main.go"), "got {names:?}");
            assert!(names.iter().any(|n| n == "helper.go"), "got {names:?}");
            assert!(
                !names.iter().any(|n| n == "main_test.go"),
                "test files are not part of the build: {names:?}"
            );

            let _ = fs::remove_dir_all(&dir);
        }

        // `go` reads `./cmd/a` as a relative package path on every platform, so
        // the hint uses `/` even where the native separator is `\`.
        #[test]
        fn display_go_package_dir_is_relative_with_forward_slashes() {
            let dir = make_temp_dir("go-display");
            let package = dir.join("cmd").join("a");
            fs::create_dir_all(&package).expect("package dir");

            assert_eq!(display_go_package_dir_from(&package, &dir), "./cmd/a");
            assert_eq!(
                display_go_package_dir_from(&dir, &package),
                dir.display().to_string(),
                "a directory above the cwd stays absolute"
            );
            assert_eq!(
                display_go_package_dir_from(&dir, &dir),
                dir.display().to_string()
            );

            let _ = fs::remove_dir_all(&dir);
        }

        /// Runs bare-`bt eval` discovery on `dir` and returns the error text.
        fn default_discovery_error(dir: &Path) -> String {
            let err = expand_eval_file_globs_for_language(
                &[dir.to_string_lossy().into_owned()],
                None,
                true,
            )
            .expect_err("discovery should fail");
            format!("{err:#}")
        }

        // A non-Go project must keep the plain error, however Go is configured.
        #[test]
        fn default_discovery_without_go_module_stays_generic() {
            let _guard = lock_env();
            let dir = make_temp_dir("go-576-no-module");
            let previous = set_env_var("BRAINTRUST_EVAL_GO_BIN", "/nonexistent/test-go");

            let message = default_discovery_error(&dir);

            restore_env_var("BRAINTRUST_EVAL_GO_BIN", previous);
            assert_eq!(
                message,
                format!("no eval files found in directory: {}", dir.display())
            );

            let _ = fs::remove_dir_all(&dir);
        }

        // Discovery and the explicit Go path share this message. Driving it
        // through discovery would mean clearing PATH, which races tests that
        // spawn node; tests/cli.rs covers that end to end in a child process.
        #[test]
        fn go_toolchain_not_found_names_every_override() {
            let message = go_toolchain_not_found().to_string();
            for needle in [
                "No Go toolchain found",
                "BRAINTRUST_EVAL_GO_BIN or BRAINTRUST_EVAL_GO",
                "--runner",
            ] {
                assert!(message.contains(needle), "missing {needle:?}: {message}");
            }
        }

        #[test]
        fn default_discovery_in_go_module_reports_an_unrunnable_toolchain() {
            let _guard = lock_env();
            let dir = make_temp_dir("go-576-bad-bin");
            fs::write(dir.join("go.mod"), "module example.com/test-goevals\n").expect("go.mod");
            let previous = set_env_var("BRAINTRUST_EVAL_GO_BIN", "/nonexistent/test-go");

            let message = default_discovery_error(&dir);

            restore_env_var("BRAINTRUST_EVAL_GO_BIN", previous);
            assert!(
                message.contains("failed to run `/nonexistent/test-go list -json`"),
                "got {message}"
            );

            let _ = fs::remove_dir_all(&dir);
        }

        #[test]
        fn default_discovery_in_go_module_reports_the_go_list_error() {
            let _guard = lock_env();
            let dir = make_temp_dir("go-576-broken-mod");
            fs::write(
                dir.join("go.mod"),
                "module example.com/test-goevals\ngarbage\n",
            )
            .expect("go.mod");
            let fake_go = write_fake_go_with(
                &dir,
                "",
                "go: errors parsing go.mod:\ngo.mod:2: unknown directive: garbage\n",
                1,
            );
            let previous = set_env_var(
                "BRAINTRUST_EVAL_GO_BIN",
                fake_go.to_str().expect("utf-8 path"),
            );

            let message = default_discovery_error(&dir);

            restore_env_var("BRAINTRUST_EVAL_GO_BIN", previous);
            for needle in [
                "Go eval discovery failed",
                "`go list` failed for ./...",
                "unknown directive: garbage",
            ] {
                assert!(message.contains(needle), "missing {needle:?}: {message}");
            }

            let _ = fs::remove_dir_all(&dir);
        }

        #[test]
        fn default_discovery_in_go_module_reports_packages_without_the_runner() {
            let _guard = lock_env();
            let dir = make_temp_dir("go-576-no-runner");
            fs::write(dir.join("go.mod"), "module example.com/test-goevals\n").expect("go.mod");
            let json = format!(
                "{}\n{}",
                go_list_json(&dir.join("cmd").join("a"), "main", &["main.go"], &["fmt"]),
                go_list_json(&dir.join("lib"), "lib", &["lib.go"], &[])
            );
            let fake_go = write_fake_go(&dir, &json);
            let previous = set_env_var(
                "BRAINTRUST_EVAL_GO_BIN",
                fake_go.to_str().expect("utf-8 path"),
            );

            let message = default_discovery_error(&dir);

            restore_env_var("BRAINTRUST_EVAL_GO_BIN", previous);
            for needle in [
                "no JavaScript or Python eval files matched",
                "found 2 Go packages under",
                "none is a `package main` that imports",
                go_runner::EVAL_RUNNER_IMPORT,
                "bt eval --language go",
            ] {
                assert!(message.contains(needle), "missing {needle:?}: {message}");
            }

            let _ = fs::remove_dir_all(&dir);
        }

        #[test]
        fn default_discovery_in_go_module_reports_excluded_eval_runners() {
            let _guard = lock_env();
            let dir = make_temp_dir("go-576-all-excluded");
            fs::write(dir.join("go.mod"), "module example.com/test-goevals\n").expect("go.mod");
            let excluded_dir = dir.join("node_modules").join("x").join("cmd");
            let json = go_package_json(
                &excluded_dir,
                "example.com/test-goevals/node_modules/x/cmd",
                "main",
                &["main.go"],
                &[go_runner::EVAL_RUNNER_IMPORT],
                &dir,
            );
            let fake_go = write_fake_go(&dir, &json);
            let previous = set_env_var(
                "BRAINTRUST_EVAL_GO_BIN",
                fake_go.to_str().expect("utf-8 path"),
            );

            let message = default_discovery_error(&dir);

            restore_env_var("BRAINTRUST_EVAL_GO_BIN", previous);
            for needle in [
                "found 1 Go eval package under",
                "default-excluded directories",
                "node_modules",
                "bt eval --language go ",
                &format!("{}`", excluded_dir.display()),
            ] {
                assert!(message.contains(needle), "missing {needle:?}: {message}");
            }

            let _ = fs::remove_dir_all(&dir);
        }

        /// Writes a file that `go_runner::is_go_eval_runner_binary` accepts: an
        /// ELF header, the Go linker's build-info blob, and (when
        /// `links_runner`) the eval runner import path.
        fn write_fake_go_binary_with(dir: &Path, name: &str, links_runner: bool) -> PathBuf {
            let binary = dir.join(name);
            let mut bytes = b"\x7fELF".to_vec();
            bytes.resize(64, 0);
            bytes.extend_from_slice(b"\xff Go buildinf:");
            bytes.extend_from_slice(&[8, 2]);
            if links_runner {
                bytes.extend_from_slice(go_runner::EVAL_RUNNER_IMPORT.as_bytes());
            }
            fs::write(&binary, bytes).expect("binary written");
            binary
        }

        fn write_fake_go_binary(dir: &Path) -> PathBuf {
            write_fake_go_binary_with(dir, "evals", true)
        }

        // SDK-571: `bt eval --runner ./bin/evals` must not need a toolchain to
        // discover files the binary never reads.
        #[test]
        fn is_prebuilt_go_runner_trusts_language_go() {
            let runner = Some("./bin/evals");
            let source = vec!["./cmd/evals".to_string()];
            assert!(is_prebuilt_go_runner(
                runner,
                Some(EvalLanguage::Go),
                &source
            ));
            assert!(is_prebuilt_go_runner(runner, Some(EvalLanguage::Go), &[]));
            assert!(!is_prebuilt_go_runner(None, Some(EvalLanguage::Go), &[]));
        }

        #[test]
        fn is_prebuilt_go_runner_detects_a_go_binary_with_directory_inputs() {
            let dir = make_temp_dir("go-prebuilt-detect");
            let binary = write_fake_go_binary(&dir);
            let runner = binary.to_str().expect("utf-8 path");
            let dir_input = vec![dir.to_string_lossy().into_owned()];

            assert!(is_prebuilt_go_runner(Some(runner), None, &[]));
            assert!(is_prebuilt_go_runner(Some(runner), None, &dir_input));

            let _ = fs::remove_dir_all(&dir);
        }

        #[test]
        fn is_prebuilt_go_runner_leaves_other_runners_alone() {
            let dir = make_temp_dir("go-prebuilt-other");
            let binary = write_fake_go_binary(&dir);
            let go_runner = binary.to_str().expect("utf-8 path");
            let tsx = dir.join("tsx");
            fs::write(&tsx, "#!/usr/bin/env node\nrequire('tsx/cli')\n").expect("tsx written");
            let tsx_runner = tsx.to_str().expect("utf-8 path");
            let eval_file = dir.join("a.eval.ts");
            fs::write(&eval_file, "").expect("eval written");
            let file_input = vec![eval_file.to_string_lossy().into_owned()];

            // JS and Python runners, explicit or by name, keep normal discovery.
            assert!(!is_prebuilt_go_runner(Some(tsx_runner), None, &[]));
            assert!(!is_prebuilt_go_runner(Some("tsx"), None, &[]));
            assert!(!is_prebuilt_go_runner(None, None, &[]));
            // A non-Go language override wins over what the binary looks like.
            assert!(!is_prebuilt_go_runner(
                Some(go_runner),
                Some(EvalLanguage::JavaScript),
                &[]
            ));
            // Explicit source files already pick a language.
            assert!(!is_prebuilt_go_runner(Some(go_runner), None, &file_input));
            // A runner written in Go is not an eval runner unless it links one.
            let wrapper = write_fake_go_binary_with(&dir, "go-built-tsx", false);
            let wrapper_runner = wrapper.to_str().expect("utf-8 path");
            assert!(!is_prebuilt_go_runner(Some(wrapper_runner), None, &[]));

            let _ = fs::remove_dir_all(&dir);
        }

        #[test]
        fn go_prebuilt_runner_watch_paths_watches_the_binary() {
            let dir = make_temp_dir("go-prebuilt-watch");
            let binary = write_fake_go_binary(&dir);
            let dotted = dir.join(".").join("evals");

            let paths = go_prebuilt_runner_watch_paths(dotted.to_str().expect("utf-8 path"))
                .expect("watch paths should resolve");
            assert_eq!(paths, vec![binary]);

            let err = go_prebuilt_runner_watch_paths("./definitely/not/here")
                .expect_err("a missing binary should fail");
            assert!(format!("{err:#}").contains("--runner binary not found"));

            let _ = fs::remove_dir_all(&dir);
        }
    }

    #[test]
    fn box_with_title_handles_ansi_content_without_panicking() {
        let content = "plain line\n\x1b[38;5;196mred text\x1b[0m";
        let boxed = box_with_title("Summary", content);
        assert!(boxed.contains("Summary"));
        assert!(boxed.contains("plain line"));
        assert!(boxed.contains("red text"));
    }

    #[test]
    fn detect_watch_changes_detects_file_create() {
        let dir = make_temp_dir("create");
        let file = dir.join("watch.eval.ts");
        let paths = vec![file.clone()];

        let mut state = snapshot_watch_state(&paths).expect("snapshot watch state");
        assert!(detect_watch_changes(&paths, &mut state)
            .expect("check changes")
            .is_empty());

        fs::write(&file, "export {}").expect("write test file");
        let changed = detect_watch_changes(&paths, &mut state).expect("check changes");
        assert_eq!(changed, vec![file.clone()]);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn detect_watch_changes_detects_file_update() {
        let dir = make_temp_dir("update");
        let file = dir.join("watch.eval.ts");
        fs::write(&file, "export const v = 1;").expect("write initial file");
        let paths = vec![file.clone()];

        let mut state = snapshot_watch_state(&paths).expect("snapshot watch state");
        assert!(detect_watch_changes(&paths, &mut state)
            .expect("check changes")
            .is_empty());

        fs::write(&file, "export const value = 2;").expect("write updated file");
        let changed = detect_watch_changes(&paths, &mut state).expect("check changes");
        assert_eq!(changed, vec![file.clone()]);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn merge_watch_paths_dedupes_and_includes_dependencies() {
        let input = vec![
            PathBuf::from("/tmp/a.eval.ts"),
            PathBuf::from("/tmp/b.eval.ts"),
        ];
        let deps = vec![
            PathBuf::from("/tmp/b.eval.ts"),
            PathBuf::from("/tmp/helper.ts"),
        ];

        let merged = merge_watch_paths(&input, &deps);
        assert_eq!(
            merged,
            vec![
                PathBuf::from("/tmp/a.eval.ts"),
                PathBuf::from("/tmp/b.eval.ts"),
                PathBuf::from("/tmp/helper.ts")
            ]
        );
    }

    #[test]
    fn collect_js_static_dependencies_follows_local_imports() {
        let dir = make_temp_dir("js-static");
        let entry = dir.join("entry.eval.ts");
        let helper = dir.join("helper.js");

        fs::write(
            &entry,
            "import { helper } from './helper.js';\nexport default helper;",
        )
        .expect("write entry file");
        fs::write(&helper, "export const helper = 'ok';").expect("write helper file");

        let files = vec![entry.to_string_lossy().to_string()];
        let dependencies = collect_js_static_dependencies(&files).expect("collect js dependencies");

        assert!(dependencies.contains(&entry));
        assert!(dependencies.contains(&helper));
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn build_deno_js_command_includes_detect_cjs_flag() {
        let runner = PathBuf::from("/tmp/eval-runner.ts");
        let files = vec!["tests/basic.eval.ts".to_string()];
        let args: Vec<String> = deno_js_command_args(&runner, &files)
            .into_iter()
            .map(|arg| arg.to_string_lossy().to_string())
            .collect();
        assert_eq!(
            args,
            vec![
                "run",
                "-A",
                "--node-modules-dir=auto",
                "--unstable-detect-cjs",
                "/tmp/eval-runner.ts",
                "tests/basic.eval.ts",
            ]
        );
    }

    #[test]
    fn runner_kind_for_bin_detects_bun() {
        assert_eq!(runner_kind_for_bin(Path::new("bun")), RunnerKind::Bun);
        assert_eq!(runner_kind_for_bin(Path::new("bunx")), RunnerKind::Bun);
        assert_eq!(runner_kind_for_bin(Path::new("deno")), RunnerKind::Other);
    }

    #[test]
    fn js_runner_entries_have_their_expected_shapes() {
        // The default entry must use fire-and-forget so non-vite-node hosts
        // (which observe the full event loop) keep main()'s pending promises
        // alive after the module body returns.
        let default_source = js_runner_default_source();
        assert!(
            default_source.contains("main().catch"),
            "default entry should fire main() without awaiting"
        );
        assert!(
            !default_source.contains("await main()"),
            "default entry should not use top-level await"
        );
        // The default entry is standalone (impl + fire-and-forget appended),
        // not an import-based wrapper. ts-node and Deno can't agree on `.ts`
        // import extensions, so we inline.
        assert!(
            default_source.contains("export async function main"),
            "default entry should be the impl body plus the fire-and-forget tail"
        );
        assert!(
            !default_source.contains("from \"./eval-runner-impl"),
            "default entry should be standalone, not import the impl"
        );

        // The vite-node entry must use TLA so vite-node's CLI waits for main()
        // before tearing down its dev server. See scripts/eval-runner-vite-node.mts.
        assert!(
            JS_RUNNER_VITE_NODE_SOURCE.contains("await main()"),
            "vite-node entry must await main() at the top level"
        );
        assert!(
            JS_RUNNER_VITE_NODE_SOURCE.contains("from \"./eval-runner-impl.js\""),
            "vite-node entry should import main from the sibling impl"
        );
    }

    #[test]
    fn set_node_heap_size_env_sets_default_when_absent() {
        let _guard = env_test_lock()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let previous = clear_env_var("NODE_OPTIONS");
        let mut command = Command::new("node");

        set_node_heap_size_env(&mut command);
        let configured =
            get_command_env(&command, "NODE_OPTIONS").expect("NODE_OPTIONS should be set");
        assert!(configured.contains("--max-old-space-size=8192"));

        restore_env_var("NODE_OPTIONS", previous);
    }

    #[test]
    fn set_node_heap_size_env_appends_to_existing_options() {
        let _guard = env_test_lock()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let previous = set_env_var("NODE_OPTIONS", "--trace-warnings");
        let mut command = Command::new("node");

        set_node_heap_size_env(&mut command);
        let configured =
            get_command_env(&command, "NODE_OPTIONS").expect("NODE_OPTIONS should be set");
        assert!(configured.contains("--trace-warnings"));
        assert!(configured.contains("--max-old-space-size=8192"));

        restore_env_var("NODE_OPTIONS", previous);
    }

    #[test]
    fn set_node_heap_size_env_preserves_existing_heap_override() {
        let _guard = env_test_lock()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let previous = set_env_var("NODE_OPTIONS", "--max-old-space-size=2048");
        let mut command = Command::new("node");

        set_node_heap_size_env(&mut command);
        let configured =
            get_command_env(&command, "NODE_OPTIONS").expect("NODE_OPTIONS should be set");
        assert_eq!(configured, "--max-old-space-size=2048");

        restore_env_var("NODE_OPTIONS", previous);
    }

    #[test]
    fn should_set_node_heap_size_skips_non_node_runtimes() {
        assert!(should_set_node_heap_size(RunnerKind::Tsx));
        assert!(should_set_node_heap_size(RunnerKind::ViteNode));
        assert!(should_set_node_heap_size(RunnerKind::Other));
        assert!(!should_set_node_heap_size(RunnerKind::Deno));
        assert!(!should_set_node_heap_size(RunnerKind::Bun));
    }

    #[test]
    fn missing_vite_node_retry_message_is_user_facing() {
        let output = EvalAttemptOutput {
            status: success_status(),
            dependency_files: Vec::new(),
            error_messages: Vec::new(),
            stderr_lines: vec!["sh: vite-node: command not found".to_string()],
            runner_kind: RunnerKind::ViteNode,
        };

        let message = missing_vite_node_retry_message(&output).expect("missing vite-node message");
        assert!(message.contains("could not be retried in ESM mode"));
        assert!(message.contains("pnpm add -D vite-node"));
        assert!(message.contains("`tsx` load hit an ESM/CJS interop error"));
    }

    #[test]
    fn missing_vite_node_retry_message_uses_exit_code_127_fallback() {
        let output = EvalAttemptOutput {
            status: exit_status(127),
            dependency_files: Vec::new(),
            error_messages: Vec::new(),
            stderr_lines: Vec::new(),
            runner_kind: RunnerKind::ViteNode,
        };

        let message = missing_vite_node_retry_message(&output).expect("missing vite-node message");
        assert!(message.contains("`vite-node` fallback exited before the eval started"));
        assert!(message.contains("pnpm add -D vite-node"));
    }

    #[cfg(unix)]
    #[test]
    fn build_sse_socket_path_is_unique_for_consecutive_calls() {
        let first = runner_sse::build_sse_socket_path("bt-eval").expect("first socket path");
        let second = runner_sse::build_sse_socket_path("bt-eval").expect("second socket path");
        assert_ne!(first, second);
    }

    #[test]
    fn encode_eval_event_for_http_filters_internal_eval_progress() {
        let event = EvalEvent::Progress(SseProgressEventData {
            id: "id-1".to_string(),
            object_type: "task".to_string(),
            origin: None,
            format: "global".to_string(),
            output_type: "any".to_string(),
            name: "My evaluation".to_string(),
            event: "progress".to_string(),
            data: r#"{"type":"eval_progress","kind":"start","total":1}"#.to_string(),
        });

        assert!(encode_eval_event_for_http(&event).is_none());
    }

    #[test]
    fn encode_eval_event_for_http_keeps_external_progress_events() {
        let event = EvalEvent::Progress(SseProgressEventData {
            id: "id-2".to_string(),
            object_type: "task".to_string(),
            origin: None,
            format: "code".to_string(),
            output_type: "completion".to_string(),
            name: "My evaluation".to_string(),
            event: "json_delta".to_string(),
            data: "\"China\"".to_string(),
        });

        let encoded = encode_eval_event_for_http(&event).expect("progress should be forwarded");
        assert!(encoded.contains("event: progress"));
        assert!(encoded.contains("json_delta"));
    }

    #[test]
    fn eval_ui_preserves_spinner_increments_before_set_total() {
        let mut ui = EvalUi::new(false, false, false, None);
        let eval_name = "My evaluation";

        ui.handle_progress(eval_progress_event(eval_name, "start", None));
        ui.handle_progress(eval_progress_event(eval_name, "increment", None));
        ui.handle_progress(eval_progress_event(eval_name, "increment", None));
        ui.handle_progress(eval_progress_event(eval_name, "set_total", Some(10)));

        let bar = ui
            .bars
            .get(eval_name)
            .expect("progress bar should still exist");
        assert_eq!(bar.bar.position(), 2);
        assert_eq!(bar.bar.length(), Some(10));

        ui.finish();
    }

    #[test]
    fn eval_ui_never_sets_total_below_position() {
        let mut ui = EvalUi::new(false, false, false, None);
        let eval_name = "My evaluation";

        ui.handle_progress(eval_progress_event(eval_name, "start", Some(1)));
        ui.handle_progress(eval_progress_event(eval_name, "increment", None));
        ui.handle_progress(eval_progress_event(eval_name, "increment", None));
        ui.handle_progress(eval_progress_event(eval_name, "set_total", Some(1)));

        let bar = ui
            .bars
            .get(eval_name)
            .expect("progress bar should still exist");
        assert!(
            bar.bar
                .length()
                .expect("determinate bar should have a total")
                >= bar.bar.position()
        );

        ui.finish();
    }

    #[test]
    fn eval_ui_keeps_spinner_until_total_exceeds_one() {
        let mut ui = EvalUi::new(false, false, false, None);
        let eval_name = "My evaluation";

        ui.handle_progress(eval_progress_event(eval_name, "start", None));
        ui.handle_progress(eval_progress_event(eval_name, "set_total", Some(1)));

        let bar = ui
            .bars
            .get(eval_name)
            .expect("progress bar should still exist");
        assert_eq!(bar.bar.length(), None, "total=1 should remain spinner mode");

        ui.handle_progress(eval_progress_event(eval_name, "set_total", Some(2)));
        let bar = ui
            .bars
            .get(eval_name)
            .expect("progress bar should still exist");
        assert_eq!(
            bar.bar.length(),
            Some(2),
            "total>1 should become determinate"
        );

        ui.finish();
    }

    #[test]
    fn format_processing_line_handles_pluralization() {
        assert_eq!(format_processing_line(1), "Processing 1 evaluator...");
        assert_eq!(format_processing_line(2), "Processing 2 evaluators...");
    }

    #[test]
    fn format_start_line_handles_partial_payload() {
        let start = ExperimentStart {
            experiment_name: Some("my-exp".to_string()),
            experiment_url: Some("https://example.dev/exp".to_string()),
            ..Default::default()
        };
        let line = format_start_line(&start).expect("line should be rendered");
        assert!(line.contains("my-exp"));
        assert!(line.contains("https://example.dev/exp"));

        assert!(format_start_line(&ExperimentStart::default()).is_none());
    }

    #[test]
    fn fit_name_to_spaces_preserves_suffix_when_truncating() {
        let rendered =
            fit_name_to_spaces("Topics [experimentName=facets-real-world-30b-f5a78312]", 40);
        assert_eq!(rendered.chars().count(), 40);
        assert!(rendered.contains("..."));
        assert!(rendered.contains("f5a78312]"));
    }

    #[test]
    fn fit_name_to_spaces_pads_short_names() {
        let rendered = fit_name_to_spaces("short", 10);
        assert_eq!(rendered, "short     ");
    }

    #[test]
    fn handle_sse_event_parses_processing_and_start_payloads() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        handle_sse_event(
            Some("processing".to_string()),
            r#"{"evaluators": 2}"#.to_string(),
            &tx,
        );
        handle_sse_event(
            Some("start".to_string()),
            r#"{"experiment_name":"my-exp","experiment_url":"https://example.dev/exp"}"#
                .to_string(),
            &tx,
        );

        match rx.try_recv().expect("processing event should be emitted") {
            EvalEvent::Processing(payload) => assert_eq!(payload.evaluators, 2),
            other => panic!("unexpected first event: {other:?}"),
        }
        match rx.try_recv().expect("start event should be emitted") {
            EvalEvent::Start(start) => {
                assert_eq!(start.experiment_name.as_deref(), Some("my-exp"));
                assert_eq!(
                    start.experiment_url.as_deref(),
                    Some("https://example.dev/exp")
                );
            }
            other => panic!("unexpected second event: {other:?}"),
        }
    }

    #[test]
    fn handle_sse_event_parses_summary_without_comparison_fields() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        handle_sse_event(
            Some("summary".to_string()),
            r#"{
              "projectName":"Topics",
              "experimentName":"facets-real-world-thinking-on",
              "scores":{
                "Factuality":{"name":"Factuality","score":0.62}
              }
            }"#
            .to_string(),
            &tx,
        );

        match rx.try_recv().expect("summary event should be emitted") {
            EvalEvent::Summary(summary) => {
                let factuality = summary
                    .scores
                    .get("Factuality")
                    .expect("score should exist");
                assert_eq!(factuality.improvements, 0);
                assert_eq!(factuality.regressions, 0);
                assert!(factuality.diff.is_none());
                let line =
                    serde_json::to_string(&enrich_experiment_summary(*summary, None)).unwrap();
                let output: Value = serde_json::from_str(&line).unwrap();
                assert!(output.get("comparison").is_none());
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn summary_jsonl_preserves_comparison_payload() {
        for comparison in [
            serde_json::json!({
                "status": "skipped",
                "reason": "Score summarization was disabled",
            }),
            serde_json::json!({
                "status": "success",
                "scores": {
                    "accuracy": {
                        "name": "accuracy",
                        "score": 0.9,
                        "diff": 0.1,
                        "improvements": 1,
                        "regressions": 0,
                        "_longest_score_name": 8,
                    },
                },
                "metrics": {},
            }),
        ] {
            let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
            let input = serde_json::json!({
                "projectName": "test-project",
                "experimentName": "test-experiment",
                "scores": comparison.get("scores").cloned().unwrap_or_else(|| serde_json::json!({})),
                "metrics": {},
                "comparison": comparison,
            });
            handle_sse_event(Some("summary".to_string()), input.to_string(), &tx);

            let EvalEvent::Summary(summary) =
                rx.try_recv().expect("summary event should be emitted")
            else {
                panic!("expected summary event");
            };
            let line = serde_json::to_string(&enrich_experiment_summary(*summary, None)).unwrap();
            let output: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(output.get("comparison"), Some(&comparison));
        }
    }

    #[test]
    fn handle_sse_event_parses_summary_run_metadata() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        handle_sse_event(
            Some("summary".to_string()),
            r#"{
              "projectName":"Topics",
              "experimentName":"sample-run",
              "scores":{},
              "runMode":"sample",
              "isFinal":false,
              "runLabel":"Run mode: random sample of 20 examples (seed 7, non-final smoke run)",
              "sampleCount":20,
              "sampleSeed":7
            }"#
            .to_string(),
            &tx,
        );

        match rx.try_recv().expect("summary event should be emitted") {
            EvalEvent::Summary(summary) => {
                assert_eq!(summary.run_mode.as_deref(), Some("sample"));
                assert_eq!(summary.is_final, Some(false));
                assert_eq!(
                    summary.run_label.as_deref(),
                    Some("Run mode: random sample of 20 examples (seed 7, non-final smoke run)")
                );
                assert_eq!(summary.sample_count, Some(20));
                assert_eq!(summary.sample_seed, Some(7));
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn format_experiment_summary_includes_run_label() {
        let summary = ExperimentSummary {
            project_name: "Demo".to_string(),
            experiment_name: "sample-run".to_string(),
            project_id: None,
            experiment_id: None,
            project_url: None,
            experiment_url: None,
            comparison_experiment_name: None,
            comparison: None,
            scores: HashMap::new(),
            metrics: None,
            run_mode: Some("first".to_string()),
            is_final: Some(false),
            run_label: Some("Run mode: first 20 examples (non-final smoke run)".to_string()),
            sample_count: Some(20),
            sample_seed: None,
            compare_command: None,
            compare_more: None,
        };

        let rendered = format_experiment_summary(&summary);
        assert!(rendered.contains("Run mode: first 20 examples (non-final smoke run)"));
    }

    #[test]
    fn format_experiment_summary_includes_compare_command_for_comparison() {
        let summary = ExperimentSummary {
            project_name: "test-project".to_string(),
            experiment_name: "challenger-a".to_string(),
            project_id: None,
            experiment_id: None,
            project_url: None,
            experiment_url: Some(
                "https://www.example.test/app/test-org/p/test-project/experiments/challenger-a"
                    .to_string(),
            ),
            comparison_experiment_name: Some("baseline".to_string()),
            comparison: None,
            scores: HashMap::new(),
            metrics: None,
            run_mode: None,
            is_final: None,
            run_label: None,
            sample_count: None,
            sample_seed: None,
            compare_command: None,
            compare_more: None,
        };

        let rendered = format_experiment_summary(&summary);

        assert!(rendered.contains(
            "compare_command: bt experiments compare -p test-project baseline challenger-a"
        ));
        assert!(rendered.contains("compare_more: append more experiment names at the end"));
    }

    #[test]
    fn format_experiment_summary_treats_time_to_first_token_as_seconds() {
        let mut metrics = HashMap::new();
        metrics.insert(
            "time_to_first_token".to_string(),
            MetricSummary {
                name: "time_to_first_token".to_string(),
                metric: 1.23,
                unit: "tok".to_string(),
                diff: None,
                improvements: 0,
                regressions: 0,
            },
        );

        let summary = ExperimentSummary {
            project_name: "test-project".to_string(),
            experiment_name: "challenger-a".to_string(),
            project_id: None,
            experiment_id: None,
            project_url: None,
            experiment_url: None,
            comparison_experiment_name: None,
            comparison: None,
            scores: HashMap::new(),
            metrics: Some(metrics),
            run_mode: None,
            is_final: None,
            run_label: None,
            sample_count: None,
            sample_seed: None,
            compare_command: None,
            compare_more: None,
        };

        let rendered = format_experiment_summary(&summary);

        assert!(rendered.contains("1.23s"));
        assert!(!rendered.contains("1.23tok"));
    }

    #[test]
    fn enrich_experiment_summary_adds_compare_command_for_jsonl() {
        let summary = ExperimentSummary {
            project_name: "test-project".to_string(),
            experiment_name: "challenger-a".to_string(),
            project_id: None,
            experiment_id: None,
            project_url: None,
            experiment_url: None,
            comparison_experiment_name: Some("baseline".to_string()),
            comparison: None,
            scores: HashMap::new(),
            metrics: None,
            run_mode: None,
            is_final: None,
            run_label: None,
            sample_count: None,
            sample_seed: None,
            compare_command: None,
            compare_more: None,
        };

        let summary = enrich_experiment_summary(summary, None);

        assert_eq!(
            summary.compare_command.as_deref(),
            Some("bt experiments compare -p test-project baseline challenger-a")
        );
        assert_eq!(summary.compare_more.as_deref(), Some(COMPARE_MORE_HINT));
    }

    #[test]
    fn enrich_experiment_summary_preserves_profile_in_compare_command() {
        let summary = ExperimentSummary {
            project_name: "test-project".to_string(),
            experiment_name: "challenger-a".to_string(),
            project_id: None,
            experiment_id: None,
            project_url: None,
            experiment_url: None,
            comparison_experiment_name: Some("baseline".to_string()),
            comparison: None,
            scores: HashMap::new(),
            metrics: None,
            run_mode: None,
            is_final: None,
            run_label: None,
            sample_count: None,
            sample_seed: None,
            compare_command: None,
            compare_more: None,
        };

        let summary = enrich_experiment_summary(summary, Some("test-profile"));

        assert_eq!(
            summary.compare_command.as_deref(),
            Some("bt experiments compare --profile test-profile -p test-project baseline challenger-a")
        );
    }

    #[test]
    fn parse_eval_params_handles_key_value_pairs() {
        let params = vec![
            r#"myModel="gpt-4o""#.to_string(),
            "enabled=true".to_string(),
            "count=42".to_string(),
        ];
        let result = parse_eval_params(&params).expect("should parse");
        assert_eq!(result["myModel"], serde_json::json!("gpt-4o"));
        assert_eq!(result["enabled"], serde_json::json!(true));
        assert_eq!(result["count"], serde_json::json!(42));
    }

    #[test]
    fn parse_eval_params_handles_json_object() {
        let params = vec![r#"{"myModel":"gpt-4o","enabled":true}"#.to_string()];
        let result = parse_eval_params(&params).expect("should parse");
        assert_eq!(result["myModel"], serde_json::json!("gpt-4o"));
        assert_eq!(result["enabled"], serde_json::json!(true));
    }

    #[test]
    fn parse_eval_params_last_key_value_wins() {
        let params = vec![
            r#"model="first""#.to_string(),
            r#"model="second""#.to_string(),
        ];
        let result = parse_eval_params(&params).expect("should parse");
        assert_eq!(result["model"], serde_json::json!("second"));
    }

    #[test]
    fn parse_eval_params_treats_non_json_value_as_string() {
        let params = vec!["model=gpt-4o".to_string()];
        let result = parse_eval_params(&params).expect("should parse");
        assert_eq!(result["model"], serde_json::json!("gpt-4o"));
    }

    #[test]
    fn parse_eval_params_rejects_invalid_entries() {
        for (raw, expected) in [
            ("modelonly", "key=JSON_VALUE"),
            (r#"="value""#, "key must not be empty"),
        ] {
            let err = parse_eval_params(&[raw.to_string()]).expect_err(raw);
            assert!(err.to_string().contains(expected), "{raw}: {err}");
        }
    }

    #[test]
    fn parse_matrix_params_single_axis_multiple_values() {
        let raw = vec!["model=\"gpt-4\",\"gpt-5\"".to_string()];
        let axes = parse_matrix_params(&raw).expect("should parse");
        assert_eq!(axes.len(), 1);
        assert_eq!(axes[0].0, "model");
        assert_eq!(
            axes[0].1,
            vec![serde_json::json!("gpt-4"), serde_json::json!("gpt-5"),]
        );
    }

    #[test]
    fn parse_matrix_params_bare_strings_fallback() {
        let raw = vec!["model=gpt-4,gpt-5".to_string()];
        let axes = parse_matrix_params(&raw).expect("should parse");
        assert_eq!(
            axes[0].1,
            vec![serde_json::json!("gpt-4"), serde_json::json!("gpt-5"),]
        );
    }

    #[test]
    fn parse_matrix_params_mixed_types() {
        let raw = vec!["enableBashTool=true,false".to_string()];
        let axes = parse_matrix_params(&raw).expect("should parse");
        assert_eq!(
            axes[0].1,
            vec![serde_json::json!(true), serde_json::json!(false)]
        );
    }

    #[test]
    fn parse_matrix_params_rejects_invalid_entries() {
        let cases: [(&[&str], &str); 6] = [
            (&["model=a,b", "model=c,d"], "specified more than once"),
            (&["=a,b"], "key must not be empty"),
            (&["modelonly"], "key=V1,V2"),
            (&["model="], "at least one value"),
            (&["model=[]"], "at least one value"),
            (&["model=[\"a\""], "not a valid JSON array"),
        ];
        for (raw, expected) in cases {
            let raw: Vec<String> = raw.iter().map(|value| value.to_string()).collect();
            let err = parse_matrix_params(&raw).expect_err("should fail");
            assert!(err.to_string().contains(expected), "{raw:?}: {err}");
        }
    }

    #[test]
    fn parse_matrix_params_json_array_allows_values_with_commas() {
        let raw = vec![r#"prompt=["hello, world","goodbye, friend"]"#.to_string()];
        let axes = parse_matrix_params(&raw).expect("should parse");
        assert_eq!(
            axes[0].1,
            vec![
                serde_json::json!("hello, world"),
                serde_json::json!("goodbye, friend"),
            ]
        );
    }

    #[test]
    fn parse_matrix_params_json_array_supports_nested_json() {
        let raw = vec![r#"tools=[[1,2],[3,4]]"#.to_string()];
        let axes = parse_matrix_params(&raw).expect("should parse");
        assert_eq!(
            axes[0].1,
            vec![serde_json::json!([1, 2]), serde_json::json!([3, 4])]
        );
    }

    #[test]
    fn parse_eval_filter_expression_splits_path_and_pattern() {
        let parsed =
            parse_eval_filter_expression("metadata.case=smoke.*").expect("parse should succeed");
        assert_eq!(
            parsed,
            RunnerFilter {
                path: vec!["metadata".to_string(), "case".to_string()],
                pattern: "smoke.*".to_string(),
            }
        );
    }

    #[test]
    fn parse_eval_filter_expression_rejects_invalid_expressions() {
        for raw in ["metadata.case", "=foo"] {
            let err = parse_eval_filter_expression(raw).expect_err(raw);
            assert!(err.to_string().contains("Invalid filter"), "{raw}: {err}");
        }
    }

    #[test]
    fn eval_args_parse_first_sampling_flag() {
        let _guard = env_test_lock()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let keys = [
            "BRAINTRUST_EVAL_FIRST",
            "BRAINTRUST_EVAL_SAMPLE",
            "BRAINTRUST_EVAL_SAMPLE_SEED",
        ];
        let previous: Vec<(&str, Option<String>)> =
            keys.iter().map(|key| (*key, clear_env_var(key))).collect();

        let parsed = EvalArgsHarness::try_parse_from(["bt", "--first", "20", "sample.eval.ts"])
            .expect("first flag should parse");
        assert_eq!(parsed.eval.first, Some(20));
        assert_eq!(parsed.eval.sample, None);

        for (key, value) in previous {
            restore_env_var(key, value);
        }
    }

    #[test]
    fn eval_args_parse_sample_and_seed_flags() {
        let _guard = env_test_lock()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let keys = [
            "BRAINTRUST_EVAL_FIRST",
            "BRAINTRUST_EVAL_SAMPLE",
            "BRAINTRUST_EVAL_SAMPLE_SEED",
        ];
        let previous: Vec<(&str, Option<String>)> =
            keys.iter().map(|key| (*key, clear_env_var(key))).collect();

        let parsed = EvalArgsHarness::try_parse_from([
            "bt",
            "--sample",
            "20",
            "--sample-seed",
            "7",
            "sample.eval.ts",
        ])
        .expect("sample flags should parse");
        assert_eq!(parsed.eval.sample, Some(20));
        assert_eq!(parsed.eval.sample_seed, Some(7));
        assert_eq!(parsed.eval.first, None);

        for (key, value) in previous {
            restore_env_var(key, value);
        }
    }

    #[test]
    fn eval_args_parse_max_concurrency_flag() {
        let _guard = env_test_lock()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let previous = clear_env_var("BRAINTRUST_EVAL_MAX_CONCURRENCY");

        let parsed =
            EvalArgsHarness::try_parse_from(["bt", "--max-concurrency", "2", "sample.eval.ts"])
                .expect("max-concurrency flag should parse");
        assert_eq!(parsed.eval.max_concurrency, Some(2));

        let err = EvalArgsHarness::try_parse_from(["bt", "--maxConcurrency=3", "sample.eval.ts"])
            .expect_err("camelCase maxConcurrency flag should not parse");
        assert!(err.to_string().contains("unexpected argument"));

        let err =
            EvalArgsHarness::try_parse_from(["bt", "--max-concurrency", "0", "sample.eval.ts"])
                .expect_err("zero max concurrency should fail");
        assert!(err.to_string().contains("greater than 0"));

        let err = EvalArgsHarness::try_parse_from([
            "bt",
            "--dev",
            "--max-concurrency",
            "2",
            "sample.eval.ts",
        ])
        .expect_err("max concurrency with dev mode should fail");
        let message = err.to_string();
        assert!(message.contains("--max-concurrency"));
        assert!(message.contains("--dev"));

        set_env_var("BRAINTRUST_EVAL_MAX_CONCURRENCY", "2");
        let err = EvalArgsHarness::try_parse_from(["bt", "--dev", "sample.eval.ts"])
            .expect_err("max concurrency env var with dev mode should fail");
        let message = err.to_string();
        assert!(message.contains("--max-concurrency"));
        assert!(message.contains("--dev"));

        restore_env_var("BRAINTRUST_EVAL_MAX_CONCURRENCY", previous);
    }

    #[test]
    fn eval_args_from_env_populates_supported_fields() {
        let _guard = env_test_lock()
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let keys = [
            "BRAINTRUST_EVAL_JSONL",
            "BRAINTRUST_EVAL_TERMINATE_ON_FAILURE",
            "BRAINTRUST_EVAL_NUM_WORKERS",
            "BRAINTRUST_EVAL_LIST",
            "BRAINTRUST_EVAL_FILTER",
            "BRAINTRUST_EVAL_FIRST",
            "BRAINTRUST_EVAL_SAMPLE",
            "BRAINTRUST_EVAL_SAMPLE_SEED",
            "BRAINTRUST_EVAL_WATCH",
            "BRAINTRUST_EVAL_NO_AUTO_INSTRUMENTATION",
            "BRAINTRUST_EVAL_DEV",
            "BRAINTRUST_EVAL_DEV_HOST",
            "BRAINTRUST_EVAL_DEV_PORT",
            "BRAINTRUST_EVAL_DEV_ORG_NAME",
        ];
        let previous: Vec<(&str, Option<String>)> =
            keys.iter().map(|key| (*key, clear_env_var(key))).collect();
        set_env_var("BRAINTRUST_EVAL_JSONL", "true");
        set_env_var("BRAINTRUST_EVAL_TERMINATE_ON_FAILURE", "1");
        set_env_var("BRAINTRUST_EVAL_NUM_WORKERS", "4");
        set_env_var("BRAINTRUST_EVAL_LIST", "yes");
        set_env_var(
            "BRAINTRUST_EVAL_FILTER",
            "metadata.case=smoke.*,metadata.kind=fast",
        );
        set_env_var("BRAINTRUST_EVAL_WATCH", "on");
        set_env_var("BRAINTRUST_EVAL_NO_AUTO_INSTRUMENTATION", "true");
        set_env_var("BRAINTRUST_EVAL_DEV", "true");
        set_env_var("BRAINTRUST_EVAL_DEV_HOST", "127.0.0.1");
        set_env_var("BRAINTRUST_EVAL_DEV_PORT", "9999");
        set_env_var("BRAINTRUST_EVAL_DEV_ORG_NAME", "acme");

        let parsed = EvalArgsHarness::try_parse_from(["bt", "sample.eval.ts"])
            .expect("env vars should parse into eval args");
        assert!(parsed.eval.jsonl);
        assert!(parsed.eval.terminate_on_failure);
        assert_eq!(parsed.eval.max_concurrency, None);
        assert_eq!(parsed.eval.num_workers, Some(4));
        assert!(parsed.eval.list);
        assert_eq!(
            parsed.eval.filter,
            vec![
                "metadata.case=smoke.*".to_string(),
                "metadata.kind=fast".to_string()
            ]
        );
        assert!(parsed.eval.watch);
        assert!(parsed.eval.no_auto_instrumentation);
        assert!(parsed.eval.dev);
        assert_eq!(parsed.eval.dev_host, "127.0.0.1");
        assert_eq!(parsed.eval.dev_port, 9999);
        assert_eq!(parsed.eval.dev_org_name, Some("acme".to_string()));

        for (key, value) in previous {
            restore_env_var(key, value);
        }
    }
}

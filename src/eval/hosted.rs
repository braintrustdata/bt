use super::{parse_sse_event, EvalArgs, EvalEvent, EvalUi};
use crate::args::BaseArgs;
use crate::auth::login;
use crate::datasets::api::{get_dataset_head_xact_id, get_dataset_row_xact_id, list_datasets};
use crate::functions::is_likely_function_id;
use crate::http::ApiClient;
use crate::project_context::resolve_required_project;
use crate::python_runner::find_binary_in_path;
use crate::utils::read_yaml_object_source;
use anyhow::{bail, ensure, Context, Result};
use braintrust_sdk_rust::api::{types::RunEval, GeneratedClient};
use futures_util::TryStreamExt;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{hash_map::Entry, HashMap};
use std::process::{Command, Stdio};

#[derive(Deserialize)]
struct Plan {
    job_name: String,
    experiments: Vec<Experiment>,
    world: Option<World>,
    scores: Vec<String>,
    trial_count: usize,
    max_concurrency: usize,
}

#[derive(Deserialize)]
struct Experiment {
    name: String,
    dataset: String,
    version: Option<String>,
    agent: Value,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum World {
    Saved { dataset: String, row_id: String },
    Inline(Value),
}

#[derive(Deserialize)]
struct RegisteredAgent {
    id: uuid::Uuid,
}

#[derive(Deserialize)]
struct PreparedWorld {
    binding: String,
}

fn harbor_python(files: &[String]) -> Result<Command> {
    const VERSION: &str = "0.30.0";
    if let Some(python) = super::resolve_eval_python(None, files) {
        let version = Command::new(&python)
            .args([
                "-I",
                "-c",
                "from importlib.metadata import version; print(version('harbor'))",
            ])
            .output()
            .with_context(|| format!("Cannot run {}", python.display()))?;
        if version.status.success() && version.stdout.trim_ascii() == VERSION.as_bytes() {
            return Ok(Command::new(python));
        }
    }

    let uv = find_binary_in_path(&["uv"]).with_context(|| {
        format!("Install uv or install harbor=={VERSION} in your Python environment to run hosted evals")
    })?;
    let mut command = Command::new(uv);
    command.args([
        "run",
        "--no-project",
        "--isolated",
        "--python",
        "3.12",
        "--with",
        &format!("harbor=={VERSION}"),
        "python",
    ]);
    Ok(command)
}

fn plan(files: &[String], args: &EvalArgs) -> Result<Plan> {
    let [path] = files else {
        bail!("pass one hosted eval YAML file at a time")
    };
    let mut job = read_yaml_object_source(&format!("@{path}"), path)?;
    if let Some(limit) = args.max_concurrency {
        job.insert("n_concurrent_trials".into(), json!(limit));
    }
    let mut child = harbor_python(files)?
        .args(["-I", "-c", include_str!("../../scripts/harbor_plan.py")])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("Cannot start the Harbor planner")?;
    let sent = serde_json::to_writer(child.stdin.take().unwrap(), &job);
    let output = child.wait_with_output()?;
    ensure!(
        output.status.success(),
        "Cannot plan {path}: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    sent?;
    Ok(serde_json::from_slice(&output.stdout)?)
}

pub(super) async fn run(base: &BaseArgs, args: &EvalArgs, files: &[String]) -> Result<()> {
    ensure!(
        !(args.no_send_logs
            || args.watch
            || args.dev
            || args.runner.is_some()
            || args.language.is_some()
            || args.num_workers.is_some()
            || args.no_auto_instrumentation
            || args.terminate_on_failure
            || args.first.is_some()
            || args.sample.is_some()
            || args.sample_seed.is_some()
            || !args.filter.is_empty()
            || !args.param.is_empty()
            || !args.matrix_param.is_empty()
            || !args.extra_args.is_empty()),
        "hosted YAML evals support --project, --max-concurrency, --list and --jsonl"
    );
    let mut plan = plan(files, args)?;
    if args.list {
        for experiment in plan.experiments {
            println!("{}", experiment.name);
        }
        return Ok(());
    }
    let ctx = login(base).await?;
    let client = ApiClient::new(&ctx)?;
    let project = resolve_required_project(base, &client, false).await?;
    let scores: Vec<_> = plan
        .scores
        .iter()
        .map(|score| {
            if is_likely_function_id(score) {
                json!({"function_id": score})
            } else {
                json!({"project_name": project.name, "slug": score})
            }
        })
        .collect();
    let project_id = project.id.to_string();
    let datasets: HashMap<_, _> = list_datasets(&client, &project_id)
        .await?
        .into_iter()
        .map(|d| (d.name, d.id.to_string()))
        .collect();
    let dataset_id = |name: &str| {
        datasets
            .get(name)
            .with_context(|| format!("Dataset '{name}' not found in {}", project.name))
    };
    let mut heads = HashMap::new();
    for experiment in &plan.experiments {
        let name = &experiment.dataset;
        let id = dataset_id(name)?;
        if experiment.version.is_none() && !heads.contains_key(name) {
            let head = get_dataset_head_xact_id(&client, id)
                .await?
                .with_context(|| format!("Dataset '{name}' has no rows"))?;
            heads.insert(name.clone(), head);
        }
    }
    let mut agents = HashMap::new();
    for experiment in &mut plan.experiments {
        if let Some(source) = experiment.agent.get("sandbox") {
            let id = match agents.entry(source.clone()) {
                Entry::Occupied(entry) => *entry.get(),
                Entry::Vacant(entry) => {
                    let registered: RegisteredAgent = client
                        .post(
                            &format!("/v1/project/{project_id}/agent/repository"),
                            source,
                        )
                        .await
                        .context("Cannot register repository agent")?;
                    *entry.insert(registered.id)
                }
            };
            experiment.agent = json!({"id": id});
        }
    }
    let world = match plan.world {
        Some(World::Saved { dataset, row_id }) => {
            let id = dataset_id(&dataset)?;
            let version = get_dataset_row_xact_id(&client, id, &row_id)
                .await?
                .with_context(|| format!("Row '{row_id}' not found in '{dataset}'"))?;
            Some(json!({
                "object_type": "dataset",
                "object_id": id,
                "id": row_id,
                "_xact_id": version,
            }))
        }
        Some(World::Inline(mut world)) => {
            let services = world["services"]
                .as_object_mut()
                .context("Missing World services")?;
            for service in services.values_mut() {
                let Some(seed) = service.get_mut("seed").and_then(Value::as_object_mut) else {
                    continue;
                };
                if let Some(Value::String(dataset)) = seed.remove("dataset") {
                    let mut source =
                        json!({"type": "dataset", "dataset_id": dataset_id(&dataset)?});
                    if let Some(filter) = seed.remove("filter") {
                        source["filter"] = filter;
                    }
                    seed.insert("source".into(), source);
                }
            }
            let prepared: PreparedWorld = client
                .post(
                    &format!("/v1/project/{project_id}/world/prepare"),
                    &json!({"world": world}),
                )
                .await
                .context("Cannot prepare inline World")?;
            Some(json!({"binding": prepared.binding}))
        }
        None => None,
    };
    let stream_client = client.streaming()?;
    for experiment in plan.experiments {
        let data = json!({
            "dataset_id": datasets[&experiment.dataset],
            "dataset_version": experiment.version.as_ref().unwrap_or_else(|| &heads[&experiment.dataset]),
        });
        let request = serde_json::from_value(json!({
            "project_id": project_id,
            "experiment_name": experiment.name,
            "data": data,
            "task": {"inline_function": {
                "type": "agent_task",
                "config": {"agent": experiment.agent, "world": world}
            }},
            "scores": scores,
            "trial_count": plan.trial_count,
            "max_concurrency": plan.max_concurrency,
            "metadata": {"job_name": plan.job_name, "agent": experiment.agent, "world": world, "data": data},
            "stream": true,
        }))?;
        let mut ui = EvalUi::new(args.jsonl, false, base.verbose, ctx.profile.clone());
        launch(&stream_client, request, &mut ui)
            .await
            .map_err(|err| anyhow::anyhow!("Failed to run '{}': {err:#}", experiment.name))?;
    }
    Ok(())
}

async fn launch(client: &GeneratedClient, request: RunEval, ui: &mut EvalUi) -> Result<()> {
    let mut events = client.eval_launch_sse(request).await?;
    let mut summarized = false;
    while let Some(event) = events.try_next().await? {
        let Some(event) = parse_sse_event(&event.event, event.data)? else {
            continue;
        };
        match event {
            EvalEvent::Error { message, .. } => bail!("{message}"),
            EvalEvent::Done => {
                ensure!(
                    summarized,
                    "hosted eval finished without an experiment summary"
                );
                ui.handle(event);
                return Ok(());
            }
            EvalEvent::Summary(_) => summarized = true,
            _ => {}
        }
        ui.handle(event);
    }
    bail!("hosted eval stream ended before the done event")
}

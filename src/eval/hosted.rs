use super::{parse_sse_event, EvalArgs, EvalEvent, EvalUi};
use crate::args::BaseArgs;
use crate::auth::login;
use crate::datasets::api::{get_dataset_head_xact_id, get_dataset_row_xact_id, list_datasets};
use crate::functions::is_likely_function_id;
use crate::http::ApiClient;
use crate::js_bundle::{swc_bundle_js_module, SwcBundleTarget};
use crate::project_context::resolve_required_project;
use crate::python_runner::find_binary_in_path;
use crate::sync::{read_json_file, read_jsonl_values};
use crate::utils::{read_yaml_object_source, GitRepo};
use anyhow::{bail, ensure, Context, Result};
use braintrust_sdk_rust::api::{types::RunEval, GeneratedClient};
use futures_util::TryStreamExt;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

#[derive(Deserialize)]
struct Plan {
    job_name: String,
    rows: Option<Vec<Value>>,
    scorer: Option<Value>,
    experiments: Vec<Experiment>,
    scores: Vec<Score>,
    trial_count: usize,
    max_concurrency: usize,
}

#[derive(Deserialize)]
struct Experiment {
    name: String,
    dataset: String,
    version: Option<String>,
    path: Option<PathBuf>,
    agent: Value,
    world_name: Option<String>,
    world: Option<World>,
}

#[derive(Deserialize, Eq, Hash, PartialEq)]
#[serde(untagged)]
enum World {
    Saved { dataset: String, row_id: String },
    File { path: PathBuf },
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Score {
    Saved(String),
    File { path: PathBuf },
}

struct JobFiles<'a> {
    dir: &'a Path,
    root: &'a Path,
}

impl JobFiles<'_> {
    fn resolve(&self, path: &Path) -> Result<PathBuf> {
        let file = dunce::canonicalize(self.dir.join(path))
            .with_context(|| format!("Cannot resolve {}", self.dir.join(path).display()))?;
        ensure!(
            path.is_relative() && file.is_file() && file.starts_with(self.root),
            "Expected a file inside {}: {}",
            self.root.display(),
            path.display()
        );
        Ok(file)
    }

    fn rows(&self, path: &Path) -> Result<Vec<Value>> {
        let file = self.resolve(path)?;
        let rows = match file.extension().and_then(|s| s.to_str()) {
            Some("json") => read_json_file(&file)?,
            Some("jsonl") => read_jsonl_values(&file)?,
            _ => bail!("Expected a JSON or JSONL file: {}", path.display()),
        };
        ensure!(!rows.is_empty(), "Empty dataset: {}", path.display());
        Ok(rows)
    }

    fn module(&self, path: &Path) -> Result<String> {
        let file = self.resolve(path)?;
        ensure!(
            matches!(
                file.extension().and_then(|s| s.to_str()),
                Some("js" | "ts" | "mjs" | "mts")
            ),
            "Expected a JavaScript or TypeScript file: {}",
            path.display()
        );
        let bundle = swc_bundle_js_module(&file, SwcBundleTarget::HostedEval, &[], "hosted eval")?;
        for dep in bundle.dependency_paths {
            ensure!(
                dunce::canonicalize(&dep)?.starts_with(self.root),
                "Import outside the repository: {}",
                dep.display()
            );
        }
        Ok(bundle.code)
    }

    fn bundle_module(&self, source: &mut Value) -> Result<()> {
        let path = source.as_str().context("Expected a module path")?;
        *source = Value::String(self.module(Path::new(path))?);
        Ok(())
    }

    fn world(&self, path: &Path) -> Result<Value> {
        let file = self.resolve(path)?;
        let mut world = read_yaml_object_source(&format!("@{}", file.display()), "World")?;
        let files = JobFiles {
            dir: file.parent().context("Missing World directory")?,
            root: self.root,
        };
        ensure!(
            world.get("read_only").and_then(Value::as_bool) == Some(true),
            "Agent evals require a read-only World"
        );
        let services = world
            .get_mut("services")
            .and_then(Value::as_object_mut)
            .filter(|s| !s.is_empty())
            .context("Expected named services in the World")?;
        for (name, binding) in services {
            let source = binding
                .pointer_mut("/service/source")
                .with_context(|| format!("Missing service.source for {name}"))?;
            files.bundle_module(source)?;
            if let Some(seed) = binding.get_mut("seed") {
                if let Some(transform) = seed.get_mut("transform") {
                    files.bundle_module(transform)?;
                }
                let source = seed
                    .get("source")
                    .and_then(Value::as_str)
                    .context("Expected a seed data path")?;
                seed["source"] = json!({"type": "inline", "items": files.rows(Path::new(source))?});
            }
        }
        Ok(Value::Object(world))
    }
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

fn plan(path: &str, files: &[String], args: &EvalArgs, artifacts: &Path) -> Result<Plan> {
    let mut job = if std::path::Path::new(path)
        .file_name()
        .is_some_and(|n| n == "task.toml")
    {
        serde_json::from_value(json!({
            "schema_version": 2, "job_name": "Harbor", "tasks": [{"path": "."}],
            "agents": [{"name": "codex"}], "n_concurrent_trials": 1
        }))?
    } else {
        read_yaml_object_source(&format!("@{path}"), path)?
    };
    if let Some(limit) = args.max_concurrency {
        job.insert("n_concurrent_trials".into(), json!(limit));
    }
    let filters = super::parse_eval_filter_expressions(&args.filter)?;
    let mut child = harbor_python(files)?
        .args(["-I", "-c", include_str!("../../scripts/harbor_plan.py")])
        .arg(path)
        .arg(artifacts)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("Cannot start the Harbor planner")?;
    let sent = serde_json::to_writer(child.stdin.take().unwrap(), &(job, filters));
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
            || !args.param.is_empty()
            || !args.matrix_param.is_empty()
            || !args.extra_args.is_empty()),
        "hosted evals support --project, --max-concurrency, --list, --jsonl and --filter for Harbor tasks"
    );
    let [path] = files else {
        bail!("pass one hosted eval YAML file at a time")
    };
    let artifacts = tempfile::tempdir()?;
    let plan = plan(path, files, args, artifacts.path())?;
    let file = dunce::canonicalize(path)?;
    let dir = file.parent().context("Missing eval directory")?;
    let repo = GitRepo::discover_from(dir);
    let files = JobFiles {
        dir,
        root: repo.as_ref().map_or(dir, GitRepo::root),
    };
    let mut local_data = HashMap::new();
    for path in plan.experiments.iter().filter_map(|e| e.path.as_ref()) {
        if local_data.contains_key(path) {
            continue;
        }
        let rows = files.rows(path)?;
        ensure!(
            rows.iter().all(|r| r.get("input").is_some()),
            "Each row in {} needs an input",
            path.display()
        );
        local_data.insert(path.clone(), json!({"data": rows}));
    }
    let mut worlds = HashMap::new();
    let mut saved_worlds = HashSet::new();
    for source in plan.experiments.iter().filter_map(|e| e.world.as_ref()) {
        match source {
            World::File { path } => {
                if let std::collections::hash_map::Entry::Vacant(entry) = worlds.entry(source) {
                    entry.insert(files.world(path)?);
                }
            }
            World::Saved { dataset, row_id } => {
                saved_worlds.insert((source, dataset, row_id));
            }
        }
    }
    let mut scores = Vec::new();
    for score in plan.scores {
        scores.push(match score {
            Score::File { path } => json!({
                "code": files.module(&path)?,
                "inline_context": {"runtime": "node", "version": "22", "sdk_major_version": 4},
                "function_type": "scorer",
                "name": path.file_stem().and_then(|s| s.to_str()),
            }),
            Score::Saved(id) if is_likely_function_id(&id) => json!({"function_id": id}),
            Score::Saved(slug) => json!({"slug": slug}),
        });
    }
    if args.list {
        for experiment in plan.experiments {
            println!("{}", experiment.name);
        }
        return Ok(());
    }
    let ctx = login(base).await?;
    let client = ApiClient::new(&ctx)?;
    let project = resolve_required_project(base, &client, false).await?;
    for score in &mut scores {
        if score.get("slug").is_some() {
            score["project_name"] = json!(project.name);
        }
    }
    if let Some(scorer) = plan.scorer {
        scores.extend(
            crate::datasets::materialize_deferred_attachments(vec![scorer], &client, None).await?,
        );
    }
    let task_data = plan.rows.map(|rows| json!({"data": rows}));
    let project_id = project.id.to_string();
    let mut saved_data = HashMap::new();
    if task_data.is_none()
        && (!saved_worlds.is_empty() || plan.experiments.iter().any(|e| e.path.is_none()))
    {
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
        for e in &plan.experiments {
            if e.path.is_some() {
                continue;
            }
            let key = (&e.dataset, &e.version);
            if saved_data.contains_key(&key) {
                continue;
            }
            let id = dataset_id(&e.dataset)?;
            let version = match &e.version {
                Some(v) => v.clone(),
                None => get_dataset_head_xact_id(&client, id)
                    .await?
                    .with_context(|| format!("Dataset '{}' has no rows", e.dataset))?,
            };
            saved_data.insert(key, json!({"dataset_id": id, "dataset_version": version}));
        }
        for (source, dataset, row_id) in saved_worlds {
            let id = dataset_id(dataset)?;
            let version = get_dataset_row_xact_id(&client, id, row_id)
                .await?
                .with_context(|| format!("Row '{row_id}' not found in '{dataset}'"))?;
            worlds.insert(source, json!({"object_type": "dataset", "object_id": id, "id": row_id, "_xact_id": version}));
        }
    }
    let stream_client = client.streaming()?;
    for experiment in &plan.experiments {
        let world = experiment.world.as_ref().map(|source| &worlds[source]);
        let data = match &experiment.path {
            Some(path) => &local_data[path],
            None => task_data
                .as_ref()
                .unwrap_or_else(|| &saved_data[&(&experiment.dataset, &experiment.version)]),
        };
        let mut metadata = json!({"job_name": plan.job_name, "agent": experiment.agent});
        if task_data.is_none() && experiment.path.is_none() {
            metadata["data"] = data.clone();
        }
        if matches!(experiment.world, Some(World::Saved { .. })) {
            metadata["world"] = json!(world);
        }
        if let Some(name) = &experiment.world_name {
            metadata["world_name"] = json!(name);
        }
        let request = serde_json::from_value(json!({
            "project_id": project_id,
            "experiment_name": experiment.name,
            "data": data,
            "task": {"inline_function": {
                "type": "agent_task",
                "config": {
                    "agent": experiment.agent,
                    "world": world,
                    "use_task_world": experiment.world_name.is_none(),
                }
            }},
            "scores": scores,
            "trial_count": plan.trial_count,
            "max_concurrency": plan.max_concurrency,
            "metadata": metadata,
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    #[test]
    fn bundles_world_files_relative_to_the_world_and_rejects_outside_imports() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = dunce::canonicalize(tmp.path())?.join("repo");
        let dir = root.join("services");
        fs::create_dir_all(&dir)?;
        fs::write(
            dir.join("world.yaml"),
            r#"read_only: true
services:
  test:
    service:
      source: ./service.ts
    seed:
      source: ./data.jsonl
"#,
        )?;
        fs::write(dir.join("data.jsonl"), "1\n2\n")?;
        fs::write(root.join("helper.ts"), "export const answer: number = 42;")?;
        fs::write(
            dir.join("service.ts"),
            "import { answer } from '../helper'; export default { answer };",
        )?;
        let files = JobFiles {
            dir: &root,
            root: &root,
        };
        let path = Path::new("services/world.yaml");
        let world = files.world(path)?;
        let test = &world["services"]["test"];
        assert_eq!(
            test["seed"]["source"],
            json!({"type": "inline", "items": [1, 2]})
        );
        let source = test["service"]["source"].as_str().unwrap();
        assert!(source.contains("42") && !source.contains("../helper"));
        fs::write(tmp.path().join("private.ts"), "export default 123;")?;
        fs::write(
            dir.join("service.ts"),
            "export { default } from '../../private';",
        )?;
        assert!(files.world(path).is_err());
        Ok(())
    }
}

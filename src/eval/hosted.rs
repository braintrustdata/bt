use super::{parse_sse_event, EvalArgs, EvalEvent, EvalUi};
use crate::args::BaseArgs;
use crate::auth::login;
use crate::http::ApiClient;
use crate::sync::{read_json_file, read_jsonl_values};
use crate::utils::{read_yaml_object_source, GitRepo};
use anyhow::{bail, ensure, Context, Result};
use futures_util::TryStreamExt;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

struct Files<'a> {
    dir: &'a Path,
    root: &'a Path,
}

impl Files<'_> {
    fn resolve(&self, path: &str) -> Result<PathBuf> {
        let file = dunce::canonicalize(self.dir.join(path))
            .with_context(|| format!("cannot resolve eval file {path}"))?;
        ensure!(
            file.starts_with(self.root) && file.is_file(),
            "expected a file inside {}: {path}",
            self.root.display()
        );
        Ok(file)
    }

    fn code(&self, value: &mut Value, key: &str) -> Result<()> {
        if let Some(path) = value[key].as_str().filter(|p| is_local(p)) {
            let file = self.resolve(path)?;
            ensure!(
                file.extension().is_some_and(|ext| ext == "ts"),
                "expected a .ts file: {path}"
            );
            value[key] = Value::String(
                std::fs::read_to_string(&file)
                    .with_context(|| format!("cannot read {}", file.display()))?,
            );
        }
        Ok(())
    }

    fn data(&self, path: &str) -> Result<Value> {
        let file = self.resolve(path)?;
        match file.extension().and_then(|s| s.to_str()) {
            Some("json") => read_json_file(&file),
            Some("jsonl") => Ok(Value::Array(read_jsonl_values(&file)?)),
            _ => bail!("expected a .json or .jsonl file: {path}"),
        }
    }
}

fn is_local(path: &str) -> bool {
    path.starts_with("./") || path.starts_with("../")
}

fn load(path: &str) -> Result<Value> {
    let mut job = Value::Object(read_yaml_object_source(&format!("@{path}"), path)?);
    let file = dunce::canonicalize(path)?;
    let dir = file.parent().context("missing eval directory")?;
    let repo = GitRepo::discover_from(dir);
    let files = Files {
        dir,
        root: repo.as_ref().map_or(dir, GitRepo::root),
    };
    for dataset in job
        .get_mut("datasets")
        .and_then(Value::as_array_mut)
        .context("expected datasets in eval YAML")?
    {
        if let Some(path) = dataset["data"].as_str().filter(|p| is_local(p)) {
            dataset["data"] = files.data(path)?;
        }
    }
    for score in job
        .get_mut("scores")
        .and_then(Value::as_array_mut)
        .context("expected scores in eval YAML")?
    {
        files.code(score, "code")?;
    }
    if let Some(services) = job
        .pointer_mut("/world/services")
        .and_then(Value::as_object_mut)
    {
        for binding in services.values_mut() {
            if let Some(service) = binding.get_mut("service") {
                files.code(service, "source")?;
            }
            let Some(seed) = binding.get_mut("seed") else {
                continue;
            };
            files.code(seed, "transform")?;
            let Some(fields) = seed.as_object_mut() else {
                continue;
            };
            let Some(Value::String(source)) = fields.get("source") else {
                continue;
            };
            if is_local(source) {
                fields.insert(
                    "source".into(),
                    json!({"type": "inline", "items": files.data(source)?}),
                );
            } else if source.starts_with("https://") {
                fields.insert("source".into(), json!({"type": "url", "url": source}));
            } else if source.starts_with("braintrust://datasets/")
                && !fields.contains_key("dataset")
            {
                fields.insert("dataset".into(), Value::String(source.clone()));
                fields.remove("source");
            } else {
                bail!("invalid seed source: {source}");
            }
        }
    }
    Ok(job)
}

pub(super) async fn run(base: &BaseArgs, args: &EvalArgs, files: &[String]) -> Result<()> {
    let [path] = files else {
        bail!("pass one hosted eval YAML file at a time")
    };
    ensure!(
        !args.no_send_logs,
        "hosted YAML evals cannot run with --no-send-logs"
    );
    ensure!(
        !(args.watch || args.dev || args.runner.is_some() || args.language.is_some()
        || args.num_workers.is_some() || args.no_auto_instrumentation || args.terminate_on_failure
        || args.first.is_some() || args.sample.is_some() || !args.filter.is_empty()
        || !args.param.is_empty() || !args.matrix_param.is_empty() || !args.extra_args.is_empty()),
        "hosted YAML evals support --project, --max-concurrency, --list and --jsonl; configure other options in the YAML"
    );
    let mut job = load(path)?;
    if args.list {
        println!("{}", job["job_name"].as_str().context("missing job_name")?);
        return Ok(());
    }
    if let Some(project) = &base.project {
        job["project"] = json!(project);
    }
    if let Some(limit) = args.max_concurrency {
        job["n_concurrent_trials"] = json!(limit);
    }
    let ctx = login(base).await?;
    let client = ApiClient::new(&ctx)?;
    let mut events = client.eval_job(job).await?;
    let mut ui = EvalUi::new(args.jsonl, false, base.verbose, ctx.profile);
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
                return Ok(());
            }
            EvalEvent::Summary(_) => summarized = true,
            _ => {}
        }
        ui.handle(event);
    }
    bail!("hosted eval stream ended before the done event")
}

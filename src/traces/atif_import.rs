use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, ensure, Context, Result};
use chrono::DateTime;
use clap::{ArgMatches, Args, Command, FromArgMatches};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::args::BaseArgs;
use crate::error::user_error;
use crate::project_context::resolve_project_command_context_with_auth_mode;
use crate::ui::{print_command_status, CommandStatus};

const MAX_LINE_BYTES: usize = 16 * 1024 * 1024;
const MAX_DOCUMENT_BYTES: usize = 64 * 1024 * 1024;
const MAX_SPANS: usize = 50_000;
const MAX_REPEATED_FIELD_BYTES: usize = 1024;
const UPLOAD_BATCH_ROWS: usize = 500;

type Fields = Map<String, Value>;

#[derive(Debug, Clone)]
pub(crate) enum TraceArgs {
    File(FileArgs),
    Daemon(Box<bt_daemon::TraceArgs>),
}

#[derive(Debug, Clone, Args)]
pub(crate) struct FileArgs {
    /// Consolidated ATIF v2 JSONL file
    pub(crate) path: PathBuf,

    /// Validate and summarize the file offline
    #[arg(long)]
    pub(crate) dry_run: bool,
}

impl Args for TraceArgs {
    fn augment_args(command: Command) -> Command {
        bt_daemon::TraceArgs::augment_args(command).mut_subcommand("import", |import| {
            import
                .about("Import a file or a past coding-agent session")
                .subcommand_negates_reqs(true)
                .subcommand(FileArgs::augment_args(
                    Command::new("file").about("Import a consolidated ATIF v2 file"),
                ))
        })
    }

    fn augment_args_for_update(command: Command) -> Command {
        Self::augment_args(command)
    }
}

impl FromArgMatches for TraceArgs {
    fn from_arg_matches(matches: &ArgMatches) -> Result<Self, clap::Error> {
        if let Some(import) = matches.subcommand_matches("import") {
            if let Some(file) = import.subcommand_matches("file") {
                let agent_args = bt_daemon::ImportArgs::augment_args(Command::new("import"));
                if let Some(arg) = agent_args.get_arguments().find(|arg| {
                    import.value_source(arg.get_id().as_str())
                        == Some(clap::parser::ValueSource::CommandLine)
                }) {
                    let name = arg
                        .get_long()
                        .map_or_else(|| arg.get_id().to_string(), |long| format!("--{long}"));
                    return Err(clap::Error::raw(
                        clap::error::ErrorKind::ArgumentConflict,
                        format!("{name} is only supported for coding-agent session imports"),
                    ));
                }
                return FileArgs::from_arg_matches(file).map(Self::File);
            }
        }
        bt_daemon::TraceArgs::from_arg_matches(matches).map(|args| Self::Daemon(Box::new(args)))
    }

    fn update_from_arg_matches(&mut self, matches: &ArgMatches) -> Result<(), clap::Error> {
        *self = Self::from_arg_matches(matches)?;
        Ok(())
    }
}

pub(crate) async fn run(base: BaseArgs, path: &Path, dry_run: bool) -> Result<()> {
    let mut plan = (|| {
        ensure!(path.metadata()?.is_file(), "expected a regular ATIF file");
        let file = File::open(path)?;
        Document::read(BufReader::new(file))?.map()
    })()
    .map_err(|error| user_error(anyhow!("import {}: {error:#}", path.display())))?;
    let span_count = plan.rows.len();
    let project = if dry_run {
        None
    } else {
        let context = resolve_project_command_context_with_auth_mode(&base, false).await?;
        let client = context.client;
        let project_id = json!(context.project.id);
        for row in &mut plan.rows {
            row.insert("project_id".into(), project_id.clone());
            row.insert("log_id".into(), json!("g"));
        }
        let uploader = client.logs3_uploader()?;
        for batch in plan.rows.chunks(UPLOAD_BATCH_ROWS) {
            let result = uploader
                .upload_rows(batch, UPLOAD_BATCH_ROWS)
                .await
                .context(
                    "upload ATIF spans; rerun the same import to retry with stable span IDs",
                )?;
            ensure!(
                result.rows_uploaded == batch.len(),
                "logs3 acknowledged {} of {} ATIF spans in the batch",
                result.rows_uploaded,
                batch.len()
            );
        }
        Some(json!({"id": project_id, "name": context.project.name}))
    };

    if base.json {
        println!(
            "{}",
            json!({
                "schema_version": plan.schema_version,
                "dry_run": dry_run,
                "project": project,
                "trajectory_count": plan.trajectory_count,
                "step_count": plan.step_count,
                "action_count": plan.action_count,
                "span_count": span_count,
                "uploaded_span_count": if dry_run { 0 } else { span_count },
                "root_span_ids": plan.root_span_ids,
            })
        );
    } else {
        let message = if dry_run {
            format!(
                "Dry run would import {span_count} spans from {} trajectories",
                plan.trajectory_count
            )
        } else {
            format!(
                "Imported {span_count} spans from {} trajectories",
                plan.trajectory_count
            )
        };
        print_command_status(CommandStatus::Success, &message);
    }
    Ok(())
}

#[derive(Deserialize)]
struct Record {
    #[serde(rename = "type")]
    kind: String,
    #[serde(flatten)]
    fields: Fields,
}

struct Trajectory {
    session_id: Option<String>,
    data: Fields,
    steps: BTreeMap<u64, Step>,
}

struct Step {
    session_id: Option<String>,
    data: Fields,
}

struct Document {
    schema_version: String,
    trajectories: BTreeMap<String, Trajectory>,
}

struct Plan {
    schema_version: String,
    rows: Vec<Fields>,
    root_span_ids: Vec<Uuid>,
    trajectory_count: usize,
    step_count: usize,
    action_count: usize,
}

impl Document {
    fn read(mut reader: impl BufRead) -> Result<Self> {
        let mut line = Vec::new();
        let mut remaining = MAX_DOCUMENT_BYTES;
        ensure!(
            read_line(&mut reader, &mut line, &mut remaining)? > 0,
            "missing ATIF header"
        );
        let header: Record =
            serde_json::from_slice(&line).context("invalid ATIF header on line 1")?;
        ensure!(
            header.kind == "meta",
            "line 1 must be an ATIF v2 meta record"
        );
        let meta = object(&header.fields, "meta")?;
        let schema_version = required_string(meta, "schema_version")?;
        ensure!(
            schema_version
                .strip_prefix("ATIF-v2.")
                .is_some_and(|minor| {
                    !minor.is_empty() && minor.bytes().all(|byte| byte.is_ascii_digit())
                }),
            "unsupported ATIF schema version '{schema_version}'; expected ATIF-v2.x"
        );
        match required_string(meta, "document_type")? {
            "trajectories" => {}
            "events" => {
                bail!("ATIF events are unsupported; consolidate to trajectories before importing")
            }
            kind => bail!("unsupported ATIF document type '{kind}'"),
        }

        let mut document = Self {
            schema_version: schema_version.to_owned(),
            trajectories: BTreeMap::new(),
        };
        let mut steps = Vec::new();
        let mut sessions = HashSet::new();
        let mut span_count = 0;
        let mut line_number = 2;
        while read_line(&mut reader, &mut line, &mut remaining)
            .with_context(|| format!("ATIF line {line_number}"))?
            > 0
        {
            (|| -> Result<()> {
                if line.iter().all(u8::is_ascii_whitespace) {
                    return Ok(());
                }
                let Record { kind, mut fields } = serde_json::from_slice(&line)?;
                match kind.as_str() {
                    "trajectory" => {
                        let id = take_trajectory_id(&mut fields)?;
                        let session_id = optional_id(&fields, "session_id")?.map(str::to_owned);
                        let data = take_object(&mut fields, "trajectory")?;
                        let trajectory = Trajectory {
                            session_id,
                            data,
                            steps: BTreeMap::new(),
                        };
                        ensure!(
                            document
                                .trajectories
                                .insert(id.clone(), trajectory)
                                .is_none(),
                            "duplicate trajectory_id '{id}'"
                        );
                        span_count += 1;
                    }
                    "step" => {
                        let id = take_trajectory_id(&mut fields)?;
                        let session_id = optional_id(&fields, "session_id")?.map(str::to_owned);
                        let data = take_object(&mut fields, "step")?;
                        let step_id = integer(data.get("step_id"))
                            .filter(|id| *id > 0)
                            .context("step_id must be a positive integer")?;
                        span_count += 1 + actions(&data)?.len();
                        steps.push((id, step_id, Step { session_id, data }));
                    }
                    "session" => {
                        let id = take_id(&mut fields, "session_id")?;
                        object(&fields, "session")?;
                        ensure!(sessions.insert(id.clone()), "duplicate session_id '{id}'");
                    }
                    "meta" | "event" => bail!("unexpected '{kind}' record in consolidated ATIF"),
                    _ => {}
                }
                ensure!(
                    span_count <= MAX_SPANS,
                    "ATIF input exceeds {MAX_SPANS} spans"
                );
                Ok(())
            })()
            .with_context(|| format!("ATIF line {line_number}"))?;
            line_number += 1;
        }

        ensure!(
            !document.trajectories.is_empty(),
            "ATIF document has no trajectories"
        );
        for (id, step_id, step) in steps {
            let trajectory = document
                .trajectories
                .get_mut(&id)
                .ok_or_else(|| anyhow!("step {step_id} references unknown trajectory '{id}'"))?;
            ensure!(
                step.session_id.is_none() || step.session_id == trajectory.session_id,
                "session_id mismatch on trajectory '{id}' step {step_id}"
            );
            ensure!(
                trajectory.steps.insert(step_id, step).is_none(),
                "duplicate step_id {step_id} in trajectory '{id}'"
            );
        }
        Ok(document)
    }
}

fn read_line(
    reader: &mut impl BufRead,
    line: &mut Vec<u8>,
    remaining: &mut usize,
) -> Result<usize> {
    line.clear();
    let limit = (MAX_LINE_BYTES + 2).min(*remaining);
    let count = reader.take(limit as u64 + 1).read_until(b'\n', line)?;
    ensure!(
        count <= *remaining,
        "ATIF input exceeds {MAX_DOCUMENT_BYTES} bytes"
    );
    let payload = line.strip_suffix(b"\n").unwrap_or(line);
    let payload = payload.strip_suffix(b"\r").unwrap_or(payload);
    ensure!(
        payload.len() <= MAX_LINE_BYTES,
        "ATIF line exceeds {MAX_LINE_BYTES} bytes"
    );
    *remaining -= count;
    Ok(count)
}

fn object<'a>(fields: &'a Fields, key: &str) -> Result<&'a Fields> {
    fields
        .get(key)
        .and_then(Value::as_object)
        .ok_or_else(|| anyhow!("{key} must be an object"))
}

fn take_object(fields: &mut Fields, key: &str) -> Result<Fields> {
    match fields.remove(key) {
        Some(Value::Object(value)) => Ok(value),
        _ => bail!("{key} must be an object"),
    }
}

fn required_string<'a>(fields: &'a Fields, key: &str) -> Result<&'a str> {
    string(fields, key)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| anyhow!("{key} must be a nonempty string"))
}

fn string<'a>(fields: &'a Fields, key: &str) -> Option<&'a str> {
    fields.get(key).and_then(Value::as_str)
}

fn optional_id<'a>(fields: &'a Fields, key: &str) -> Result<Option<&'a str>> {
    match fields.get(key) {
        None | Some(Value::Null) => Ok(None),
        _ => required_string(fields, key).map(Some),
    }
}

fn take_id(fields: &mut Fields, key: &str) -> Result<String> {
    required_string(fields, key)?;
    match fields.remove(key) {
        Some(Value::String(id)) => Ok(id),
        _ => unreachable!("validated string"),
    }
}

fn take_trajectory_id(fields: &mut Fields) -> Result<String> {
    let id = take_id(fields, "trajectory_id")?;
    ensure!(
        id.len() <= MAX_REPEATED_FIELD_BYTES,
        "trajectory_id exceeds {MAX_REPEATED_FIELD_BYTES} bytes"
    );
    Ok(id)
}

fn integer(value: Option<&Value>) -> Option<u64> {
    let value = value?;
    value.as_u64().or_else(|| value.as_str()?.parse().ok())
}

fn actions(step: &Fields) -> Result<&[Value]> {
    match step.get("actions") {
        None | Some(Value::Null) => Ok(&[]),
        Some(Value::Array(actions)) => Ok(actions),
        _ => bail!("actions must be an array"),
    }
}

struct Span {
    parent: Option<Uuid>,
    row: Fields,
}

impl Document {
    fn map(self) -> Result<Plan> {
        let trajectory_count = self.trajectories.len();
        let trajectory_ids: BTreeMap<_, _> = self
            .trajectories
            .iter()
            .map(|(id, trajectory)| {
                (
                    id.clone(),
                    stable_id(&("atif-v2", &trajectory.session_id, id)),
                )
            })
            .collect();
        let mut branches = Vec::new();
        let mut events: HashMap<Uuid, HashMap<String, Option<Uuid>>> = HashMap::new();
        for (source_id, trajectory) in &self.trajectories {
            let parent_field = |key| {
                optional_id(&trajectory.data, key)
                    .with_context(|| format!("trajectory '{source_id}'"))
            };
            let parent = parent_field("parent_trajectory_id")?;
            let action = parent_field("parent_action_id")?;
            let event = parent_field("parent_event_id")?;
            let Some(&parent) = parent.and_then(|parent| trajectory_ids.get(parent)) else {
                continue;
            };
            if let Some(event) = event {
                events
                    .entry(parent)
                    .or_default()
                    .insert(event.to_owned(), None);
            }
            branches.push(Branch {
                child: trajectory_ids[source_id],
                trajectory: parent,
                action: action.map(|action| action_span_id(parent, action)),
                step: integer(trajectory.data.get("parent_step_id"))
                    .map(|step| step_span_id(parent, step)),
                event: event.map(str::to_owned),
            });
        }

        let mut spans = BTreeMap::new();
        let mut step_count = 0;
        for (source_id, trajectory) in self.trajectories {
            let id = trajectory_ids[&source_id];
            step_count += trajectory.steps.len();
            map_trajectory(id, &source_id, trajectory, &mut spans, events.get_mut(&id))
                .with_context(|| format!("trajectory '{source_id}'"))?;
        }

        for branch in branches {
            let event = branch
                .event
                .as_deref()
                .and_then(|event| events[&branch.trajectory][event]);
            let parent = [branch.action, branch.step, event]
                .into_iter()
                .flatten()
                .find(|candidate| spans.contains_key(candidate))
                .unwrap_or(branch.trajectory);
            spans
                .get_mut(&branch.child)
                .expect("trajectory span exists")
                .parent = Some(parent);
        }
        let root_span_ids = spans
            .iter()
            .filter_map(|(id, span)| span.parent.is_none().then_some(*id))
            .collect();
        let action_count = spans.len() - trajectory_count - step_count;
        let rows = link_spans(spans)?;
        Ok(Plan {
            schema_version: self.schema_version,
            rows,
            root_span_ids,
            trajectory_count,
            step_count,
            action_count,
        })
    }
}

struct Branch {
    child: Uuid,
    trajectory: Uuid,
    action: Option<Uuid>,
    step: Option<Uuid>,
    event: Option<String>,
}

fn record_branch_events(events: &mut HashMap<String, Option<Uuid>>, fields: &Fields, step: Uuid) {
    for event in fields
        .get("event_ids")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if let Some(target) = event.as_str().and_then(|id| events.get_mut(id)) {
            target.get_or_insert(step);
        }
    }
}

fn map_trajectory(
    id: Uuid,
    source_id: &str,
    trajectory: Trajectory,
    spans: &mut BTreeMap<Uuid, Span>,
    mut events: Option<&mut HashMap<String, Option<Uuid>>>,
) -> Result<()> {
    let Trajectory {
        session_id,
        mut data,
        steps,
    } = trajectory;
    let name = string(&data, "title")
        .or_else(|| data.get("agent")?.get("name")?.as_str())
        .unwrap_or("ATIF trajectory")
        .to_owned();
    let model = data
        .get("agent")
        .and_then(|agent| agent.get("model"))
        .cloned();
    if let Some(name) = model.as_ref().and_then(|model| model["name"].as_str()) {
        ensure!(
            name.len() <= MAX_REPEATED_FIELD_BYTES,
            "trajectory model name exceeds {MAX_REPEATED_FIELD_BYTES} bytes"
        );
    }
    let cancelled = string(&data, "status") == Some("cancelled");
    let mut first_user = None;
    let mut final_response = None;
    let mut next_input = Vec::new();
    let mut start = None::<f64>;
    let mut end = None::<f64>;
    for (step_id, Step { data: mut step, .. }) in steps {
        (|| -> Result<()> {
            let sid = step_span_id(id, step_id);
            let native = optional_id(&step, "original_trajectory_id")?.is_none();
            let source = required_string(&step, "source")?.to_owned();
            ensure!(
                matches!(source.as_str(), "user" | "system" | "agent"),
                "unsupported step source '{source}'"
            );
            let raw_content = step.remove("content").filter(|value| !value.is_null());
            let text = visible_text(raw_content.as_ref());
            let content = render_content(raw_content);
            let mut row = span_row(
                sid,
                &source,
                if source == "agent" && native {
                    "llm"
                } else {
                    "task"
                },
            );
            let step_metrics = metrics(&step, native)?;
            include_times(&step_metrics, &mut start, &mut end);
            let mapped_actions = match step.remove("actions") {
                Some(Value::Array(actions)) => actions,
                _ => Vec::new(),
            };

            if source == "agent" {
                if !next_input.is_empty() {
                    row.insert(
                        "input".into(),
                        Value::Array(std::mem::take(&mut next_input)),
                    );
                }
                let failed = step.get("error").is_some_and(|error| !error.is_null());
                if native
                    && !cancelled
                    && !failed
                    && !matches!(
                        string(&step, "stop_reason"),
                        Some("tools" | "cancelled" | "errored" | "timed_out")
                    )
                {
                    if let Some(text) = text {
                        final_response = Some(text);
                    }
                }
                let step_model = step.get("model").or(model.as_ref());
                put_model(&mut row, step_model);
                if let Some(content) = content {
                    row.insert("output".into(), content);
                }
            } else if let Some(content) = content {
                if source == "user" && first_user.is_none() {
                    first_user = Some(text.map(Value::String).unwrap_or_else(|| content.clone()));
                }
                next_input.push(json!({"role": source, "content": content}));
                row.insert("input".into(), content);
            }

            if let Some(events) = events.as_deref_mut() {
                record_branch_events(events, &step, sid);
            }
            for action in mapped_actions {
                let Value::Object(mut action) = action else {
                    bail!("action must be an object");
                };
                let action_id = required_string(&action, "action_id")?.to_owned();
                let aid = action_span_id(id, &action_id);
                let parent = optional_id(&action, "parent_action_id")?
                    .map(|parent| action_span_id(id, parent))
                    .unwrap_or(sid);
                let name = string(&action, "name").unwrap_or("ATIF action");
                let mut action_row = span_row(aid, name, "tool");
                let action_metrics = metrics(&action, native)?;
                include_times(&action_metrics, &mut start, &mut end);
                // The step and action retain their own recorded timing windows.
                action_row.insert("metrics".into(), json!(action_metrics));
                put_model(&mut action_row, action.get("model"));
                if let Some(arguments) = action.remove("arguments") {
                    action_row.insert("input".into(), arguments);
                }
                if let Some(output) = render_content(action.remove("output")) {
                    next_input.push(
                        json!({"role": "tool", "tool_call_id": action_id, "content": output}),
                    );
                    action_row.insert("output".into(), output);
                }
                if action.get("errored").and_then(Value::as_bool) == Some(true) {
                    action_row.insert("error".into(), json!("ATIF action failed"));
                }
                if let Some(events) = events.as_deref_mut() {
                    record_branch_events(events, &action, sid);
                }
                action.insert("step_id".into(), json!(step_id));
                set_source(&mut action_row, source_id, action);
                ensure!(
                    spans
                        .insert(
                            aid,
                            Span {
                                parent: Some(parent),
                                row: action_row
                            }
                        )
                        .is_none(),
                    "duplicate action_id '{action_id}'"
                );
            }

            step.insert("step_id".into(), json!(step_id));
            row.insert("metrics".into(), Value::Object(step_metrics));
            set_source(&mut row, source_id, step);
            spans.insert(
                sid,
                Span {
                    parent: Some(id),
                    row,
                },
            );
            Ok(())
        })()
        .with_context(|| format!("step {step_id}"))?;
    }

    let mut row = span_row(id, &name, "task");
    let mut timing = metrics(&data, false)?;
    if let Some(start) = start {
        timing.entry("start").or_insert(json!(start));
    }
    if let Some(end) = end {
        timing.entry("end").or_insert(json!(end));
    }
    row.insert("metrics".into(), Value::Object(timing));
    if let Some(input) = first_user {
        row.insert("input".into(), input);
    }
    if let Some(output) = final_response {
        row.insert("output".into(), json!(output));
    }
    if let Some(tags) = data.remove("tags") {
        row.insert("tags".into(), tags);
    }
    if let Some(session_id) = session_id {
        data.insert("session_id".into(), json!(session_id));
    }
    set_source(&mut row, source_id, data);
    spans.insert(id, Span { parent: None, row });
    Ok(())
}

fn stable_id(key: &impl serde::Serialize) -> Uuid {
    // JSON arrays keep the source identity's components unambiguous.
    let hash = Sha256::digest(serde_json::to_vec(key).expect("serializable identity"));
    uuid::Builder::from_custom_bytes(hash[..16].try_into().expect("16-byte prefix")).into_uuid()
}

fn step_span_id(trajectory_id: Uuid, step_id: u64) -> Uuid {
    stable_id(&(trajectory_id, "step", step_id))
}

fn action_span_id(trajectory_id: Uuid, action_id: &str) -> Uuid {
    stable_id(&(trajectory_id, "action", action_id))
}

fn span_row(id: Uuid, name: &str, kind: &str) -> Fields {
    Fields::from_iter([
        ("id".into(), json!(id)),
        ("span_id".into(), json!(id)),
        (
            "span_attributes".into(),
            json!({"name": name, "type": kind}),
        ),
    ])
}

fn set_source(row: &mut Fields, source_id: &str, mut data: Fields) {
    if let Some(error) = data.get("error").filter(|value| !value.is_null()) {
        row.insert(
            "error".into(),
            error
                .get("message")
                .cloned()
                .unwrap_or_else(|| json!("ATIF error")),
        );
    }
    data.insert("trajectory_id".into(), json!(source_id));
    row.entry("metadata").or_insert_with(|| json!({}))["atif"] = Value::Object(data);
}

fn put_model(row: &mut Fields, model: Option<&Value>) {
    if let Some(name) = model
        .and_then(|model| model.get("name"))
        .and_then(Value::as_str)
    {
        row.insert("metadata".into(), json!({"model": name}));
    }
}

fn visible_text(content: Option<&Value>) -> Option<String> {
    let text = content?
        .as_array()?
        .iter()
        .filter(|part| part["type"] == "text")
        .filter_map(|part| part["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n");
    (!text.trim().is_empty()).then_some(text)
}

fn render_content(content: Option<Value>) -> Option<Value> {
    let content = content.filter(|value| !value.is_null())?;
    if content
        .as_array()
        .is_some_and(|parts| parts.iter().all(|part| part["type"] == "text"))
    {
        return visible_text(Some(&content)).map(Value::String);
    }
    Some(content)
}

fn include_times(metrics: &Fields, start: &mut Option<f64>, end: &mut Option<f64>) {
    if let Some(value) = metrics.get("start").and_then(Value::as_f64) {
        *start = Some(start.map_or(value, |earlier| earlier.min(value)));
    }
    if let Some(value) = metrics.get("end").and_then(Value::as_f64) {
        *end = Some(end.map_or(value, |later| later.max(value)));
    }
}

fn metrics(fields: &Fields, native: bool) -> Result<Fields> {
    let mut metrics = Fields::new();
    for (source, dest) in [("start_time", "start"), ("end_time", "end")] {
        if let Some(value) = optional_id(fields, source)? {
            let time =
                DateTime::parse_from_rfc3339(value).with_context(|| format!("invalid {source}"))?;
            metrics.insert(
                dest.into(),
                json!(time.timestamp() as f64 + f64::from(time.timestamp_subsec_nanos()) / 1e9),
            );
        }
    }
    if let (Some(start), Some(end)) = (metrics.get("start"), metrics.get("end")) {
        ensure!(
            start.as_f64() <= end.as_f64(),
            "end_time precedes start_time"
        );
    }
    // Native usage already includes cache and reasoning counts. Copies and
    // producer rollups remain in ATIF metadata to avoid billing them twice.
    if let Some(usage) = fields
        .get("metrics")
        .and_then(Value::as_object)
        .filter(|_| native)
    {
        for (source, dest) in [
            ("input_tokens", "prompt_tokens"),
            ("output_tokens", "completion_tokens"),
            ("cache_read_tokens", "prompt_cached_tokens"),
            ("cache_write_tokens", "prompt_cache_creation_tokens"),
            ("reasoning_tokens", "completion_reasoning_tokens"),
        ] {
            if let Some(value) = usage.get(source).filter(|value| !value.is_null()) {
                let value = integer(Some(value))
                    .ok_or_else(|| anyhow!("{source} must be a nonnegative integer"))?;
                metrics.insert(dest.into(), json!(value));
            }
        }
        if let (Some(input), Some(output)) = (
            integer(usage.get("input_tokens")),
            integer(usage.get("output_tokens")),
        ) {
            let tokens = input
                .checked_add(output)
                .context("ATIF token count overflow")?;
            metrics.insert("tokens".into(), json!(tokens));
        }
        if let Some(cost) = usage.get("cost_usd").and_then(Value::as_f64) {
            metrics.insert("cost".into(), json!(cost));
        }
        if let Some(ttft) = integer(usage.get("time_to_first_token_ms")) {
            metrics.insert("time_to_first_token".into(), json!(ttft as f64 / 1000.0));
        }
    }
    Ok(metrics)
}

// Walk parent chains iteratively and emit parents before their children.
fn link_spans(mut spans: BTreeMap<Uuid, Span>) -> Result<Vec<Fields>> {
    let mut roots = HashMap::new();
    let mut rows = Vec::with_capacity(spans.len());
    while let Some(mut current) = spans.keys().next().copied() {
        let mut chain = Vec::new();
        let root = loop {
            if let Some(root) = roots.get(&current) {
                break *root;
            }
            let span = spans
                .remove(&current)
                .context("ATIF lineage contains a cycle or an unknown parent action")?;
            let parent = span.parent;
            chain.push((current, span));
            match parent {
                Some(parent) => current = parent,
                None => break current,
            }
        };
        for (id, Span { parent, mut row }) in chain.into_iter().rev() {
            roots.insert(id, root);
            row.insert("root_span_id".into(), json!(root));
            row.insert(
                "span_parents".into(),
                json!(parent.into_iter().collect::<Vec<_>>()),
            );
            rows.push(row);
        }
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEADER: &str =
        r#"{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}"#;

    #[test]
    fn rejects_unsupported_and_inconsistent_documents() {
        let cases = [
            ("".into(), "missing ATIF header"),
            (
                HEADER.replace("trajectories", "events"),
                "consolidate to trajectories",
            ),
            (HEADER.replace("v2.0", "v1.8"), "unsupported ATIF schema"),
            (format!("{HEADER}\n{{"), "ATIF line 2"),
            (
                format!(
                    r#"{HEADER}
{{"type":"trajectory","trajectory_id":"one","trajectory":{{}}}}
{{"type":"step","trajectory_id":"missing","step":{{"step_id":"1","source":"user"}}}}
"#
                ),
                "unknown trajectory",
            ),
            (
                format!(
                    r#"{HEADER}
{{"type":"trajectory","trajectory_id":"one","trajectory":{{"parent_trajectory_id":"two"}}}}
{{"type":"trajectory","trajectory_id":"two","trajectory":{{"parent_trajectory_id":"one"}}}}
"#
                ),
                "lineage contains a cycle",
            ),
        ];
        for (input, expected) in cases {
            let error = Document::read(input.as_bytes())
                .and_then(Document::map)
                .err()
                .unwrap();
            assert!(format!("{error:#}").contains(expected), "{error:#}");
        }
    }

    #[test]
    fn links_branch_by_an_event_recorded_only_on_an_action() {
        let input = format!(
            r#"{HEADER}
{{"type":"trajectory","trajectory_id":"main","trajectory":{{}}}}
{{"type":"trajectory","trajectory_id":"branch","trajectory":{{"parent_trajectory_id":"main","parent_event_id":"action-result"}}}}
{{"type":"step","trajectory_id":"main","step":{{"step_id":1,"source":"user","event_ids":["unreferenced"]}}}}
{{"type":"step","trajectory_id":"main","step":{{"step_id":2,"source":"agent","actions":[{{"action_id":"test-action","event_ids":["action-result"]}}]}}}}
"#
        );
        let plan = Document::read(input.as_bytes()).unwrap().map().unwrap();
        let main_step = plan
            .rows
            .iter()
            .find(|row| {
                row["metadata"]["atif"]["step_id"] == 2
                    && row["metadata"]["atif"].get("action_id").is_none()
            })
            .unwrap();
        let branch = plan
            .rows
            .iter()
            .find(|row| row["metadata"]["atif"]["trajectory_id"] == "branch")
            .unwrap();

        assert_eq!(branch["span_parents"], json!([main_step["span_id"]]));
        assert_eq!(branch["root_span_id"], main_step["root_span_id"]);
    }

    #[test]
    fn bounded_reader_stops_at_the_limit() {
        let input = vec![b' '; MAX_LINE_BYTES + 4];
        let mut line = Vec::new();
        let mut reader = input.as_slice();
        let mut remaining = MAX_DOCUMENT_BYTES;
        let error = read_line(&mut reader, &mut line, &mut remaining).unwrap_err();
        assert!(error.to_string().contains("ATIF line exceeds"));
        assert_eq!(reader.len(), 1);

        let mut remaining = 4;
        let mut reader = &b"ab\ncdef"[..];
        assert_eq!(
            read_line(&mut reader, &mut line, &mut remaining).unwrap(),
            3
        );
        let error = read_line(&mut reader, &mut line, &mut remaining).unwrap_err();
        assert!(error.to_string().contains("ATIF input exceeds"));
        assert_eq!(reader, b"ef");
    }
}

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Context, Result};
use braintrust_sdk_rust::{Logs3BatchUploader, SpanComponents, SpanObjectType};
use dialoguer::console::style;
use serde_json::{json, Map, Value};

use crate::http::ApiClient;
use crate::project_context::ProjectContext;
use crate::projects::api::get_project_by_name;
use crate::ui::is_quiet;
use crate::utils::new_uuid_id;

const LOOP_LOG_ID: &str = "g";
const LOOP_ROOT_SPAN_NAME: &str = "executor_session";
const IS_MERGE_FIELD: &str = "_is_merge";

#[derive(Debug, Clone, PartialEq, Eq)]
enum TraceParentConfig {
    None,
    Explicit(String),
    ExplicitProjectName(String),
}

pub(super) struct TraceParentState {
    config: TraceParentConfig,
    logging_session: Option<LoopLoggingSession>,
}

impl TraceParentState {
    pub(super) fn new(parent: Option<&str>) -> Result<Self> {
        Ok(Self {
            config: resolve_loop_trace_parent_config(parent)?,
            logging_session: None,
        })
    }

    pub(super) async fn parent_for_turn(
        &mut self,
        ctx: &ProjectContext,
        input: &[Value],
    ) -> Result<Option<String>> {
        match &self.config {
            TraceParentConfig::None => Ok(None),
            TraceParentConfig::Explicit(parent) => Ok(Some(parent.clone())),
            TraceParentConfig::ExplicitProjectName(project_name) => {
                let project = get_project_by_name(&ctx.client, project_name)
                    .await
                    .with_context(|| {
                        format!("failed to load trace parent project '{project_name}'")
                    })?
                    .ok_or_else(|| anyhow!("trace parent project '{project_name}' not found"))?;
                // Each turn owns its root so detaching cannot leave an earlier
                // turn's end timestamp on a trace that is still running.
                let session =
                    LoopLoggingSession::start(&ctx.client, ctx, &project.id.to_string(), input)
                        .await?;
                let parent = session.parent().to_owned();
                self.logging_session = Some(session);
                Ok(Some(parent))
            }
        }
    }

    pub(super) async fn update_turn_end(&mut self, client: &ApiClient) {
        if let Some(logging_session) = self.logging_session.take() {
            if let Err(err) = logging_session.update_end_time(client).await {
                warn_loop_logging_failure(&err, "the root trace span end time may be stale");
            }
        }
    }
}

fn resolve_loop_trace_parent_config(
    explicit_trace_parent: Option<&str>,
) -> Result<TraceParentConfig> {
    if let Some(trace_parent) = explicit_trace_parent {
        let trace_parent = trace_parent.trim();
        if trace_parent.is_empty() {
            bail!("--trace-parent must not be empty");
        }
        if let Some(project_name) = parse_loop_trace_parent_project_name(trace_parent)? {
            return Ok(TraceParentConfig::ExplicitProjectName(project_name));
        }
        return Ok(TraceParentConfig::Explicit(trace_parent.to_string()));
    }

    Ok(TraceParentConfig::None)
}

struct LoopLoggingSession {
    id: String,
    project_id: String,
    root_span_id: String,
    span_id: String,
    parent: String,
}

impl LoopLoggingSession {
    async fn start(
        client: &ApiClient,
        ctx: &ProjectContext,
        project_id: &str,
        input: &[Value],
    ) -> Result<Self> {
        let id = new_uuid_id();
        let span_id = new_uuid_id();
        let root_span_id = span_id.clone();
        let parent = loop_logging_parent(project_id, &id, &root_span_id, &span_id)?;
        let mut event = json!({
            "id": id,
            "root_span_id": root_span_id,
            "span_id": span_id,
            "span_parents": [],
            "span_attributes": {
                "name": LOOP_ROOT_SPAN_NAME,
                "type": "task",
            },
            "input": input,
            "metadata": {
                "project_id": ctx.project.id,
                "org_id": ctx.project.org_id,
                "page": "bt_loop",
            },
            "metrics": {
                "start": unix_timestamp_seconds(),
            },
            "project_id": project_id,
            "log_id": LOOP_LOG_ID,
        });
        event[IS_MERGE_FIELD] = Value::Bool(false);
        insert_loop_logging_event(client, event).await.map_err(|err| {
            anyhow!("failed to initialize Loop logging span for trace project '{project_id}': {err}")
        })?;

        Ok(Self {
            id,
            project_id: project_id.to_string(),
            root_span_id,
            span_id,
            parent,
        })
    }

    fn parent(&self) -> &str {
        &self.parent
    }

    async fn update_end_time(&self, client: &ApiClient) -> Result<()> {
        let mut event = json!({
            "id": self.id,
            "root_span_id": self.root_span_id,
            "span_id": self.span_id,
            "span_parents": [],
            "metrics": {
                "end": unix_timestamp_seconds(),
            },
            "project_id": self.project_id,
            "log_id": LOOP_LOG_ID,
        });
        event[IS_MERGE_FIELD] = Value::Bool(true);
        insert_loop_logging_event(client, event)
            .await
            .map_err(|err| {
                anyhow!(
                    "failed to update Loop logging span end time for trace project '{}': {err}",
                    self.project_id
                )
            })
    }
}

fn warn_loop_logging_failure(err: &anyhow::Error, consequence: &str) {
    if is_quiet() {
        return;
    }
    eprintln!("{} {err}; {consequence}.", style("warning:").yellow());
}

fn parse_loop_trace_parent_project_name(parent: &str) -> Result<Option<String>> {
    let parent = parent.trim();
    let Some((kind, value)) = parent.split_once(':') else {
        return Ok(None);
    };
    let kind = kind.trim().to_ascii_lowercase();
    let value = value.trim();
    match kind.as_str() {
        "project_name" => {
            if value.is_empty() {
                bail!("--trace-parent project_name: value must not be empty");
            }
            Ok(Some(value.to_string()))
        }
        _ => Ok(None),
    }
}

fn loop_logging_parent(
    project_id: &str,
    id: &str,
    root_span_id: &str,
    span_id: &str,
) -> Result<String> {
    let mut parent = SpanComponents::new(SpanObjectType::ProjectLogs);
    parent.object_id = Some(project_id.to_string());
    parent.row_id = Some(id.parse().context("invalid Loop row ID")?);
    parent.root_span_id = Some(root_span_id.parse().context("invalid Loop trace ID")?);
    parent.span_id = Some(span_id.parse().context("invalid Loop span ID")?);
    Ok(parent.to_str())
}

async fn insert_loop_logging_event(client: &ApiClient, event: Value) -> Result<()> {
    let Value::Object(row) = event else {
        bail!("Loop logging event must be a JSON object");
    };
    insert_loop_logging_rows(client, &[row]).await
}

async fn insert_loop_logging_rows(client: &ApiClient, rows: &[Map<String, Value>]) -> Result<()> {
    let uploader = Logs3BatchUploader::new(
        client.base_url(),
        client.api_key().to_string(),
        Some(client.org_name().to_string()),
    )?;
    uploader.upload_rows(rows, 100).await?;
    Ok(())
}

fn unix_timestamp_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs_f64())
        .unwrap_or_default()
}

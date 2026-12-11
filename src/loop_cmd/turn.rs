use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use braintrust_sdk_rust::api::backend::HttpError;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::output::quote_arg;
use super::runtime::{Event, EventQuery, Runtime, ThreadRef};

const EVENT_PAGE_SIZE: u32 = 100;
const WATCH_REFRESH: Duration = Duration::from_secs(10);
const RECONNECT_DELAY: Duration = Duration::from_millis(250);
const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(4);

#[derive(Debug, Serialize)]
pub(super) struct Report {
    pub thread_id: Uuid,
    pub turn_id: String,
    pub status: Status,
    pub answer: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub approvals: Vec<Approval>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Status {
    Completed,
    Failed,
    Canceled,
    AwaitingApproval,
    TimedOut,
    Detached,
    Incomplete,
}

impl Status {
    pub(super) fn terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Canceled)
    }
}

#[derive(Debug, Serialize)]
pub(super) struct Approval {
    pub session_id: String,
    pub approval_id: String,
    pub tool_name: Option<String>,
    pub message: Option<String>,
    pub justification: Option<String>,
}

#[derive(Deserialize)]
struct ApprovalPayload {
    approval_id: String,
    tool_name: Option<String>,
    message: Option<String>,
    justification: Option<String>,
}

#[derive(Debug)]
pub(crate) struct TurnFailure {
    pub(super) report: Report,
    pub(super) project: String,
}

impl TurnFailure {
    pub(crate) fn json(&self) -> Option<Value> {
        serde_json::to_value(&self.report).ok()
    }
}

impl fmt::Display for TurnFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let report = &self.report;
        write!(
            f,
            "Loop turn {} in thread {}",
            report.turn_id, report.thread_id
        )?;
        if let Some(error) = &report.error {
            write!(f, " {error}")?;
        }
        let project = quote_arg(&self.project);
        for approval in &report.approvals {
            writeln!(f)?;
            if let Some(tool) = &approval.tool_name {
                write!(f, "Tool {}. ", super::output::terminal_text(tool))?;
            }
            if let Some(reason) = approval
                .justification
                .as_ref()
                .or(approval.message.as_ref())
            {
                writeln!(f, "{}", super::output::terminal_text(reason))?;
            }
            write!(
                f,
                "Review the action in Loop, then use: bt loop approve {} {} approve --project {project} --session {} --approval {} (use deny to reject)",
                report.thread_id,
                quote_arg(&report.turn_id),
                quote_arg(&approval.session_id),
                quote_arg(&approval.approval_id),
            )?;
        }
        if !report.status.terminal() {
            write!(
                f,
                "\nResume with: bt loop wait {} {} --project {project}",
                report.thread_id,
                quote_arg(&report.turn_id)
            )?;
        }
        Ok(())
    }
}

impl std::error::Error for TurnFailure {}

#[derive(Default)]
struct Progress {
    cursor: Option<String>,
    answer: Option<String>,
    error: Option<String>,
    approvals: BTreeMap<String, Approval>,
    canceled: bool,
    ended: bool,
}

impl Progress {
    fn observe(&mut self, event: Event) -> Result<()> {
        match event.kind() {
            "messages" => {
                if let Some(last) = messages(&event)
                    .filter(|message| message.role == "assistant")
                    .last()
                {
                    self.answer = Some(last.text);
                }
            }
            "error" => {
                self.error = Some(super::output::terminal_text(
                    event
                        .data
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("Loop runtime reported an error"),
                ));
            }
            "turn_ended" => self.ended = true,
            "custom" => match event.custom_kind() {
                Some("agent_runtime.turn_canceled") => self.canceled = true,
                Some("agent_runtime.approval_requested") => {
                    let payload: ApprovalPayload =
                        serde_json::from_value(event.data["payload"].clone())
                            .context("invalid Loop approval request")?;
                    let session_id = event
                        .session_id
                        .context("Loop approval request is missing its session ID")?;
                    self.approvals.insert(
                        payload.approval_id.clone(),
                        Approval {
                            session_id,
                            approval_id: payload.approval_id,
                            tool_name: payload.tool_name,
                            message: payload.message,
                            justification: payload.justification,
                        },
                    );
                }
                Some("agent_runtime.approval_response") => {
                    if let Some(id) = event
                        .data
                        .pointer("/payload/approval_id")
                        .and_then(Value::as_str)
                    {
                        self.approvals.remove(id);
                    }
                }
                _ => {}
            },
            _ => {}
        }
        self.cursor = Some(event.id);
        Ok(())
    }

    fn outcome(&self) -> Option<Status> {
        if self.ended {
            Some(if self.canceled {
                Status::Canceled
            } else if self.error.is_some() {
                Status::Failed
            } else {
                Status::Completed
            })
        } else if !self.approvals.is_empty() {
            Some(Status::AwaitingApproval)
        } else {
            None
        }
    }
}

pub(super) async fn wait(
    runtime: &Runtime,
    thread: &ThreadRef,
    turn_id: &str,
    timeout: Duration,
    mut notify: impl FnMut(&Event),
) -> Report {
    let mut progress = Progress::default();
    let mut interrupt = std::pin::pin!(tokio::signal::ctrl_c());
    let (status, error) = tokio::select! {
        biased;
        result = &mut interrupt => match result {
            Ok(()) => (Status::Detached, Some("was detached locally. Loop can continue running.".into())),
            Err(error) => (Status::Incomplete, Some(format!("could not listen for interruption: {error}"))),
        },
        result = tokio::time::timeout(timeout, follow(runtime, thread, turn_id, &mut progress, &mut notify)) => match result {
            Ok(Ok(Status::Canceled)) => (Status::Canceled, Some("was canceled.".into())),
            Ok(Ok(Status::Failed)) => (Status::Failed, progress.error.take().map(|message| format!("failed: {message}"))),
            Ok(Ok(Status::AwaitingApproval)) => (Status::AwaitingApproval, Some("is waiting for approval.".into())),
            Ok(Ok(status)) => (status, None),
            Ok(Err(error)) => (Status::Incomplete, Some(format!("could not be followed: {error:#}"))),
            Err(_) => (Status::TimedOut, Some("did not finish before the wait timed out.".into())),
        },
    };
    Report {
        thread_id: thread.id,
        turn_id: turn_id.to_owned(),
        status,
        answer: progress.answer.unwrap_or_default(),
        error,
        approvals: if status == Status::AwaitingApproval {
            progress.approvals.into_values().collect()
        } else {
            Vec::new()
        },
    }
}

async fn follow(
    runtime: &Runtime,
    thread: &ThreadRef,
    turn_id: &str,
    progress: &mut Progress,
    notify: &mut impl FnMut(&Event),
) -> Result<Status> {
    let mut delay = RECONNECT_DELAY;
    loop {
        let previous_cursor = progress.cursor.clone();
        match catch_up(runtime, thread, turn_id, progress, notify).await {
            Ok(()) => {
                if let Some(status) = progress.outcome() {
                    return Ok(status);
                }
            }
            Err(error) if retryable(&error) => {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(MAX_RECONNECT_DELAY);
                continue;
            }
            Err(error) => return Err(error),
        }

        if progress.cursor != previous_cursor {
            delay = RECONNECT_DELAY;
        }
        let watch = runtime.watch(thread, turn_id, progress.cursor.as_deref(), notify);
        if let Ok(Err(error)) = tokio::time::timeout(WATCH_REFRESH, watch).await {
            if !retryable(&error) {
                // The final event can become durable while the watch is closing.
                catch_up(runtime, thread, turn_id, progress, notify).await?;
                return progress.outcome().ok_or(error);
            }
        }
        tokio::time::sleep(delay).await;
        delay = (delay * 2).min(MAX_RECONNECT_DELAY);
    }
}

async fn catch_up(
    runtime: &Runtime,
    thread: &ThreadRef,
    turn_id: &str,
    progress: &mut Progress,
    notify: &mut impl FnMut(&Event),
) -> Result<()> {
    loop {
        let page = runtime
            .events(
                thread,
                EventQuery {
                    turn_id: Some(turn_id),
                    cursor: progress.cursor.as_deref(),
                    limit: EVENT_PAGE_SIZE,
                    latest_first: false,
                },
            )
            .await?;
        if page.events.is_empty() {
            return Ok(());
        }
        let full = page.events.len() >= EVENT_PAGE_SIZE as usize;
        for event in page.events {
            if event.turn_id.as_deref() != Some(turn_id) {
                bail!("Loop returned an event outside the requested turn");
            }
            if progress.cursor.as_deref() != Some(&event.id) {
                notify(&event);
                progress.observe(event)?;
            }
        }
        if !full || progress.ended {
            return Ok(());
        }
        if let Some(cursor) = page.cursor {
            progress.cursor = Some(cursor);
        }
    }
}

fn retryable(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<HttpError>()
            .is_some_and(|error| matches!(error.status.as_u16(), 408 | 429 | 500 | 502 | 503 | 504))
            || cause
                .downcast_ref::<reqwest::Error>()
                .is_some_and(|error| error.is_timeout() || error.is_connect() || error.is_body())
    })
}

#[derive(Serialize)]
pub(super) struct Message {
    pub role: String,
    pub text: String,
}

pub(super) fn messages(event: &Event) -> impl Iterator<Item = Message> + '_ {
    event
        .data
        .get("messages")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|message| {
            let role = message.get("role")?.as_str()?;
            if !matches!(role, "user" | "assistant") {
                return None;
            }
            let text = match message.get("content")? {
                Value::String(text) => text.clone(),
                Value::Array(parts) => parts
                    .iter()
                    .filter_map(|part| part.get("text").and_then(Value::as_str))
                    .collect::<String>(),
                _ => return None,
            };
            (!text.trim().is_empty()).then(|| Message {
                role: role.into(),
                text,
            })
        })
}

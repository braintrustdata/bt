use std::collections::HashSet;
use std::fmt;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use braintrust_sdk_rust::api::backend::HttpError;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::runtime::{Event, EventPage, EventQuery, Runtime, ThreadRef};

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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Status {
    Completed,
    Failed,
    Canceled,
    TimedOut,
    Detached,
    Incomplete,
    ApprovalRequired,
}

impl Status {
    pub(super) fn terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Canceled)
    }
}

#[derive(Debug)]
pub(super) struct Approval {
    pub session_id: String,
    pub approval_id: String,
    pub tool_name: Option<String>,
    pub message: Option<String>,
    pub justification: Option<String>,
    pub request: Value,
}

#[derive(Deserialize)]
struct ApprovalPayload {
    approval_id: String,
    tool_name: Option<String>,
    message: Option<String>,
    justification: Option<String>,
    #[serde(default)]
    request: Value,
}

impl Approval {
    pub(super) fn from_event(event: &Event) -> Result<Self> {
        let payload: ApprovalPayload = serde_json::from_value(event.data["payload"].clone())
            .context("invalid Loop approval request")?;
        Ok(Self {
            session_id: event
                .session_id
                .clone()
                .context("Loop approval is missing its session ID")?,
            approval_id: payload.approval_id,
            tool_name: payload.tool_name,
            message: payload.message,
            justification: payload.justification,
            request: payload.request,
        })
    }
}

#[derive(Debug)]
pub(crate) struct TurnFailure {
    pub(super) report: Report,
    pub(super) dashboard: String,
}

impl TurnFailure {
    pub(crate) fn json(&self) -> Option<Value> {
        let mut value = serde_json::to_value(&self.report).ok()?;
        value["dashboard_url"] = Value::String(self.dashboard.clone());
        Some(value)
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
        if !report.status.terminal() {
            write!(f, "\nOpen the thread in Loop: {}", self.dashboard)?;
        }
        Ok(())
    }
}

impl std::error::Error for TurnFailure {}

#[derive(Default)]
pub(super) struct Progress {
    cursor: Option<String>,
    event_ids: HashSet<String>,
    cursors: HashSet<String>,
    approvals: HashSet<String>,
    answer: Option<String>,
    error: Option<String>,
    canceled: bool,
    ended: bool,
}

impl Progress {
    fn observe(&mut self, event: Event) {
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
            "custom" if event.custom_kind() == Some("agent_runtime.turn_canceled") => {
                self.canceled = true;
            }
            _ => {}
        }
        if let Some(id) = event.data["payload"]["approval_id"].as_str() {
            match event.custom_kind() {
                Some("agent_runtime.approval_requested") => {
                    self.approvals.insert(id.to_owned());
                }
                Some("agent_runtime.approval_response") => {
                    self.approvals.remove(id);
                }
                _ => {}
            }
        }
        self.event_ids.insert(event.id);
    }

    pub(super) fn outcome(&self) -> Option<Status> {
        if self.ended {
            Some(if self.canceled {
                Status::Canceled
            } else if self.error.is_some() {
                Status::Failed
            } else {
                Status::Completed
            })
        } else {
            None
        }
    }
}

/// Find an open turn even when unrelated events fill the transcript snapshot.
pub(super) async fn open_turn(
    runtime: &Runtime,
    thread: &ThreadRef,
    snapshot: &EventPage,
) -> Result<Option<String>> {
    let mut older = None;
    let mut cursors = HashSet::new();
    let mut ended = HashSet::new();
    loop {
        let page = older.as_ref().unwrap_or(snapshot);
        for event in &page.events {
            let Some(id) = event.turn_id.as_deref() else {
                continue;
            };
            if event.kind() == "turn_ended" {
                ended.insert(id.to_owned());
            } else if !ended.contains(id) {
                return Ok(Some(id.to_owned()));
            } else if event.kind() == "turn_started" {
                // The hosted queue runs one turn per thread at a time. A
                // queued cancellation may have an end without a start.
                return Ok(None);
            }
        }
        let Some(cursor) = &page.cursor else {
            return Ok(None);
        };
        anyhow::ensure!(
            cursors.insert(cursor.clone()),
            "Loop history cursor repeated"
        );
        older = Some(
            runtime
                .events(
                    thread,
                    EventQuery {
                        turn_id: None,
                        cursor: Some(cursor),
                        limit: EVENT_PAGE_SIZE,
                        latest_first: true,
                    },
                )
                .await?,
        );
    }
}

/// Restore the active turn, reading older events if the transcript page starts mid-turn.
pub(super) async fn restore(
    runtime: &Runtime,
    thread: &ThreadRef,
    turn_id: &str,
    history: &[Event],
) -> Result<(Progress, Vec<Event>)> {
    let mut progress = Progress::default();
    let mut events = Vec::new();
    if history
        .iter()
        .any(|event| event.kind() == "turn_started" && event.turn_id.as_deref() == Some(turn_id))
    {
        for event in history
            .iter()
            .rev()
            .filter(|event| event.turn_id.as_deref() == Some(turn_id))
        {
            progress.cursor = Some(event.id.clone());
            progress.observe(event.clone());
            events.push(event.clone());
        }
    } else {
        catch_up(runtime, thread, turn_id, &mut progress, &mut |event| {
            events.push(event.clone());
        })
        .await?;
    }
    Ok((progress, events))
}

pub(super) async fn wait(
    runtime: &Runtime,
    thread: &ThreadRef,
    turn_id: &str,
    timeout: Option<Duration>,
    stop_on_approval: bool,
    progress: &mut Progress,
    mut notify: impl FnMut(&Event),
) -> Report {
    let mut interrupt = std::pin::pin!(tokio::signal::ctrl_c());
    let deadline = async {
        match timeout {
            Some(timeout) => tokio::time::sleep(timeout).await,
            None => std::future::pending().await,
        }
    };
    let (status, error) = tokio::select! {
        biased;
        result = &mut interrupt => match result {
            Ok(()) => (Status::Detached, Some("was detached locally. Loop can continue running.".into())),
            Err(error) => (Status::Incomplete, Some(format!("could not listen for interruption: {error}"))),
        },
        result = follow(runtime, thread, turn_id, stop_on_approval, progress, &mut notify) => match result {
            Ok(Status::Canceled) => (Status::Canceled, Some("was canceled.".into())),
            Ok(Status::ApprovalRequired) => (Status::ApprovalRequired, Some("requires human approval.".into())),
            Ok(Status::Failed) => (Status::Failed, progress.error.take().map(|message| format!("failed: {message}"))),
            Ok(status) => (status, None),
            Err(error) => (Status::Incomplete, Some(format!("could not be followed: {error:#}"))),
        },
        () = deadline => (Status::TimedOut, Some("did not finish before the wait timed out.".into())),

    };
    Report {
        thread_id: thread.id,
        turn_id: turn_id.to_owned(),
        status,
        answer: progress.answer.clone().unwrap_or_default(),
        error,
    }
}

async fn follow(
    runtime: &Runtime,
    thread: &ThreadRef,
    turn_id: &str,
    stop_on_approval: bool,
    progress: &mut Progress,
    notify: &mut impl FnMut(&Event),
) -> Result<Status> {
    let mut delay = RECONNECT_DELAY;
    let mut polling = false;
    loop {
        let previous_cursor = progress.cursor.clone();
        match catch_up(runtime, thread, turn_id, progress, notify).await {
            Ok(()) => {
                if let Some(status) = progress.outcome() {
                    return Ok(status);
                }
                if stop_on_approval && !progress.approvals.is_empty() {
                    return Ok(Status::ApprovalRequired);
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
        if !polling {
            let watch = runtime.watch(thread, turn_id, progress.cursor.as_deref());
            if let Ok(Err(error)) = tokio::time::timeout(WATCH_REFRESH, watch).await {
                if authorization_error(&error) {
                    return Err(error);
                }
                // Watch is only a wake-up signal. A broken stream must not
                // hide a durable result that has yet to appear.
                polling = !retryable(&error);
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
        if page.events.is_empty() && page.cursor.is_none() {
            return Ok(());
        }
        let next = page
            .cursor
            .as_deref()
            .or_else(|| page.events.last().map(|event| event.id.as_str()));
        if next.is_some_and(|cursor| {
            progress.cursor.as_deref() == Some(cursor) || progress.cursors.contains(cursor)
        }) {
            bail!("Loop event pagination cursor did not advance");
        }
        let mut ids = HashSet::new();
        for event in &page.events {
            if event.turn_id.as_deref() != Some(turn_id) {
                bail!("Loop returned an event outside the requested turn");
            }
            if progress.event_ids.contains(&event.id) || !ids.insert(&event.id) {
                bail!("Loop event pagination replayed an event");
            }
        }
        let next = next.map(str::to_owned);
        if let Some(cursor) = &next {
            progress.cursors.insert(cursor.clone());
        }
        progress.cursor = next;
        for event in page.events {
            notify(&event);
            progress.observe(event);
        }
        if page.cursor.is_none() || progress.ended {
            return Ok(());
        }
    }
}

pub(super) fn http_status(error: &anyhow::Error) -> Option<u16> {
    error.chain().find_map(|cause| {
        cause
            .downcast_ref::<HttpError>()
            .map(|error| error.status.as_u16())
    })
}

fn authorization_error(error: &anyhow::Error) -> bool {
    matches!(http_status(error), Some(401 | 403))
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

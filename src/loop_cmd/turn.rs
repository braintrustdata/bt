use std::collections::HashSet;
use std::time::Duration;

use anyhow::{bail, Result};
use braintrust_sdk_rust::api::backend::HttpError;
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use super::events::{self, ApprovalEvent};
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
                if let Some(last) = events::messages(&event)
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
        match events::approval_event(&event) {
            Some(ApprovalEvent::Requested(Some(id))) => {
                self.approvals.insert(id.to_owned());
            }
            Some(ApprovalEvent::Responded(Some(id))) => {
                self.approvals.remove(id);
            }
            _ => {}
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

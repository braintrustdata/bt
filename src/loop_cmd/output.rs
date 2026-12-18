use std::fmt::{self, Write as _};

use anyhow::Result;
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use crate::ui::{header, is_quiet, print_with_pager, styled_table};

use super::events::Message;
use super::runtime::ThreadPage;
use super::turn::{Report, Status};

pub(super) fn json(value: &impl Serialize) -> Result<()> {
    println!("{}", serde_json::to_string(value)?);
    Ok(())
}

pub(super) fn models(discovery: &super::models::ModelDiscovery, structured: bool) -> Result<()> {
    if structured {
        return json(discovery);
    }
    if discovery.choices.is_empty() {
        return print_with_pager("No compatible Loop models found.\n").map_err(Into::into);
    }
    let mut table = styled_table();
    table.set_header(vec![header("Model"), header("Endpoint"), header("Default")]);
    for choice in &discovery.choices {
        table.add_row([
            terminal_text(&choice.model),
            choice
                .endpoint
                .as_deref()
                .map_or_else(|| "Built-in".into(), terminal_text),
            if discovery.default.as_ref() == Some(choice) {
                "Yes".into()
            } else {
                String::new()
            },
        ]);
    }
    print_with_pager(&format!("{table}\n")).map_err(Into::into)
}

pub(super) fn list(page: &ThreadPage, project: &str, structured: bool) -> Result<()> {
    if structured {
        return json(page);
    }
    if page.threads.is_empty() {
        return print_with_pager("No Loop threads found.\n").map_err(Into::into);
    }
    let mut table = styled_table();
    table.set_header(vec![header("Name"), header("Thread ID"), header("Slug")]);
    for thread in &page.threads {
        table.add_row(vec![
            terminal_text(&thread.name),
            thread.id.to_string(),
            terminal_text(&thread.slug),
        ]);
    }
    let mut output = format!("{table}\n");
    if let Some(cursor) = &page.next_cursor {
        writeln!(
            output,
            "Next page: bt loop list --project {} --cursor {}",
            quote_arg(project),
            quote_arg(cursor)
        )?;
    }
    print_with_pager(&output).map_err(Into::into)
}

#[derive(Serialize)]
pub(super) struct History {
    pub thread_id: Uuid,
    pub messages: Vec<Message>,
    pub next_cursor: Option<String>,
}

pub(super) fn history(history: &History, project: &str, structured: bool) -> Result<()> {
    if structured {
        return json(history);
    }
    let mut output = String::new();
    for message in &history.messages {
        let role = if message.role == "user" {
            "You"
        } else {
            "Loop"
        };
        writeln!(output, "{role}: {}", terminal_text(&message.text))?;
    }
    if let Some(cursor) = &history.next_cursor {
        writeln!(
            output,
            "Older history: bt loop view {} --project {} --cursor {}",
            history.thread_id,
            quote_arg(project),
            quote_arg(cursor)
        )?;
    }
    print_with_pager(&output).map_err(Into::into)
}

pub(super) fn accepted(
    thread: Uuid,
    turn: &str,
    dashboard: &str,
    structured: bool,
    print_json: bool,
) {
    if print_json {
        eprintln!(
            "{}",
            serde_json::json!({
                "event": "accepted", "thread_id": thread, "turn_id": turn, "dashboard_url": dashboard,
            })
        );
    } else if !structured && !is_quiet() {
        eprintln!("Loop turn {} in thread {thread}", terminal_text(turn));
    }
}

pub(super) fn result(report: Report, dashboard: String, structured: bool) -> Result<()> {
    if report.status != Status::Completed {
        return Err(TurnFailure { report, dashboard }.into());
    }
    if structured {
        return json(&report);
    }
    if !report.answer.is_empty() {
        println!("{}", terminal_text(&report.answer));
    }
    Ok(())
}

pub(super) fn terminal_text(value: &str) -> String {
    let bytes = strip_ansi_escapes::strip(value);
    String::from_utf8_lossy(&bytes)
        .chars()
        .filter(|ch| !ch.is_control() || matches!(ch, '\n' | '\t'))
        .collect()
}

pub(super) fn quote_arg(value: &str) -> String {
    format!("'{}'", terminal_text(value).replace('\'', "'\\''"))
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

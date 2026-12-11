use std::fmt::Write as _;
use std::io::{self, Write as _};

use anyhow::Result;
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use crate::ui::{header, is_quiet, print_with_pager, styled_table};

use super::runtime::{Event, ThreadPage};
use super::turn::{Message, Report, Status, TurnFailure};

pub(super) fn json(value: &impl Serialize) -> Result<()> {
    println!("{}", serde_json::to_string(value)?);
    Ok(())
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

pub(super) fn history(
    history: &History,
    project: &str,
    structured: bool,
    interactive: bool,
) -> Result<()> {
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
    if interactive {
        print!("{output}");
        Ok(())
    } else {
        print_with_pager(&output).map_err(Into::into)
    }
}

pub(super) fn accepted(thread: Uuid, turn: &str, structured: bool) {
    if !structured && !is_quiet() {
        eprintln!("Loop turn {} in thread {thread}", terminal_text(turn));
    }
}

pub(super) fn result(
    report: Report,
    project: &str,
    structured: bool,
    interactive: bool,
) -> Result<()> {
    if report.status != Status::Completed {
        return Err(TurnFailure {
            report,
            project: project.into(),
        }
        .into());
    }
    if structured {
        return json(&report);
    }
    if !interactive && !report.answer.is_empty() {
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

#[derive(Default)]
pub(super) struct Transcript {
    streamed: String,
}

impl Transcript {
    pub(super) fn event(&mut self, event: &Event) {
        match event.kind() {
            "lingua_stream_chunk" => {
                let chunk = event
                    .data
                    .pointer("/chunk/choices/0/delta/content")
                    .and_then(Value::as_str);
                if let Some(chunk) = chunk.filter(|text| !text.is_empty()) {
                    let text = terminal_text(chunk);
                    if self.streamed.is_empty() {
                        print!("Loop: ");
                    }
                    print!("{text}");
                    self.streamed.push_str(&text);
                    // The result still comes from the durable event log if a terminal closes.
                    let _ = io::stdout().flush();
                }
            }
            "messages" => {
                for message in
                    super::turn::messages(event).filter(|message| message.role == "assistant")
                {
                    let text = terminal_text(&message.text);
                    if !self.streamed.is_empty() {
                        if let Some(remainder) = text.strip_prefix(&self.streamed) {
                            println!("{remainder}");
                            self.streamed.clear();
                            continue;
                        }
                        self.finish();
                    }
                    println!("Loop: {text}");
                }
            }
            _ => {}
        }
    }

    pub(super) fn finish(&mut self) {
        if !self.streamed.is_empty() {
            self.streamed.clear();
            println!();
        }
    }
}

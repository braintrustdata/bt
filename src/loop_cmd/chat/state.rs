use std::collections::{BTreeMap, HashMap};

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use ratatui::{
    layout::{Position, Rect},
    style::Color,
};
use uuid::Uuid;

use crate::loop_cmd::events::{self, Approval, ApprovalEvent};
use crate::loop_cmd::models::ModelChoice;
use crate::loop_cmd::output::terminal_text;
use crate::loop_cmd::runtime::{Event, ThreadRef};
use crate::loop_cmd::turn;
use crate::loop_cmd::Harness;

use super::tool::{ToolCall, ToolState};
use super::{editor, markdown, render, transcript};

pub(super) enum Role {
    User,
    Loop(markdown::Block),
    Tool(ToolCall),
    Notice,
}

pub(super) struct Entry {
    pub(super) role: Role,
    pub(super) title: String,
    pub(super) text: String,
}

impl Entry {
    pub(super) fn user(text: String) -> Self {
        Self {
            role: Role::User,
            title: "You".into(),
            text,
        }
    }

    pub(super) fn reply(text: &str) -> impl Iterator<Item = Self> {
        markdown::blocks(text, render::tone(Color::LightCyan))
            .into_iter()
            .enumerate()
            .map(|(index, block)| Self {
                role: Role::Loop(block),
                title: if index == 0 {
                    "Loop".into()
                } else {
                    String::new()
                },
                text: String::new(),
            })
    }
}

pub(super) struct Chat {
    pub(super) project: String,
    pub(super) model_choices: Vec<ModelChoice>,
    pub(super) default_model: Option<ModelChoice>,
    pub(super) thread: Option<Uuid>,
    pub(super) turn: Option<String>,
    pub(super) submitting: bool,
    pub(super) resume: Option<(ThreadRef, String, turn::Progress, bool)>,
    pub(super) unsupported_harness: Option<String>,
    pub(super) entries: Vec<Entry>,
    tools: HashMap<String, usize>,
    pub(super) presented: Option<usize>,
    pub(super) pending: BTreeMap<String, Approval>,
    pub(super) review: Option<String>,
    pub(super) review_rendered: bool,
    pub(super) editor: editor::Editor,
    pub(super) status: Option<&'static str>,
    pub(super) busy: bool,
    pub(super) transcript: transcript::Transcript,
    pub(super) completion_area: Option<Rect>,
    pub(super) review_scroll: usize,
}

pub(super) enum ReviewAction {
    None,
    Decide { approval_id: String, approved: bool },
}

impl Chat {
    pub(super) fn refresh_model_suggestions(&mut self, harness: Option<Harness>) {
        self.editor.set_models(
            self.model_choices
                .iter()
                .filter(|_| harness != Some(Harness::Pi))
                .map(|choice| choice.model.clone()),
        );
    }

    pub(super) fn new(project: String) -> Self {
        Self {
            project,
            model_choices: Vec::new(),
            default_model: None,
            thread: None,
            turn: None,
            submitting: false,
            resume: None,
            unsupported_harness: None,
            entries: Vec::new(),
            tools: HashMap::new(),
            presented: None,
            pending: BTreeMap::new(),
            review: None,
            review_rendered: false,
            editor: editor::Editor::default(),
            status: None,
            busy: false,
            transcript: transcript::Transcript::default(),
            completion_area: None,
            review_scroll: 0,
        }
    }

    pub(super) fn add(&mut self, entry: Entry) {
        self.entries.push(entry);
    }

    pub(super) fn present_next_block(&mut self) -> bool {
        let Some(presented) = self.presented.as_mut() else {
            return false;
        };
        let previous = *presented;
        // Publish at most one complete Markdown block per frame, in transcript order.
        while let Some(entry) = self.entries.get(*presented) {
            *presented += 1;
            if matches!(entry.role, Role::Loop(_)) {
                break;
            }
        }
        *presented != previous
    }

    pub(super) fn record_user_message(&mut self, message: &str) {
        self.editor.commit(message);
        self.transcript.follow();
        self.add(Entry::user(message.to_owned()));
    }

    pub(super) fn notice(&mut self, title: &str, text: &str) {
        self.add(Entry {
            role: Role::Notice,
            title: title.into(),
            text: terminal_text(text),
        });
    }

    pub(super) fn restore_history(
        &mut self,
        history: &[Event],
        turn_id: &str,
        turn_events: &[Event],
        active: bool,
    ) {
        if active {
            self.turn = Some(turn_id.to_owned());
        }
        // Keep the snapshot's history boundary when it already shows the
        // selected turn. Otherwise restore all the events fetched for it.
        let after_snapshot = history
            .iter()
            .filter(|event| event.turn_id.as_deref() == Some(turn_id))
            .find_map(|snapshot| turn_events.iter().position(|event| event.id == snapshot.id))
            .map_or(0, |index| index + 1);
        let mut recovered = turn_events[after_snapshot..].iter().peekable();
        // The runtime uses event IDs as chronological cursors.
        for event in history.iter().rev() {
            while let Some(earlier) = recovered.next_if(|earlier| earlier.id < event.id) {
                self.show_event(earlier, false);
            }
            self.show_event(event, false);
        }
        for event in recovered {
            self.show_event(event, false);
        }
        if active {
            for event in turn_events {
                self.track_approval(event, false);
            }
        }
    }

    pub(super) fn show_event(&mut self, event: &Event, live: bool) {
        self.apply_event(event, live, !live);
    }

    pub(super) fn apply_event(&mut self, event: &Event, live: bool, show_users: bool) {
        match event.kind() {
            "messages" => {
                for message in events::messages(event) {
                    let text = terminal_text(&message.text);
                    if message.role == "assistant" {
                        // Transient deltas may start partway through a reply.
                        self.entries.extend(Entry::reply(&text));
                    } else if show_users {
                        self.editor.add_history(&text);
                        self.add(Entry::user(text));
                    }
                }
            }
            "tool_requested" => {
                let request = event.data["request"].clone();
                let name = request
                    .get("function_name")
                    .and_then(|value| value.as_str())
                    .unwrap_or("Unnamed call");
                let id = event
                    .data
                    .get("tool_call_id")
                    .and_then(|value| value.as_str());
                if let Some(id) = id {
                    self.tools.insert(id.into(), self.entries.len());
                }
                self.add(Entry {
                    title: terminal_text(name),
                    role: Role::Tool(ToolCall {
                        request,
                        state: if id.is_some()
                            && (live
                                || self
                                    .turn
                                    .as_ref()
                                    .is_some_and(|turn| event.turn_id.as_ref() == Some(turn)))
                        {
                            ToolState::Running
                        } else {
                            ToolState::Unreported
                        },
                        expanded: false,
                    }),
                    text: String::new(),
                });
            }
            "tool_result" => {
                if let Some(index) = event
                    .data
                    .get("tool_call_id")
                    .and_then(|value| value.as_str())
                    .and_then(|id| self.tools.remove(id))
                {
                    if let Role::Tool(tool) = &mut self.entries[index].role {
                        tool.state = ToolState::Finished(event.data["result"].clone());
                        self.transcript.invalidate(index);
                    }
                }
            }
            "custom" if live => self.track_approval(event, true),
            _ => {}
        }
    }

    fn track_approval(&mut self, event: &Event, announce: bool) {
        match events::approval_event(event) {
            Some(ApprovalEvent::Requested(_)) => match Approval::from_event(event) {
                Ok(approval) => {
                    if announce {
                        self.notice(
                            "Approval required",
                            approval
                                .tool_name
                                .as_deref()
                                .unwrap_or("Review the action before Loop can continue."),
                        );
                    }
                    self.pending.insert(approval.approval_id.clone(), approval);
                }
                Err(error) => self.notice("Approval", &format!("{error:#}")),
            },
            Some(ApprovalEvent::Responded(Some(id))) => {
                self.pending.remove(id);
                if self.review.as_deref() == Some(id) {
                    self.review = None;
                }
            }
            _ => {}
        }
    }

    pub(super) fn stop_tool_spinners(&mut self) {
        for &index in self.tools.values() {
            if let Role::Tool(tool) = &mut self.entries[index].role {
                if matches!(tool.state, ToolState::Running) {
                    tool.state = ToolState::Unreported;
                    self.transcript.invalidate(index);
                }
            }
        }
    }

    pub(super) fn mouse(&mut self, mouse: MouseEvent) {
        if let Some(area) = self
            .completion_area
            .filter(|area| area.contains(Position::new(mouse.column, mouse.row)))
        {
            match mouse.kind {
                MouseEventKind::ScrollUp | MouseEventKind::ScrollDown => {
                    self.editor.scroll_completions(
                        mouse.kind == MouseEventKind::ScrollUp,
                        usize::from(area.height),
                    )
                }
                _ => {}
            }
            return;
        }
        let up = match mouse.kind {
            MouseEventKind::ScrollUp => true,
            MouseEventKind::ScrollDown => false,
            MouseEventKind::Down(MouseButton::Left) if self.review.is_none() => {
                if let Some(url) = self.transcript.link_at(mouse.column, mouse.row) {
                    if let Err(error) = open::that_detached(url) {
                        self.notice("Link", &format!("Could not open the link: {error}"));
                    }
                } else if let Some(index) = self.transcript.header_at(mouse.column, mouse.row) {
                    if let Role::Tool(tool) = &mut self.entries[index].role {
                        tool.expanded = !tool.expanded;
                        if tool.expanded {
                            self.transcript.reserve_detail_space(mouse.row);
                        }
                        self.transcript.invalidate(index);
                    }
                }
                return;
            }
            _ => return,
        };
        if self.review.is_some() {
            self.review_scroll = if up {
                self.review_scroll.saturating_sub(3)
            } else {
                self.review_scroll.saturating_add(3)
            };
        } else if self.transcript.contains(mouse.column, mouse.row) {
            self.transcript.scroll(up, 3);
        }
    }

    pub(super) fn navigation(&mut self, key: KeyEvent) -> bool {
        if self.review.is_some() {
            match key.code {
                KeyCode::Up | KeyCode::PageUp => {
                    self.review_scroll = self.review_scroll.saturating_sub(5)
                }
                KeyCode::Down | KeyCode::PageDown => {
                    self.review_scroll = self.review_scroll.saturating_add(5)
                }
                _ => return false,
            }
        } else {
            match key.code {
                KeyCode::PageUp => self.transcript.scroll(true, self.transcript.page_size()),
                KeyCode::PageDown => self.transcript.scroll(false, self.transcript.page_size()),
                KeyCode::End if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    self.transcript.follow()
                }
                _ => return false,
            }
        }
        true
    }

    pub(super) fn review_key(&mut self, key: KeyEvent) -> ReviewAction {
        if let Some(id) = &self.review {
            match (key.code, key.modifiers) {
                (KeyCode::Esc, _) => {
                    self.review = None;
                    self.review_rendered = false;
                }
                (KeyCode::Char(decision @ ('y' | 'n')), KeyModifiers::NONE)
                    if self.review_rendered =>
                {
                    let action = ReviewAction::Decide {
                        approval_id: id.clone(),
                        approved: decision == 'y',
                    };
                    self.review = None;
                    self.review_rendered = false;
                    return action;
                }
                _ => {}
            }
        } else if key.code == KeyCode::Char('r') && key.modifiers == KeyModifiers::CONTROL {
            self.review = self.pending.keys().next().cloned();
            self.review_rendered = false;
            self.review_scroll = 0;
        }
        ReviewAction::None
    }
}

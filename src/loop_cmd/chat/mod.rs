mod editor;
mod markdown;
mod render;
mod transcript;

use std::collections::{BTreeMap, HashMap};
use std::io::{self, Stdout};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::ValueEnum;
#[cfg(unix)]
use crossterm::event::{
    KeyboardEnhancementFlags, PopKeyboardEnhancementFlags, PushKeyboardEnhancementFlags,
};
use crossterm::{
    cursor::Show,
    event::{
        self, DisableBracketedPaste, DisableMouseCapture, EnableBracketedPaste, EnableMouseCapture,
        Event as TerminalEvent, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseEvent,
        MouseEventKind,
    },
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use ratatui::{backend::CrosstermBackend, Terminal};
use tokio::sync::mpsc;
use uuid::Uuid;

use super::output::terminal_text;
use super::runtime::{ApprovalResponse, Event, EventQuery, Selection, ThreadRef};
use super::trace::TraceParentState;
use super::turn::{self, Approval, Status};
use super::{ChatArgs, Harness, ProjectLoop, Settings};

const FRAME_INTERVAL: Duration = Duration::from_millis(33);
type Screen = Terminal<CrosstermBackend<Stdout>>;

pub(super) async fn run(client: &ProjectLoop, mut args: ChatArgs) -> Result<()> {
    let mut trace = TraceParentState::new(args.settings.trace_parent.as_deref())?;
    let mut thread = args.thread.map(|id| client.thread(id));
    let mut chat = Chat::new(terminal_text(&client.ctx.project.name));
    if let Some(thread) = thread {
        let page = client
            .runtime
            .events(
                &thread,
                EventQuery {
                    turn_id: None,
                    cursor: None,
                    limit: 100,
                    latest_first: true,
                },
            )
            .await?;
        chat.thread = Some(thread.id);
        for event in page.events.iter().rev() {
            chat.show_event(event, false);
        }
    }
    let guard = TerminalGuard::enter()?;
    let mut screen = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    loop {
        draw(&mut screen, &mut chat, &args.settings)?;
        let input = loop {
            if let Some(event) = terminal_event()? {
                break event;
            }
            tokio::time::sleep(FRAME_INTERVAL).await;
        };
        match input {
            TerminalEvent::Mouse(mouse) => chat.mouse(mouse),
            TerminalEvent::Paste(text) => chat
                .editor
                .insert(&terminal_text(&text.replace("\r\n", "\n"))),
            TerminalEvent::Key(key) if key.kind != KeyEventKind::Release => {
                if is_exit(key) {
                    return Ok(());
                }
                if chat.navigation(key) {
                    continue;
                }
                if key.code == KeyCode::Enter && key.modifiers.is_empty() {
                    let message = chat.editor.input.trim().to_owned();
                    if message.is_empty() {
                        continue;
                    }
                    if message.starts_with('/') {
                        chat.editor.clear();
                        match slash_command(&mut args.settings, &mut chat, &message) {
                            Ok(true) => return Ok(()),
                            Ok(false) => {}
                            Err(error) => chat.notice("Error", &format!("{error:#}")),
                        }
                        continue;
                    }
                    let settings = match args.settings.selection() {
                        Ok(settings) => settings,
                        Err(error) => {
                            chat.notice("Error", &format!("{error:#}"));
                            continue;
                        }
                    };
                    chat.editor.commit(&message);
                    chat.transcript.follow();
                    chat.add(Entry::message(Role::User, message.clone()));
                    if thread.is_none() {
                        chat.status = Some("Opening a thread…");
                        draw(&mut screen, &mut chat, &args.settings)?;
                        match client.runtime.create(&client.agent, settings, None).await {
                            Ok(created) => {
                                chat.thread = Some(created.id);
                                thread = Some(client.thread(created.id));
                            }
                            Err(error) => {
                                chat.notice("Error", &format!("{error:#}"));
                                chat.status = None;
                                continue;
                            }
                        }
                    }
                    if let Some(thread) = thread {
                        let turn = ChatTurn {
                            thread,
                            message: &message,
                            settings,
                            timeout: args.wait.timeout,
                        };
                        if run_turn(
                            client,
                            &mut screen,
                            &mut chat,
                            &args.settings,
                            turn,
                            &mut trace,
                        )
                        .await?
                        {
                            drop(guard);
                            if chat.turn.is_some() {
                                eprintln!("Turn continues at {}", client.dashboard(thread.id));
                            }
                            return Ok(());
                        }
                    }
                } else {
                    chat.editor.key(key);
                }
            }
            _ => {}
        }
    }
}

struct ChatTurn<'a> {
    thread: ThreadRef,
    message: &'a str,
    settings: Selection<'a>,
    timeout: Option<Duration>,
}

enum Update {
    Accepted(String),
    Event(Event),
}

async fn run_turn(
    client: &ProjectLoop,
    screen: &mut Screen,
    chat: &mut Chat,
    settings: &Settings,
    turn: ChatTurn<'_>,
    trace: &mut TraceParentState,
) -> Result<bool> {
    chat.status = Some("Sending…");
    chat.busy = true;
    chat.stream = None;
    chat.pending.clear();
    chat.review = None;
    chat.turn = None;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut work = std::pin::pin!(async {
        let submission = client
            .submit(turn.thread, turn.message, turn.settings, trace)
            .await?;
        let turn_id = submission.turn.id;
        // The terminal owns the receiver while it is following the turn.
        let _ = tx.send(Update::Accepted(turn_id.clone()));
        let report = turn::wait(
            &client.runtime,
            &turn.thread,
            &turn_id,
            turn.timeout,
            |event| {
                let _ = tx.send(Update::Event(event.clone()));
            },
        )
        .await;
        if report.status.terminal() {
            trace.update_turn_end(&client.ctx.client).await;
        }
        Ok::<_, anyhow::Error>(report)
    });
    let mut ticks = tokio::time::interval(FRAME_INTERVAL);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut dirty = true;
    loop {
        tokio::select! {
            result = &mut work => {
                while let Ok(update) = rx.try_recv() {
                    chat.update(update);
                }
                chat.busy = false;
                chat.pending.clear();
                chat.review = None;
                chat.status = None;
                match result {
                    Ok(report) if report.status == Status::Completed => {}
                    Ok(report) => {
                        if let Some(error) = report.error {
                            chat.notice("Turn", &error);
                        }
                    }
                    Err(error) => chat.notice("Error", &format!("{error:#}")),
                }
                return Ok(false);
            }
            Some(update) = rx.recv() => {
                chat.update(update);
                dirty = true;
            }
            _ = ticks.tick() => {
                if dirty {
                    draw(screen, chat, settings)?;
                    dirty = false;
                }
                if let Some(event) = terminal_event()? {
                    dirty = true;
                    let key = match event {
                        TerminalEvent::Mouse(mouse) => {
                            chat.mouse(mouse);
                            continue;
                        }
                        TerminalEvent::Key(key) => key,
                        _ => continue,
                    };
                    if key.kind == KeyEventKind::Release { continue; }
                    if is_exit(key) { return Ok(true); }
                    if chat.navigation(key) { continue; }
                    if key.kind == KeyEventKind::Press {
                        match chat.review_key(key) {
                            ReviewAction::None => {}
                            ReviewAction::Decide { approval_id, approved } => {
                                if let (Some(turn_id), Some(approval)) = (&chat.turn, chat.pending.get(&approval_id)) {
                                    let result = client.runtime.approve(&turn.thread, turn_id, &ApprovalResponse {
                                        session_id: &approval.session_id,
                                        approval_id: &approval.approval_id,
                                        approved,
                                    }).await;
                                    match result {
                                        Ok(_) => {
                                            chat.pending.remove(&approval_id);
                                            chat.notice("Approval", if approved { "Allowed once" } else { "Denied" });
                                        }
                                        Err(error) => chat.notice("Approval", &format!("{error:#}")),
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn slash_command(settings: &mut Settings, chat: &mut Chat, line: &str) -> Result<bool> {
    let (command, value) = line.split_once(char::is_whitespace).unwrap_or((line, ""));
    let value = value.trim();
    match (command, value) {
        ("/exit" | "/quit", "") => return Ok(true),
        ("/help", "") => chat.notice("Chat commands", "/model MODEL  ·  /harness default|codex|pi  ·  /endpoint NAME|clear  ·  /settings  ·  /exit\n\nScroll with the mouse wheel or PgUp/PgDn. Press Ctrl+End to follow live output."),
        ("/settings", "") => chat.notice("Settings", &format!("Harness {} · Model {} · Endpoint {}",
            settings.harness.wire().unwrap_or("default"),
            settings.model.as_deref().unwrap_or("unset"),
            settings.endpoint.as_deref().unwrap_or("unset"))),
        ("/harness", value) => settings.harness = Harness::from_str(value, true).map_err(anyhow::Error::msg)?,
        ("/model", "clear") => settings.model = None,
        ("/model", value) if !value.is_empty() => settings.model = Some(value.to_owned()),
        ("/endpoint", "clear") => settings.endpoint = None,
        ("/endpoint", value) if !value.is_empty() => settings.endpoint = Some(value.to_owned()),
        _ => bail!("unknown or incomplete command '{command}'. Use /help."),
    }
    Ok(false)
}

fn terminal_event() -> Result<Option<TerminalEvent>> {
    // Mouse capture also reports motion. Drain it without scheduling a redraw for each event.
    for _ in 0..32 {
        if !event::poll(Duration::ZERO)? {
            break;
        }
        let input = event::read()?;
        if !matches!(input, TerminalEvent::Mouse(mouse)
            if !matches!(mouse.kind, MouseEventKind::ScrollUp | MouseEventKind::ScrollDown))
        {
            return Ok(Some(input));
        }
    }
    Ok(None)
}

fn is_exit(key: KeyEvent) -> bool {
    matches!(key.code, KeyCode::Char('c' | 'd')) && key.modifiers.contains(KeyModifiers::CONTROL)
}

fn draw(screen: &mut Screen, chat: &mut Chat, settings: &Settings) -> Result<()> {
    screen.draw(|frame| render::draw(frame, chat, settings.model.as_deref()))?;
    Ok(())
}

struct TerminalGuard;

impl TerminalGuard {
    fn enter() -> Result<Self> {
        enable_raw_mode().context("enable terminal raw mode")?;
        let guard = Self;
        execute!(
            io::stdout(),
            EnterAlternateScreen,
            EnableBracketedPaste,
            EnableMouseCapture
        )?;
        // Terminals with the enhanced keyboard protocol can distinguish Shift+Enter from Enter.
        #[cfg(unix)]
        execute!(
            io::stdout(),
            PushKeyboardEnhancementFlags(KeyboardEnhancementFlags::DISAMBIGUATE_ESCAPE_CODES)
        )?;
        Ok(guard)
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        #[cfg(unix)]
        let _ = execute!(io::stdout(), PopKeyboardEnhancementFlags);
        let _ = execute!(
            io::stdout(),
            DisableMouseCapture,
            DisableBracketedPaste,
            LeaveAlternateScreen,
            Show
        );
        let _ = disable_raw_mode();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    User,
    Loop,
    Tool,
    Notice,
}

struct Entry {
    role: Role,
    title: String,
    text: String,
}

impl Entry {
    fn message(role: Role, text: String) -> Self {
        Self {
            role,
            title: if role == Role::User { "You" } else { "Loop" }.into(),
            text,
        }
    }
}

struct Chat {
    project: String,
    thread: Option<Uuid>,
    turn: Option<String>,
    entries: Vec<Entry>,
    tools: HashMap<String, usize>,
    stream: Option<usize>,
    pending: BTreeMap<String, Approval>,
    review: Option<String>,
    review_rendered: bool,
    editor: editor::Editor,
    status: Option<&'static str>,
    busy: bool,
    transcript: transcript::Transcript,
    review_scroll: usize,
}

enum ReviewAction {
    None,
    Decide { approval_id: String, approved: bool },
}

impl Chat {
    fn new(project: String) -> Self {
        Self {
            project,
            thread: None,
            turn: None,
            entries: Vec::new(),
            tools: HashMap::new(),
            stream: None,
            pending: BTreeMap::new(),
            review: None,
            review_rendered: false,
            editor: editor::Editor::default(),
            status: None,
            busy: false,
            transcript: transcript::Transcript::default(),
            review_scroll: 0,
        }
    }

    fn add(&mut self, entry: Entry) {
        self.entries.push(entry);
    }

    fn notice(&mut self, title: &str, text: &str) {
        self.add(Entry {
            role: Role::Notice,
            title: title.into(),
            text: terminal_text(text),
        });
    }

    fn update(&mut self, update: Update) {
        match update {
            Update::Accepted(turn) => {
                self.turn = Some(turn);
                self.status = "Loop is working…".into();
            }
            Update::Event(event) => self.show_event(&event, true),
        }
    }

    fn show_event(&mut self, event: &Event, live: bool) {
        match event.kind() {
            "lingua_stream_chunk" if live => {
                if let Some(chunk) = event
                    .data
                    .pointer("/chunk/choices/0/delta/content")
                    .and_then(|value| value.as_str())
                {
                    let index = match self.stream {
                        Some(index) => index,
                        None => {
                            let index = self.entries.len();
                            self.add(Entry::message(Role::Loop, String::new()));
                            self.stream = Some(index);
                            index
                        }
                    };
                    self.entries[index].text.push_str(&terminal_text(chunk));
                    self.transcript.invalidate(index);
                }
            }
            "messages" => {
                for message in turn::messages(event) {
                    let text = terminal_text(&message.text);
                    if message.role == "assistant" {
                        if let Some(index) = self.stream.take() {
                            self.entries[index].text = text;
                            self.transcript.invalidate(index);
                        } else {
                            self.add(Entry::message(Role::Loop, text));
                        }
                    } else if !live {
                        self.editor.add_history(&text);
                        self.add(Entry::message(Role::User, text));
                    }
                }
            }
            "tool_requested" => {
                let name = event
                    .data
                    .pointer("/request/function_name")
                    .and_then(|value| value.as_str())
                    .unwrap_or("Tool");
                if let Some(id) = event
                    .data
                    .get("tool_call_id")
                    .and_then(|value| value.as_str())
                {
                    self.tools.insert(id.into(), self.entries.len());
                }
                self.add(Entry {
                    role: Role::Tool,
                    title: format!("Tool  {}", terminal_text(name)),
                    text: "Requested".into(),
                });
            }
            "tool_result" => {
                if let Some(index) = event
                    .data
                    .get("tool_call_id")
                    .and_then(|value| value.as_str())
                    .and_then(|id| self.tools.remove(id))
                {
                    self.entries[index].text = "Result received".into();
                    self.transcript.invalidate(index);
                }
            }
            "custom" if live => match event.custom_kind() {
                Some("agent_runtime.approval_requested") => match Approval::from_event(event) {
                    Ok(approval) => {
                        self.notice(
                            "Approval required",
                            approval
                                .tool_name
                                .as_deref()
                                .unwrap_or("Review the action before Loop can continue."),
                        );
                        self.pending.insert(approval.approval_id.clone(), approval);
                    }
                    Err(error) => self.notice("Approval", &format!("{error:#}")),
                },
                Some("agent_runtime.approval_response") => {
                    if let Some(id) = event
                        .data
                        .pointer("/payload/approval_id")
                        .and_then(|value| value.as_str())
                    {
                        self.pending.remove(id);
                        if self.review.as_deref() == Some(id) {
                            self.review = None;
                        }
                    }
                }
                _ => {}
            },
            _ => {}
        }
    }

    fn mouse(&mut self, mouse: MouseEvent) {
        let up = match mouse.kind {
            MouseEventKind::ScrollUp => true,
            MouseEventKind::ScrollDown => false,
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

    fn navigation(&mut self, key: KeyEvent) -> bool {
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

    fn review_key(&mut self, key: KeyEvent) -> ReviewAction {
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

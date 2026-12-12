mod command;
mod editor;
mod markdown;
mod render;
mod tool;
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
        Event as TerminalEvent, KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton,
        MouseEvent, MouseEventKind,
    },
    execute,
    terminal::{
        disable_raw_mode, enable_raw_mode, BeginSynchronizedUpdate, EndSynchronizedUpdate,
        EnterAlternateScreen, LeaveAlternateScreen,
    },
};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Position, Rect},
    style::Color,
    Terminal,
};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use uuid::Uuid;

use super::models::{self, ModelChoice, ModelDiscovery};
use super::output::terminal_text;
use super::runtime::{ApprovalResponse, Event, EventQuery, Selection, ThreadRef};
use super::trace::TraceParentState;
use super::turn::{self, Approval, Status};
use super::{ChatArgs, Harness, ProjectLoop, Settings};
use command::Command;
use tool::{ToolCall, ToolState};

const FRAME_INTERVAL: Duration = Duration::from_millis(33);
type Screen = Terminal<CrosstermBackend<Stdout>>;

pub(super) async fn run(client: &ProjectLoop, mut args: ChatArgs) -> Result<()> {
    let mut trace = TraceParentState::new(args.settings.trace_parent.as_deref())?;
    let mut thread = args.thread.map(|id| client.thread(id));
    let mut chat = Chat::new(terminal_text(&client.ctx.project.name));
    let mut use_default = thread.is_none() && args.settings.model.is_none();
    let mut save_settings = thread.is_some()
        && (args.settings.model.is_some()
            || args.settings.harness != Harness::Default
            || args.settings.endpoint.is_some());
    let mut discovery = JoinSet::new();
    discovery.spawn(models::discover(
        client.ctx.client.clone(),
        args.settings.harness,
        args.settings.endpoint.clone(),
    ));
    let mut discovery_error = None;
    if let Some(thread) = thread {
        let (page, model, harness) = tokio::join!(
            client.runtime.events(
                &thread,
                EventQuery {
                    turn_id: None,
                    cursor: None,
                    limit: 100,
                    latest_first: true,
                }
            ),
            client.runtime.thread_config(&thread, "thread_model_config"),
            client
                .runtime
                .thread_config(&thread, "agent_runtime.thread_harness"),
        );
        if let Some(model) = model? {
            if model["action"].as_str() == Some("set") && args.settings.model.is_none() {
                args.settings.model = model["model"].as_str().map(str::to_owned);
                if args.settings.endpoint.is_none() {
                    args.settings.endpoint = model["endpoint_name"].as_str().map(str::to_owned);
                }
            }
        }
        if let Some(harness) = harness? {
            if args.settings.harness == Harness::Default {
                if let Some(harness) = harness["harness"].as_str() {
                    args.settings.harness =
                        Harness::from_str(harness, true).map_err(anyhow::Error::msg)?;
                }
            }
        }
        chat.thread = Some(thread.id);
        for event in page?.events.iter().rev() {
            chat.show_event(event, false);
        }
    }
    let guard = TerminalGuard::enter()?;
    let mut screen = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    loop {
        if let Some(result) = discovery.try_join_next() {
            discovery_error = apply_discovery(result, &mut chat, &mut args.settings, use_default);
        }
        draw(&mut screen, &mut chat, &args.settings)?;
        let input = loop {
            if let Some(result) = discovery.try_join_next() {
                discovery_error =
                    apply_discovery(result, &mut chat, &mut args.settings, use_default);
                draw(&mut screen, &mut chat, &args.settings)?;
            }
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
                if chat.editor.completion_key(key) {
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
                            Ok(false) => {
                                if matches!(
                                    message.split_whitespace().next(),
                                    Some("/model" | "/endpoint" | "/harness")
                                ) {
                                    if message.starts_with("/model") {
                                        use_default = false;
                                    }
                                    save_settings = thread.is_some();
                                }
                            }
                            Err(error) => chat.notice("Error", &format!("{error:#}")),
                        }
                        continue;
                    }
                    if use_default && args.settings.model.is_none() && !discovery.is_empty() {
                        chat.status = Some("Finding the default Loop model…");
                        draw(&mut screen, &mut chat, &args.settings)?;
                        if let Some(result) = discovery.join_next().await {
                            discovery_error =
                                apply_discovery(result, &mut chat, &mut args.settings, true);
                        }
                        chat.status = None;
                    }
                    let settings = match args.settings.selection() {
                        Ok(settings) => settings,
                        Err(error) => {
                            let error = match discovery_error.as_ref().filter(|_| use_default) {
                                Some(discovery_error) => {
                                    format!("{discovery_error:#}\n\n{error:#}")
                                }
                                None => format!("{error:#}"),
                            };
                            chat.notice("Error", &error);
                            continue;
                        }
                    };
                    chat.editor.commit(&message);
                    chat.transcript.follow();
                    chat.add(Entry::user(message.clone()));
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
                        if save_settings {
                            match client.runtime.save_thread_config(&thread, settings).await {
                                Ok(()) => save_settings = false,
                                Err(error) => chat.notice("Settings", &format!("{error:#}")),
                            }
                        }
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

fn apply_discovery(
    result: Result<Result<ModelDiscovery>, tokio::task::JoinError>,
    chat: &mut Chat,
    settings: &mut Settings,
    use_default: bool,
) -> Option<anyhow::Error> {
    let discovery = match result
        .map_err(anyhow::Error::from)
        .and_then(|result| result)
    {
        Ok(discovery) => discovery,
        Err(error) => return Some(error),
    };
    chat.model_choices = discovery.choices;
    chat.refresh_model_suggestions(settings.harness);
    if use_default && settings.model.is_none() {
        let default = match (settings.harness, settings.endpoint.as_ref()) {
            (Harness::Pi, _) => None,
            (_, Some(endpoint)) => chat
                .model_choices
                .iter()
                .find(|choice| choice.endpoint.as_ref() == Some(endpoint))
                .cloned(),
            _ => discovery.default,
        };
        if let Some(default) = default {
            settings.model = Some(default.model);
            settings.endpoint = default.endpoint;
        } else {
            return Some(anyhow::anyhow!("No eligible default Loop model was found"));
        }
    }
    None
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
    chat.presented = Some(chat.entries.len());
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
    let mut finished = false;
    loop {
        tokio::select! {
            result = &mut work, if !finished => {
                while let Ok(update) = rx.try_recv() {
                    chat.update(update);
                }
                chat.stop_tool_spinners();
                chat.pending.clear();
                chat.review = None;
                match result {
                    Ok(report) if report.status == Status::Completed => {}
                    Ok(report) => {
                        if let Some(error) = report.error {
                            chat.notice("Turn", &error);
                        }
                    }
                    Err(error) => chat.notice("Error", &format!("{error:#}")),
                }
                finished = true;
                dirty = true;
            }
            Some(update) = rx.recv(), if !finished => {
                chat.update(update);
                dirty = true;
            }
            _ = ticks.tick() => {
                let presented = chat.present_next_block();
                if finished && chat.presented == Some(chat.entries.len()) {
                    chat.presented = None;
                    chat.busy = false;
                    chat.status = None;
                    draw(screen, chat, settings)?;
                    return Ok(false);
                }
                if dirty || presented || chat.transcript.animating() {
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
    match (Command::parse(command), value) {
        (Some(Command::Exit), "") => return Ok(true),
        (Some(Command::Help), "") => chat.notice("Chat commands", "/model MODEL  ·  /harness default|codex|pi  ·  /endpoint NAME|clear  ·  /settings  ·  /exit\n\nType / for command completions. Use Up and Down to cycle, Tab to complete, or Enter to complete and run.\n\nScroll with the mouse wheel or PgUp/PgDn. Press Ctrl+End to follow live output. Click a tool call to show or hide its details."),
        (Some(Command::Settings), "") => chat.notice("Settings", &format!("Harness {} · Model {} · Endpoint {}",
            settings.harness.wire().unwrap_or("default"),
            settings.model.as_deref().unwrap_or("unset"),
            settings.endpoint.as_deref().unwrap_or("unset"))),
        (Some(Command::Harness), value) => {
            settings.harness = Harness::from_str(value, true).map_err(anyhow::Error::msg)?;
            chat.refresh_model_suggestions(settings.harness);
        }
        (Some(Command::Model), "clear") => settings.model = None,
        (Some(Command::Model), value) if !value.is_empty() => {
            settings.model = Some(value.to_owned());
            let mut choices = chat.model_choices.iter().filter(|choice| choice.model == value);
            if let Some(first) = choices.next() {
                let choice = if first.endpoint == settings.endpoint { first } else {
                    choices.find(|choice| choice.endpoint == settings.endpoint).unwrap_or(first)
                };
                settings.endpoint.clone_from(&choice.endpoint);
            } else if value.starts_with("braintrust/") {
                settings.endpoint = None;
            }
        }
        (Some(Command::Endpoint), "clear") => settings.endpoint = None,
        (Some(Command::Endpoint), value) if !value.is_empty() => settings.endpoint = Some(value.to_owned()),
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
            if !matches!(mouse.kind, MouseEventKind::ScrollUp | MouseEventKind::ScrollDown | MouseEventKind::Down(MouseButton::Left)))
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
    execute!(screen.backend_mut(), BeginSynchronizedUpdate)?;
    let drawn = screen
        .draw(|frame| render::draw(frame, chat, settings.model.as_deref()))
        .map(|_| ());
    let ended = execute!(screen.backend_mut(), EndSynchronizedUpdate);
    drawn.and(ended)?;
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

enum Role {
    User,
    Loop(markdown::Block),
    Tool(ToolCall),
    Notice,
}

struct Entry {
    role: Role,
    title: String,
    text: String,
}

impl Entry {
    fn user(text: String) -> Self {
        Self {
            role: Role::User,
            title: "You".into(),
            text,
        }
    }

    fn reply(text: &str) -> impl Iterator<Item = Self> {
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

struct Chat {
    project: String,
    model_choices: Vec<ModelChoice>,
    thread: Option<Uuid>,
    turn: Option<String>,
    entries: Vec<Entry>,
    tools: HashMap<String, usize>,
    presented: Option<usize>,
    pending: BTreeMap<String, Approval>,
    review: Option<String>,
    review_rendered: bool,
    editor: editor::Editor,
    status: Option<&'static str>,
    busy: bool,
    transcript: transcript::Transcript,
    completion_area: Option<Rect>,
    review_scroll: usize,
}

enum ReviewAction {
    None,
    Decide { approval_id: String, approved: bool },
}

impl Chat {
    fn refresh_model_suggestions(&mut self, harness: Harness) {
        self.editor.set_models(
            self.model_choices
                .iter()
                .filter(|_| harness != Harness::Pi)
                .map(|choice| choice.model.clone()),
        );
    }

    fn new(project: String) -> Self {
        Self {
            project,
            model_choices: Vec::new(),
            thread: None,
            turn: None,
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

    fn add(&mut self, entry: Entry) {
        self.entries.push(entry);
    }

    fn present_next_block(&mut self) -> bool {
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
            "messages" => {
                for message in turn::messages(event) {
                    let text = terminal_text(&message.text);
                    if message.role == "assistant" {
                        // Saved messages have the full text. The live watch can attach
                        // partway through a reply and deliver only a suffix of its deltas.
                        self.entries.extend(Entry::reply(&text));
                    } else if !live {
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
                        state: if live && id.is_some() {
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

    fn stop_tool_spinners(&mut self) {
        for &index in self.tools.values() {
            if let Role::Tool(tool) = &mut self.entries[index].role {
                if matches!(tool.state, ToolState::Running) {
                    tool.state = ToolState::Unreported;
                    self.transcript.invalidate(index);
                }
            }
        }
    }

    fn mouse(&mut self, mouse: MouseEvent) {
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

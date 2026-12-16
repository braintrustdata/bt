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
use futures_util::{stream::FuturesUnordered, StreamExt};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Position, Rect},
    style::Color,
    Terminal,
};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use uuid::Uuid;

use crate::http::ApiRoutes;

use super::models::{self, ModelChoice, ModelDiscovery};
use super::output::terminal_text;
use super::runtime::{ApprovalResponse, Event, EventQuery, Selection, ThreadRef};
use super::trace;
use super::turn::{self, Approval};
use super::{ChatArgs, Harness, ProjectLoop, Settings};
use command::Command;
use tool::{ToolCall, ToolState};

const FRAME_INTERVAL: Duration = Duration::from_millis(33);
type Screen = Terminal<CrosstermBackend<Stdout>>;

pub(super) async fn run(client: &ProjectLoop, routes: ApiRoutes, args: ChatArgs) -> Result<()> {
    let mut chat = Chat::new(terminal_text(&client.ctx.project.name));
    #[cfg(unix)]
    let result = {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = signal(SignalKind::terminate())?;
        let mut interrupt = signal(SignalKind::interrupt())?;
        tokio::select! {
            biased;
            result = run_chat(client, routes, args, &mut chat) => result,
            _ = terminate.recv() => Err(anyhow::anyhow!("Loop chat terminated")),
            _ = interrupt.recv() => Ok(()),
        }
    };
    #[cfg(not(unix))]
    let result = run_chat(client, routes, args, &mut chat).await;
    if let Some(thread) = chat.thread {
        if chat.submitting {
            eprintln!(
                "Loop has not acknowledged the submission. Check {}",
                client.dashboard(thread)
            );
        } else if chat.turn.is_some() {
            eprintln!("Turn can continue at {}", client.dashboard(thread));
        }
    }
    result
}

async fn run_chat(
    client: &ProjectLoop,
    routes: ApiRoutes,
    mut args: ChatArgs,
    chat: &mut Chat,
) -> Result<()> {
    let thread = args.thread.map(|id| client.thread(id));
    let mut use_default = thread.is_none() && args.settings.model.is_none();
    let mut save_settings = thread.is_some()
        && (args.settings.model.is_some()
            || args.settings.harness.is_some()
            || args.settings.endpoint.is_some());
    let mut discovery = JoinSet::new();
    discovery.spawn(models::discover(client.ctx.client.clone(), routes));
    let mut discovery_error = None;
    let mut resume = None;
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
            if args.settings.harness.is_none() {
                if let Some(harness) = harness["harness"].as_str() {
                    match Harness::from_str(harness, true) {
                        Ok(harness) => args.settings.harness = Some(harness),
                        Err(_) => chat.unsupported_harness = Some(terminal_text(harness)),
                    }
                }
            }
        }
        chat.thread = Some(thread.id);
        let page = page?;
        let active = match args.turn {
            Some(id) => Some(id.to_string()),
            None => turn::open_turn(&client.runtime, &thread, &page).await?,
        };
        if let Some(turn_id) = active {
            let (progress, events) =
                turn::restore(&client.runtime, &thread, &turn_id, &page.events).await?;
            chat.restore_history(
                &page.events,
                &turn_id,
                &events,
                progress.outcome().is_none(),
            );
            if progress.outcome().is_none() {
                resume = Some((thread, turn_id, progress));
            }
        } else {
            for event in page.events.iter().rev() {
                chat.show_event(event, false);
            }
        }
    }
    if let Some(harness) = &chat.unsupported_harness {
        chat.notice("Harness", &format!("This CLI does not recognize the saved harness {harness}. Use /harness to choose one before sending."));
    }
    let _guard = TerminalGuard::enter()?;
    let mut screen = Terminal::new(CrosstermBackend::new(io::stdout()))?;
    if let Some((thread, turn_id, progress)) = resume {
        let source = TurnSource::Resume {
            thread,
            turn_id,
            progress,
            show_users: true,
        };
        if run_turn(
            client,
            &mut screen,
            chat,
            &args.settings,
            source,
            args.wait.timeout,
        )
        .await?
        {
            return Ok(());
        }
    }
    loop {
        if let Some(result) = discovery.try_join_next() {
            discovery_error = apply_discovery(result, chat, &mut args.settings, use_default);
        }
        draw(&mut screen, chat, &args.settings)?;
        let input = loop {
            if let Some(result) = discovery.try_join_next() {
                discovery_error = apply_discovery(result, chat, &mut args.settings, use_default);
                draw(&mut screen, chat, &args.settings)?;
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
                    if message == "/resume" || (!message.starts_with('/') && chat.resume.is_some())
                    {
                        if message == "/resume" {
                            chat.editor.clear();
                        }
                        let Some((thread, turn_id, progress, show_users)) = chat.resume.take()
                        else {
                            chat.notice("Turn", "There is no acknowledged turn to resume.");
                            continue;
                        };
                        if run_turn(
                            client,
                            &mut screen,
                            chat,
                            &args.settings,
                            TurnSource::Resume {
                                thread,
                                turn_id,
                                progress,
                                show_users,
                            },
                            args.wait.timeout,
                        )
                        .await?
                        {
                            return Ok(());
                        }
                        continue;
                    }
                    if message.starts_with('/') {
                        chat.editor.clear();
                        match slash_command(&mut args.settings, chat, &message) {
                            Ok(true) => return Ok(()),
                            Ok(false) => {
                                if matches!(
                                    message.split_whitespace().next(),
                                    Some("/model" | "/endpoint" | "/harness")
                                ) {
                                    if message.starts_with("/model") {
                                        use_default = false;
                                    } else if use_default {
                                        args.settings.model = None;
                                        choose_default(chat, &mut args.settings);
                                    }
                                    save_settings = chat.thread.is_some();
                                }
                            }
                            Err(error) => chat.notice("Error", &format!("{error:#}")),
                        }
                        continue;
                    }
                    if chat.submitting {
                        let thread = chat.thread.context("missing Loop thread")?;
                        chat.notice("Turn", &format!("The last submission may have been accepted. Check {} and reopen the thread before sending another message.", client.dashboard(thread)));
                        continue;
                    }
                    if chat.unsupported_harness.is_some() {
                        chat.notice(
                            "Harness",
                            "Use /harness to select a supported harness before sending.",
                        );
                        continue;
                    }
                    if use_default
                        && args.settings.model.is_none()
                        && !discovery.is_empty()
                        && wait_for_discovery(
                            &mut discovery,
                            &mut discovery_error,
                            &mut screen,
                            chat,
                            &mut args.settings,
                        )
                        .await?
                    {
                        return Ok(());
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
                    let source = TurnSource::Submit {
                        message: &message,
                        selection: settings,
                        save_settings: &mut save_settings,
                        trace_parent: args.settings.trace_parent.as_deref(),
                    };
                    if run_turn(
                        client,
                        &mut screen,
                        chat,
                        &args.settings,
                        source,
                        args.wait.timeout,
                    )
                    .await?
                    {
                        return Ok(());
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
    chat.default_model = discovery.default;
    chat.refresh_model_suggestions(settings.harness);
    if use_default && settings.model.is_none() {
        choose_default(chat, settings);
    }
    None
}

fn choose_default(chat: &Chat, settings: &mut Settings) {
    if settings.harness != Some(Harness::Pi) {
        let default = match &settings.endpoint {
            Some(endpoint) => chat
                .model_choices
                .iter()
                .find(|choice| choice.endpoint.as_ref() == Some(endpoint)),
            None => chat.default_model.as_ref(),
        };
        if let Some(default) = default {
            settings.model = Some(default.model.clone());
            settings.endpoint.clone_from(&default.endpoint);
        }
    }
}

async fn wait_for_discovery(
    discovery: &mut JoinSet<Result<ModelDiscovery>>,
    discovery_error: &mut Option<anyhow::Error>,
    screen: &mut Screen,
    chat: &mut Chat,
    settings: &mut Settings,
) -> Result<bool> {
    chat.status = Some("Finding the default Loop model…");
    let mut ticks = tokio::time::interval(FRAME_INTERVAL);
    loop {
        tokio::select! {
            result = discovery.join_next() => {
                if let Some(result) = result {
                    *discovery_error = apply_discovery(result, chat, settings, true);
                }
                chat.status = None;
                return Ok(false);
            }
            _ = ticks.tick() => {
                draw(screen, chat, settings)?;
                match terminal_event()? {
                    Some(TerminalEvent::Mouse(mouse)) => chat.mouse(mouse),
                    Some(TerminalEvent::Key(key)) if key.kind != KeyEventKind::Release => {
                        if is_exit(key) {
                            return Ok(true);
                        }
                        chat.navigation(key);
                    }
                    _ => {}
                }
            }
        }
    }
}

enum TurnSource<'a> {
    Submit {
        message: &'a str,
        selection: Selection<'a>,
        save_settings: &'a mut bool,
        trace_parent: Option<&'a str>,
    },
    Resume {
        thread: ThreadRef,
        turn_id: String,
        progress: turn::Progress,
        show_users: bool,
    },
}

enum Update {
    Opened(ThreadRef),
    Submitting,
    Accepted(String),
    Event(Event),
    SettingsError(anyhow::Error),
}

async fn run_turn(
    client: &ProjectLoop,
    screen: &mut Screen,
    chat: &mut Chat,
    settings: &Settings,
    mut source: TurnSource<'_>,
    timeout: Option<Duration>,
) -> Result<bool> {
    let resumed = matches!(source, TurnSource::Resume { .. });
    let show_users = matches!(
        source,
        TurnSource::Resume {
            show_users: true,
            ..
        }
    );
    let progress = match &mut source {
        TurnSource::Resume { progress, .. } => std::mem::take(progress),
        TurnSource::Submit { .. } => turn::Progress::default(),
    };
    chat.status = Some(if resumed {
        "Loop is working…"
    } else if chat.thread.is_some() {
        "Sending…"
    } else {
        "Opening a thread…"
    });
    chat.busy = true;
    chat.presented = Some(chat.entries.len());
    chat.review = None;
    let existing_thread = chat.thread.map(|id| client.thread(id));
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut work = std::pin::pin!(async {
        let mut progress = progress;
        let (thread, turn_id) = match source {
            TurnSource::Submit {
                message,
                selection,
                save_settings,
                trace_parent,
            } => {
                let parent = trace::resolve(&client.ctx, trace_parent).await?;
                let thread = match existing_thread {
                    Some(thread) => thread,
                    None => {
                        let created = client
                            .runtime
                            .create(&client.agent, selection, None)
                            .await?;
                        let thread = client.thread(created.id);
                        let _ = tx.send(Update::Opened(thread));
                        thread
                    }
                };
                if *save_settings {
                    match client.runtime.save_thread_config(&thread, selection).await {
                        Ok(()) => *save_settings = false,
                        Err(error) => {
                            let _ = tx.send(Update::SettingsError(error));
                        }
                    }
                }
                let _ = tx.send(Update::Submitting);
                let submission = client
                    .submit(thread, message, selection, parent.as_deref(), None)
                    .await?;
                (thread, submission.turn.id)
            }
            TurnSource::Resume {
                thread, turn_id, ..
            } => (thread, turn_id),
        };
        let _ = tx.send(Update::Accepted(turn_id.clone()));
        let report = turn::wait(
            &client.runtime,
            &thread,
            &turn_id,
            timeout,
            false,
            &mut progress,
            |event| {
                let _ = tx.send(Update::Event(event.clone()));
            },
        )
        .await;
        Ok::<_, anyhow::Error>((report, progress))
    });
    let mut approvals = FuturesUnordered::new();
    let mut ticks = tokio::time::interval(FRAME_INTERVAL);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut dirty = true;
    let result = loop {
        tokio::select! {
            result = &mut work => {
                while let Ok(update) = rx.try_recv() {
                    chat.update(update, show_users);
                }
                break result;
            }
            Some(update) = rx.recv() => {
                chat.update(update, show_users);
                dirty = true;
            }
            Some((approval_id, approved, result)) = approvals.next() => {
                match result {
                    Ok(_) => {
                        chat.pending.remove(&approval_id);
                        chat.notice("Approval", if approved { "Allowed once" } else { "Denied" });
                    }
                    Err(error) => chat.notice("Approval", &format!("{error:#}")),
                }
                dirty = true;
            }
            _ = ticks.tick() => {
                let presented = chat.present_next_block();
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
                        TerminalEvent::Paste(text) if chat.review.is_none() => {
                            chat.editor.insert(&terminal_text(&text.replace("\r\n", "\n")));
                            continue;
                        }
                        _ => continue,
                    };
                    if key.kind == KeyEventKind::Release { continue; }
                    if is_exit(key) {
                        while let Ok(update) = rx.try_recv() {
                            chat.update(update, show_users);
                        }
                        return Ok(true);
                    }
                    if chat.navigation(key) { continue; }
                    let reviewing = chat.review.is_some()
                        || (key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('r'));
                    if reviewing && key.kind == KeyEventKind::Press && approvals.is_empty() {
                        if let ReviewAction::Decide { approval_id, approved } = chat.review_key(key) {
                            if let (Some(thread), Some(turn_id), Some(approval)) =
                                (chat.thread, chat.turn.clone(), chat.pending.get(&approval_id))
                            {
                                let thread = client.thread(thread);
                                let session_id = approval.session_id.clone();
                                approvals.push(async move {
                                    let decision = ApprovalResponse {
                                        session_id: &session_id,
                                        approval_id: &approval_id,
                                        approved,
                                    };
                                    let result = client.runtime.approve(&thread, &turn_id, &decision).await;
                                    (approval_id, approved, result)
                                });
                            }
                        }
                    } else if !reviewing && !(key.code == KeyCode::Enter && key.modifiers.is_empty()) {
                        chat.editor.key(key);
                    }
                }
            }
        }
    };
    chat.review = None;
    chat.presented = None;
    chat.busy = false;
    chat.status = None;
    match result {
        Ok((report, _)) if report.status.terminal() => {
            chat.stop_tool_spinners();
            chat.pending.clear();
            chat.turn = None;
            if let Some(error) = report.error {
                chat.notice("Turn", &error);
            }
        }
        Ok((report, progress)) => {
            if let Some(error) = report.error {
                chat.notice("Turn", &error);
            }
            chat.notice(
                "Resume",
                &format!(
                    "Use /resume to keep following this turn, or open {}.",
                    client.dashboard(report.thread_id)
                ),
            );
            chat.resume = Some((
                client.thread(report.thread_id),
                report.turn_id,
                progress,
                show_users,
            ));
        }
        Err(error) => {
            if matches!(turn::http_status(&error), Some(400..=407 | 409..=499)) {
                chat.submitting = false;
            }
            chat.notice("Error", &format!("{error:#}"));
            if let Some(thread) = chat.thread.filter(|_| chat.submitting) {
                chat.notice(
                    "Turn",
                    &format!(
                        "Loop has not acknowledged the submission. Check {} before sending again.",
                        client.dashboard(thread)
                    ),
                );
            }
        }
    }
    draw(screen, chat, settings)?;
    Ok(false)
}

fn slash_command(settings: &mut Settings, chat: &mut Chat, line: &str) -> Result<bool> {
    let (command, value) = line.split_once(char::is_whitespace).unwrap_or((line, ""));
    let value = value.trim();
    match (Command::parse(command), value) {
        (Some(Command::Exit), "") => return Ok(true),
        (Some(Command::Help), "") => chat.notice("Chat commands", "/model MODEL  ·  /harness default|codex|pi  ·  /endpoint NAME|clear  ·  /settings  ·  /resume  ·  /exit\n\nType / for command completions. Use Up and Down to cycle, Tab to complete, or Enter to complete and run.\n\nScroll with the mouse wheel or PgUp/PgDn. Press Ctrl+End to follow live output. Click a tool call to show or hide its details."),
        (Some(Command::Settings), "") => chat.notice("Settings", &format!("Harness {} · Model {} · Endpoint {}",
            settings.harness.and_then(Harness::wire).unwrap_or("default"),
            settings.model.as_deref().unwrap_or("unset"),
            settings.endpoint.as_deref().unwrap_or("unset"))),
        (Some(Command::Harness), value) => {
            settings.harness = Some(Harness::from_str(value, true).map_err(anyhow::Error::msg)?);
            chat.unsupported_harness = None;
            chat.refresh_model_suggestions(settings.harness);
        }
        (Some(Command::Model), "clear") => settings.model = None,
        (Some(Command::Model), value) if !value.is_empty() => {
            settings.model = Some(value.to_owned());
            let mut choices = chat.model_choices.iter().filter(|choice| settings.harness != Some(Harness::Pi) && choice.model == value);
            if let Some(first) = choices.next() {
                let choice = if first.endpoint == settings.endpoint { first } else {
                    choices.find(|choice| choice.endpoint == settings.endpoint).unwrap_or(first)
                };
                settings.endpoint.clone_from(&choice.endpoint);
            } else if settings.harness != Some(Harness::Pi) && value.starts_with("braintrust/") {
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
    default_model: Option<ModelChoice>,
    thread: Option<Uuid>,
    turn: Option<String>,
    submitting: bool,
    resume: Option<(ThreadRef, String, turn::Progress, bool)>,
    unsupported_harness: Option<String>,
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
    fn refresh_model_suggestions(&mut self, harness: Option<Harness>) {
        self.editor.set_models(
            self.model_choices
                .iter()
                .filter(|_| harness != Some(Harness::Pi))
                .map(|choice| choice.model.clone()),
        );
    }

    fn new(project: String) -> Self {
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

    fn update(&mut self, update: Update, show_users: bool) {
        match update {
            Update::Opened(thread) => {
                self.thread = Some(thread.id);
                self.status = Some("Sending…");
            }
            Update::Submitting => self.submitting = true,
            Update::Accepted(turn) => {
                self.submitting = false;
                self.turn = Some(turn);
                self.status = Some("Loop is working…");
            }
            Update::Event(event) => self.apply_event(&event, true, show_users),
            Update::SettingsError(error) => self.notice("Settings", &format!("{error:#}")),
        }
    }

    fn restore_history(
        &mut self,
        history: &[Event],
        turn_id: &str,
        turn_events: &[Event],
        active: bool,
    ) {
        if active {
            self.turn = Some(turn_id.to_owned());
        }
        for event in history.iter().rev() {
            self.show_event(event, false);
        }

        // The latest event for this turn already appears in the transcript snapshot.
        let latest = history
            .iter()
            .find(|event| event.turn_id.as_deref() == Some(turn_id));
        let after_snapshot = latest
            .and_then(|latest| turn_events.iter().position(|event| event.id == latest.id))
            .map_or(turn_events.len(), |index| index + 1);
        for event in &turn_events[after_snapshot..] {
            self.show_event(event, false);
        }
        if active {
            for event in turn_events {
                self.track_approval(event, false);
            }
        }
    }

    fn show_event(&mut self, event: &Event, live: bool) {
        self.apply_event(event, live, !live);
    }

    fn apply_event(&mut self, event: &Event, live: bool, show_users: bool) {
        match event.kind() {
            "messages" => {
                for message in turn::messages(event) {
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
        match event.custom_kind() {
            Some("agent_runtime.approval_requested") => match Approval::from_event(event) {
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

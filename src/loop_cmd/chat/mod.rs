mod command;
mod editor;
mod markdown;
mod render;
mod state;
mod terminal;
mod tool;
mod transcript;
mod turn;

use anyhow::{bail, Context, Result};
use clap::ValueEnum;
use crossterm::event::{Event as TerminalEvent, KeyCode, KeyEventKind};
use tokio::task::JoinSet;

use crate::http::ApiRoutes;

use super::models::{self, ModelDiscovery};
use super::output::terminal_text;
use super::runtime::EventQuery;
use super::turn as runtime_turn;
use super::{ChatArgs, Harness, ProjectLoop, Settings};
use command::Command;
use state::{Chat, Entry};
use terminal::{draw, is_exit, terminal_event, Screen, FRAME_INTERVAL};
use turn::{run_turn, TurnSource};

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
            None => runtime_turn::open_turn(&client.runtime, &thread, &page).await?,
        };
        if let Some(turn_id) = active {
            let (progress, events) =
                runtime_turn::restore(&client.runtime, &thread, &turn_id, &page.events).await?;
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
    let (_guard, mut screen) = terminal::open()?;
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

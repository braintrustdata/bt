use std::time::Duration;

use anyhow::Result;
use crossterm::event::{Event as TerminalEvent, KeyCode, KeyEventKind, KeyModifiers};
use futures_util::{stream::FuturesUnordered, StreamExt};
use tokio::sync::mpsc;

use crate::loop_cmd::attachments::Prompt;
use crate::loop_cmd::output::terminal_text;
use crate::loop_cmd::runtime::{ApprovalResponse, Event, Selection, ThreadRef};
use crate::loop_cmd::{trace, turn, ProjectLoop, Settings};

use super::state::{Chat, ReviewAction};
use super::terminal::{draw, is_exit, terminal_event, Screen, FRAME_INTERVAL};

pub(super) enum TurnSource<'a> {
    Submit {
        prompt: Prompt,
        attachment_draft: Option<&'a str>,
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
    AttachmentsReady(String),
    Opened(ThreadRef),
    Submitting,
    Accepted(String),
    Event(Event),
    SettingsError(anyhow::Error),
}

impl Update {
    fn apply(self, chat: &mut Chat, show_users: bool) {
        match self {
            Self::AttachmentsReady(message) => {
                chat.record_user_message(&message);
                chat.presented = Some(chat.entries.len());
                chat.status = Some("Sending…");
            }
            Self::Opened(thread) => {
                chat.thread = Some(thread.id);
                chat.status = Some("Sending…");
            }
            Self::Submitting => chat.submitting = true,
            Self::Accepted(turn) => {
                chat.submitting = false;
                chat.turn = Some(turn);
                chat.status = Some("Loop is working…");
            }
            Self::Event(event) => chat.apply_event(&event, true, show_users),
            Self::SettingsError(error) => chat.notice("Settings", &format!("{error:#}")),
        }
    }
}

pub(super) async fn run_turn(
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
    let mut uploading = matches!(
        &source,
        TurnSource::Submit {
            attachment_draft: Some(_),
            ..
        }
    );
    chat.status = Some(if uploading {
        "Uploading attachments…"
    } else if resumed {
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
                prompt,
                attachment_draft,
                selection,
                save_settings,
                trace_parent,
            } => {
                let parent = trace::resolve(&client.ctx, trace_parent).await?;
                let content = prompt.prepare(&client.ctx.client, &client.routes).await?;
                if let Some(message) = attachment_draft {
                    let _ = tx.send(Update::AttachmentsReady(message.to_owned()));
                }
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
                    match client
                        .runtime
                        .save_thread_settings(&thread, selection)
                        .await
                    {
                        Ok(()) => *save_settings = false,
                        Err(error) => {
                            let _ = tx.send(Update::SettingsError(error));
                        }
                    }
                }
                let _ = tx.send(Update::Submitting);
                let submission = client
                    .submit(thread, &content, selection, parent.as_deref(), None)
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
                    update.apply(chat, show_users);
                }
                break result;
            }
            Some(update) = rx.recv() => {
                if matches!(update, Update::AttachmentsReady(_)) { uploading = false; }
                update.apply(chat, show_users);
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
                        TerminalEvent::Paste(text) if !uploading && chat.review.is_none() => {
                            chat.editor.insert(&terminal_text(&text.replace("\r\n", "\n")));
                            continue;
                        }
                        _ => continue,
                    };
                    if key.kind == KeyEventKind::Release { continue; }
                    if is_exit(key) {
                        while let Ok(update) = rx.try_recv() {
                            update.apply(chat, show_users);
                        }
                        return Ok(true);
                    }
                    if chat.navigation(key) || uploading { continue; }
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

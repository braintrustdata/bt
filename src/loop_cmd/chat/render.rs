use ratatui::{
    layout::{Constraint, Layout, Position, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Clear, Padding, Paragraph, Scrollbar, ScrollbarOrientation},
    Frame,
};
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::state::Chat;
use crate::loop_cmd::output::terminal_text;

const BRAINTRUST_MARK: [&str; 3] = [" ⣤⣿⣷⢰⣿⣧⡄ ", " ⣉⣿⠶⠰⢾⣏⡁ ", " ⠛⣿⡿⠸⣿⡟⠃ "];

pub(super) fn draw(frame: &mut Frame<'_>, chat: &mut Chat, model: Option<&str>) {
    let area = frame.area();
    chat.review_rendered = false;
    chat.completion_area = None;
    if area.width < 24 || area.height < 9 {
        chat.transcript.hide();
        frame.render_widget(Paragraph::new("Resize the terminal to use Loop"), area);
        return;
    }

    let rail = tone(Color::DarkGray);
    let muted = tone(Color::Gray);
    let secondary = tone(Color::Indexed(245));
    let brand = tone(Color::LightBlue);
    let accent = tone(Color::Cyan).add_modifier(Modifier::BOLD);
    let (suggestions, selected) = chat.editor.completions();
    let (input, cursor) = selected
        .checked_sub(1)
        .and_then(|index| suggestions.get(index))
        .map_or((chat.editor.input.as_str(), chat.editor.cursor), |item| {
            (
                item.input.as_str(),
                item.path.as_ref().map_or(item.input.len(), |path| {
                    path.range.start + path.replacement.len()
                }),
            )
        });
    let mut compose = wrap_editor(input, usize::from(area.width - 6));
    let prefix = wrap_editor(&input[..cursor], usize::from(area.width - 6));
    let mut cursor_line = prefix.len() - 1;
    let mut cursor_column = prefix
        .last()
        .map_or(0, |line| UnicodeWidthStr::width(line.as_str()));
    if cursor_column >= usize::from(area.width - 6) {
        cursor_column = 0;
        cursor_line += 1;
        if cursor_line == compose.len() {
            compose.push(String::new());
        }
    }
    let show_logo = area.width >= 54 && area.height >= 13;
    let header_height = if show_logo { 4 } else { 3 };
    let visible_editor = compose
        .len()
        .min(5)
        .min(usize::from(area.height - header_height - 5));
    let [header, log, _gap, composer, footer] = Layout::vertical([
        Constraint::Length(header_height),
        Constraint::Min(1),
        Constraint::Length(1),
        Constraint::Length(visible_editor as u16 + 2),
        Constraint::Length(1),
    ])
    .areas(area);

    let model = model
        .map(terminal_text)
        .unwrap_or_else(|| "Set with /model".into());
    let thread = chat
        .thread
        .map_or_else(|| "New thread".into(), |id| id.to_string());
    let mut context = vec![
        Span::raw(chat.project.as_str()),
        Span::styled("  ·  ", rail),
        Span::raw(model),
    ];
    let mut thread = vec![Span::raw("Thread  "), Span::raw(thread)];
    let rows = if show_logo {
        context.insert(0, Span::styled(BRAINTRUST_MARK[1], brand));
        thread.insert(0, Span::styled(BRAINTRUST_MARK[2], brand));
        vec![
            Line::from(Span::styled(BRAINTRUST_MARK[0], brand)),
            Line::from(context),
            Line::from(thread),
        ]
    } else {
        context.insert(0, Span::raw("  "));
        thread.insert(0, Span::raw("  "));
        vec![Line::from(context), Line::from(thread)]
    };
    frame.render_widget(
        Paragraph::new(rows)
            .style(secondary)
            .block(Block::new().borders(Borders::BOTTOM).border_style(rail)),
        header,
    );

    let rows = if chat.entries.is_empty() {
        vec![
            Line::default(),
            Line::from(Span::styled("   Ask Loop about this project", accent)),
        ]
    } else {
        let end = chat.presented.unwrap_or(chat.entries.len());
        chat.transcript.visible(&chat.entries[..end], log)
    };
    frame.render_widget(Paragraph::new(rows), log);
    if let Some(mut state) = chat.transcript.scrollbar() {
        let bar = Scrollbar::new(ScrollbarOrientation::VerticalRight)
            .begin_symbol(None)
            .end_symbol(None)
            .track_style(rail)
            .thumb_style(muted);
        frame.render_stateful_widget(bar, log, &mut state);
    }

    let pending = chat.pending.len();
    let composer_style = if dialoguer::console::colors_enabled() {
        Style::default().bg(Color::Indexed(236)).fg(Color::White)
    } else {
        Style::default()
    };
    let editor_offset = cursor_line.saturating_sub(visible_editor.saturating_sub(1));
    let contents = if !chat.busy && chat.editor.input.is_empty() {
        vec![Line::from(Span::styled("Write a message…", muted))]
    } else {
        compose
            .into_iter()
            .skip(editor_offset)
            .take(visible_editor)
            .map(Line::from)
            .collect()
    };
    frame.render_widget(
        Paragraph::new(contents)
            .style(composer_style)
            .block(Block::new().padding(Padding::new(3, 3, 1, 1))),
        composer,
    );
    let review_style = tone(Color::LightYellow);
    let mut footer_text = vec![Span::raw("  ")];
    let review_size = (
        area.width.saturating_sub(2).min(82),
        area.height.saturating_sub(2).min(24),
    );
    let can_review = review_size.0 >= 34 && review_size.1 >= 8;
    let shortcuts = if chat.resume.is_some() {
        "/resume  follow current turn    Ctrl+C  exit"
    } else if chat.submitting && !chat.busy {
        "Check the last submission in Loop"
    } else if pending > 0 && !can_review {
        "Resize to review approval"
    } else if pending > 0 {
        footer_text.push(Span::styled(
            format!("{pending} awaiting review    "),
            review_style,
        ));
        "Ctrl+R  review action    Wheel/PgUp/PgDn  scroll    Ctrl+C  exit"
    } else if let Some(status) = chat.status {
        footer_text.push(Span::styled(format!("{status}    "), secondary));
        "Wheel/PgUp/PgDn  scroll    Ctrl+C  detach and exit"
    } else if suggestions.first().is_some_and(|item| item.path.is_some()) {
        "↑/↓  choose    Tab  complete or attach    Esc  close"
    } else if !suggestions.is_empty() {
        "↑/↓  choose    Tab  complete    Enter  run    Esc  close"
    } else {
        "Enter  send    Shift+Enter  newline    Wheel/PgUp/PgDn  scroll    /help"
    };
    footer_text.push(Span::styled(shortcuts, secondary));
    frame.render_widget(Paragraph::new(Line::from(footer_text)), footer);

    if let Some(approval) = chat.review.as_ref().and_then(|id| chat.pending.get(id)) {
        let size = review_size;
        if !can_review {
            return;
        }
        let card = Rect::new(
            area.x + (area.width - size.0) / 2,
            area.y + (area.height - size.1) / 2,
            size.0,
            size.1,
        );
        let block = Block::bordered()
            .border_style(review_style)
            .padding(Padding::horizontal(2))
            .title(Span::styled(" Review requested action ", review_style));
        let inner = block.inner(card);
        let [body, decisions] =
            Layout::vertical([Constraint::Min(1), Constraint::Length(1)]).areas(inner);
        let reason = approval
            .justification
            .as_ref()
            .or(approval.message.as_ref());
        let mut text = approval
            .tool_name
            .as_deref()
            .map(terminal_text)
            .unwrap_or_else(|| "Tool action".into());
        if let Some(reason) = reason {
            text.push_str("\n\n");
            text.push_str(&terminal_text(reason));
        }
        if !approval.request.is_null() {
            text.push_str("\n\n");
            text.push_str(&approval.request.to_string());
        }
        let lines = wrap_body(&text, usize::from(body.width));
        chat.review_scroll = chat
            .review_scroll
            .min(lines.len().saturating_sub(usize::from(body.height)));
        frame.render_widget(Clear, card);
        frame.render_widget(block, card);
        frame.render_widget(
            Paragraph::new(
                lines
                    .into_iter()
                    .skip(chat.review_scroll)
                    .take(usize::from(body.height))
                    .map(Line::from)
                    .collect::<Vec<_>>(),
            ),
            body,
        );
        frame.render_widget(
            Paragraph::new(Span::styled("Y allow   N deny   Esc back", review_style)),
            decisions,
        );
        chat.review_rendered = true;
    } else {
        if !chat.busy && !suggestions.is_empty() {
            let count = suggestions.len();
            let height = (count as u16).min(5).min(composer.y - log.y);
            let menu = Rect::new(composer.x, composer.y - height, composer.width, height);
            let offset = chat.editor.completion_offset(usize::from(height), count);
            let rows = suggestions
                .iter()
                .enumerate()
                .skip(offset)
                .take(usize::from(height))
                .map(|(index, item)| {
                    let active = index + 1 == selected;
                    let indicator = if active { " › " } else { "   " };
                    let mut spans = vec![
                        Span::raw(indicator),
                        Span::raw(item.name.as_str()),
                        Span::styled(item.parameter, secondary),
                    ];
                    if !item.description.is_empty() {
                        spans.extend([Span::raw("  "), Span::raw(item.description)]);
                    }
                    let row = Line::from(spans);
                    if active {
                        row.style(Style::default().add_modifier(Modifier::REVERSED))
                    } else {
                        row
                    }
                })
                .collect::<Vec<_>>();
            frame.render_widget(Clear, menu);
            frame.render_widget(Paragraph::new(rows).style(composer_style), menu);
            if count > usize::from(height) {
                let bar = Scrollbar::new(ScrollbarOrientation::VerticalRight)
                    .begin_symbol(None)
                    .end_symbol(None)
                    .track_style(rail)
                    .thumb_style(secondary);
                let mut state =
                    ratatui::widgets::ScrollbarState::new(count - usize::from(height) + 1)
                        .position(offset)
                        .viewport_content_length(usize::from(height));
                frame.render_stateful_widget(bar, menu, &mut state);
            }
            chat.completion_area = Some(menu);
        }
        frame.set_cursor_position(Position::new(
            composer.x + 3 + cursor_column as u16,
            composer.y + 1 + cursor_line.saturating_sub(editor_offset) as u16,
        ));
    }
}

pub(super) fn tone(color: Color) -> Style {
    if dialoguer::console::colors_enabled() {
        Style::default().fg(color)
    } else {
        Style::default()
    }
}

fn wrap_editor(text: &str, width: usize) -> Vec<String> {
    text.split('\n')
        .flat_map(|line| wrap(line, width, false))
        .collect()
}

pub(super) fn wrap_body(text: &str, width: usize) -> Vec<String> {
    text.split('\n')
        .flat_map(|line| wrap(line, width.max(1), true))
        .collect()
}

fn wrap(mut line: &str, width: usize, words: bool) -> Vec<String> {
    let mut rows = Vec::new();
    loop {
        let mut cells = 0;
        let mut fit = 0;
        let mut space = None;
        for (index, ch) in line.char_indices() {
            cells += ch.width().unwrap_or_default();
            if cells > width && fit > 0 {
                break;
            }
            if ch.is_whitespace() && index > 0 {
                space = Some(index);
            }
            fit = index + ch.len_utf8();
        }
        if fit == line.len() {
            break;
        }
        let split = if words { space.unwrap_or(fit) } else { fit };
        rows.push(line[..split].to_owned());
        line = if words {
            line[split..].trim_start()
        } else {
            &line[split..]
        };
    }
    rows.push(line.to_owned());
    rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossterm::event::{
        KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
    };
    use ratatui::{backend::TestBackend, Terminal};
    use serde_json::json;

    use crate::loop_cmd::chat::state::{Entry, ReviewAction};
    use crate::loop_cmd::runtime::Event;

    fn draw_chat(chat: &mut Chat, width: u16, height: u16) -> String {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal
            .draw(|frame| draw(frame, chat, Some("test-model")))
            .unwrap();
        let buffer = terminal.backend().buffer();
        (0..height)
            .map(|y| {
                let mut row: String = (0..width).map(|x| buffer[(x, y)].symbol()).collect();
                row.push('\n');
                row
            })
            .collect()
    }

    #[test]
    fn presents_saved_markdown_blocks_once_in_order() {
        let mut chat = Chat::new("test-project".into());
        chat.presented = Some(0);
        let event = |data| Event {
            id: "test-event".into(),
            turn_id: None,
            session_id: None,
            data,
        };
        let suffix = event(serde_json::json!({
            "type": "lingua_stream_chunk",
            "chunk": {"choices": [{"delta": {"content": "tail of a link"}}]},
        }));
        chat.show_event(&suffix, true);
        assert!(!chat.present_next_block());
        assert!(!draw_chat(&mut chat, 80, 30).contains("tail of a link"));

        let saved = event(serde_json::json!({
            "type": "messages",
            "messages": [{
                "role": "assistant",
                "content": concat!(
                    "## Summary\n\n",
                    "| Name | Count |\n| --- | ---: |\n| Agent | 4 |\n\n",
                    "1. [First trace][trace]\n2. Second trace\n\n",
                    "[trace]: https://example.com/trace\n",
                ),
            }],
        }));
        chat.show_event(&saved, true);
        assert!(chat.present_next_block());
        let first = draw_chat(&mut chat, 80, 30);
        assert!(first.contains("Summary"));
        assert!(!first.contains("Count"));
        assert!(!first.contains("trace"));

        assert!(chat.present_next_block());
        let second = draw_chat(&mut chat, 80, 30);
        assert!(second.contains("Summary"));
        assert!(second.contains("Count"));
        assert!(second.contains("Agent"));
        assert!(second.contains('┼'));
        assert!(!second.contains("First trace"));

        chat.show_event(&suffix, true);
        assert!(chat.present_next_block());
        let complete = draw_chat(&mut chat, 80, 30);
        assert!(complete.contains("1. First trace"));
        assert!(complete.contains("2. Second trace"));
        assert!(!complete.contains("tail of a link"));
        let rows: Vec<_> = complete.lines().collect();
        let heading = rows.iter().position(|row| row.contains("Summary")).unwrap();
        let first_item = rows
            .iter()
            .position(|row| row.contains("First trace"))
            .unwrap();
        assert_eq!(
            rows[heading..first_item],
            second
                .lines()
                .skip(heading)
                .take(first_item - heading)
                .collect::<Vec<_>>()
        );
        assert!(!chat.present_next_block());
    }

    #[test]
    fn draws_user_loop_and_tools_with_distinct_markers() {
        let mut chat = Chat::new("test-project".into());
        chat.add(Entry::user("What changed?".into()));
        chat.entries
            .extend(Entry::reply("I checked the recent traces."));
        let tool_event = |id: &str, data| Event {
            id: id.into(),
            turn_id: None,
            session_id: None,
            data,
        };
        chat.show_event(
            &tool_event(
                "request",
                json!({
                    "type": "tool_requested",
                    "tool_call_id": "call-1",
                    "request": {"function_name": "check_traces", "arguments": "test input"},
                }),
            ),
            true,
        );
        let running = draw_chat(&mut chat, 80, 26);
        assert!(chat.transcript.animating());
        let tool_row = running
            .lines()
            .position(|line| line.contains("check_traces"))
            .unwrap();
        assert!(running.lines().nth(tool_row - 1).unwrap().trim().is_empty());
        let click = MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 4,
            row: tool_row as u16,
            modifiers: KeyModifiers::NONE,
        };
        chat.mouse(MouseEvent {
            row: click.row - 1,
            ..click
        });
        assert!(!draw_chat(&mut chat, 80, 26).contains("test input"));
        chat.mouse(click);
        let expanded = draw_chat(&mut chat, 80, 26);
        assert!(expanded.lines().any(|line| line.trim() == "Input"));
        assert!(expanded.lines().any(|line| line.trim() == "Output"));
        assert!(expanded.contains("test input"));
        assert!(expanded.contains("Running…"));
        chat.show_event(
            &tool_event(
                "result",
                json!({
                    "type": "tool_result",
                    "tool_call_id": "call-1",
                    "result": {"output": "raw payload"},
                }),
            ),
            true,
        );
        let completed = draw_chat(&mut chat, 80, 26);
        assert!(completed.contains("✓ ⌄ check_traces"));
        assert!(completed.contains("raw payload"));
        assert!(!chat.transcript.animating());
        chat.mouse(click);
        chat.show_event(
            &tool_event(
                "request-2",
                json!({
                    "type": "tool_requested", "tool_call_id": "call-2",
                    "request": {"function_name": "compare_latency"},
                }),
            ),
            false,
        );
        chat.show_event(
            &tool_event(
                "result-2",
                json!({
                    "type": "tool_result", "tool_call_id": "call-2",
                    "result": {"isError": true, "error": "test failure"},
                }),
            ),
            false,
        );
        let view = draw_chat(&mut chat, 80, 26);
        assert!(view.starts_with(" ⣤⣿⣷⢰⣿⣧⡄ "));
        assert!(view.contains(" ⣉⣿⠶⠰⢾⣏⡁ test-project"));
        assert!(view.contains(" ⠛⣿⡿⠸⣿⡟⠃ Thread"));
        assert!(draw_chat(&mut chat, 40, 23).starts_with("  test-project"));
        assert!(view.contains("▌ You"));
        assert!(view.contains("● Loop"));
        assert!(view
            .lines()
            .zip(view.lines().skip(1))
            .any(|(first, second)| first.starts_with(" ✓ › check_traces")
                && second.starts_with(" × › compare_latency")));
        assert!(!view.contains("Result received"));
        assert!(!view.contains("Tool  "));
        assert!(view.contains("\n   Write a message…"));
        assert!(view.contains("Shift+Enter  newline"));
        assert!(!view.contains(" Message "));
        assert!(!view.contains(" Ready "));
        assert!(!view.contains("raw payload"));
    }

    #[test]
    fn wheel_scrolls_the_transcript_and_control_end_returns_to_live_output() {
        let mut chat = Chat::new("test-project".into());
        for index in 0..20 {
            chat.entries.extend(Entry::reply(&format!("Reply {index}")));
        }
        let wheel = |row| MouseEvent {
            kind: MouseEventKind::ScrollUp,
            column: 5,
            row,
            modifiers: KeyModifiers::NONE,
        };
        let tail = draw_chat(&mut chat, 80, 15);
        let rows: Vec<_> = tail.lines().collect();
        assert!(rows[9].contains("Reply 19"));
        assert!(rows[10].trim().is_empty());
        assert!(rows[12].contains("Write a message…"));
        let compact = draw_chat(&mut chat, 24, 9);
        let rows: Vec<_> = compact.lines().collect();
        assert!(rows[3].contains("Reply 19"));
        assert!(rows[4].trim().is_empty());
        assert!(rows[6].contains("Write a message…"));
        draw_chat(&mut chat, 80, 15);
        chat.mouse(wheel(13));
        assert_eq!(draw_chat(&mut chat, 80, 15), tail);
        chat.mouse(wheel(7));
        assert!(!draw_chat(&mut chat, 80, 15).contains("Reply 19"));
        assert!(chat.navigation(KeyEvent::new(KeyCode::End, KeyModifiers::CONTROL)));
        assert_eq!(draw_chat(&mut chat, 80, 15), tail);
    }

    #[test]
    fn slash_menu_overlays_the_gap_and_previews_the_selection() {
        let mut chat = Chat::new("test-project".into());
        chat.editor.insert("/h");
        let draft = draw_chat(&mut chat, 80, 15);
        assert!(draft
            .lines()
            .nth(10)
            .unwrap()
            .contains("/harness <HARNESS>"));
        assert!(draft.lines().nth(12).unwrap().contains("/h "));
        chat.editor
            .completion_key(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        let selected = draw_chat(&mut chat, 80, 15);
        assert!(selected.lines().nth(12).unwrap().contains("/help"));
        chat.editor
            .completion_key(KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE));
        let dismissed = draw_chat(&mut chat, 80, 15);
        assert!(dismissed.lines().nth(10).unwrap().trim().is_empty());
        assert!(dismissed.lines().nth(12).unwrap().contains("/h "));
    }

    #[test]
    fn slash_menu_is_full_width_and_scrolls_without_a_draft_row() {
        let mut chat = Chat::new("test-project".into());
        chat.editor.insert("/");
        let initial = draw_chat(&mut chat, 80, 15);
        assert_eq!(chat.completion_area, Some(Rect::new(0, 6, 80, 5)));
        assert!(!initial.contains("Current text"));
        assert!(!initial.contains(" › /"));
        assert!(!initial.contains("/quit"));

        chat.mouse(MouseEvent {
            kind: MouseEventKind::ScrollDown,
            column: 50,
            row: 8,
            modifiers: KeyModifiers::NONE,
        });
        let scrolled = draw_chat(&mut chat, 80, 15);
        assert!(scrolled.lines().nth(10).unwrap().contains("/resume"));
        assert!(!scrolled.contains(" › /"));

        chat.editor
            .completion_key(KeyEvent::new(KeyCode::Up, KeyModifiers::NONE));
        assert!(draw_chat(&mut chat, 80, 15).contains(" › /quit"));
        chat.editor
            .completion_key(KeyEvent::new(KeyCode::Down, KeyModifiers::NONE));
        let draft = draw_chat(&mut chat, 80, 15);
        assert!(!draft.contains(" › /"));
        assert!(draft.lines().nth(12).unwrap().starts_with("   / "));
    }

    #[test]
    fn reopening_restores_only_pending_approvals_and_appends_new_events_once() {
        let mut chat = Chat::new("test-project".into());
        let event = |id: &str, data| Event {
            id: id.into(),
            turn_id: Some("turn".into()),
            session_id: Some("session".into()),
            data,
        };
        let approval = |id: &str| {
            event(
                id,
                json!({"type": "custom",
                    "event_type": "agent_runtime.approval_requested",
                    "payload": {"approval_id": id, "tool_name": "test-tool"}}),
            )
        };
        let message = |id: &str, content: &str| {
            event(
                id,
                json!({"type": "messages",
                    "messages": [{"role": "assistant", "content": content}]}),
            )
        };
        let snapshot = message("event-5", "Original answer");
        let events = [
            approval("decided"),
            event(
                "response",
                json!({"type": "custom",
                "event_type": "agent_runtime.approval_response",
                "payload": {"approval_id": "decided"}}),
            ),
            approval("waiting"),
            snapshot.clone(),
            message("event-6", "New answer"),
        ];
        chat.restore_history(&[snapshot], "turn", &events, true);
        chat.busy = true;
        let view = draw_chat(&mut chat, 80, 30);
        assert_eq!(view.matches("Original answer").count(), 1);
        assert_eq!(view.matches("New answer").count(), 1);
        assert!(view.find("Original answer").unwrap() < view.find("New answer").unwrap());
        assert!(view.contains("1 awaiting review"));
        assert_eq!(chat.turn.as_deref(), Some("turn"));
        assert!(chat.pending.contains_key("waiting"));
        assert!(!chat.pending.contains_key("decided"));
    }

    #[test]
    fn reopening_displays_fetched_turn_events_outside_the_snapshot() {
        let mut chat = Chat::new("test-project".into());
        let message = |id: &str, turn: &str, content: &str| Event {
            id: id.into(),
            turn_id: Some(turn.into()),
            session_id: Some("session".into()),
            data: json!({"type": "messages",
                "messages": [{"role": "assistant", "content": content}]}),
        };
        let snapshot = message("event-2", "other-turn", "Snapshot answer");
        let events = [
            message("event-1", "turn", "Recovered earlier answer"),
            message("event-3", "turn", "Recovered later answer"),
        ];
        chat.restore_history(&[snapshot], "turn", &events, true);
        let view = draw_chat(&mut chat, 80, 30);
        let earlier = view
            .find("Recovered earlier answer")
            .expect("older recovered reply is visible");
        let snapshot = view.find("Snapshot answer").unwrap();
        let later = view
            .find("Recovered later answer")
            .expect("newer recovered reply is visible");
        assert!(earlier < snapshot && snapshot < later);
    }

    #[test]
    fn switching_from_pi_exposes_discovered_codex_models() {
        use crate::loop_cmd::chat::{apply_discovery, choose_default, slash_command};
        use crate::loop_cmd::models::{ModelChoice, ModelDiscovery};
        use crate::loop_cmd::{Harness, Settings};

        let mut chat = Chat::new("test-project".into());
        let mut settings = Settings {
            harness: Some(Harness::Pi),
            model: None,
            endpoint: None,
            trace_parent: None,
        };
        let model = ModelChoice {
            model: "test-codex-model".into(),
            endpoint: None,
        };
        assert!(apply_discovery(
            Ok(Ok(ModelDiscovery {
                choices: vec![model.clone()],
                default: Some(model)
            })),
            &mut chat,
            &mut settings,
            true,
        )
        .is_none());
        assert!(settings.model.is_none());
        chat.editor.insert("/model test");
        assert!(!draw_chat(&mut chat, 80, 20).contains("test-codex-model"));
        let mut use_default = true;
        slash_command(&mut settings, &mut chat, "/harness codex", &mut use_default).unwrap();
        assert!(draw_chat(&mut chat, 80, 20).contains("test-codex-model"));
        choose_default(&chat, &mut settings);
        assert_eq!(settings.model.as_deref(), Some("test-codex-model"));
    }

    #[test]
    fn model_clear_restores_the_org_default_before_or_after_discovery() {
        use crate::loop_cmd::chat::{apply_discovery, slash_command};
        use crate::loop_cmd::models::{ModelChoice, ModelDiscovery};
        use crate::loop_cmd::Settings;

        let default = ModelChoice {
            model: "braintrust/test-default".into(),
            endpoint: None,
        };
        let mut chat = Chat::new("test-project".into());
        let mut settings = Settings {
            harness: None,
            model: Some("explicit-model".into()),
            endpoint: Some("explicit-endpoint".into()),
            trace_parent: None,
        };
        let mut use_default = false;
        slash_command(&mut settings, &mut chat, "/model clear", &mut use_default).unwrap();
        assert!(use_default);
        assert!(settings.model.is_none());
        assert!(settings.endpoint.is_none());
        assert!(apply_discovery(
            Ok(Ok(ModelDiscovery {
                choices: vec![default.clone()],
                default: Some(default),
            })),
            &mut chat,
            &mut settings,
            use_default
        )
        .is_none());
        assert_eq!(
            settings.selection().unwrap().model,
            "braintrust/test-default"
        );

        slash_command(&mut settings, &mut chat, "/model custom", &mut use_default).unwrap();
        assert!(!use_default);
        slash_command(&mut settings, &mut chat, "/model clear", &mut use_default).unwrap();
        assert!(use_default);
        assert_eq!(
            settings.selection().unwrap().model,
            "braintrust/test-default"
        );
    }

    #[test]
    fn approval_requires_a_visible_review_then_a_decision() {
        let mut chat = Chat::new("test-project".into());
        chat.busy = true;
        chat.show_event(&Event {
            id: "event".into(),
            turn_id: Some("turn".into()),
            session_id: Some("session".into()),
            data: json!({
                "type": "custom",
                "event_type": "agent_runtime.approval_requested",
                "payload": {"approval_id": "approval", "tool_name": "write_note",
                    "justification": "Send the review note", "request": {"arguments": "draft text"}},
            }),
        }, true);
        assert!(draw_chat(&mut chat, 76, 22).contains("1 awaiting review    Ctrl+R"));
        let yes = KeyEvent::new(KeyCode::Char('y'), KeyModifiers::NONE);
        assert!(matches!(chat.review_key(yes), ReviewAction::None));
        chat.review_key(KeyEvent::new(KeyCode::Char('r'), KeyModifiers::CONTROL));
        assert!(matches!(chat.review_key(yes), ReviewAction::None));
        assert!(draw_chat(&mut chat, 30, 12).contains("Resize to"));
        assert!(matches!(chat.review_key(yes), ReviewAction::None));
        let view = draw_chat(&mut chat, 40, 20);
        assert!(view.contains("Review requested action"));
        assert!(view.contains("draft text"));
        assert!(matches!(chat.review_key(yes),
            ReviewAction::Decide { approval_id, approved: true } if approval_id == "approval"));
        assert!(matches!(chat.review_key(yes), ReviewAction::None));
    }

    #[test]
    fn long_composer_input_wraps_without_splitting_unicode() {
        assert_eq!(
            wrap_editor("ab猫🙃語\nsecond", 4),
            ["ab猫", "🙃語", "seco", "nd"]
        );
    }
}

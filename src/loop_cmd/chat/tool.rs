use ratatui::{
    style::{Color, Style},
    text::{Line, Span},
};
use serde_json::Value;
use unicode_width::UnicodeWidthChar;

use super::render::{tone, wrap_body};
use crate::loop_cmd::output::terminal_text;

const DETAIL_INSET: &str = "     ";

pub(super) struct ToolCall {
    pub(super) request: Value,
    pub(super) state: ToolState,
    pub(super) expanded: bool,
}

pub(super) enum ToolState {
    Running,
    Unreported,
    Finished(Value),
}

impl ToolCall {
    pub(super) fn tool_rows(&self, title: &str, width: usize) -> Vec<Line<'static>> {
        let muted = tone(Color::Indexed(245));
        let (marker, style) = match &self.state {
            ToolState::Running => ("⠋", muted),
            ToolState::Unreported => ("·", muted),
            ToolState::Finished(result) if failed(result) => ("×", tone(Color::LightRed)),
            ToolState::Finished(_) => ("✓", tone(Color::LightGreen)),
        };
        let disclosure = if self.expanded { "⌄ " } else { "› " };
        let mut rows = vec![Line::from(vec![
            Span::raw(" "),
            Span::styled(marker, style),
            Span::styled(" ", muted),
            Span::styled(disclosure, muted),
            Span::styled(title.to_owned(), muted),
        ])];
        if self.expanded {
            let request = self.request.get("arguments").unwrap_or(&self.request);
            let width = width.saturating_sub(2).max(1);
            rows.extend([Line::default(), detail_label("Input", muted)]);
            rows.extend(detail(request, width, muted));
            rows.extend([Line::default(), detail_label("Output", muted)]);
            match &self.state {
                ToolState::Running => rows.push(detail_label("Running…", muted)),
                ToolState::Unreported => rows.push(detail_label("No result recorded", muted)),
                ToolState::Finished(result) => rows.extend(detail(result, width, muted)),
            }
            rows.push(Line::default());
        }
        rows
    }
}

fn failed(result: &Value) -> bool {
    result.get("isError").and_then(Value::as_bool) == Some(true)
        || result.get("type").and_then(Value::as_str) == Some("frontend_tool_error")
        || result.get("error").is_some_and(|error| !error.is_null())
}

fn detail_label(text: &str, style: Style) -> Line<'static> {
    Line::from(Span::styled(format!("{DETAIL_INSET}{text}"), style))
}

fn detail(value: &Value, width: usize, muted: Style) -> Vec<Line<'static>> {
    let parsed;
    let value = if let Some(text) = value.as_str() {
        parsed = match serde_json::from_str::<Value>(text) {
            Ok(value) => value,
            Err(_) => {
                return wrap_body(&terminal_text(text), width)
                    .iter()
                    .map(|line| detail_label(line, muted))
                    .collect();
            }
        };
        &parsed
    } else {
        value
    };
    let json = serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string());
    json.lines()
        .flat_map(|line| json_rows(line, width, muted))
        .collect()
}

fn json_rows(mut text: &str, width: usize, muted: Style) -> Vec<Line<'static>> {
    let mut rows = Vec::new();
    let mut spans = vec![Span::raw(DETAIL_INSET)];
    let mut columns = 0;
    while !text.is_empty() {
        let (token, rest, color) = json_token(text);
        text = rest;
        let style = color.map_or(muted, tone);
        let mut start = 0;
        for (index, ch) in token.char_indices() {
            let cells = ch.width().unwrap_or_default();
            if columns + cells > width && columns > 0 {
                if start < index {
                    spans.push(Span::styled(token[start..index].to_owned(), style));
                }
                rows.push(Line::from(std::mem::replace(
                    &mut spans,
                    vec![Span::raw(DETAIL_INSET)],
                )));
                start = index;
                columns = 0;
            }
            columns += cells;
        }
        spans.push(Span::styled(token[start..].to_owned(), style));
    }
    rows.push(Line::from(spans));
    rows
}

// The text comes from serde_json, so strings are closed and literals are valid.
fn json_token(text: &str) -> (&str, &str, Option<Color>) {
    let first = text.as_bytes()[0];
    let (end, color) = match first {
        b'"' => {
            let mut escaped = false;
            let end = text
                .bytes()
                .enumerate()
                .skip(1)
                .find_map(|(index, byte)| {
                    if byte == b'"' && !escaped {
                        return Some(index + 1);
                    }
                    escaped = byte == b'\\' && !escaped;
                    None
                })
                .unwrap_or(text.len());
            let color = if text[end..].trim_start().starts_with(':') {
                Color::LightCyan
            } else {
                Color::LightGreen
            };
            (end, Some(color))
        }
        b'-' | b'0'..=b'9' | b't' | b'f' | b'n' => {
            let end = text
                .find(|ch: char| ch.is_whitespace() || matches!(ch, ',' | ']' | '}'))
                .unwrap_or(text.len());
            let color = if matches!(first, b't' | b'f' | b'n') {
                Color::LightMagenta
            } else {
                Color::LightYellow
            };
            (end, Some(color))
        }
        _ => (
            text.find(|ch: char| !matches!(ch, ' ' | '{' | '}' | '[' | ']' | ',' | ':'))
                .unwrap_or(text.len())
                .max(1),
            None,
        ),
    };
    let (token, rest) = text.split_at(end);
    (token, rest, color)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_tokens_distinguish_keys_strings_numbers_and_literals() {
        let mut text = r#""key\"": "λ\\", -2.5e3, true, null"#;
        let mut colored = Vec::new();
        while !text.is_empty() {
            let (token, rest, color) = json_token(text);
            if let Some(color) = color {
                colored.push((token, color));
            }
            text = rest;
        }
        assert_eq!(
            colored,
            [
                (r#""key\"""#, Color::LightCyan),
                (r#""λ\\""#, Color::LightGreen),
                ("-2.5e3", Color::LightYellow),
                ("true", Color::LightMagenta),
                ("null", Color::LightMagenta),
            ]
        );
        let width = 9;
        let rows = detail(
            &Value::String(r#"{"key":"漢字 and spaces"}"#.into()),
            width,
            Style::default(),
        );
        assert!(rows.len() > 3);
        assert!(rows
            .iter()
            .all(|row| row.width() <= DETAIL_INSET.len() + width));
    }
}

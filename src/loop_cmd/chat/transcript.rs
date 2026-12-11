use std::collections::BTreeSet;

use ratatui::{
    layout::{Position, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
};

use super::{markdown, render, Entry, Role};

#[derive(Default)]
pub(super) struct Transcript {
    width: usize,
    entries: Vec<(usize, Vec<Line<'static>>)>,
    dirty: BTreeSet<usize>,
    area: Rect,
    top: Option<usize>,
}

impl Transcript {
    pub(super) fn invalidate(&mut self, index: usize) {
        self.dirty.insert(index);
    }

    pub(super) fn follow(&mut self) {
        self.top = None;
    }

    pub(super) fn contains(&self, column: u16, row: u16) -> bool {
        self.area.contains(Position::new(column, row))
    }

    pub(super) fn page_size(&self) -> usize {
        usize::from(self.area.height).saturating_sub(2).max(1)
    }

    pub(super) fn scroll(&mut self, up: bool, rows: usize) {
        let bottom = self.bottom();
        let top = self.top.unwrap_or(bottom);
        let next = if up {
            top.saturating_sub(rows)
        } else {
            top.saturating_add(rows).min(bottom)
        };
        self.top = (next < bottom).then_some(next);
    }

    pub(super) fn visible(&mut self, entries: &[Entry], area: Rect) -> Vec<Line<'static>> {
        let width = usize::from(area.width.saturating_sub(6)).clamp(1, 112);
        let resized = width != self.width;
        // Retain the same entry and row if earlier content reflows.
        let anchor = self.top.and_then(|top| {
            let index = self.entries.partition_point(|(end, _)| *end <= top);
            self.entries
                .get(index)
                .map(|(end, lines)| (index, top - (end - lines.len())))
        });
        if resized {
            self.width = width;
            self.entries.clear();
            self.dirty.clear();
        }
        self.layout(entries);
        if let Some((index, row)) = anchor {
            let (end, lines) = &self.entries[index];
            self.top = Some(end - lines.len() + row.min(lines.len().saturating_sub(1)));
        }
        self.area = area;
        let bottom = self.bottom();
        let top = self.top.unwrap_or(bottom).min(bottom);
        let first = self.entries.partition_point(|(end, _)| *end <= top);
        let mut skip = top.saturating_sub(
            first
                .checked_sub(1)
                .map_or(0, |index| self.entries[index].0),
        );

        let mut visible = Vec::with_capacity(usize::from(area.height));
        for (_, lines) in &self.entries[first..] {
            let space = usize::from(area.height) - visible.len();
            visible.extend(lines.iter().skip(skip).take(space).cloned());
            if visible.len() == usize::from(area.height) {
                break;
            }
            skip = 0;
        }
        visible
    }

    pub(super) fn scrollbar(&self) -> Option<ratatui::widgets::ScrollbarState> {
        let bottom = self.bottom();
        (bottom > 0).then(|| {
            ratatui::widgets::ScrollbarState::new(bottom + 1)
                .position(self.top.unwrap_or(bottom).min(bottom))
                .viewport_content_length(usize::from(self.area.height))
        })
    }

    fn layout(&mut self, entries: &[Entry]) {
        let first_changed = self
            .dirty
            .first()
            .copied()
            .map_or(self.entries.len(), |index| index.min(self.entries.len()));
        for index in std::mem::take(&mut self.dirty) {
            if let Some((_, rows)) = self.entries.get_mut(index) {
                *rows = entry_rows(&entries[index], self.width);
            }
        }
        self.entries.extend(
            entries[self.entries.len()..]
                .iter()
                .map(|entry| (0, entry_rows(entry, self.width))),
        );
        let mut end = first_changed
            .checked_sub(1)
            .map_or(0, |index| self.entries[index].0);
        for (offset, rows) in &mut self.entries[first_changed..] {
            end += rows.len();
            *offset = end;
        }
    }

    fn bottom(&self) -> usize {
        self.entries.last().map_or(0, |(end, _)| {
            end.saturating_sub(usize::from(self.area.height))
        })
    }
}

fn entry_rows(entry: &Entry, width: usize) -> Vec<Line<'static>> {
    let (color, marker) = match entry.role {
        Role::User => (Color::LightBlue, " ▌ "),
        Role::Loop => (Color::LightGreen, " ● "),
        Role::Tool => (Color::LightYellow, " ◇ "),
        Role::Notice => (Color::Gray, " · "),
    };
    let style = render::tone(color);
    let mut rows = vec![Line::default()];
    rows.extend(
        render::wrap_body(&entry.title, width)
            .into_iter()
            .enumerate()
            .map(|(index, title)| {
                Line::from(vec![
                    Span::styled(if index == 0 { marker } else { "   " }, style),
                    Span::styled(title, style.add_modifier(Modifier::BOLD)),
                ])
            }),
    );
    let body = if entry.role == Role::Loop {
        markdown::lines(&entry.text, width, render::tone(Color::LightCyan))
    } else {
        let style = if entry.role == Role::Tool {
            render::tone(Color::Gray)
        } else {
            Style::default()
        };
        render::wrap_body(&entry.text, width)
            .into_iter()
            .map(|text| Line::from(Span::styled(text, style)))
            .collect()
    };
    let inset = if entry.role == Role::User {
        " ▏ "
    } else {
        "   "
    };
    rows.extend(body.into_iter().map(|mut row| {
        row.spans.insert(0, Span::styled(inset, style));
        row
    }));
    rows
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(lines: &[Line<'_>]) -> Vec<String> {
        lines
            .iter()
            .map(|line| {
                line.spans
                    .iter()
                    .map(|span| span.content.as_ref())
                    .collect()
            })
            .collect()
    }

    #[test]
    fn scroll_keeps_the_visible_rows_anchored_during_streaming() {
        let area = Rect::new(0, 2, 50, 8);
        let mut entries: Vec<_> = (0..1000)
            .map(|index| Entry::message(Role::Loop, format!("Reply {index}")))
            .collect();
        let mut transcript = Transcript::default();
        let initial = transcript.visible(&entries, area);
        assert_eq!(initial.len(), 8);
        assert!(texts(&initial)
            .iter()
            .any(|line| line.ends_with("Reply 999")));

        transcript.scroll(true, 50);
        let pinned = texts(&transcript.visible(&entries, area));
        let old_rows = transcript.entries[0].1.as_ptr();
        entries.push(Entry::message(Role::Loop, "Streaming".into()));
        entries.push(Entry::message(Role::Loop, "More text".into()));
        transcript.invalidate(1001);
        assert_eq!(texts(&transcript.visible(&entries, area)), pinned);
        assert_eq!(transcript.entries[0].1.as_ptr(), old_rows);
        assert!(transcript
            .entries
            .windows(2)
            .all(|pair| pair[0].0 < pair[1].0));

        entries[1001].text.push_str("\n\nStream complete");
        transcript.invalidate(1001);
        assert_eq!(texts(&transcript.visible(&entries, area)), pinned);
        entries[0].text.push_str("\n\nAn earlier entry grew");
        transcript.invalidate(0);
        assert_eq!(texts(&transcript.visible(&entries, area)), pinned);
        transcript.scroll(false, usize::MAX);
        assert!(texts(&transcript.visible(&entries, area))
            .iter()
            .any(|line| line.ends_with("Stream complete")));
    }

    #[test]
    fn markdown_styling_preserves_the_inset_on_wrapped_and_blank_rows() {
        let response = Entry::message(Role::Loop,
            "## Heading\n\n**Bold** *italic* and `code`\n\n- A list item long enough to wrap\n\n```text\n  example\n```".into());
        let rows = entry_rows(&response, 16);
        let rendered = texts(&rows);
        assert!(rendered.iter().any(|row| row.trim() == "Heading"));
        assert!(rendered.iter().any(|row| row.contains("• A list")));
        assert!(rendered.iter().any(|row| row == "       example"));
        assert!(rendered[2..].iter().all(|row| row.starts_with("   ")));
        let bold = rows
            .iter()
            .flat_map(|row| &row.spans)
            .find(|span| span.content == "Bold")
            .unwrap();
        assert!(bold.style.add_modifier.contains(Modifier::BOLD));
        assert!(!rendered
            .iter()
            .any(|row| row.contains("**") || row.contains("```")));
    }
}

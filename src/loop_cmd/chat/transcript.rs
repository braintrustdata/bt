use std::collections::BTreeSet;
use std::time::Instant;

use ratatui::{
    layout::{Position, Rect},
    style::{Color, Modifier},
    text::{Line, Span},
};

use super::markdown::RenderedLine;
use super::render;
use super::state::{Entry, Role};
use super::tool::ToolState;

const SPINNER: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

#[derive(Default)]
pub(super) struct Transcript {
    width: usize,
    entries: Vec<(usize, Vec<RenderedLine>)>,
    dirty: BTreeSet<usize>,
    area: Rect,
    top: Option<usize>,
    spinner_started: Option<Instant>,
    animating: bool,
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

    pub(super) fn hide(&mut self) {
        self.area = Rect::default();
        self.animating = false;
    }

    pub(super) fn animating(&self) -> bool {
        self.animating
    }

    pub(super) fn header_at(&self, column: u16, row: u16) -> Option<usize> {
        if !self.contains(column, row) || column == self.area.right().saturating_sub(1) {
            return None;
        }
        let row = self.viewport_top() + usize::from(row - self.area.y);
        let index = self.entries.partition_point(|(end, _)| *end <= row);
        let (end, lines) = self.entries.get(index)?;
        (row == end - lines.len() + header_offset(lines)).then_some(index)
    }

    pub(super) fn link_at(&self, column: u16, row: u16) -> Option<&str> {
        if !self.contains(column, row) || column == self.area.right().saturating_sub(1) {
            return None;
        }
        let row = self.viewport_top() + usize::from(row - self.area.y);
        let index = self.entries.partition_point(|(end, _)| *end <= row);
        let (end, lines) = self.entries.get(index)?;
        let line = lines.get(row - (end - lines.len()))?;
        let column = usize::from(column - self.area.x);
        line.links
            .iter()
            .find(|link| link.columns.contains(&column))
            .map(|link| link.target.as_ref())
    }

    pub(super) fn reserve_detail_space(&mut self, row: u16) {
        let available = self.area.bottom().saturating_sub(row + 1);
        let desired = 4.min(self.area.height.saturating_sub(1));
        self.top = Some(self.viewport_top() + usize::from(desired.saturating_sub(available)));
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
        let top = self.viewport_top();
        let first = self.entries.partition_point(|(end, _)| *end <= top);
        let mut skip = top.saturating_sub(
            first
                .checked_sub(1)
                .map_or(0, |index| self.entries[index].0),
        );

        let mut visible = Vec::with_capacity(usize::from(area.height));
        self.animating = false;
        for (index, (_, lines)) in self.entries.iter().enumerate().skip(first) {
            let space = usize::from(area.height) - visible.len();
            let start = visible.len();
            visible.extend(
                lines
                    .iter()
                    .skip(skip)
                    .take(space)
                    .map(|row| row.line.clone()),
            );
            if matches!(&entries[index].role, Role::Tool(tool) if matches!(tool.state, ToolState::Running))
            {
                if let Some(row) = header_offset(lines)
                    .checked_sub(skip)
                    .and_then(|offset| visible.get_mut(start + offset))
                {
                    let elapsed = self
                        .spinner_started
                        .get_or_insert_with(Instant::now)
                        .elapsed();
                    let frame = (elapsed.as_millis() / 80 % SPINNER.len() as u128) as usize;
                    row.spans[1].content = SPINNER[frame].into();
                    self.animating = true;
                }
            }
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
                .position(self.viewport_top())
                .viewport_content_length(usize::from(self.area.height))
        })
    }

    fn layout(&mut self, entries: &[Entry]) {
        let rows_at = |index: usize| {
            let entry = &entries[index];
            let mut rows = entry_rows(entry, self.width);
            if matches!(entry.role, Role::Tool(_))
                && index > 0
                && !matches!(entries[index - 1].role, Role::Tool(_))
            {
                rows.insert(0, RenderedLine::default());
            }
            rows
        };
        let first_changed = self
            .dirty
            .first()
            .copied()
            .map_or(self.entries.len(), |index| index.min(self.entries.len()));
        for index in std::mem::take(&mut self.dirty) {
            if let Some((_, rows)) = self.entries.get_mut(index) {
                *rows = rows_at(index);
            }
        }
        self.entries
            .extend((self.entries.len()..entries.len()).map(|index| (0, rows_at(index))));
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

    fn viewport_top(&self) -> usize {
        let bottom = self.bottom();
        self.top.unwrap_or(bottom).min(bottom)
    }
}

fn header_offset(rows: &[RenderedLine]) -> usize {
    usize::from(rows.first().is_some_and(|row| row.line.spans.is_empty()))
}

fn entry_rows(entry: &Entry, width: usize) -> Vec<RenderedLine> {
    let (color, marker) = match &entry.role {
        Role::User => (Color::LightBlue, " ▌ "),
        Role::Loop(_) => (Color::LightGreen, " ● "),
        Role::Tool(tool) => {
            return tool
                .tool_rows(&entry.title, width)
                .into_iter()
                .map(RenderedLine::from)
                .collect()
        }
        Role::Notice => (Color::Gray, " · "),
    };
    let style = render::tone(color);
    let mut rows = vec![if entry.title.is_empty() {
        Line::from("   ").into()
    } else {
        RenderedLine::default()
    }];
    if !entry.title.is_empty() {
        rows.extend(
            render::wrap_body(&entry.title, width)
                .into_iter()
                .enumerate()
                .map(|(index, title)| {
                    Line::from(vec![
                        Span::styled(if index == 0 { marker } else { "   " }, style),
                        Span::styled(title, style.add_modifier(Modifier::BOLD)),
                    ])
                    .into()
                }),
        );
    }
    let body = if let Role::Loop(block) = &entry.role {
        block.render(width)
    } else {
        render::wrap_body(&entry.text, width)
            .into_iter()
            .map(|text| RenderedLine::from(Line::from(text)))
            .collect()
    };
    let inset = if matches!(entry.role, Role::User) {
        " ▏ "
    } else {
        "   "
    };
    rows.extend(body.into_iter().map(|mut row| {
        row.line.spans.insert(0, Span::styled(inset, style));
        for link in &mut row.links {
            link.columns.start += 3;
            link.columns.end += 3;
        }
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
    fn scroll_keeps_the_visible_rows_anchored_as_blocks_are_added() {
        let area = Rect::new(0, 2, 50, 8);
        let mut entries: Vec<_> = (0..1000)
            .flat_map(|index| Entry::reply(&format!("Reply {index}")))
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
        entries.extend(Entry::reply("First block\n\nSecond block"));
        assert_eq!(texts(&transcript.visible(&entries, area)), pinned);
        assert_eq!(transcript.entries[0].1.as_ptr(), old_rows);
        assert!(transcript
            .entries
            .windows(2)
            .all(|pair| pair[0].0 < pair[1].0));

        entries[0].title = "An earlier entry grew and now wraps across multiple rows".into();
        transcript.invalidate(0);
        assert_eq!(texts(&transcript.visible(&entries, area)), pinned);
        transcript.scroll(false, usize::MAX);
        assert!(texts(&transcript.visible(&entries, area))
            .iter()
            .any(|line| line.ends_with("Second block")));
    }

    #[test]
    fn links_keep_their_hitboxes_in_wrapped_text_and_tables() {
        let entries: Vec<_> = Entry::reply(concat!(
            "[A label that wraps over several rows](https://example.com/linked)\n\n",
            "| Name | Count |\n| --- | ---: |\n| [Details](https://example.com/table) | 4 |\n\n",
            "See https://example.com/plain. [Local file](file:///tmp/private)"
        ))
        .collect();
        let mut transcript = Transcript::default();
        let area = Rect::new(2, 3, 26, 8);
        let visible = transcript.visible(&entries, area);
        let rendered = texts(&visible);
        assert!(rendered.iter().any(|row| row.contains('┼')));
        let table_row = rendered
            .iter()
            .position(|row| row.contains("Details"))
            .unwrap() as u16
            + area.y;
        assert!(rendered[usize::from(table_row - area.y)].ends_with("│     4"));
        assert_eq!(
            transcript.link_at(area.x + 3, table_row),
            Some("https://example.com/table")
        );
        assert_eq!(transcript.link_at(area.x + 2, table_row), None);
        assert!(transcript
            .entries
            .iter()
            .flat_map(|(_, rows)| rows)
            .flat_map(|row| &row.links)
            .any(|link| &*link.target == "https://example.com/plain"));
        assert!(!transcript
            .entries
            .iter()
            .flat_map(|(_, rows)| rows)
            .flat_map(|row| &row.links)
            .any(|link| link.target.starts_with("file:")));
        transcript.scroll(true, usize::MAX);
        transcript.visible(&entries, area);
        assert_eq!(
            transcript.link_at(area.x + 3, area.y + 2),
            Some("https://example.com/linked")
        );
        assert_eq!(
            transcript.link_at(area.x + 3, area.y + 3),
            Some("https://example.com/linked")
        );
    }

    #[test]
    fn markdown_styling_preserves_the_inset_on_wrapped_and_blank_rows() {
        let rows: Vec<_> = Entry::reply(
            "## Heading\n\n**Bold** *italic* and `code`\n\n- A list item long enough to wrap\n\n```text\n  example\n```",
        )
        .flat_map(|entry| entry_rows(&entry, 16))
        .collect();
        let rendered = texts(&rows.iter().map(|row| row.line.clone()).collect::<Vec<_>>());
        assert!(rendered.iter().any(|row| row.trim() == "Heading"));
        assert!(rendered.iter().any(|row| row.contains("• A list")));
        assert!(rendered.iter().any(|row| row == "       example"));
        assert!(rendered[2..].iter().all(|row| row.starts_with("   ")));
        let bold = rows
            .iter()
            .flat_map(|row| &row.line.spans)
            .find(|span| span.content == "Bold")
            .unwrap();
        assert!(bold.style.add_modifier.contains(Modifier::BOLD));
        assert!(!rendered
            .iter()
            .any(|row| row.contains("**") || row.contains("```")));
    }
}

use std::{ops::Range, sync::Arc};

use pulldown_cmark::{Alignment, Event, Options, Parser, Tag, TagEnd};
use ratatui::{
    style::{Modifier, Style},
    text::{Line, Span},
};
use unicode_width::UnicodeWidthChar;

use super::render::tone;
use ratatui::style::Color;

pub(super) fn blocks(source: &str, code_style: Style) -> Vec<Block> {
    let mut blocks = Vec::new();
    let mut depth = 0;
    let mut rows = Rows::default();
    let mut styles = vec![Style::default()];
    let mut lists = Vec::new();
    let mut table = None;
    let options =
        Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TASKLISTS | Options::ENABLE_TABLES;
    let mut events = Parser::new_ext(source, options).peekable();
    while let Some(event) = events.next() {
        match &event {
            Event::Start(_) => depth += 1,
            Event::End(_) => depth -= 1,
            _ => {}
        }
        let style = styles.last().copied().unwrap_or_default();
        match event {
            Event::Start(tag) => match tag {
                Tag::Paragraph | Tag::Heading { .. } | Tag::BlockQuote | Tag::CodeBlock(_) => {
                    if !matches!(tag, Tag::Paragraph) {
                        rows.flush();
                    }
                    let style = match tag {
                        Tag::Heading { .. } => style.add_modifier(Modifier::BOLD),
                        Tag::BlockQuote => {
                            rows.quote_depth += 1;
                            style
                        }
                        Tag::CodeBlock(_) => {
                            rows.code = true;
                            style.patch(code_style)
                        }
                        _ => style,
                    };
                    styles.push(style);
                }
                Tag::Emphasis => styles.push(style.add_modifier(Modifier::ITALIC)),
                Tag::Strong => styles.push(style.add_modifier(Modifier::BOLD)),
                Tag::Strikethrough => styles.push(style.add_modifier(Modifier::CROSSED_OUT)),
                Tag::Link { dest_url, .. } => {
                    rows.link = web_url(&dest_url);
                    styles.push(style);
                }
                Tag::Table(alignments) => {
                    rows.flush();
                    table = Some(Table {
                        alignments,
                        rows: Vec::new(),
                        cells: Vec::new(),
                    });
                }
                Tag::TableHead => styles.push(style.add_modifier(Modifier::BOLD)),
                Tag::List(number) => lists.push(number),
                Tag::Item => {
                    rows.flush();
                    let indent = "  ".repeat(lists.len().saturating_sub(1));
                    let marker = match lists.last_mut() {
                        Some(Some(number)) => {
                            let marker = format!("{number}. ");
                            *number = number.saturating_add(1);
                            marker
                        }
                        _ => "• ".into(),
                    };
                    rows.list_indent = indent.len() + marker.chars().count();
                    rows.text(&indent, style);
                    rows.text(&marker, style);
                }
                _ => {}
            },
            Event::End(tag) => match tag {
                TagEnd::Paragraph | TagEnd::Heading(_) | TagEnd::BlockQuote | TagEnd::CodeBlock => {
                    rows.flush();
                    styles.pop();
                    match tag {
                        TagEnd::BlockQuote => rows.quote_depth -= 1,
                        TagEnd::CodeBlock => rows.code = false,
                        _ => {}
                    }
                    if lists.is_empty() {
                        rows.blank();
                    }
                }
                TagEnd::Emphasis | TagEnd::Strong | TagEnd::Strikethrough => {
                    styles.pop();
                }
                TagEnd::Link => {
                    styles.pop();
                    rows.link = None;
                }
                TagEnd::TableCell => {
                    if let Some(table) = &mut table {
                        table.cells.push(Row {
                            cells: std::mem::take(&mut rows.cells),
                            ..Row::default()
                        });
                    }
                }
                TagEnd::TableHead | TagEnd::TableRow => {
                    if let Some(table) = &mut table {
                        table.rows.push(std::mem::take(&mut table.cells));
                    }
                    if tag == TagEnd::TableHead {
                        styles.pop();
                    }
                }
                TagEnd::Table => {
                    if let Some(table) = table.take() {
                        rows.logical.push(LogicalRow::Table(table));
                    }
                    rows.blank();
                }
                TagEnd::Item => {
                    rows.flush();
                    rows.list_indent = 0;
                }
                TagEnd::List(_) => {
                    lists.pop();
                    if lists.is_empty() {
                        rows.blank();
                    }
                }
                _ => {}
            },
            Event::Text(text) if !rows.code && rows.link.is_none() => {
                if matches!(events.peek(), Some(Event::Text(_))) {
                    let mut joined = text.into_string();
                    while let Some(Event::Text(next)) =
                        events.next_if(|event| matches!(event, Event::Text(_)))
                    {
                        joined.push_str(&next);
                    }
                    rows.link_text(&joined, style);
                } else {
                    rows.link_text(&text, style);
                }
            }
            Event::Text(text) | Event::Html(text) | Event::InlineHtml(text) => {
                rows.text(&text, style)
            }
            Event::Code(text) => rows.text(&text, style.patch(code_style)),
            Event::HardBreak => rows.flush(),
            Event::SoftBreak => rows.text(" ", style),
            Event::Rule => {
                rows.flush();
                rows.text("───", style);
                rows.flush();
                rows.blank();
            }
            Event::TaskListMarker(checked) => rows.text(if checked { "☑ " } else { "☐ " }, style),
            Event::FootnoteReference(label) => rows.text(&label, style),
        }
        if depth == 0 {
            rows.flush();
            if rows.logical.last().is_some_and(LogicalRow::is_blank) {
                rows.logical.pop();
            }
            if !rows.logical.is_empty() {
                blocks.push(Block(std::mem::take(&mut rows.logical)));
            }
        }
    }
    blocks
}

pub(super) struct Block(Vec<LogicalRow>);

impl Block {
    pub(super) fn render(&self, width: usize) -> Vec<RenderedLine> {
        self.0
            .iter()
            .flat_map(|row| match row {
                LogicalRow::Text(row) => row.wrap(width),
                LogicalRow::Table(table) => table.render(width),
            })
            .collect()
    }
}

#[derive(Default)]
struct Rows {
    logical: Vec<LogicalRow>,
    cells: Vec<Cell>,
    link: Option<Arc<str>>,
    quote_depth: usize,
    list_indent: usize,
    code: bool,
}

impl Rows {
    fn text(&mut self, text: &str, style: Style) {
        for ch in text.chars() {
            match ch {
                '\n' => {
                    if self.cells.is_empty() && self.code {
                        self.logical.push(LogicalRow::Text(Row::default()));
                    } else {
                        self.flush();
                    }
                }
                '\t' => self
                    .cells
                    .extend((0..4).map(|_| Cell(' ', style, self.link.clone()))),
                ch if !ch.is_control() => self.cells.push(Cell(ch, style, self.link.clone())),
                _ => {}
            }
        }
    }

    fn link_text(&mut self, text: &str, style: Style) {
        let mut rest = text;
        while let Some(start) = rest
            .find("http://")
            .into_iter()
            .chain(rest.find("https://"))
            .min()
        {
            self.text(&rest[..start], style);
            rest = &rest[start..];
            let end = rest
                .find(|ch: char| ch.is_whitespace() || matches!(ch, '<' | '>' | '"' | '\''))
                .unwrap_or(rest.len());
            let raw = &rest[..end];
            let url = raw.trim_end_matches(['.', ',', '!', '?', ';', ':', ']', '}']);
            let url = if url.matches(')').count() > url.matches('(').count() {
                url.trim_end_matches(')')
            } else {
                url
            };
            self.link = web_url(url);
            self.text(url, style);
            self.link = None;
            self.text(&raw[url.len()..], style);
            rest = &rest[end..];
        }
        self.text(rest, style);
    }

    fn blank(&mut self) {
        if self.logical.last().is_some_and(|block| !block.is_blank()) {
            self.logical.push(LogicalRow::Text(Row::default()));
        }
    }

    fn flush(&mut self) {
        if !self.cells.is_empty() {
            self.logical.push(LogicalRow::Text(Row {
                cells: std::mem::take(&mut self.cells),
                quote_depth: self.quote_depth,
                continuation: self.list_indent,
                code: self.code,
            }));
        }
    }
}

#[derive(Default)]
struct Row {
    cells: Vec<Cell>,
    quote_depth: usize,
    continuation: usize,
    code: bool,
}

impl Row {
    fn wrap(&self, width: usize) -> Vec<RenderedLine> {
        if self.cells.is_empty() {
            return vec![RenderedLine::default()];
        }
        let quote = "│ ".repeat(self.quote_depth.min(width.saturating_sub(2) / 2));
        let code = if self.code && width > quote.chars().count() + 4 {
            "  "
        } else {
            ""
        };
        let fixed = quote.chars().count() + code.len();
        let mut start = 0;
        let mut result = Vec::new();
        while start < self.cells.len() {
            let indent = if start == 0 {
                0
            } else {
                self.continuation.min(width.saturating_sub(fixed + 2))
            };
            let available = width.saturating_sub(fixed + indent).max(1);
            let mut end = start;
            let mut columns = 0;
            let mut boundary = None;
            while let Some(&Cell(ch, _, _)) = self.cells.get(end) {
                columns += ch.width().unwrap_or_default();
                if columns > available && end > start {
                    break;
                }
                if ch.is_whitespace() && end > start {
                    boundary = Some(end);
                }
                end += 1;
            }
            let split = if !self.code
                && self
                    .cells
                    .get(end)
                    .is_some_and(|Cell(ch, _, _)| !ch.is_whitespace())
            {
                boundary.unwrap_or(end)
            } else {
                end
            };
            let prefix = format!("{quote}{code}{}", " ".repeat(indent));
            let mut row = RenderedLine::from(Line::from(prefix));
            let mut column = fixed + indent;
            let mut cells = self.cells[start..split].iter().peekable();
            while let Some(Cell(ch, style, link)) = cells.next() {
                let mut text = String::from(*ch);
                while cells
                    .peek()
                    .is_some_and(|Cell(_, next, url)| next == style && url == link)
                {
                    if let Some(Cell(ch, _, _)) = cells.next() {
                        text.push(*ch);
                    }
                }
                let end = column
                    + text
                        .chars()
                        .filter_map(UnicodeWidthChar::width)
                        .sum::<usize>();
                let style = if let Some(link) = link {
                    row.links.push(Link {
                        columns: column..end,
                        target: link.clone(),
                    });
                    style
                        .patch(tone(Color::LightBlue))
                        .add_modifier(Modifier::UNDERLINED)
                } else {
                    *style
                };
                row.line.spans.push(Span::styled(text, style));
                column = end;
            }
            result.push(row);
            start = split;
            if !self.code {
                while self
                    .cells
                    .get(start)
                    .is_some_and(|Cell(ch, _, _)| ch.is_whitespace())
                {
                    start += 1;
                }
            }
        }
        result
    }
}

fn web_url(text: &str) -> Option<Arc<str>> {
    if text.chars().any(char::is_control) {
        return None;
    }
    let url = reqwest::Url::parse(text).ok()?;
    (matches!(url.scheme(), "http" | "https")
        && url.host_str().is_some()
        && url.username().is_empty()
        && url.password().is_none())
    .then(|| Arc::from(url.as_str()))
}

struct Cell(char, Style, Option<Arc<str>>);

enum LogicalRow {
    Text(Row),
    Table(Table),
}

impl LogicalRow {
    fn is_blank(&self) -> bool {
        matches!(self, Self::Text(row) if row.cells.is_empty())
    }
}

pub(super) struct Link {
    pub(super) columns: Range<usize>,
    pub(super) target: Arc<str>,
}

#[derive(Default)]
pub(super) struct RenderedLine {
    pub(super) line: Line<'static>,
    pub(super) links: Vec<Link>,
}

impl From<Line<'static>> for RenderedLine {
    fn from(line: Line<'static>) -> Self {
        Self {
            line,
            links: Vec::new(),
        }
    }
}

impl RenderedLine {
    fn append(&mut self, mut cell: Self, offset: usize) {
        self.line.spans.append(&mut cell.line.spans);
        self.links.extend(cell.links.into_iter().map(|mut link| {
            link.columns = link.columns.start + offset..link.columns.end + offset;
            link
        }));
    }
}

struct Table {
    alignments: Vec<Alignment>,
    rows: Vec<Vec<Row>>,
    cells: Vec<Row>,
}

impl Table {
    fn render(&self, width: usize) -> Vec<RenderedLine> {
        let mut output = Vec::new();
        // Wide tables use successive column groups so narrow terminals retain every cell.
        let columns_per_group = ((width + 3) / 7).max(1);
        for start in (0..self.alignments.len()).step_by(columns_per_group) {
            if start > 0 {
                output.push(RenderedLine::default());
            }
            let end = (start + columns_per_group).min(self.alignments.len());
            let count = end - start;
            let available = width.saturating_sub(3 * (count - 1)).max(count);
            let desired = (start..end)
                .map(|index| {
                    self.rows
                        .iter()
                        .filter_map(|row| row.get(index))
                        .map(|cell| {
                            cell.cells
                                .iter()
                                .filter_map(|Cell(ch, _, _)| ch.width())
                                .sum::<usize>()
                        })
                        .max()
                        .unwrap_or(1)
                })
                .collect::<Vec<_>>();
            let mut widths = vec![(available / count).min(4); count];
            let mut spare = available - widths.iter().sum::<usize>();
            while spare > 0 {
                let mut changed = false;
                for (width, desired) in widths.iter_mut().zip(&desired) {
                    if *width < *desired && spare > 0 {
                        *width += 1;
                        spare -= 1;
                        changed = true;
                    }
                }
                if !changed {
                    break;
                }
            }
            for (index, row) in self.rows.iter().enumerate() {
                let mut cells = (start..end)
                    .zip(&widths)
                    .map(|(col, width)| {
                        row.get(col)
                            .map_or_else(Vec::new, |cell| cell.wrap(*width))
                            .into_iter()
                    })
                    .collect::<Vec<_>>();
                let height = cells
                    .iter()
                    .map(ExactSizeIterator::len)
                    .max()
                    .unwrap_or(0)
                    .max(1);
                for _ in 0..height {
                    let mut line = RenderedLine::default();
                    let mut offset = 0;
                    for (col, (cell, width)) in cells.iter_mut().zip(&widths).enumerate() {
                        if col > 0 {
                            line.line
                                .spans
                                .push(Span::styled(" │ ", tone(Color::DarkGray)));
                            offset += 3;
                        }
                        let cell = cell.next().unwrap_or_default();
                        let pad = width.saturating_sub(cell.line.width());
                        let left = match self.alignments[start + col] {
                            Alignment::Right => pad,
                            Alignment::Center => pad / 2,
                            _ => 0,
                        };
                        line.line.spans.push(Span::raw(" ".repeat(left)));
                        line.append(cell, offset + left);
                        line.line.spans.push(Span::raw(" ".repeat(pad - left)));
                        offset += width;
                    }
                    output.push(line);
                }
                if index == 0 {
                    let rule = widths
                        .iter()
                        .map(|width| "─".repeat(*width))
                        .collect::<Vec<_>>()
                        .join("─┼─");
                    output.push(Line::from(Span::styled(rule, tone(Color::DarkGray))).into());
                }
            }
        }
        output
    }
}

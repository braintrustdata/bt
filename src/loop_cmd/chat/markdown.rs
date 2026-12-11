use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};
use ratatui::{
    style::{Modifier, Style},
    text::{Line, Span},
};
use unicode_width::UnicodeWidthChar;

pub(super) fn lines(source: &str, width: usize, code_style: Style) -> Vec<Line<'static>> {
    let mut rows = Rows::default();
    let mut styles = vec![Style::default()];
    let mut lists = Vec::new();
    let mut links = Vec::new();
    let mut table_cells = 0;
    let options =
        Options::ENABLE_STRIKETHROUGH | Options::ENABLE_TASKLISTS | Options::ENABLE_TABLES;
    for event in Parser::new_ext(source, options) {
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
                    styles.push(style.add_modifier(Modifier::UNDERLINED));
                    links.push(dest_url);
                }
                Tag::TableHead => {
                    rows.flush();
                    table_cells = 0;
                    styles.push(style.add_modifier(Modifier::BOLD));
                }
                Tag::TableRow => {
                    rows.flush();
                    table_cells = 0;
                }
                Tag::TableCell => {
                    if table_cells > 0 {
                        rows.text("  │  ", style);
                    }
                    table_cells += 1;
                }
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
                    if let Some(target) = links.pop() {
                        let normal = styles.last().copied().unwrap_or_default();
                        rows.text(" (", normal);
                        rows.text(&target, normal);
                        rows.text(")", normal);
                    }
                }
                TagEnd::TableHead => {
                    rows.flush();
                    styles.pop();
                }
                TagEnd::TableRow => rows.flush(),
                TagEnd::Table => rows.blank(),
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
    }
    rows.flush();
    if rows.logical.last().is_some_and(|row| row.cells.is_empty()) {
        rows.logical.pop();
    }
    rows.logical
        .into_iter()
        .flat_map(|row| row.wrap(width))
        .collect()
}

#[derive(Default)]
struct Rows {
    logical: Vec<Row>,
    cells: Vec<(char, Style)>,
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
                        self.logical.push(Row::default());
                    } else {
                        self.flush();
                    }
                }
                '\t' => self.cells.extend([(' ', style); 4]),
                ch if !ch.is_control() => self.cells.push((ch, style)),
                _ => {}
            }
        }
    }

    fn blank(&mut self) {
        if self.logical.last().is_some_and(|row| !row.cells.is_empty()) {
            self.logical.push(Row::default());
        }
    }

    fn flush(&mut self) {
        if !self.cells.is_empty() {
            self.logical.push(Row {
                cells: std::mem::take(&mut self.cells),
                quote_depth: self.quote_depth,
                continuation: self.list_indent,
                code: self.code,
            });
        }
    }
}

#[derive(Default)]
struct Row {
    cells: Vec<(char, Style)>,
    quote_depth: usize,
    continuation: usize,
    code: bool,
}

impl Row {
    fn wrap(self, width: usize) -> Vec<Line<'static>> {
        if self.cells.is_empty() {
            return vec![Line::default()];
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
            while let Some(&(ch, _)) = self.cells.get(end) {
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
                    .is_some_and(|(ch, _)| !ch.is_whitespace())
            {
                boundary.unwrap_or(end)
            } else {
                end
            };
            let mut spans = vec![Span::raw(format!("{quote}{code}{}", " ".repeat(indent)))];
            let mut cells = self.cells[start..split].iter().copied().peekable();
            while let Some((ch, style)) = cells.next() {
                let mut text = String::from(ch);
                while cells.peek().is_some_and(|(_, next)| *next == style) {
                    if let Some((ch, _)) = cells.next() {
                        text.push(ch);
                    }
                }
                spans.push(Span::styled(text, style));
            }
            result.push(Line::from(spans));
            start = split;
            if !self.code {
                while self
                    .cells
                    .get(start)
                    .is_some_and(|(ch, _)| ch.is_whitespace())
                {
                    start += 1;
                }
            }
        }
        result
    }
}

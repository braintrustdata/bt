use std::io::{self, IsTerminal, Write};

use anyhow::{Context, Result};
use crossterm::{
    cursor::{MoveToColumn, MoveUp},
    event::{
        read as read_terminal_event, Event as TerminalEvent, KeyCode, KeyEvent, KeyEventKind,
        KeyModifiers,
    },
    queue,
    terminal::{disable_raw_mode, enable_raw_mode, size, Clear, ClearType},
};
use unicode_segmentation::UnicodeSegmentation;
use unicode_width::UnicodeWidthStr;

struct LineEditor {
    input: String,
    cursor: usize,
    history: Vec<String>,
    history_index: Option<usize>,
    draft: Option<String>,
}

impl LineEditor {
    fn new(history: Vec<String>) -> Self {
        Self {
            input: String::new(),
            cursor: 0,
            history,
            history_index: None,
            draft: None,
        }
    }

    fn input(&self) -> &str {
        &self.input
    }

    fn clear_input(&mut self) {
        self.input.clear();
        self.cursor = 0;
        self.history_index = None;
        self.draft = None;
    }

    fn add_history(&mut self, value: &str) {
        let value = value.trim();
        if value.is_empty() {
            return;
        }
        if self.history.last().map(String::as_str) != Some(value) {
            self.history.push(value.to_string());
        }
        self.history_index = None;
        self.draft = None;
    }

    fn handle_key(&mut self, key: KeyEvent) -> bool {
        match key.code {
            KeyCode::Backspace => self.backspace(),
            KeyCode::Delete => self.delete(),
            KeyCode::Left => self.move_left(),
            KeyCode::Right => self.move_right(),
            KeyCode::Home => self.move_home(),
            KeyCode::End => self.move_end(),
            KeyCode::Up => self.history_prev(),
            KeyCode::Down => self.history_next(),
            KeyCode::Char(ch)
                if !key.modifiers.contains(KeyModifiers::CONTROL)
                    && !key.modifiers.contains(KeyModifiers::ALT) =>
            {
                self.insert_char(ch);
            }
            _ => return false,
        }
        true
    }

    fn insert_char(&mut self, ch: char) {
        self.clear_history_selection();
        self.input.insert(self.cursor, ch);
        self.cursor += ch.len_utf8();
        self.align_cursor();
    }

    fn backspace(&mut self) {
        if self.cursor == 0 {
            return;
        }
        self.clear_history_selection();
        let new_cursor = prev_grapheme_boundary(&self.input, self.cursor);
        self.input.replace_range(new_cursor..self.cursor, "");
        self.cursor = new_cursor;
        self.align_cursor();
    }

    fn delete(&mut self) {
        if self.cursor >= self.input.len() {
            return;
        }
        self.clear_history_selection();
        let next_cursor = next_grapheme_boundary(&self.input, self.cursor);
        self.input.replace_range(self.cursor..next_cursor, "");
        self.align_cursor();
    }

    fn move_left(&mut self) {
        if self.cursor == 0 {
            return;
        }
        self.cursor = prev_grapheme_boundary(&self.input, self.cursor);
    }

    fn move_right(&mut self) {
        if self.cursor >= self.input.len() {
            return;
        }
        self.cursor = next_grapheme_boundary(&self.input, self.cursor);
    }

    fn move_home(&mut self) {
        self.cursor = 0;
    }

    fn move_end(&mut self) {
        self.cursor = self.input.len();
    }

    fn history_prev(&mut self) {
        if self.history.is_empty() {
            return;
        }
        let next_index = match self.history_index {
            None => {
                self.draft = Some(self.input.clone());
                self.history.len().saturating_sub(1)
            }
            Some(0) => 0,
            Some(idx) => idx - 1,
        };
        self.history_index = Some(next_index);
        self.input = self.history[next_index].clone();
        self.cursor = self.input.len();
    }

    fn history_next(&mut self) {
        let Some(idx) = self.history_index else {
            return;
        };
        let next_index = idx + 1;
        if next_index >= self.history.len() {
            self.history_index = None;
            self.input = self.draft.take().unwrap_or_default();
            self.cursor = self.input.len();
            return;
        }
        self.history_index = Some(next_index);
        self.input = self.history[next_index].clone();
        self.cursor = self.input.len();
    }

    fn align_cursor(&mut self) {
        // Inserting or removing text can join clusters across the edit point.
        if self.cursor > 0 {
            self.cursor = self
                .input
                .grapheme_indices(true)
                .map(|(index, cluster)| index + cluster.len())
                .find(|&end| end >= self.cursor)
                .unwrap_or(self.input.len());
        }
    }

    fn clear_history_selection(&mut self) {
        if self.history_index.take().is_some() {
            self.draft = None;
        }
    }
}

pub struct LinePrompt {
    editor: LineEditor,
}

impl LinePrompt {
    pub fn new(history: Vec<String>) -> Self {
        Self {
            editor: LineEditor::new(history),
        }
    }

    pub fn add_history(&mut self, value: &str) {
        self.editor.add_history(value);
    }

    pub fn read_line(&mut self, prompt: &str, prompt_width: usize) -> Result<Option<String>> {
        if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
            print!("{prompt}");
            io::stdout().flush()?;
            let mut input = String::new();
            if io::stdin().read_line(&mut input)? == 0 {
                println!();
                return Ok(None);
            }
            return Ok(Some(input.trim_end_matches(['\r', '\n']).to_string()));
        }

        let _raw_mode = RawModeGuard::enable()?;
        let mut display = PromptDisplay::new(prompt, prompt_width);
        display.redraw(&self.editor)?;

        loop {
            let key = match read_terminal_event()? {
                TerminalEvent::Key(key) => key,
                TerminalEvent::Resize(_, _) => {
                    display.redraw(&self.editor)?;
                    continue;
                }
                _ => continue,
            };
            if key.kind != KeyEventKind::Press {
                continue;
            }
            match key.code {
                KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                    display.finish(None)?;
                    return Ok(None);
                }
                KeyCode::Char('d')
                    if key.modifiers.contains(KeyModifiers::CONTROL)
                        && self.editor.input().is_empty() =>
                {
                    display.finish(None)?;
                    return Ok(None);
                }
                KeyCode::Char('j') | KeyCode::Char('m')
                    if key.modifiers.contains(KeyModifiers::CONTROL) =>
                {
                    return display.submit(&mut self.editor);
                }
                KeyCode::Enter => return display.submit(&mut self.editor),
                _ => {
                    self.editor.handle_key(key);
                }
            }
            display.redraw(&self.editor)?;
        }
    }
}

struct RawModeGuard;

impl RawModeGuard {
    fn enable() -> Result<Self> {
        enable_raw_mode().context("failed to enable terminal raw mode")?;
        Ok(Self)
    }
}

impl Drop for RawModeGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
    }
}

fn wrap_input(mut input: &str, first_width: usize, width: usize) -> Vec<&str> {
    let mut lines = Vec::new();
    let mut limit = first_width;
    loop {
        let mut columns = 0;
        let mut word_break = None;
        let mut end = input.len();
        for (index, cluster) in input.grapheme_indices(true) {
            let whitespace = cluster.chars().all(char::is_whitespace);
            columns += cluster.width();
            if columns > limit {
                end = match word_break {
                    _ if whitespace && index > 0 => index,
                    Some(word_break) => word_break,
                    None if limit < width => 0,
                    None if index == 0 => cluster.len(),
                    None => index,
                };
                break;
            }
            if whitespace {
                word_break = Some(index + cluster.len());
            }
        }
        let (line, rest) = input.split_at(end);
        lines.push(line);
        if rest.is_empty() {
            return lines;
        }
        input = rest;
        limit = width;
    }
}

fn display_width(input: &str) -> usize {
    input.width()
}

fn cursor_position(lines: &[&str], cursor: usize) -> (usize, usize) {
    let mut offset = 0;
    for (row, line) in lines.iter().enumerate() {
        let end = offset + line.len();
        if cursor < end || row + 1 == lines.len() {
            return (row, display_width(&line[..cursor - offset]));
        }
        offset = end;
    }
    (0, 0)
}

struct PromptDisplay<'a> {
    prompt: &'a str,
    prompt_width: usize,
    rows_before_cursor: Vec<usize>,
    cursor_column: usize,
}

impl<'a> PromptDisplay<'a> {
    fn new(prompt: &'a str, prompt_width: usize) -> Self {
        Self {
            prompt,
            prompt_width,
            rows_before_cursor: Vec::new(),
            cursor_column: 0,
        }
    }

    fn clear(&self, stdout: &mut impl Write, columns: usize, height: usize) -> io::Result<()> {
        // Explicit line breaks keep the draft separate from earlier output. If
        // the terminal narrows, earlier draft rows may occupy additional rows.
        let rows = self
            .rows_before_cursor
            .iter()
            .map(|&width| width.div_ceil(columns).max(1))
            .sum::<usize>()
            + self.cursor_column / columns;
        let rows = rows.min(height - 1);
        if rows > 0 {
            queue!(stdout, MoveUp(rows as u16))?;
        }
        queue!(stdout, MoveToColumn(0), Clear(ClearType::FromCursorDown))
    }

    fn redraw(&mut self, editor: &LineEditor) -> Result<()> {
        let (columns, height) = size()?;
        let columns = usize::from(columns).max(1);
        let height = usize::from(height).max(1);
        // Leave a column for the cursor so terminal autowrap cannot move it.
        let width = columns - 1;
        let (prompt, prompt_width) = if self.prompt_width < width {
            (self.prompt, self.prompt_width)
        } else {
            ("", 0)
        };
        let (lines, (cursor_row, cursor_column)) = if width >= 2 {
            let lines = wrap_input(editor.input(), width - prompt_width, width);
            let cursor = cursor_position(&lines, editor.cursor);
            (lines, cursor)
        } else {
            (vec![""], (0, 0))
        };
        let first = cursor_row.saturating_sub(height - 1);
        let last = (first + height).min(lines.len());
        let mut stdout = io::stdout().lock();
        self.clear(&mut stdout, columns, height)?;
        self.rows_before_cursor.clear();
        for (row, line) in lines.iter().enumerate().take(last).skip(first) {
            if row != first {
                stdout.write_all(b"\r\n")?;
            }
            if row == 0 {
                write!(stdout, "{prompt}")?;
            }
            let line_width = display_width(line);
            let (visible_line, line_width) = if line_width > width {
                ("�", 1)
            } else {
                (*line, line_width)
            };
            write!(stdout, "{visible_line}")?;
            if row < cursor_row {
                self.rows_before_cursor
                    .push(line_width + if row == 0 { prompt_width } else { 0 });
            }
        }
        let rows_below_cursor = last - cursor_row - 1;
        if rows_below_cursor > 0 {
            queue!(stdout, MoveUp(rows_below_cursor as u16))?;
        }
        self.cursor_column =
            cursor_column.min(width) + if cursor_row == 0 { prompt_width } else { 0 };
        queue!(stdout, MoveToColumn(self.cursor_column as u16))?;
        stdout.flush()?;
        Ok(())
    }

    fn submit(&self, editor: &mut LineEditor) -> Result<Option<String>> {
        let input = editor.input().to_string();
        editor.clear_input();
        self.finish(Some(&input))?;
        Ok(Some(input))
    }

    fn finish(&self, input: Option<&str>) -> Result<()> {
        let (columns, height) = size()?;
        let mut stdout = io::stdout().lock();
        self.clear(
            &mut stdout,
            usize::from(columns).max(1),
            usize::from(height).max(1),
        )?;
        // Print the exact query once into scrollback, before its results.
        if let Some(input) = input {
            write!(stdout, "{}{input}", self.prompt)?;
        }
        stdout.write_all(b"\r\n")?;
        stdout.flush()?;
        Ok(())
    }
}

fn prev_grapheme_boundary(s: &str, idx: usize) -> usize {
    s[..idx]
        .grapheme_indices(true)
        .next_back()
        .map_or(0, |(start, _)| start)
}

fn next_grapheme_boundary(s: &str, idx: usize) -> usize {
    if idx >= s.len() {
        return s.len();
    }
    s[idx..]
        .graphemes(true)
        .next()
        .map_or(s.len(), |cluster| idx + cluster.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn line_editor_history_preserves_draft() {
        let mut editor = LineEditor::new(vec!["first".to_string(), "second".to_string()]);
        editor.insert_char('d');
        editor.insert_char('r');
        editor.insert_char('a');
        editor.insert_char('f');
        editor.insert_char('t');

        editor.history_prev();
        assert_eq!(editor.input(), "second");

        editor.history_prev();
        assert_eq!(editor.input(), "first");

        editor.history_next();
        assert_eq!(editor.input(), "second");

        editor.history_next();
        assert_eq!(editor.input(), "draft");
    }

    #[test]
    fn editing_wraps_whole_words_without_changing_the_query() {
        let input = "foo bar 猫 logs";
        let lines = wrap_input(input, 5, 10);
        assert_eq!(lines, ["foo ", "bar 猫 ", "logs"]);
        assert_eq!(lines.concat(), input);
        assert_eq!(cursor_position(&lines, 4), (1, 0));
        assert_eq!(cursor_position(&lines, "foo bar 猫".len()), (1, 6));
        assert_eq!(cursor_position(&lines, input.len()), (2, 4));
        assert_eq!(wrap_input("longword", 4, 4), ["long", "word"]);
    }

    #[test]
    fn short_first_row_wraps_a_wide_character_to_the_next_row() {
        let lines = wrap_input("猫 cat", 1, 4);
        assert_eq!(lines, ["", "猫 ", "cat"]);
        assert_eq!(cursor_position(&lines, 0), (1, 0));
    }

    #[test]
    fn joined_emoji_stays_together_in_wrapping_and_cursor_movement() {
        let input = "a 👩‍💻 b";
        let lines = wrap_input(input, 4, 6);
        assert_eq!(lines, ["a 👩‍💻", " b"]);
        assert_eq!(cursor_position(&lines, "a 👩‍💻 ".len()), (1, 1));
        assert_eq!(cursor_position(&[input], "a 👩‍💻".len()), (0, 4));

        let mut editor = LineEditor::new(vec![input.into()]);
        editor.history_prev();
        editor.move_left();
        editor.move_left();
        editor.backspace();
        assert_eq!(editor.input(), "a  b");
    }

    #[test]
    fn line_editor_handles_utf8_cursor_movement() {
        let mut editor = LineEditor::new(Vec::new());
        editor.insert_char('a');
        editor.insert_char('é');
        editor.insert_char('b');
        editor.move_left();
        editor.backspace();

        assert_eq!(editor.input(), "ab");
    }
}

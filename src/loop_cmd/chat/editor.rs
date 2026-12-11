use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

#[derive(Default)]
pub(super) struct Editor {
    pub input: String,
    pub cursor: usize,
    history: Vec<String>,
    history_index: Option<usize>,
    draft: String,
}

impl Editor {
    pub(super) fn insert(&mut self, text: &str) {
        self.input.insert_str(self.cursor, text);
        self.cursor += text.len();
    }

    pub(super) fn clear(&mut self) {
        self.input.clear();
        self.cursor = 0;
        self.history_index = None;
        self.draft.clear();
    }

    pub(super) fn add_history(&mut self, message: &str) {
        if self.history.last().is_none_or(|last| last != message) {
            self.history.push(message.into());
        }
    }

    pub(super) fn commit(&mut self, message: &str) {
        self.add_history(message);
        self.clear();
    }

    pub(super) fn key(&mut self, key: KeyEvent) {
        let left = || {
            self.input[..self.cursor]
                .char_indices()
                .next_back()
                .map_or(0, |(pos, _)| pos)
        };
        let right = || {
            self.cursor
                + self.input[self.cursor..]
                    .chars()
                    .next()
                    .map_or(0, char::len_utf8)
        };
        match key.code {
            KeyCode::Backspace => {
                let start = left();
                self.input.drain(start..self.cursor);
                self.cursor = start;
            }
            KeyCode::Delete => {
                self.input.drain(self.cursor..right());
            }
            KeyCode::Left => self.cursor = left(),
            KeyCode::Right => self.cursor = right(),
            KeyCode::Home => {
                self.cursor = self.input[..self.cursor]
                    .rfind('\n')
                    .map_or(0, |index| index + 1)
            }
            KeyCode::End => {
                self.cursor += self.input[self.cursor..]
                    .find('\n')
                    .unwrap_or(self.input.len() - self.cursor)
            }
            KeyCode::Up if !self.history.is_empty() => {
                let index = match self.history_index {
                    Some(index) => index.saturating_sub(1),
                    None => {
                        self.draft = self.input.clone();
                        self.history.len() - 1
                    }
                };
                self.history_index = Some(index);
                self.input.clone_from(&self.history[index]);
                self.cursor = self.input.len();
            }
            KeyCode::Down => {
                if let Some(index) = self.history_index {
                    if let Some(next) = self.history.get(index + 1) {
                        self.history_index = Some(index + 1);
                        self.input.clone_from(next);
                    } else {
                        self.history_index = None;
                        self.input = std::mem::take(&mut self.draft);
                    }
                    self.cursor = self.input.len();
                }
            }
            KeyCode::Enter
                if key
                    .modifiers
                    .intersects(KeyModifiers::ALT | KeyModifiers::SHIFT) =>
            {
                self.insert("\n")
            }
            KeyCode::Char(ch)
                if !key
                    .modifiers
                    .intersects(KeyModifiers::ALT | KeyModifiers::CONTROL) =>
            {
                self.insert(ch.encode_utf8(&mut [0; 4]))
            }
            _ => {}
        }
    }
}

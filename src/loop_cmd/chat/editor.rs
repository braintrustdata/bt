use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use super::command::{self, Completion};

#[derive(Default)]
pub(super) struct Editor {
    pub input: String,
    pub cursor: usize,
    history: Vec<String>,
    history_index: Option<usize>,
    draft: String,
    completion: usize,
    completion_dismissed: bool,
    completion_scroll: Option<usize>,
    models: Vec<String>,
}

impl Editor {
    pub(super) fn insert(&mut self, text: &str) {
        self.reset_completion();
        self.input.insert_str(self.cursor, text);
        self.cursor += text.len();
    }

    pub(super) fn clear(&mut self) {
        self.reset_completion();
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
        self.reset_completion();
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

    pub(super) fn completions(&self) -> (Vec<Completion>, usize) {
        let matches = if self.completion_dismissed {
            Vec::new()
        } else {
            command::suggestions(&self.input, &self.models)
        };
        (matches, self.completion)
    }

    pub(super) fn completion_key(&mut self, key: KeyEvent) -> bool {
        if !key.modifiers.is_empty() {
            return false;
        }
        let (matches, selected) = self.completions();
        if matches.is_empty() {
            return false;
        }
        match key.code {
            KeyCode::Down | KeyCode::Up => {
                let step = if key.code == KeyCode::Down {
                    1
                } else {
                    matches.len()
                };
                self.completion = (selected + step) % (matches.len() + 1);
                self.completion_scroll = None;
            }
            KeyCode::Esc => self.dismiss_completion(),
            KeyCode::Tab | KeyCode::Enter => {
                let suggestion = if key.code == KeyCode::Tab {
                    matches.get(selected.saturating_sub(1))
                } else {
                    selected
                        .checked_sub(1)
                        .and_then(|index| matches.get(index))
                        .or_else(|| {
                            matches
                                .first()
                                .filter(|item| item.input == self.input.trim_end())
                        })
                };
                let Some(suggestion) = suggestion else {
                    return false;
                };
                self.input.clone_from(&suggestion.input);
                let tab = key.code == KeyCode::Tab;
                let needs_value = !suggestion.parameter.is_empty();
                if tab || needs_value {
                    self.input.push(' ');
                }
                self.cursor = self.input.len();
                if needs_value {
                    self.reset_completion();
                } else {
                    self.dismiss_completion();
                }
                return tab || needs_value;
            }
            _ => return false,
        }
        true
    }

    pub(super) fn completion_offset(&self, height: usize, count: usize) -> usize {
        self.completion_scroll
            .unwrap_or_else(|| self.completion.saturating_sub(height))
            .min(count.saturating_sub(height))
    }

    pub(super) fn scroll_completions(&mut self, up: bool, height: usize) {
        let count = self.completions().0.len();
        let offset = self.completion_offset(height, count);
        self.completion_scroll = Some(if up {
            offset.saturating_sub(1)
        } else {
            (offset + 1).min(count.saturating_sub(height))
        });
    }

    fn reset_completion(&mut self) {
        self.completion = 0;
        self.completion_dismissed = false;
        self.completion_scroll = None;
    }

    pub(super) fn set_models(&mut self, models: impl IntoIterator<Item = String>) {
        self.models = models.into_iter().collect();
        self.models.sort_unstable();
        self.models.dedup();
    }

    fn dismiss_completion(&mut self) {
        self.reset_completion();
        self.completion_dismissed = true;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn press(editor: &mut Editor, code: KeyCode) -> bool {
        editor.completion_key(KeyEvent::new(code, KeyModifiers::NONE))
    }

    #[test]
    fn cycles_through_completions_and_original_text() {
        let mut editor = Editor::default();
        editor.add_history("an earlier message");
        editor.insert("/h");
        assert!(press(&mut editor, KeyCode::Down));
        assert_eq!(editor.completions().1, 1);
        assert!(press(&mut editor, KeyCode::Up));
        assert_eq!(editor.completions().1, 0);
        assert_eq!(editor.input, "/h");
        assert!(press(&mut editor, KeyCode::Up));
        assert!(press(&mut editor, KeyCode::Tab));
        assert_eq!(editor.input, "/harness ");
        let (choices, selected) = editor.completions();
        assert_eq!(selected, 0);
        assert_eq!(
            choices
                .iter()
                .map(|choice| choice.name.as_str())
                .collect::<Vec<_>>(),
            ["default", "codex", "pi"]
        );
    }

    #[test]
    fn enter_inserts_the_selection_before_submitting() {
        let mut editor = Editor::default();
        editor.insert("/he");
        assert!(press(&mut editor, KeyCode::Down));
        assert!(!press(&mut editor, KeyCode::Enter));
        assert_eq!(editor.input, "/help");
        assert!(editor.completions().0.is_empty());

        editor.clear();
        editor.insert("/mo");
        assert!(press(&mut editor, KeyCode::Down));
        assert!(press(&mut editor, KeyCode::Enter));
        assert_eq!(editor.input, "/model ");
    }

    #[test]
    fn tab_leaves_a_space_and_model_values_are_free_form() {
        let mut editor = Editor::default();
        editor.insert("/he");
        assert!(press(&mut editor, KeyCode::Tab));
        assert_eq!(editor.input, "/help ");

        editor.clear();
        editor.insert("/mo");
        assert!(press(&mut editor, KeyCode::Tab));
        assert_eq!(editor.input, "/model ");
        assert!(editor.completions().0.is_empty());
        editor.insert("te");
        assert!(editor.completions().0.is_empty());
    }
}

use std::cell::OnceCell;
use std::ops::Range;

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use crate::loop_cmd::attachments::{InlineFile, Prompt};

use super::command::{self, Completion};
use super::paths;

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
    files: Vec<InlineFile>,
    draft_files: Vec<InlineFile>,
    path_choices: OnceCell<Vec<Completion>>,
}

impl Editor {
    pub(super) fn insert(&mut self, text: &str) {
        self.reset_completion();
        self.replace(self.cursor..self.cursor, text);
        self.cursor += text.len();
    }

    fn replace(&mut self, range: Range<usize>, text: &str) {
        self.files.retain_mut(|file| {
            if range.end <= file.range.start {
                let shift = |index: usize| index - range.len() + text.len();
                file.range = shift(file.range.start)..shift(file.range.end);
                true
            } else {
                range.start >= file.range.end
            }
        });
        self.input.replace_range(range, text);
    }

    pub(super) fn prompt(&self) -> Prompt {
        let text = self.input.trim_start();
        let offset = self.input.len() - text.len();
        Prompt {
            text: text.trim_end().to_owned(),
            inline: self
                .files
                .iter()
                .cloned()
                .map(|mut file| {
                    file.range = file.range.start - offset..file.range.end - offset;
                    file
                })
                .collect(),
            files: Vec::new(),
        }
    }

    pub(super) fn clear(&mut self) {
        self.reset_completion();
        self.input.clear();
        self.cursor = 0;
        self.history_index = None;
        self.draft.clear();
        self.files.clear();
        self.draft_files.clear();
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
                self.replace(start..self.cursor, "");
                self.cursor = start;
            }
            KeyCode::Delete => {
                self.replace(self.cursor..right(), "");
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
                        self.draft_files = std::mem::take(&mut self.files);
                        self.history.len() - 1
                    }
                };
                self.history_index = Some(index);
                self.input.clone_from(&self.history[index]);
                self.files.clear();
                self.cursor = self.input.len();
            }
            KeyCode::Down => {
                if let Some(index) = self.history_index {
                    if let Some(next) = self.history.get(index + 1) {
                        self.history_index = Some(index + 1);
                        self.input.clone_from(next);
                        self.files.clear();
                    } else {
                        self.history_index = None;
                        self.input = std::mem::take(&mut self.draft);
                        self.files = std::mem::take(&mut self.draft_files);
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
        } else if self.input.starts_with('/') {
            command::suggestions(&self.input, &self.models)
        } else {
            self.path_choices
                .get_or_init(|| paths::suggestions(&self.input, self.cursor))
                .clone()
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
                if matches[0].path.is_some() {
                    if key.code == KeyCode::Enter {
                        return selected != 0;
                    }
                    if let Some(path) = matches
                        .get(selected.saturating_sub(1))
                        .and_then(|item| item.path.as_ref())
                    {
                        let start = path.range.start;
                        self.replace(path.range.clone(), &path.replacement);
                        let end = start + path.replacement.len();
                        self.cursor = end;
                        if path.directory {
                            if path.replacement.ends_with('"') {
                                self.cursor -= 1;
                            }
                            self.reset_completion();
                        } else {
                            if !self.input[end..].starts_with(char::is_whitespace) {
                                self.replace(end..end, " ");
                            }
                            self.cursor =
                                end + self.input[end..].chars().next().map_or(0, char::len_utf8);
                            self.files.push(InlineFile {
                                range: start..end,
                                path: path.path.clone(),
                            });
                            self.files.sort_unstable_by_key(|file| file.range.start);
                            self.dismiss_completion();
                        }
                    }
                    return true;
                }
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
                self.files.clear();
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
        self.path_choices.take();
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
    fn tab_marks_only_the_completed_file_and_edits_invalidate_the_mark() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sample notes.txt");
        std::fs::write(&path, "fixture").unwrap();
        let prefix = dir.path().join("sample");
        let mut editor = Editor::default();
        editor.insert(&format!("before @{} after", prefix.display()));
        editor.cursor -= " after".len();
        assert!(editor.completion_key(KeyEvent::new(KeyCode::Tab, KeyModifiers::NONE)));
        assert!(editor.input.starts_with("before @\""));
        assert!(editor.input.ends_with(" after"));
        let prompt = editor.prompt();
        assert_eq!(prompt.inline.len(), 1);
        let mark = &prompt.inline[0];
        assert_eq!(mark.path, path);
        editor.cursor = 0;
        editor.insert("  ");
        assert_eq!(editor.prompt().inline[0].range, mark.range);
        editor.cursor = mark.range.start + 4;
        editor.insert("x");
        assert!(editor.prompt().inline.is_empty());
    }

    #[test]
    fn down_to_a_newer_history_entry_clears_attachment_marks() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sample.txt");
        std::fs::write(&path, "fixture").unwrap();
        let mut editor = Editor::default();
        editor.add_history(&format!("Review @{}", path.display()));
        editor.add_history("Short");
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        editor.key(key(KeyCode::Up));
        editor.key(key(KeyCode::Up));
        assert!(press(&mut editor, KeyCode::Tab));
        assert_eq!(editor.prompt().inline.len(), 1);
        editor.key(key(KeyCode::Down));
        let prompt = editor.prompt();
        assert_eq!(prompt.text, "Short");
        assert!(!prompt.has_attachments());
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

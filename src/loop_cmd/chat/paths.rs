use std::ops::Range;
use std::path::{self, PathBuf};

use super::command::Completion;

#[derive(Clone)]
pub(super) struct PathEdit {
    pub range: Range<usize>,
    pub replacement: String,
    pub path: PathBuf,
    pub directory: bool,
}

fn token(input: &str, cursor: usize) -> Option<(Range<usize>, &str)> {
    for (start, _) in input[..cursor].rmatch_indices('@') {
        if !input[..start]
            .chars()
            .next_back()
            .is_none_or(char::is_whitespace)
        {
            continue;
        }
        let tail = &input[start + 1..];
        let (prefix, end, path_start) = if let Some(quoted) = tail.strip_prefix('"') {
            let len = quoted.find('"').unwrap_or(quoted.len());
            let path_end = start + 2 + len;
            (
                &quoted[..len],
                path_end + usize::from(len < quoted.len()),
                start + 2,
            )
        } else {
            let len = tail.find(char::is_whitespace).unwrap_or(tail.len());
            (&tail[..len], start + 1 + len, start + 1)
        };
        if cursor >= path_start && cursor <= path_start + prefix.len() {
            return Some((start..end, &prefix[..cursor - path_start]));
        }
    }
    None
}

pub(super) fn suggestions(input: &str, cursor: usize) -> Vec<Completion> {
    let Some((range, prefix)) = token(input, cursor) else {
        return Vec::new();
    };
    let split = prefix
        .rfind(path::is_separator)
        .map_or(0, |index| index + 1);
    let (directory, name_prefix) = prefix.split_at(split);
    let folder = if let Some(relative) = directory.strip_prefix("~/") {
        let Some(home) = dirs::home_dir() else {
            return Vec::new();
        };
        home.join(relative)
    } else if directory.is_empty() {
        PathBuf::from(".")
    } else {
        PathBuf::from(directory)
    };
    let Ok(entries) = std::fs::read_dir(&folder) else {
        return Vec::new();
    };
    let mut choices = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if !name.starts_with(name_prefix)
            || (name.starts_with('.') && !name_prefix.starts_with('.'))
            || name.chars().any(|ch| ch.is_control() || ch == '"')
        {
            continue;
        }
        let path = entry.path();
        let is_dir = path.is_dir();
        if !is_dir && !path.is_file() {
            continue;
        }
        let mut display = format!("{directory}{name}");
        if is_dir {
            display.push('/');
        }
        let replacement = if display.chars().any(char::is_whitespace) {
            format!("@\"{display}\"")
        } else {
            format!("@{display}")
        };
        let mut preview = input.to_owned();
        preview.replace_range(range.clone(), &replacement);
        choices.push(Completion {
            name: replacement.clone(),
            parameter: "",
            description: if is_dir { "Directory" } else { "Attach file" },
            input: preview,
            path: Some(PathEdit {
                range: range.clone(),
                replacement,
                path,
                directory: is_dir,
            }),
        });
    }
    choices.sort_unstable_by(|left, right| left.name.cmp(&right.name));
    choices
}

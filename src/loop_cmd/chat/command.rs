use clap::ValueEnum;

use super::Harness as RuntimeHarness;

#[derive(Clone, Copy)]
pub(super) enum Command {
    Help,
    Settings,
    Model,
    Harness,
    Endpoint,
    Exit,
    Resume,
}

pub(super) struct Suggestion {
    pub(super) name: &'static str,
    pub(super) description: &'static str,
    pub(super) command: Command,
}

use Command::{Endpoint, Exit, Harness, Help, Model, Settings};

const COMMANDS: [Suggestion; 8] = [
    Suggestion {
        name: "/help",
        description: "Show chat help",
        command: Help,
    },
    Suggestion {
        name: "/settings",
        description: "Show Loop settings",
        command: Settings,
    },
    Suggestion {
        name: "/model",
        description: "Set a model or clear it",
        command: Model,
    },
    Suggestion {
        name: "/harness",
        description: "Choose default, codex, or pi",
        command: Harness,
    },
    Suggestion {
        name: "/endpoint",
        description: "Set an endpoint or clear it",
        command: Endpoint,
    },
    Suggestion {
        name: "/resume",
        description: "Keep following the current turn",
        command: Command::Resume,
    },
    Suggestion {
        name: "/exit",
        description: "Leave chat",
        command: Exit,
    },
    Suggestion {
        name: "/quit",
        description: "Leave chat",
        command: Exit,
    },
];

impl Command {
    pub(super) fn parse(name: &str) -> Option<Self> {
        COMMANDS
            .iter()
            .find(|item| item.name == name)
            .map(|item| item.command)
    }

    fn parameter(self) -> &'static str {
        match self {
            Model => " <MODEL_ID>",
            Harness => " <HARNESS>",
            Endpoint => " <NAME>",
            _ => "",
        }
    }
}

#[derive(Clone)]
pub(super) struct Completion {
    pub(super) name: String,
    pub(super) parameter: &'static str,
    pub(super) description: &'static str,
    pub(super) input: String,
    pub(super) path: Option<super::paths::PathEdit>,
}

pub(super) fn suggestions(input: &str, models: &[String]) -> Vec<Completion> {
    if !input.starts_with('/') || input.contains(['\n', '\r']) {
        return Vec::new();
    }
    let Some((name, value)) = input.split_once(char::is_whitespace) else {
        return COMMANDS
            .iter()
            .filter(|item| item.name.starts_with(input))
            .map(|item| Completion {
                name: item.name.into(),
                parameter: item.command.parameter(),
                description: item.description,
                input: item.name.into(),
                path: None,
            })
            .collect();
    };
    let value = value.trim_start();
    if matches!(Command::parse(name), Some(Model)) {
        return models
            .iter()
            .filter(|model| model.starts_with(value))
            .map(|model| Completion {
                name: model.clone(),
                parameter: "",
                description: "",
                input: format!("{name} {model}"),
                path: None,
            })
            .collect();
    }
    if !matches!(Command::parse(name), Some(Harness)) {
        return Vec::new();
    }
    RuntimeHarness::value_variants()
        .iter()
        .filter_map(ValueEnum::to_possible_value)
        .filter(|choice| choice.get_name().starts_with(value))
        .map(|choice| {
            let choice = choice.get_name();
            Completion {
                name: choice.into(),
                parameter: "",
                description: "Harness",
                input: format!("{name} {choice}"),
                path: None,
            }
        })
        .collect()
}

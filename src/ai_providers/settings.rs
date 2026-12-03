use std::{
    collections::BTreeMap,
    io::{IsTerminal, Read},
    path::PathBuf,
};

use anyhow::{bail, Context, Result};
use clap::Args;
use serde_json::Value;

use crate::ui;

pub(super) type Metadata = BTreeMap<String, Value>;

#[derive(Debug, Clone, Args)]
pub(super) struct Settings {
    /// JSON file with provider metadata such as base URL, models and headers
    #[arg(long)]
    metadata_file: Option<PathBuf>,
    /// Read the secret from standard input
    #[arg(long)]
    secret_stdin: bool,
}

impl Settings {
    pub(super) fn read(&self, creating: bool) -> Result<(Option<String>, Option<Metadata>)> {
        let metadata = self
            .metadata_file
            .as_ref()
            .map(|path| -> Result<Metadata> {
                serde_json::from_reader(std::fs::File::open(path)?)
                    .context("provider metadata must be a JSON object")
            })
            .transpose()?;
        let secret = if self.secret_stdin {
            if std::io::stdin().is_terminal() {
                bail!("pipe the provider secret into --secret-stdin");
            }
            let mut value = String::new();
            std::io::stdin().read_to_string(&mut value)?;
            Some(value.trim_end_matches(['\r', '\n']).to_owned())
        } else if creating && ui::is_interactive() {
            Some(
                dialoguer::Password::new()
                    .with_prompt("Provider secret")
                    .interact()?,
            )
        } else if creating {
            bail!("provide the secret on standard input with --secret-stdin");
        } else {
            None
        };
        if secret.as_deref() == Some("") {
            bail!("the provider secret cannot be empty");
        }
        Ok((secret, metadata))
    }
}

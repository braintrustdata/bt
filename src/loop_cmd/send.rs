use std::io::{self, IsTerminal, Read};
use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use uuid::Uuid;

use crate::args::BaseArgs;

use super::attachments::Prompt;
use super::events::{self, ApprovalEvent};
use super::{models, output, trace, turn, ProjectLoop, Settings, WaitOptions};

#[derive(Debug, clap::Args)]
pub(super) struct Args {
    /// Message to send
    #[arg(value_name = "MESSAGE", required_unless_present = "message_file")]
    message: Option<String>,

    /// Read a UTF-8 prompt from a file, or use - to read stdin
    #[arg(long, conflicts_with = "message")]
    message_file: Option<PathBuf>,

    /// Attach a local file. Repeat for multiple files
    #[arg(long = "attach", value_name = "PATH")]
    attachments: Vec<PathBuf>,

    /// Full ID of an existing thread. Omit to create a thread
    #[arg(long)]
    thread: Option<Uuid>,

    /// Name of the new thread
    #[arg(long, conflicts_with = "thread")]
    thread_name: Option<String>,

    /// Report the accepted thread and turn as a JSON event on stderr
    #[arg(long)]
    print_accepted: bool,

    /// Exit when a turn needs human approval. The turn remains open in Loop
    #[arg(long)]
    fail_on_approval: bool,

    /// Reuse this key with the same thread to retry a submission safely
    #[arg(long, requires = "thread", value_parser = clap::builder::NonEmptyStringValueParser::new())]
    idempotency_key: Option<String>,

    #[command(flatten)]
    settings: Settings,

    #[command(flatten)]
    wait: WaitOptions,
}

impl Args {
    pub(super) fn prepare(&self, base: &mut BaseArgs) -> Result<String> {
        if self.settings.model.is_some() {
            self.settings.selection()?;
        }
        base.no_input = true;
        crate::ui::set_no_input(true);
        self.read_message()
    }

    fn read_message(&self) -> Result<String> {
        let message = match (&self.message, &self.message_file) {
            (Some(message), _) => message.clone(),
            (_, Some(file)) if file.as_os_str() == "-" => {
                let mut stdin = io::stdin();
                if stdin.is_terminal() {
                    bail!("--message-file - requires piped input. Use: bt loop send \"message\"");
                }
                let mut message = String::new();
                stdin
                    .read_to_string(&mut message)
                    .context("read Loop message from stdin")?;
                message
            }
            (_, Some(file)) => std::fs::read_to_string(file)
                .with_context(|| format!("read Loop message from {}", file.display()))?,
            _ => bail!("a Loop message is required"),
        };
        if message.trim().is_empty() {
            bail!("the Loop message must contain text");
        }
        Ok(message)
    }
}

pub(super) async fn run(client: &ProjectLoop, mut args: Args, message: &str) -> Result<()> {
    if args.settings.model.is_none() {
        if let Some(id) = args.thread {
            args.settings.inherit_model(
                client
                    .runtime
                    .thread_settings(&client.thread(id))
                    .await?
                    .model,
            );
        }
        if args.settings.model.is_none() && args.settings.harness != Some(super::Harness::Pi) {
            let discovery = models::discover(client.ctx.client.clone(), client.routes.clone())
                .await
                .context(
                    "find the default Loop model. Use --model MODEL_ID to select one explicitly",
                )?;
            args.settings
                .choose_default(&discovery.choices, discovery.default.as_ref());
        }
    }
    let parent = trace::resolve(&client.ctx, args.settings.trace_parent.as_deref()).await?;
    let settings = args.settings.selection()?;
    let content = Prompt {
        text: message.to_owned(),
        inline: Vec::new(),
        files: args.attachments,
    }
    .prepare(&client.ctx.client, &client.routes)
    .await?;
    let id = match args.thread {
        Some(id) => id,
        None => {
            client
                .runtime
                .create(&client.agent, settings, args.thread_name.as_deref())
                .await?
                .id
        }
    };
    let thread = client.thread(id);
    let dashboard = client.dashboard(thread.id);
    let submission = tokio::select! {
        result = client.submit(thread, &content, settings, parent.as_deref(), args.idempotency_key.as_deref()) => {
            result.with_context(|| format!("Open the thread in Loop to check the submission: {dashboard}"))?
        }
        result = tokio::signal::ctrl_c() => {
            result.context("listen for interruption")?;
            bail!("Interrupted before Loop acknowledged the submission. Check {dashboard}");
        }
    };
    let thread = client.thread(submission.thread.id);
    let dashboard = client.dashboard(thread.id);
    output::accepted(
        thread.id,
        &submission.turn.id,
        &dashboard,
        client.structured,
        args.print_accepted,
    );
    let mut progress = turn::Progress::default();
    let report = turn::wait(
        &client.runtime,
        &thread,
        &submission.turn.id,
        args.wait.timeout,
        args.fail_on_approval,
        &mut progress,
        |event| {
            if matches!(
                events::approval_event(event),
                Some(ApprovalEvent::Requested(_))
            ) {
                eprintln!("Loop is waiting for human review. Open {dashboard}");
            }
        },
    )
    .await;
    output::result(report, dashboard, client.structured)
}

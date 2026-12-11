mod output;
mod runtime;
mod trace;
mod turn;

use std::io::{self, IsTerminal, Read};
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::{Args, FromArgMatches, Subcommand, ValueEnum};
use dialoguer::console::style;
use serde_json::json;
use uuid::Uuid;

use crate::args::BaseArgs;
use crate::project_context::{resolve_project_command_context_with_auth_mode, ProjectContext};
use crate::ui::{is_interactive, is_quiet, with_spinner, LinePrompt};
use crate::utils::parse_duration_to_seconds;

use self::output::History;
use self::runtime::{
    Agent, ApprovalResponse, EventQuery, Runtime, Selection, SubmitTurn, ThreadRef, UserMessage,
};
use self::trace::TraceParentState;

pub(crate) use self::turn::TurnFailure;

#[derive(Debug, Args)]
#[command(after_help = "\
Examples:
  bt loop
  bt loop list --project test-project --json
  bt loop chat --thread THREAD_ID
  bt loop send \"What changed today?\" --model MODEL_ID --json
  bt loop send --thread THREAD_ID --message-file - --model MODEL_ID --no-input --json

Commands operate on the selected project's Loop threads.
Ctrl-C while waiting detaches locally. Use 'bt loop cancel' to cancel a remote turn.")]
pub struct LoopArgs {
    /// Override the runtime URL. The selected Braintrust credential is sent to this URL.
    #[arg(long, global = true)]
    runtime_url: Option<String>,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Start an interactive chat or open an existing thread
    Chat(ChatArgs),
    /// List the project's recent threads
    List(PageArgs),
    /// Read recent messages from a thread
    View(ViewArgs),
    /// Send a message and wait for the turn to finish
    Send(SendArgs),
    /// Reattach to a turn using the IDs from send or chat
    Wait(WaitArgs),
    /// Request cancellation of a turn running in Loop
    Cancel(TurnArgs),
    /// Approve or deny a pending action on a turn
    Approve(ApproveArgs),
}

#[derive(Debug, Args)]
struct PageArgs {
    /// Maximum number of entries in this page
    #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u32).range(1..=100))]
    limit: u32,

    /// Cursor from the previous page
    #[arg(long)]
    cursor: Option<String>,
}

#[derive(Debug, Args)]
struct ViewArgs {
    /// Full Loop thread ID
    #[arg(value_name = "THREAD_ID")]
    thread: Uuid,

    #[command(flatten)]
    page: PageArgs,
}

#[derive(Debug, Args)]
struct ChatArgs {
    /// Full ID of an existing thread
    #[arg(long)]
    thread: Option<Uuid>,

    #[command(flatten)]
    settings: Settings,

    #[command(flatten)]
    wait: WaitOptions,
}

#[derive(Debug, Args)]
struct SendArgs {
    /// Message to send
    #[arg(value_name = "MESSAGE", required_unless_present = "message_file")]
    message: Option<String>,

    /// Read a UTF-8 prompt from a file, or use - to read stdin
    #[arg(long, conflicts_with = "message")]
    message_file: Option<PathBuf>,

    /// Full ID of an existing thread. Omit to create a thread
    #[arg(long)]
    thread: Option<Uuid>,

    /// Name of the new thread
    #[arg(long, conflicts_with = "thread")]
    thread_name: Option<String>,

    #[command(flatten)]
    settings: Settings,

    #[command(flatten)]
    wait: WaitOptions,
}

#[derive(Debug, Args)]
struct WaitArgs {
    #[command(flatten)]
    ids: TurnArgs,

    #[command(flatten)]
    wait: WaitOptions,
}

#[derive(Debug, Args)]
struct TurnArgs {
    /// Full Loop thread ID
    #[arg(value_name = "THREAD_ID")]
    thread: Uuid,

    /// Turn ID printed by send or chat
    #[arg(value_name = "TURN_ID", value_parser = parse_id)]
    turn: String,
}

#[derive(Debug, Args)]
struct ApproveArgs {
    #[command(flatten)]
    ids: TurnArgs,

    /// Decision for this specific request
    #[arg(value_enum)]
    decision: Decision,

    /// Session ID from the pending approval
    #[arg(long)]
    session: String,

    /// Approval ID from the pending approval
    #[arg(long)]
    approval: String,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Decision {
    Approve,
    Deny,
}

#[derive(Debug, Args)]
struct WaitOptions {
    /// Stop waiting after this duration. The remote turn can continue running
    #[arg(long, default_value = "5m", value_parser = parse_timeout)]
    timeout: Duration,
}

fn parse_timeout(value: &str) -> Result<Duration, String> {
    let duration =
        Duration::from_secs(parse_duration_to_seconds(value).map_err(|error| error.to_string())?);
    if duration.is_zero() || duration > Duration::from_secs(24 * 60 * 60) {
        return Err("timeout must be greater than zero and at most 24h".into());
    }
    Ok(duration)
}

fn parse_id(value: &str) -> Result<String, String> {
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err("expected a Loop turn ID".into());
    }
    Ok(value.into())
}

#[derive(Debug, Args)]
struct Settings {
    /// Choose a runtime harness
    #[arg(
        long,
        env = "BRAINTRUST_LOOP_HARNESS",
        value_enum,
        default_value = "default"
    )]
    harness: Harness,

    /// Loop model ID, as configured in Braintrust
    #[arg(long, env = "BRAINTRUST_LOOP_MODEL")]
    model: Option<String>,

    /// Named Braintrust model endpoint for a configured provider
    #[arg(long, env = "BRAINTRUST_LOOP_ENDPOINT")]
    endpoint: Option<String>,

    /// Attach an explicit Braintrust trace parent
    #[arg(long)]
    trace_parent: Option<String>,
}

impl Settings {
    fn selection(&self) -> Result<Selection<'_>> {
        let model = self.model.as_deref().map(str::trim).filter(|model| !model.is_empty())
            .context("a Loop model is required. Use --model MODEL_ID or set BRAINTRUST_LOOP_MODEL. In chat, use /model MODEL_ID")?;
        let endpoint_name = self.endpoint.as_deref();
        if model.starts_with("braintrust/") && endpoint_name.is_some() {
            bail!("a configured endpoint cannot be used with a Braintrust built-in model");
        }
        Ok(Selection {
            harness: self.harness.wire(),
            model,
            endpoint_name,
        })
    }
}

#[derive(Debug, Clone, Copy, Default, ValueEnum)]
enum Harness {
    #[default]
    Default,
    Codex,
    Pi,
}

impl Harness {
    fn wire(self) -> Option<&'static str> {
        match self {
            Self::Default => None,
            Self::Codex => Some("codex"),
            Self::Pi => Some("pi"),
        }
    }
}

pub async fn run(base: BaseArgs, args: LoopArgs) -> Result<()> {
    let command = match args.command {
        Some(command) => command,
        None => {
            let matches = ChatArgs::augment_args(clap::Command::new("bt loop chat"))
                .try_get_matches_from(["bt loop chat"])?;
            Command::Chat(ChatArgs::from_arg_matches(&matches)?)
        }
    };
    if matches!(command, Command::Chat(_)) && (base.json || !is_interactive()) {
        bail!(
            "interactive chat requires a terminal. Use: bt loop send \"message\" --no-input --json"
        );
    }
    let message = match &command {
        Command::Send(args) => {
            args.settings.selection()?;
            Some(read_message(args)?)
        }
        _ => None,
    };
    let read_only = matches!(
        command,
        Command::List(_) | Command::View(_) | Command::Wait(_)
    );
    let ctx = resolve_project_command_context_with_auth_mode(&base, read_only).await?;
    let runtime = Runtime::new(&ctx.client, args.runtime_url.as_deref())?;
    let agent = with_spinner("Resolving Loop project...", runtime.agent(ctx.project.id)).await?;
    let client = ProjectLoop {
        ctx,
        runtime,
        agent,
        structured: base.json,
    };
    match command {
        Command::Chat(args) => client.chat(args).await,
        Command::List(args) => {
            let page = client
                .runtime
                .list(&client.agent, args.limit, args.cursor.as_deref())
                .await?;
            output::list(&page, &client.ctx.project.name, base.json)
        }
        Command::View(args) => {
            let history = client
                .history(args.thread, args.page.limit, args.page.cursor.as_deref())
                .await?;
            output::history(&history, &client.ctx.project.name, base.json, false)
        }
        Command::Send(args) => {
            client
                .send(args, message.as_deref().context("missing Loop message")?)
                .await
        }
        Command::Wait(args) => {
            client
                .wait(
                    client.thread(args.ids.thread),
                    &args.ids.turn,
                    args.wait.timeout,
                    false,
                )
                .await
        }
        Command::Cancel(args) => client.cancel(client.thread(args.thread), &args.turn).await,
        Command::Approve(args) => {
            let approved = matches!(args.decision, Decision::Approve);
            let result = client
                .runtime
                .approve(
                    &client.thread(args.ids.thread),
                    &args.ids.turn,
                    &ApprovalResponse {
                        session_id: &args.session,
                        approval_id: &args.approval,
                        approved,
                    },
                )
                .await?;
            if base.json {
                output::json(&result)
            } else {
                eprintln!(
                    "Decision recorded. Follow the turn with: bt loop wait {} {} --project {}",
                    args.ids.thread,
                    args.ids.turn,
                    output::quote_arg(&client.ctx.project.name),
                );
                Ok(())
            }
        }
    }
}

fn read_message(args: &SendArgs) -> Result<String> {
    let message = match (&args.message, &args.message_file) {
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

struct ProjectLoop {
    ctx: ProjectContext,
    runtime: Runtime,
    agent: Agent,
    structured: bool,
}

impl ProjectLoop {
    fn thread(&self, id: Uuid) -> ThreadRef {
        ThreadRef {
            agent: self.agent.id,
            id,
        }
    }

    async fn history(&self, id: Uuid, limit: u32, cursor: Option<&str>) -> Result<History> {
        let page = self
            .runtime
            .events(
                &self.thread(id),
                EventQuery {
                    turn_id: None,
                    cursor,
                    limit,
                    latest_first: true,
                },
            )
            .await?;
        let next_cursor = (page.events.len() >= limit as usize)
            .then_some(page.cursor)
            .flatten();
        let messages = page.events.iter().rev().flat_map(turn::messages).collect();
        Ok(History {
            thread_id: id,
            messages,
            next_cursor,
        })
    }

    async fn send(&self, args: SendArgs, message: &str) -> Result<()> {
        let mut trace = TraceParentState::new(args.settings.trace_parent.as_deref())?;
        let settings = args.settings.selection()?;
        let id = match args.thread {
            Some(id) => id,
            None => {
                self.runtime
                    .create(&self.agent, settings, args.thread_name.as_deref())
                    .await?
                    .id
            }
        };
        self.send_turn(
            self.thread(id),
            message,
            settings,
            &mut trace,
            args.wait.timeout,
            false,
        )
        .await
    }

    async fn send_turn(
        &self,
        thread: ThreadRef,
        message: &str,
        settings: Selection<'_>,
        trace: &mut TraceParentState,
        timeout: Duration,
        interactive: bool,
    ) -> Result<()> {
        let input = [UserMessage {
            role: "user",
            content: message,
        }];
        let trace_input = [json!(&input[0])];
        let parent = trace.parent_for_turn(&self.ctx, &trace_input).await?;
        let submission = self
            .runtime
            .submit(
                &thread,
                &SubmitTurn {
                    input,
                    settings,
                    parent: parent.as_deref(),
                    origin_channel: "api",
                },
            )
            .await;
        let submission = match submission {
            Ok(submission) => submission,
            Err(error) => {
                trace.update_turn_end(&self.ctx.client).await;
                return Err(error.context(format!("Loop thread {}", thread.id)));
            }
        };
        let thread = self.thread(submission.thread.id);
        let report = self
            .follow(thread, &submission.turn.id, timeout, interactive)
            .await;
        if report.status.terminal() {
            trace.update_turn_end(&self.ctx.client).await;
        }
        output::result(report, &self.ctx.project.name, self.structured, interactive)
    }

    async fn follow(
        &self,
        thread: ThreadRef,
        turn_id: &str,
        timeout: Duration,
        interactive: bool,
    ) -> turn::Report {
        output::accepted(thread.id, turn_id, self.structured);
        if interactive {
            let mut transcript = output::Transcript::default();
            let report = turn::wait(&self.runtime, &thread, turn_id, timeout, |event| {
                transcript.event(event)
            })
            .await;
            transcript.finish();
            report
        } else {
            with_spinner(
                "Waiting for Loop...",
                turn::wait(&self.runtime, &thread, turn_id, timeout, |_| {}),
            )
            .await
        }
    }

    async fn wait(
        &self,
        thread: ThreadRef,
        turn_id: &str,
        timeout: Duration,
        interactive: bool,
    ) -> Result<()> {
        let report = self.follow(thread, turn_id, timeout, interactive).await;
        output::result(report, &self.ctx.project.name, self.structured, interactive)
    }

    async fn cancel(&self, thread: ThreadRef, turn_id: &str) -> Result<()> {
        let result = self.runtime.cancel(&thread, turn_id).await?;
        if self.structured {
            output::json(&result)
        } else {
            let message = if result.canceled_active_turn {
                "Cancellation requested."
            } else {
                "The runtime found no active turn to cancel."
            };
            eprintln!("{message}");
            Ok(())
        }
    }

    async fn chat(&self, mut args: ChatArgs) -> Result<()> {
        let mut trace = TraceParentState::new(args.settings.trace_parent.as_deref())?;
        if !is_quiet() {
            eprintln!(
                "Loop project {}. Type /help for commands.",
                output::terminal_text(&self.ctx.project.name)
            );
            if args.settings.model.is_none() {
                eprintln!("Choose a Loop model with /model MODEL_ID.");
            }
        }
        let mut thread = args.thread.map(|id| self.thread(id));
        let mut history = Vec::new();
        if let Some(thread) = thread {
            eprintln!("Loop thread {}", thread.id);
            let page = self.history(thread.id, 50, None).await?;
            output::history(&page, &self.ctx.project.name, false, true)?;
            history = page
                .messages
                .into_iter()
                .filter(|message| message.role == "user")
                .map(|message| output::terminal_text(&message.text).replace(['\n', '\t'], " "))
                .collect();
        }
        let mut editor = LinePrompt::new(history);
        let prompt = style("You: ").bold().to_string();
        while let Some(input) = editor.read_line(&prompt, "You: ".len())? {
            let message = input.trim();
            if message.is_empty() {
                continue;
            }
            let result = if message.starts_with('/') {
                self.chat_command(thread, &mut args, message).await
            } else {
                editor.add_history(message);
                self.chat_message(&mut thread, &args, message, &mut trace)
                    .await
                    .map(|()| true)
            };
            match result {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => eprintln!("error: {}", output::terminal_text(&format!("{error:#}"))),
            }
        }
        Ok(())
    }

    async fn chat_message(
        &self,
        thread: &mut Option<ThreadRef>,
        args: &ChatArgs,
        message: &str,
        trace: &mut TraceParentState,
    ) -> Result<()> {
        let settings = args.settings.selection()?;
        let selected = match *thread {
            Some(thread) => thread,
            None => {
                let created = self.runtime.create(&self.agent, settings, None).await?;
                let selected = self.thread(created.id);
                *thread = Some(selected);
                selected
            }
        };
        self.send_turn(selected, message, settings, trace, args.wait.timeout, true)
            .await
    }

    async fn chat_command(
        &self,
        thread: Option<ThreadRef>,
        args: &mut ChatArgs,
        line: &str,
    ) -> Result<bool> {
        let (command, value) = line.split_once(char::is_whitespace).unwrap_or((line, ""));
        let value = value.trim();
        match (command, value) {
            ("/exit" | "/quit", "") => return Ok(false),
            ("/help", "") => eprintln!("/settings\n/harness default|codex|pi\n/model MODEL|clear\n/endpoint NAME|clear\n/wait TURN_ID\n/cancel TURN_ID\n/exit"),
            ("/settings", "") => eprintln!("Harness {}. Model {}. Endpoint {}.",
                args.settings.harness.wire().unwrap_or("default"),
                args.settings.model.as_deref().unwrap_or("unset"),
                args.settings.endpoint.as_deref().unwrap_or("unset")),
            ("/harness", value) => {
                args.settings.harness = Harness::from_str(value, true).map_err(anyhow::Error::msg)?;
            }
            ("/model", "clear") => args.settings.model = None,
            ("/model", value) if !value.is_empty() => args.settings.model = Some(value.to_owned()),
            ("/endpoint", "clear") => args.settings.endpoint = None,
            ("/endpoint", value) if !value.is_empty() => args.settings.endpoint = Some(value.to_owned()),
            ("/wait" | "/cancel", value) => {
                let turn = parse_id(value).map_err(anyhow::Error::msg)?;
                let thread = thread.context("open a Loop thread first")?;
                if command == "/wait" {
                    self.wait(thread, &turn, args.wait.timeout, true).await?;
                } else {
                    self.cancel(thread, &turn).await?;
                }
            }
            _ => bail!("unknown or incomplete command '{command}'. Use /help."),
        }
        Ok(true)
    }
}

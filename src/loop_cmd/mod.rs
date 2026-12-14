mod chat;
mod models;
mod output;
mod runtime;
mod trace;
mod turn;

use std::io::{self, IsTerminal, Read};
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::{Args, FromArgMatches, Subcommand, ValueEnum};
use serde_json::json;
use uuid::Uuid;

use crate::args::BaseArgs;
use crate::project_context::{resolve_project_command_context_with_auth_mode, ProjectContext};
use crate::ui::{is_interactive, with_spinner};
use crate::utils::parse_duration_to_seconds;

use self::output::History;
use self::runtime::{
    Agent, EventQuery, Runtime, Selection, Submission, SubmitTurn, ThreadRef, UserMessage,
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
Ctrl-C closes the local session. Active turns continue in Loop.")]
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
struct WaitOptions {
    /// Stop waiting after this duration. The remote turn can continue running
    #[arg(long, value_parser = parse_timeout)]
    timeout: Option<Duration>,
}

fn parse_timeout(value: &str) -> Result<Duration, String> {
    let duration =
        Duration::from_secs(parse_duration_to_seconds(value).map_err(|error| error.to_string())?);
    if duration.is_zero() || duration > Duration::from_secs(24 * 60 * 60) {
        return Err("timeout must be greater than zero and at most 24h".into());
    }
    Ok(duration)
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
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

pub async fn run(mut base: BaseArgs, args: LoopArgs) -> Result<()> {
    let command = match args.command {
        Some(command) => command,
        None => {
            let matches = ChatArgs::augment_args(clap::Command::new("bt loop chat"))
                .try_get_matches_from(["bt loop chat"])?;
            Command::Chat(ChatArgs::from_arg_matches(&matches)?)
        }
    };
    if matches!(command, Command::Chat(_))
        && (base.json || !is_interactive() || !io::stdout().is_terminal())
    {
        bail!(
            "interactive chat requires a terminal. Use: bt loop send \"message\" --no-input --json"
        );
    }
    let message = match &command {
        Command::Send(args) => {
            args.settings.selection()?;
            base.no_input = true;
            crate::ui::set_no_input(true);
            Some(read_message(args)?)
        }
        _ => None,
    };
    let read_only = matches!(command, Command::List(_) | Command::View(_));
    let ctx = resolve_project_command_context_with_auth_mode(&base, read_only).await?;
    let routes = ctx.client.routes(base.login.custom_ca_pem.as_deref())?;
    let runtime = Runtime::new(&ctx.client, routes.clone(), args.runtime_url.as_deref())?;
    let agent = with_spinner("Resolving Loop project...", runtime.agent(ctx.project.id)).await?;
    let client = ProjectLoop {
        ctx,
        runtime,
        agent,
        structured: base.json,
    };
    match command {
        Command::Chat(args) => chat::run(&client, routes, args).await,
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
            output::history(&history, &client.ctx.project.name, base.json)
        }
        Command::Send(args) => {
            client
                .send(args, message.as_deref().context("missing Loop message")?)
                .await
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
        let thread = self.thread(id);
        let submission = self.submit(thread, message, settings, &mut trace).await?;
        let thread = self.thread(submission.thread.id);
        let dashboard = self.dashboard(thread.id);
        output::accepted(thread.id, &submission.turn.id, self.structured);
        let report = turn::wait(
            &self.runtime,
            &thread,
            &submission.turn.id,
            args.wait.timeout,
            turn::Progress::default(),
            |event| {
                if event.custom_kind() == Some("agent_runtime.approval_requested") {
                    eprintln!("Loop is waiting for human review. Open {dashboard}");
                }
            },
        )
        .await;
        if report.status.terminal() {
            trace.update_turn_end(&self.ctx.client).await;
        }
        output::result(report, dashboard, self.structured)
    }

    fn dashboard(&self, thread: Uuid) -> String {
        format!(
            "{}/app/{}/p/{}/loop/{thread}",
            self.ctx.app_public_url.trim_end_matches('/'),
            urlencoding::encode(self.ctx.client.org_name()),
            urlencoding::encode(&self.ctx.project.name),
        )
    }

    async fn submit(
        &self,
        thread: ThreadRef,
        message: &str,
        settings: Selection<'_>,
        trace: &mut TraceParentState,
    ) -> Result<Submission> {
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
        match submission {
            Ok(submission) => Ok(submission),
            Err(error) => {
                trace.update_turn_end(&self.ctx.client).await;
                Err(error.context(format!("Loop thread {}", thread.id)))
            }
        }
    }
}

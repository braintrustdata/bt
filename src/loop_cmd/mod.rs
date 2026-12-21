mod attachments;
mod chat;
mod events;
mod models;
mod output;
mod runtime;
mod send;
mod trace;
mod turn;

use std::io::{self, IsTerminal};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use clap::{Args, FromArgMatches, Subcommand, ValueEnum};
use uuid::Uuid;

use crate::args::BaseArgs;
use crate::project_context::{resolve_project_command_context_with_auth_mode, ProjectContext};
use crate::ui::{is_interactive, with_spinner};
use crate::utils::parse_duration_to_seconds;

use self::output::History;
use self::runtime::{
    Agent, EventQuery, Runtime, Selection, Submission, SubmitTurn, ThreadRef, UserMessage,
};

pub(crate) use self::output::TurnFailure;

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
    /// List available Loop models and the organization default
    Models,
    /// Send a message and wait for the turn to finish
    Send(send::Args),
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

    /// Reattach to this exact accepted turn, including a turn still in the queue
    #[arg(long, requires = "thread")]
    turn: Option<Uuid>,

    #[command(flatten)]
    settings: Settings,

    #[command(flatten)]
    wait: WaitOptions,
}

#[derive(Debug, Args)]
struct WaitOptions {
    /// Limit the wait after acceptance or reattachment. The remote turn can continue running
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
    /// Choose a runtime harness. Chat uses the saved harness if omitted
    #[arg(long, env = "BRAINTRUST_LOOP_HARNESS", value_enum)]
    harness: Option<Harness>,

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
    fn inherit_model(&mut self, saved: Option<runtime::SavedModelSettings>) {
        if let Some(saved) = saved.filter(|_| self.model.is_none()) {
            self.model = saved.model;
            if self.endpoint.is_none() {
                self.endpoint = saved.endpoint_name;
            }
        }
    }

    fn choose_default(
        &mut self,
        choices: &[models::ModelChoice],
        default: Option<&models::ModelChoice>,
    ) {
        if self.model.is_some() || self.harness == Some(Harness::Pi) {
            return;
        }
        let choice = match &self.endpoint {
            Some(endpoint) => choices
                .iter()
                .find(|choice| choice.endpoint.as_ref() == Some(endpoint)),
            None => default,
        };
        if let Some(choice) = choice {
            self.model = Some(choice.model.clone());
            self.endpoint.clone_from(&choice.endpoint);
        }
    }

    fn selection(&self) -> Result<Selection<'_>> {
        let model = self.model.as_deref().map(str::trim).filter(|model| !model.is_empty())
            .context("a Loop model is required. Use --model MODEL_ID or set BRAINTRUST_LOOP_MODEL. In chat, use /model MODEL_ID")?;
        let endpoint_name = self.endpoint.as_deref();
        if model.starts_with("braintrust/") && endpoint_name.is_some() {
            bail!("a configured endpoint cannot be used with a Braintrust built-in model");
        }
        Ok(Selection {
            harness: self.harness.and_then(Harness::wire),
            model,
            endpoint_name,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Harness {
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
        Command::Send(args) => Some(args.prepare(&mut base)?),
        _ => None,
    };
    if matches!(command, Command::Models) {
        let login = crate::auth::login_read_only(&base).await?;
        let client = crate::http::ApiClient::new(&login)?;
        let routes = client.routes(base.login.custom_ca_pem.as_deref())?;
        let discovery = models::discover(client, routes).await?;
        return output::models(&discovery, base.json);
    }
    let read_only = matches!(command, Command::List(_) | Command::View(_));
    let ctx = resolve_project_command_context_with_auth_mode(&base, read_only).await?;
    let routes = ctx.client.routes(base.login.custom_ca_pem.as_deref())?;
    let runtime = Runtime::new(&ctx.client, routes.clone(), args.runtime_url.as_deref())?;
    let agent = with_spinner("Resolving Loop project...", runtime.agent(ctx.project.id)).await?;
    let client = ProjectLoop {
        ctx,
        runtime,
        routes,
        agent,
        structured: base.json,
    };
    match command {
        Command::Models => unreachable!("models are listed before resolving the Loop agent"),
        Command::Chat(args) => chat::run(&client, args).await,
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
            send::run(
                &client,
                args,
                message.as_deref().context("missing Loop message")?,
            )
            .await
        }
    }
}

struct ProjectLoop {
    ctx: ProjectContext,
    runtime: Runtime,
    routes: crate::http::ApiRoutes,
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
        let next_cursor = page.cursor;
        let messages = page
            .events
            .iter()
            .rev()
            .flat_map(events::messages)
            .collect();
        Ok(History {
            thread_id: id,
            messages,
            next_cursor,
        })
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
        message: &attachments::Content,
        settings: Selection<'_>,
        parent: Option<&str>,
        idempotency_key: Option<&str>,
    ) -> Result<Submission> {
        self.runtime
            .submit(
                &thread,
                &SubmitTurn {
                    input: [UserMessage {
                        role: "user",
                        content: message,
                    }],
                    settings,
                    parent,
                    origin_channel: "api",
                    idempotency_key,
                },
            )
            .await
    }
}

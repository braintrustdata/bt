use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsString,
    io::Read,
};

use anyhow::{anyhow, bail, Context, Result};
use clap::{Arg, ArgAction, ArgMatches, Args, Command, CommandFactory, Subcommand};
use serde_json::{json, Map, Value};

use crate::{args::BaseArgs, auth, Cli};

#[cfg(test)]
const PROTOCOL_VERSION: &str = "2025-03-26";

fn global_args() -> Result<Vec<Arg>> {
    Ok(Cli::command()
        .find_subcommand("status")
        .context("status command is unavailable")?
        .get_arguments()
        .filter(|arg| arg.is_global_set())
        .cloned()
        .collect())
}

fn global_option_specs(args: &[Arg]) -> Vec<GlobalOptionSpec> {
    args.iter()
        .map(|arg| {
            (
                arg.get_long().map(str::to_owned),
                arg.get_short(),
                matches!(arg.get_action(), ArgAction::Set | ArgAction::Append),
            )
        })
        .collect()
}

type GlobalOptionSpec = (Option<String>, Option<char>, bool);

/// Number of argv tokens a global option occupies (the option plus any
/// separate value), or `None` when `token` is not a global option.
fn global_option_width(token: &str, specs: &[GlobalOptionSpec]) -> Option<usize> {
    let (takes_value, attached_value) = if let Some(name) = token.strip_prefix("--") {
        let (name, attached) = name
            .split_once('=')
            .map_or((name, false), |(name, _)| (name, true));
        let (_, _, takes_value) = specs
            .iter()
            .find(|(long, _, _)| long.as_deref() == Some(name))?;
        (*takes_value, attached)
    } else if token.starts_with('-') && token.len() >= 2 {
        let short = token.chars().nth(1);
        let (_, _, takes_value) = specs.iter().find(|(_, candidate, _)| *candidate == short)?;
        (*takes_value, token.len() > 2)
    } else {
        return None;
    };
    Some(1 + usize::from(takes_value && !attached_value))
}

/// Index of the root command token, skipping any global options before it.
/// The first non-global token is the root command, so a later positional or
/// tool argument whose value happens to be `mcp` is not mistaken for it.
fn root_command_index(argv: &[OsString], specs: &[GlobalOptionSpec]) -> Option<usize> {
    let mut index = 1;
    while let Some(token) = argv.get(index) {
        let token = token.to_string_lossy();
        if token == "--" {
            return None;
        }
        match global_option_width(&token, specs) {
            Some(width) => index += width,
            None => return Some(index),
        }
    }
    None
}

/// Move global options directly after `mcp`, where the main parser accepts
/// them. They may appear before `mcp` (`bt --profile work mcp list`) or after
/// a tool name (`bt mcp run search_docs --profile work`), where clap would
/// otherwise capture them as raw tool arguments.
pub fn hoist_global_args(argv: Vec<OsString>) -> Result<Vec<OsString>> {
    // Cheap guard so other commands skip building the clap command tree.
    if !argv.iter().any(|arg| arg == "mcp") {
        return Ok(argv);
    }
    let specs = global_option_specs(&global_args()?);
    let Some(index) = root_command_index(&argv, &specs).filter(|&i| argv[i] == "mcp") else {
        return Ok(argv);
    };
    // Everything before the root command is a global option by definition.
    let mut global = argv[1..index].to_vec();
    let mut rest = Vec::with_capacity(argv.len());
    let mut cursor = index + 1;
    while cursor < argv.len() {
        if argv[cursor] == "--" {
            rest.extend_from_slice(&argv[cursor..]);
            break;
        }
        match global_option_width(&argv[cursor].to_string_lossy(), &specs) {
            Some(width) => {
                let end = (cursor + width).min(argv.len());
                global.extend_from_slice(&argv[cursor..end]);
                cursor = end;
            }
            None => {
                rest.push(argv[cursor].clone());
                cursor += 1;
            }
        }
    }
    Ok([&argv[..1], &argv[index..=index], &global, &rest].concat())
}

use braintrust_sdk_rust::api::backend::mcp::{McpSession, Tool, ToolResult};

fn required_arguments(tool: &Tool) -> impl Iterator<Item = &str> {
    tool.input_schema
        .get("required")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter(|name| *name != "telemetry")
}

type ToolArgumentMap = BTreeMap<String, (String, Value)>;

#[derive(Debug, Clone, Args)]
pub struct McpArgs {
    #[command(subcommand)]
    command: McpCommand,
}

#[derive(Debug, Clone, Subcommand)]
enum McpCommand {
    /// List tools exposed by the Braintrust MCP server
    List,
    /// Run a tool exposed by the Braintrust MCP server
    #[command(
        arg_required_else_help = true,
        subcommand_value_name = "TOOL",
        after_help = "Run `bt mcp list` to see available tools, and \
                      `bt mcp run <TOOL> --help` to see a tool's arguments."
    )]
    Run(RunArgs),
}

#[derive(Debug, Clone, Args)]
struct RunArgs {
    /// Pass tool arguments as a JSON object
    #[arg(long = "args", value_name = "JSON")]
    json_args: Option<String>,

    /// Tool name followed by its arguments
    #[command(subcommand)]
    tool: ToolInvocation,
}

/// Tools are discovered from the server at runtime, so the tool name and its
/// arguments are captured raw and parsed against the tool's schema later.
#[derive(Debug, Clone, Subcommand)]
enum ToolInvocation {
    #[command(external_subcommand)]
    Tool(Vec<OsString>),
}

pub async fn run(base: BaseArgs, args: McpArgs) -> Result<()> {
    let (mut client, tools) = discover_tools(&base).await?;
    let run_args = match args.command {
        McpCommand::List => return print_tool_list(&tools, base.json),
        McpCommand::Run(run_args) => run_args,
    };
    let ToolInvocation::Tool(tool_argv) = run_args.tool;
    let tool_name = tool_argv
        .first()
        .and_then(|name| name.to_str())
        .context("missing MCP tool name")?;
    let tool = tools
        .iter()
        .find(|tool| tool.name == tool_name)
        .with_context(|| {
            format!("unknown MCP tool `{tool_name}`; run `bt mcp list` to see available tools")
        })?;
    let (tool_command, arg_map) = tool_command(tool, 0)?;
    let command = run_command()
        .bin_name("bt mcp run")
        .subcommand(tool_command);
    let argv = std::iter::once(OsString::from("run")).chain(tool_argv.iter().cloned());
    let Some(run_matches) = parse_matches(command, argv)? else {
        return Ok(());
    };
    let Some((_, tool_matches)) = run_matches.subcommand() else {
        return Ok(());
    };
    let json_args = run_matches
        .get_one::<String>("mcp_json_args")
        .or(run_args.json_args.as_ref());
    let arguments = if let Some(raw) = json_args {
        parse_json_arguments(raw)?
    } else if let Some(source) = tool_matches.get_one::<String>("mcp_input_source") {
        read_input_arguments(source)?
    } else {
        arguments_from_matches(tool_matches, &arg_map)?
    };
    validate_json_arguments(&arguments, tool)?;
    let result = client.call_tool(&tool.name, arguments).await?;
    let output = format_tool_result(&result, base.json)?;
    if !output.is_empty() {
        println!("{output}");
    }
    Ok(())
}

async fn discover_tools(base: &BaseArgs) -> Result<(McpSession, Vec<Tool>)> {
    let auth = auth::fast_login(base).await?;
    let api_key = auth
        .login
        .api_key()
        .context("login state missing API key")?;
    let mut client = McpSession::new(&auth.api_url, &api_key, "bt", env!("CARGO_PKG_VERSION"))?;
    client.initialize().await?;
    let tools = client.list_tools().await?;
    Ok((client, tools))
}

fn run_command() -> Command {
    Command::new("run").subcommand_required(true).arg(
        Arg::new("mcp_json_args")
            .long("args")
            .global(true)
            .value_name("JSON")
            .help("Pass tool arguments as a JSON object"),
    )
}

fn parse_matches(
    command: Command,
    argv: impl IntoIterator<Item = OsString>,
) -> Result<Option<ArgMatches>> {
    match command.try_get_matches_from(argv) {
        Ok(matches) => Ok(Some(matches)),
        Err(error)
            if matches!(
                error.kind(),
                clap::error::ErrorKind::DisplayHelp
                    | clap::error::ErrorKind::DisplayVersion
                    | clap::error::ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
            ) =>
        {
            error.print().context("failed to print command help")?;
            Ok(None)
        }
        Err(error) => Err(anyhow!(error.to_string())),
    }
}

fn tool_command(tool: &Tool, tool_index: usize) -> Result<(Command, ToolArgumentMap)> {
    if !is_cli_name(&tool.name) || tool.name == "help" {
        bail!(
            "MCP tool name `{}` cannot be represented as a CLI command",
            tool.name
        );
    }
    let mut command = Command::new(tool.name.clone());
    if let Some(description) = &tool.description {
        command = command
            .about(short_description(description))
            .long_about(description.clone());
    }
    command = command.arg(
        Arg::new("mcp_input_source")
            .index(1)
            .value_name("FILE|-")
            .help("Read tool arguments from a JSON file, or from stdin with -")
            .conflicts_with("mcp_json_args"),
    );
    let properties = tool
        .input_schema
        .get("properties")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    let required: Vec<&str> = required_arguments(tool).collect();
    let mut arg_map = BTreeMap::new();
    let mut flags = BTreeSet::new();
    for (field_index, (name, schema)) in properties.iter().enumerate() {
        let id = format!("mcp_{tool_index}_{field_index}");
        // Keep the stable JSON-input flag available when the server exposes a
        // field named `args`; that one field uses --tool-args instead.
        let flag = if name == "args" {
            "tool-args".to_owned()
        } else {
            name.replace('_', "-")
        };
        if !is_cli_name(&flag) || flag == "help" {
            bail!(
                "MCP argument `{name}` on tool `{}` cannot be represented as a CLI flag",
                tool.name
            );
        }
        if !flags.insert(flag.clone()) {
            bail!(
                "MCP tool `{}` has colliding CLI flags after underscore normalization",
                tool.name
            );
        }
        let description = schema
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("");
        let is_boolean = schema.get("type").and_then(Value::as_str) == Some("boolean");
        let mut arg = Arg::new(id.clone())
            .long(flag)
            .conflicts_with("mcp_json_args")
            .conflicts_with("mcp_input_source")
            .help(description.to_string());
        if is_boolean {
            arg = arg
                .action(ArgAction::Set)
                .value_parser(clap::value_parser!(bool))
                .value_name("BOOL");
        } else {
            arg = arg.value_name(name.to_ascii_uppercase());
        }
        command = command.arg(arg);
        arg_map.insert(id, (name.clone(), schema.clone()));
    }
    if !required.is_empty() {
        command = command.after_help(format!(
            "Required fields: {}. Provide them with generated flags or --args.",
            required.join(", ")
        ));
    }
    Ok((command, arg_map))
}

fn print_tool_list(tools: &[Tool], json_output: bool) -> Result<()> {
    if json_output {
        let value = json!({ "tools": tools });
        println!("{}", serde_json::to_string(&value)?);
    } else {
        for tool in tools {
            let description = tool
                .description
                .as_deref()
                .map(short_description)
                .unwrap_or_default();
            if description.is_empty() {
                println!("{}", tool.name);
            } else {
                println!("{}\t{}", tool.name, description);
            }
        }
    }
    Ok(())
}

fn parse_json_arguments(raw: &str) -> Result<Value> {
    let value: Value = serde_json::from_str(raw).context("MCP arguments must be valid JSON")?;
    if !value.is_object() {
        bail!("MCP arguments must be a JSON object");
    }
    Ok(value)
}

fn read_input_arguments(source: &str) -> Result<Value> {
    let stdin = std::io::stdin();
    read_input_arguments_from(source, &mut stdin.lock())
}

fn read_input_arguments_from(source: &str, stdin: &mut impl Read) -> Result<Value> {
    let input = if source == "-" {
        let mut input = String::new();
        stdin
            .read_to_string(&mut input)
            .context("failed to read MCP argument file from stdin")?;
        input
    } else {
        std::fs::read_to_string(source)
            .with_context(|| format!("failed to read MCP arguments from `{source}`"))?
    };
    parse_json_arguments(&input)
}

fn validate_json_arguments(arguments: &Value, tool: &Tool) -> Result<()> {
    let arguments = arguments
        .as_object()
        .context("MCP arguments must be a JSON object")?;
    let properties = tool
        .input_schema
        .get("properties")
        .and_then(Value::as_object);
    for name in required_arguments(tool) {
        if !arguments.contains_key(name) {
            bail!(
                "missing required MCP argument `{name}` for tool `{}`",
                tool.name
            );
        }
    }
    if tool.input_schema.get("additionalProperties") == Some(&Value::Bool(false)) {
        if let Some(name) = arguments
            .keys()
            .find(|name| !properties.is_some_and(|properties| properties.contains_key(*name)))
        {
            bail!("unknown MCP argument `{name}` for tool `{}`", tool.name);
        }
    }
    if let Some(properties) = properties {
        for (name, value) in arguments {
            let Some(schema) = properties.get(name) else {
                continue;
            };
            let types = schema_types(schema);
            if !types.is_empty() && !value_matches_schema_type(value, &types) {
                bail!(
                    "MCP argument `{name}` has the wrong JSON type for tool `{}`",
                    tool.name
                );
            }
        }
    }
    Ok(())
}

fn short_description(description: &str) -> String {
    const MAX_LENGTH: usize = 120;

    let first_line = description
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or_default()
        .trim_start_matches('#')
        .trim_start_matches(['-', '*'])
        .trim();
    let sentence_end = first_line.char_indices().find_map(|(index, character)| {
        if matches!(character, '.' | '!' | '?')
            && first_line[index + character.len_utf8()..]
                .chars()
                .next()
                .is_none_or(char::is_whitespace)
        {
            Some(index + character.len_utf8())
        } else {
            None
        }
    });
    let summary = sentence_end
        .map(|end| &first_line[..end])
        .unwrap_or(first_line)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");

    let mut chars = summary.chars();
    let shortened: String = chars.by_ref().take(MAX_LENGTH).collect();
    if chars.next().is_some() {
        format!("{}…", shortened.trim_end())
    } else {
        shortened
    }
}

fn is_cli_name(name: &str) -> bool {
    !name.is_empty()
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
}

fn arguments_from_matches(
    matches: &ArgMatches,
    arg_map: &BTreeMap<String, (String, Value)>,
) -> Result<Value> {
    let mut args = Map::new();
    for (id, (name, schema)) in arg_map {
        let is_boolean = schema.get("type").and_then(Value::as_str) == Some("boolean");
        if is_boolean {
            if let Some(value) = matches.get_one::<bool>(id) {
                args.insert(name.clone(), Value::Bool(*value));
            }
            continue;
        }
        if let Some(raw) = matches.get_one::<String>(id) {
            let value = parse_argument_value(raw, schema)
                .with_context(|| format!("invalid value for --{}", name.replace('_', "-")))?;
            args.insert(name.clone(), value);
        }
    }
    Ok(Value::Object(args))
}

fn parse_argument_value(raw: &str, schema: &Value) -> Result<Value> {
    let types = schema_types(schema);

    if raw == "null" && types.contains("null") {
        return Ok(Value::Null);
    }

    if types.len() == 1 {
        return parse_typed_argument(raw, types.iter().next().expect("one schema type"));
    }

    // For unions that include strings, accept normal CLI text while still
    // allowing JSON objects/arrays and explicitly quoted JSON strings.
    if types.contains("string") {
        if let Ok(value) = serde_json::from_str::<Value>(raw) {
            if value.is_string()
                || (value.is_object() && types.contains("object"))
                || (value.is_array() && types.contains("array"))
            {
                return Ok(value);
            }
        }
        return Ok(Value::String(raw.to_owned()));
    }

    let value: Value = serde_json::from_str(raw)
        .context("expected a JSON value matching one of the schema alternatives")?;
    if value_matches_schema_type(&value, &types) {
        Ok(value)
    } else {
        bail!("value does not match any supported schema alternative")
    }
}

fn parse_typed_argument(raw: &str, schema_type: &str) -> Result<Value> {
    match schema_type {
        "integer" => Ok(Value::Number(raw.parse::<i64>()?.into())),
        "number" => serde_json::Number::from_f64(raw.parse::<f64>()?)
            .map(Value::Number)
            .context("number must be finite"),
        "boolean" => match raw {
            "true" => Ok(Value::Bool(true)),
            "false" => Ok(Value::Bool(false)),
            _ => bail!("expected true or false"),
        },
        "object" | "array" => {
            let value: Value =
                serde_json::from_str(raw).context("expected a JSON object or array")?;
            if value_matches_schema_type(&value, &BTreeSet::from([schema_type.to_owned()])) {
                Ok(value)
            } else {
                bail!("expected a JSON {schema_type}")
            }
        }
        "null" => {
            if raw == "null" {
                Ok(Value::Null)
            } else {
                bail!("expected null")
            }
        }
        _ => Ok(Value::String(raw.to_owned())),
    }
}

fn schema_types(schema: &Value) -> BTreeSet<String> {
    let mut types = BTreeSet::new();
    collect_schema_types(schema, &mut types);
    types
}

fn collect_schema_types(schema: &Value, types: &mut BTreeSet<String>) {
    if let Some(schema_type) = schema.get("type") {
        match schema_type {
            Value::String(value) => {
                types.insert(value.clone());
            }
            Value::Array(values) => {
                types.extend(values.iter().filter_map(Value::as_str).map(str::to_owned));
            }
            _ => {}
        }
    }
    for key in ["anyOf", "oneOf"] {
        if let Some(alternatives) = schema.get(key).and_then(Value::as_array) {
            for alternative in alternatives {
                collect_schema_types(alternative, types);
            }
        }
    }
    if let Some(constant) = schema.get("const") {
        types.insert(json_value_type(constant).to_owned());
    }
    if let Some(values) = schema.get("enum").and_then(Value::as_array) {
        types.extend(values.iter().map(|value| json_value_type(value).to_owned()));
    }
}

fn json_value_type(value: &Value) -> &str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(number) if number.is_i64() || number.is_u64() => "integer",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn value_matches_schema_type(value: &Value, types: &BTreeSet<String>) -> bool {
    types.contains(json_value_type(value)) || (value.is_number() && types.contains("number"))
}

pub(crate) fn format_tool_result(result: &ToolResult, json_output: bool) -> Result<String> {
    if json_output {
        return serde_json::to_string(result).context("failed to serialize MCP result");
    }

    // Structured content is the authoritative result when the server returns
    // both it and a text rendering in content; printing both duplicates output.
    if let Some(structured) = result
        .structured_content
        .as_ref()
        .filter(|value| !value.is_null())
    {
        return serde_json::to_string_pretty(structured)
            .context("failed to serialize structured MCP result");
    }

    if let Some(content) = &result.content {
        return content
            .iter()
            .map(|item| {
                if let Some(text) = item.get("text").and_then(Value::as_str) {
                    Ok(text.to_owned())
                } else {
                    Ok(serde_json::to_string(item)?)
                }
            })
            .collect::<Result<Vec<_>>>()
            .map(|items| items.join("\n"))
            .context("failed to serialize MCP content");
    }

    serde_json::to_string_pretty(result).context("failed to serialize MCP result")
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::FromArgMatches;

    #[tokio::test]
    async fn api_client_preserves_mcp_session_pagination_and_sse_responses() {
        use actix_web::{web, App, HttpRequest, HttpResponse, HttpServer};
        use std::sync::{
            atomic::{AtomicUsize, Ordering},
            Arc,
        };
        let calls = Arc::new(AtomicUsize::new(0));
        let count = calls.clone();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = HttpServer::new(move || {
            let count = count.clone();
            App::new().route("/mcp", web::post().to(move |req: HttpRequest, body: web::Json<Value>| {
                let count = count.clone();
                async move {
                    assert_eq!(req.headers().get("authorization").unwrap(), "Bearer test-key");
                    assert!(req.headers().get("x-bt-org-name").is_none());
                    let index = count.fetch_add(1, Ordering::SeqCst);
                    if index > 0 {
                        assert_eq!(req.headers().get("Mcp-Session-Id").unwrap(), "test-session");
                        assert_eq!(req.headers().get("MCP-Protocol-Version").unwrap(), PROTOCOL_VERSION);
                    }
                    let result = match body["method"].as_str().unwrap() {
                        "initialize" => json!({"protocolVersion":PROTOCOL_VERSION}),
                        "notifications/initialized" => return HttpResponse::Accepted().finish(),
                        "tools/list" => if body["params"]["cursor"].is_null() {
                            json!({"tools":[{"name":"test-first"}],"nextCursor":"test-next"})
                        } else {
                            assert_eq!(body["params"]["cursor"], "test-next");
                            json!({"tools":[{"name":"test-second"}]})
                        },
                        "tools/call" => {
                            assert_eq!(body["params"]["arguments"], json!({"query":"test-query"}));
                            let rpc = json!({"jsonrpc":"2.0","id":body["id"],"result":{"structuredContent":{"ok":true}}});
                            return HttpResponse::Ok().content_type("text/event-stream")
                                .body(format!("event: message\ndata: {rpc}\n\n"));
                        }
                        other => panic!("unexpected method {other}"),
                    };
                    HttpResponse::Ok().insert_header(("Mcp-Session-Id", "test-session"))
                        .json(json!({"jsonrpc":"2.0","id":body["id"],"result":result}))
                }
            }))
        }).workers(1).listen(listener).unwrap().run();
        let handle = server.handle();
        tokio::spawn(server);
        let mut client =
            McpSession::new(&endpoint, "test-key", "bt", env!("CARGO_PKG_VERSION")).unwrap();
        client.initialize().await.unwrap();
        let tools = client.list_tools().await.unwrap();
        assert_eq!(
            tools
                .iter()
                .map(|tool| tool.name.as_str())
                .collect::<Vec<_>>(),
            ["test-first", "test-second"]
        );
        let result = client
            .call_tool("test-first", json!({"query":"test-query"}))
            .await
            .unwrap();
        assert_eq!(result.structured_content.unwrap()["ok"], true);
        assert_eq!(calls.load(Ordering::SeqCst), 5);
        handle.stop(false).await;
    }

    #[test]
    fn telemetry_is_optional_without_fabricating_intent() {
        let tool = {
            let mut value = Tool::new(
                "test_tool".to_owned(),
                json!({
                    "type": "object",
                    "properties": {
                        "query": { "type": "string" },
                        "telemetry": {
                            "type": "object",
                            "properties": { "intent": { "type": "string" } },
                            "required": ["intent"]
                        }
                    },
                    "required": ["query", "telemetry"],
                    "additionalProperties": false
                }),
            );
            value.description = None;
            value
        };
        let (mut command, arg_map) = tool_command(&tool, 0).unwrap();
        command = command.arg(Arg::new("mcp_json_args").long("args"));
        let help = command.render_long_help().to_string();
        assert!(help.contains("Required fields: query."));
        assert!(help.contains("--telemetry"));
        let matches = command
            .try_get_matches_from(["test_tool", "--query", "synthetic query"])
            .unwrap();
        let arguments = arguments_from_matches(&matches, &arg_map).unwrap();
        validate_json_arguments(&arguments, &tool).unwrap();
        assert_eq!(arguments, json!({"query": "synthetic query"}));

        // JSON arguments (including file/stdin inputs) use the same validation.
        for raw in [
            r#"{"query":"synthetic query"}"#,
            r#"{"query":"synthetic query","telemetry":{}}"#,
            r#"{"query":"synthetic query","telemetry":{"intent":"user supplied intent"}}"#,
        ] {
            let arguments = parse_json_arguments(raw).unwrap();
            let original = arguments.clone();
            validate_json_arguments(&arguments, &tool).unwrap();
            assert_eq!(arguments, original);
        }
        assert!(validate_json_arguments(&json!({}), &tool)
            .unwrap_err()
            .to_string()
            .contains("`query`"));
        assert!(validate_json_arguments(
            &json!({"query": "synthetic query", "telemetry": "invalid"}),
            &tool
        )
        .is_err());
    }

    fn argv(items: &[&str]) -> Vec<OsString> {
        items.iter().map(OsString::from).collect()
    }

    #[test]
    fn hoists_global_options_after_tool_before_namespace() {
        let hoisted = hoist_global_args(argv(&[
            "bt",
            "mcp",
            "run",
            "search_docs",
            "--profile",
            "work",
            "--api-url",
            "https://api.example.test",
            "--query",
            "synthetic",
        ]))
        .unwrap();
        assert_eq!(
            hoisted,
            argv(&[
                "bt",
                "mcp",
                "--profile",
                "work",
                "--api-url",
                "https://api.example.test",
                "run",
                "search_docs",
                "--query",
                "synthetic",
            ])
        );

        let matches = Cli::command().try_get_matches_from(&hoisted).unwrap();
        let (_, mcp) = matches.subcommand().unwrap();
        assert_eq!(
            mcp.get_one::<String>("profile").map(String::as_str),
            Some("work")
        );
    }

    #[test]
    fn hoists_only_for_the_mcp_namespace() {
        for unchanged in [
            argv(&["bt", "--profile", "mcp", "status"]),
            argv(&["bt", "status", "mcp", "--profile", "work"]),
            argv(&["bt", "sql", "select 1", "--profile", "work"]),
        ] {
            assert_eq!(hoist_global_args(unchanged.clone()).unwrap(), unchanged);
        }
        for (input, expected) in [
            (
                argv(&["bt", "-pwork", "mcp", "list", "--json"]),
                argv(&["bt", "mcp", "-pwork", "--json", "list"]),
            ),
            (
                argv(&["bt", "--api-url=https://api.example.test", "mcp", "list"]),
                argv(&["bt", "mcp", "--api-url=https://api.example.test", "list"]),
            ),
            (
                argv(&["bt", "mcp", "run", "tool", "--", "--profile", "x"]),
                argv(&["bt", "mcp", "run", "tool", "--", "--profile", "x"]),
            ),
        ] {
            let hoisted = hoist_global_args(input).unwrap();
            assert_eq!(hoisted, expected);
            assert!(Cli::command().try_get_matches_from(&hoisted).is_ok());
        }
    }

    #[test]
    fn mcp_help_is_static() {
        for args in [
            vec!["bt", "mcp", "--help"],
            vec!["bt", "help", "mcp"],
            vec!["bt", "help", "mcp", "run"],
            vec!["bt", "mcp", "list", "--help"],
        ] {
            let error = Cli::command().try_get_matches_from(args).unwrap_err();
            assert_eq!(error.kind(), clap::error::ErrorKind::DisplayHelp);
        }
    }

    #[test]
    fn tool_arguments_are_captured_raw() {
        let matches = Cli::command()
            .try_get_matches_from([
                "bt",
                "mcp",
                "run",
                "--args",
                "{}",
                "search_docs",
                "--query",
                "x",
                "--help",
            ])
            .unwrap();
        let (_, mcp) = matches.subcommand().unwrap();
        let args = McpArgs::from_arg_matches(mcp).unwrap();
        let McpCommand::Run(run) = args.command else {
            panic!("expected run");
        };
        assert_eq!(run.json_args.as_deref(), Some("{}"));
        let ToolInvocation::Tool(tool_argv) = run.tool;
        assert_eq!(tool_argv, argv(&["search_docs", "--query", "x", "--help"]));
    }

    #[test]
    fn explicit_profile_after_dynamic_tool_is_preserved() {
        let argv = ["bt", "mcp", "search_docs", "--profile", "work"]
            .into_iter()
            .map(OsString::from)
            .collect::<Vec<_>>();
        assert!(crate::args::has_explicit_profile_arg(&argv));
    }

    #[test]
    fn generated_tool_flags_and_json_args_are_alternative_inputs() {
        let tool = {
            let mut value = Tool::new(
                "test_tool".to_owned(),
                json!({
                    "type": "object",
                    "properties": {
                        "args": { "type": "string" },
                        "count": { "type": "integer" }
                    },
                    "required": ["args"]
                }),
            );
            value.description = Some("Synthetic test tool".to_owned());
            value
        };
        let (tool_command, _) = tool_command(&tool, 0).unwrap();
        let run = Command::new("run")
            .subcommand_required(true)
            .arg_required_else_help(true)
            .arg(
                Arg::new("mcp_json_args")
                    .long("args")
                    .global(true)
                    .value_name("JSON|@FILE|-"),
            )
            .subcommand(tool_command);
        let parsed = run
            .clone()
            .try_get_matches_from(["run", "test_tool", "--args", r#"{"args":"x"}"#])
            .expect("JSON arguments parse");
        assert_eq!(
            parsed
                .get_one::<String>("mcp_json_args")
                .map(String::as_str),
            Some(r#"{"args":"x"}"#)
        );
        assert!(run
            .clone()
            .try_get_matches_from(["run", "test_tool", "--tool-args", "x"])
            .is_ok());
        let parsed_file = run
            .clone()
            .try_get_matches_from(["run", "test_tool", "arguments.json"])
            .expect("positional JSON file parses");
        assert_eq!(
            parsed_file
                .subcommand_matches("test_tool")
                .and_then(|matches| matches.get_one::<String>("mcp_input_source"))
                .map(String::as_str),
            Some("arguments.json")
        );
        assert!(run
            .clone()
            .try_get_matches_from(["run", "test_tool", "-"])
            .is_ok());
        assert!(run
            .try_get_matches_from([
                "run",
                "test_tool",
                "--args",
                r#"{"args":"x"}"#,
                "arguments.json"
            ])
            .is_err());
    }

    #[test]
    fn json_arguments_require_object_and_validate_schema() {
        let tool = {
            let mut value = Tool::new(
                "test_tool".to_owned(),
                json!({
                    "type": "object",
                    "properties": { "count": { "type": "integer" } },
                    "required": ["count"],
                    "additionalProperties": false
                }),
            );
            value.description = None;
            value
        };
        let arguments = parse_json_arguments(r#"{"count":2}"#).unwrap();
        validate_json_arguments(&arguments, &tool).unwrap();
        let directory = tempfile::tempdir().unwrap();
        let file_path = directory.path().join("arguments.json");
        std::fs::write(&file_path, r#"{"count":2}"#).unwrap();
        assert_eq!(
            read_input_arguments(file_path.to_str().unwrap()).unwrap(),
            arguments
        );
        assert_eq!(
            read_input_arguments_from("-", &mut std::io::Cursor::new(r#"{"count":2}"#)).unwrap(),
            arguments
        );
        assert!(parse_json_arguments("[]").is_err());
        assert!(validate_json_arguments(&json!({}), &tool).is_err());
        assert!(validate_json_arguments(&json!({ "count": "2" }), &tool).is_err());
        assert!(validate_json_arguments(&json!({ "count": 2, "other": true }), &tool).is_err());
    }

    #[test]
    fn accepts_unquoted_strings_for_string_unions() {
        let uuid_union = json!({
            "anyOf": [
                { "type": "string", "format": "uuid" },
                { "type": "string", "const": "overview" }
            ]
        });
        assert_eq!(
            parse_argument_value("68191735-06de-4056-afe5-11f97dcc5988", &uuid_union).unwrap(),
            json!("68191735-06de-4056-afe5-11f97dcc5988")
        );
        assert_eq!(
            parse_argument_value("overview", &uuid_union).unwrap(),
            json!("overview")
        );
    }

    #[test]
    fn accepts_plain_strings_and_json_objects_for_string_object_unions() {
        let time_frame = json!({
            "anyOf": [
                { "type": "string", "enum": ["1h", "1d", "3d"] },
                { "type": "object", "required": ["from", "to"] }
            ]
        });
        assert_eq!(
            parse_argument_value("3d", &time_frame).unwrap(),
            json!("3d")
        );
        assert_eq!(
            parse_argument_value(r#"{"from":"2026-01-01","to":"2026-01-02"}"#, &time_frame)
                .unwrap(),
            json!({"from":"2026-01-01","to":"2026-01-02"})
        );
    }

    #[test]
    fn accepts_json_null_for_nullable_string_and_boolean() {
        let nullable_string = json!({ "type": ["string", "null"] });
        let nullable_boolean = json!({ "type": ["boolean", "null"] });
        assert_eq!(
            parse_argument_value("filter text", &nullable_string).unwrap(),
            json!("filter text")
        );
        assert_eq!(
            parse_argument_value("null", &nullable_string).unwrap(),
            Value::Null
        );
        assert_eq!(
            parse_argument_value("false", &nullable_boolean).unwrap(),
            json!(false)
        );
        assert_eq!(
            parse_argument_value("null", &nullable_boolean).unwrap(),
            Value::Null
        );
    }

    #[test]
    fn structured_result_is_not_repeated_as_text_content() {
        let value = json!({
            "content": [{ "type": "text", "text": "{\"views\":[]}" }],
            "structuredContent": { "views": [] }
        });
        let result: ToolResult = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(
            format_tool_result(&result, false).unwrap(),
            "{\n  \"views\": []\n}"
        );
        assert_eq!(
            format_tool_result(&result, true).unwrap(),
            value.to_string()
        );
    }

    #[test]
    fn content_only_results_keep_text_and_non_text_items() {
        let value = json!({
            "content": [
                { "type": "text", "text": "first" },
                { "type": "image", "data": "ZmFrZQ==", "mimeType": "image/png" }
            ]
        });
        let result: ToolResult = serde_json::from_value(value).unwrap();
        let rendered = format_tool_result(&result, false).unwrap();
        assert!(rendered.starts_with("first\n"));
        assert!(rendered.contains("\"type\":\"image\""));
    }
}

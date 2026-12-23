use std::path::PathBuf;

use anyhow::{bail, Result};
use clap::{builder::BoolishValueParser, Args, Subcommand};
use dialoguer::Input;

use crate::{
    args::BaseArgs,
    http::ApiClient,
    project_context::resolve_project_command_context_with_auth_mode,
    ui::{self, with_spinner},
};

pub(crate) mod api;
mod create;
mod delete;
mod list;
mod pipeline;
pub(crate) use pipeline::materialize_deferred_attachments;
mod records;
mod snapshots;
mod update;
mod utils;
mod view;

use api::{self as datasets_api, Dataset};

pub(crate) use crate::project_context::ProjectContext as ResolvedContext;
const DEFAULT_DATASETS_VIEW_ROW_LIMIT: usize = 200;

#[derive(Debug, Clone, Args)]
struct DatasetNameArgs {
    /// Dataset name (positional)
    #[arg(value_name = "NAME")]
    name_positional: Option<String>,

    /// Dataset name (flag)
    #[arg(long = "name", short = 'n')]
    name_flag: Option<String>,
}

impl DatasetNameArgs {
    fn name(&self) -> Option<&str> {
        self.name_positional
            .as_deref()
            .or(self.name_flag.as_deref())
    }
}

#[derive(Debug, Clone, Args)]
struct DatasetInputArgs {
    /// JSON/JSONL input file. If omitted, bt reads dataset rows from --rows or stdin.
    #[arg(
        long,
        env = "BRAINTRUST_DATASETS_FILE",
        value_name = "PATH",
        conflicts_with = "rows"
    )]
    file: Option<PathBuf>,

    /// Inline dataset rows as JSON, such as an array of row objects.
    #[arg(
        long,
        env = "BRAINTRUST_DATASETS_ROWS",
        value_name = "JSON",
        conflicts_with = "file"
    )]
    rows: Option<String>,

    /// Dot-separated field path used to read stable record ids. Escape literal dots with `\.`
    /// and literal backslashes with `\\`.
    #[arg(
        long,
        env = "BRAINTRUST_DATASETS_ID_FIELD",
        value_name = "PATH",
        default_value = "id"
    )]
    id_field: String,
}

#[derive(Debug, Clone, Args)]
#[command(after_help = r#"Examples:
  bt datasets list
  bt datasets create my-dataset
  bt datasets create my-dataset --description "Dataset for smoke tests"
  bt datasets create my-dataset --file records.jsonl
  cat records.jsonl | bt datasets create my-dataset
  bt datasets create my-dataset --rows '[{"id":"case-1","input":{"text":"hi"},"expected":"hello"}]'
  bt datasets update my-dataset --file records.jsonl
  bt datasets add my-dataset --rows '[{"id":"case-2","input":{"text":"bye"},"expected":"goodbye"}]'
  bt datasets refresh my-dataset --file records.jsonl --id-field metadata.case_id
  bt datasets snapshots list my-dataset
  bt datasets snapshots create my-dataset
  bt datasets snapshots create my-dataset baseline
  bt datasets snapshots create my-dataset baseline --xact-id 1000192656880881099
  bt datasets snapshots delete my-dataset baseline
  bt datasets snapshots delete my-dataset --snapshot 1000192656880881099 --force
  bt datasets snapshots restore my-dataset
  bt datasets snapshots restore my-dataset --name baseline
  bt datasets snapshots restore my-dataset --snapshot 1000192656880881099 --force
  bt datasets view my-dataset
  bt datasets delete my-dataset
"#)]
pub struct DatasetsArgs {
    #[command(subcommand)]
    command: Option<DatasetsCommands>,
}

#[derive(Debug, Clone, Subcommand)]
enum DatasetsCommands {
    /// List all datasets
    List,
    /// Create a new dataset, optionally seeding rows from a file, --rows, or stdin
    Create(CreateArgs),
    /// Upsert remote dataset rows by record id
    ///
    /// Include a tags array of unique strings to replace a row's tags. Use [] to clear
    /// the tags or omit the field to preserve them. A row can contain just its id and tags.
    #[command(visible_aliases = ["add", "refresh"])]
    Update(UpdateArgs),
    /// View a dataset
    View(ViewArgs),
    /// Delete a dataset
    Delete(DeleteArgs),
    /// Manage dataset snapshots
    #[command(visible_aliases = ["versions", "version"])]
    Snapshots(snapshots::SnapshotsArgs),
    /// Run full dataset pipelines, or stage pull/transform/push
    Pipeline(pipeline::PipelineArgs),
}

#[derive(Debug, Clone, Args)]
struct CreateArgs {
    #[command(flatten)]
    name: DatasetNameArgs,

    /// Optional dataset description.
    #[arg(
        long,
        short = 'd',
        env = "BRAINTRUST_DATASETS_DESCRIPTION",
        value_name = "TEXT"
    )]
    description: Option<String>,

    #[command(flatten)]
    input: DatasetInputArgs,
}

impl CreateArgs {
    fn name(&self) -> Option<&str> {
        self.name.name()
    }
}

#[derive(Debug, Clone, Args)]
struct UpdateArgs {
    #[command(flatten)]
    name: DatasetNameArgs,

    #[command(flatten)]
    input: DatasetInputArgs,
}

#[derive(Debug, Clone, Args)]
struct ViewArgs {
    #[command(flatten)]
    name: DatasetNameArgs,

    /// Open in browser
    #[arg(
        long,
        env = "BRAINTRUST_DATASETS_WEB",
        value_parser = BoolishValueParser::new(),
        default_value_t = false
    )]
    web: bool,

    /// Show all returned row fields instead of compact columns.
    #[arg(
        long,
        env = "BRAINTRUST_DATASETS_VERBOSE",
        value_parser = BoolishValueParser::new(),
        default_value_t = false
    )]
    verbose: bool,

    /// Load full row values instead of BTQL previews.
    #[arg(
        long,
        env = "BRAINTRUST_DATASETS_VIEW_FULL",
        value_parser = BoolishValueParser::new(),
        default_value_t = false
    )]
    full: bool,

    /// Maximum number of rows to load. Defaults to 200 unless --all-rows is passed.
    #[arg(long, env = "BRAINTRUST_DATASETS_VIEW_LIMIT", value_name = "N")]
    limit: Option<usize>,

    /// Load all rows. Values are still previewed unless --full is passed.
    #[arg(
        long = "all-rows",
        env = "BRAINTRUST_DATASETS_VIEW_ALL",
        value_parser = BoolishValueParser::new(),
        default_value_t = false,
        conflicts_with = "limit"
    )]
    all_rows: bool,
}

impl ViewArgs {
    fn name(&self) -> Option<&str> {
        self.name.name()
    }
}

#[derive(Debug, Clone, Args)]
struct DeleteArgs {
    #[command(flatten)]
    name: DatasetNameArgs,

    /// Skip confirmation
    #[arg(
        long,
        short = 'f',
        env = "BRAINTRUST_DATASETS_FORCE",
        value_parser = BoolishValueParser::new(),
        default_value_t = false
    )]
    force: bool,
}

impl DeleteArgs {
    fn name(&self) -> Option<&str> {
        self.name.name()
    }
}

pub(crate) fn resolve_dataset_name(name: Option<&str>, command: &str) -> Result<String> {
    match name {
        Some(name) if !name.trim().is_empty() => Ok(name.trim().to_string()),
        _ => {
            if !ui::is_interactive() {
                bail!("dataset name required. Use: bt datasets {command} <name>");
            }
            Ok(Input::new().with_prompt("Dataset name").interact_text()?)
        }
    }
}

pub(crate) async fn select_dataset_interactive(
    client: &ApiClient,
    project_id: &str,
) -> Result<Option<Dataset>> {
    let mut datasets = with_spinner(
        "Loading datasets...",
        datasets_api::list_datasets(client, project_id),
    )
    .await?;

    if datasets.is_empty() {
        return Ok(None);
    }

    datasets.sort_by(|a, b| a.name.cmp(&b.name));
    let names: Vec<&str> = datasets
        .iter()
        .map(|dataset| dataset.name.as_str())
        .collect();
    let selection = ui::fuzzy_select("Select dataset", &names, 0)?;
    Ok(Some(datasets[selection].clone()))
}

pub(crate) fn print_no_datasets_found(project_name: &str) {
    ui::print_command_status(
        ui::CommandStatus::Warning,
        &format!("No datasets found in project '{project_name}'."),
    );
}

pub async fn run(base: BaseArgs, args: DatasetsArgs) -> Result<()> {
    let command = match args.command {
        Some(DatasetsCommands::Pipeline(pipeline_args)) => {
            return pipeline::run(base, pipeline_args).await;
        }
        command => command,
    };

    let read_only = datasets_command_is_read_only(command.as_ref());
    let ctx = resolve_project_command_context_with_auth_mode(&base, read_only).await?;

    match command {
        None | Some(DatasetsCommands::List) => list::run(&ctx, base.json).await,
        Some(DatasetsCommands::Create(create_args)) => {
            create::run(
                &ctx,
                create_args.name(),
                create_args.description.as_deref(),
                create_args.input.file.as_deref(),
                create_args.input.rows.as_deref(),
                &create_args.input.id_field,
                base.json,
            )
            .await
        }
        Some(DatasetsCommands::Update(update_args)) => {
            update::run(
                &ctx,
                update_args.name.name(),
                update_args.input.file.as_deref(),
                update_args.input.rows.as_deref(),
                &update_args.input.id_field,
                base.json,
            )
            .await
        }
        Some(DatasetsCommands::View(view_args)) => {
            view::run(
                &ctx,
                view_args.name(),
                base.json,
                view_args.web,
                view_args.verbose,
                view_args.full,
                resolve_view_row_limit(&view_args),
            )
            .await
        }
        Some(DatasetsCommands::Delete(delete_args)) => {
            delete::run(&ctx, delete_args.name(), delete_args.force).await
        }
        Some(DatasetsCommands::Snapshots(snapshot_args)) => {
            snapshots::run(&ctx, &base, snapshot_args).await
        }
        Some(DatasetsCommands::Pipeline(_)) => unreachable!("pipeline handled before context"),
    }
}

fn datasets_command_is_read_only(command: Option<&DatasetsCommands>) -> bool {
    match command {
        None | Some(DatasetsCommands::List) | Some(DatasetsCommands::View(_)) => true,
        Some(DatasetsCommands::Snapshots(args)) => snapshots::command_is_read_only(args),
        Some(DatasetsCommands::Create(_))
        | Some(DatasetsCommands::Update(_))
        | Some(DatasetsCommands::Delete(_))
        | Some(DatasetsCommands::Pipeline(_)) => false,
    }
}

fn resolve_view_row_limit(args: &ViewArgs) -> Option<usize> {
    if args.all_rows {
        None
    } else {
        Some(args.limit.unwrap_or(DEFAULT_DATASETS_VIEW_ROW_LIMIT))
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use clap::{Parser, Subcommand};

    use super::snapshots::{
        SnapshotCreateArgs, SnapshotDatasetArgs, SnapshotDeleteArgs, SnapshotDeleteTargetArgs,
        SnapshotListArgs, SnapshotNameArgs, SnapshotRestoreArgs, SnapshotsArgs, SnapshotsCommands,
    };
    use super::*;

    #[derive(Debug, Parser)]
    struct CliHarness {
        #[command(subcommand)]
        command: Commands,
    }

    #[derive(Debug, Subcommand)]
    enum Commands {
        Datasets(DatasetsArgs),
    }

    fn parse(args: &[&str]) -> anyhow::Result<DatasetsArgs> {
        let mut argv = vec!["bt"];
        argv.extend_from_slice(args);
        let parsed = CliHarness::try_parse_from(argv)?;
        match parsed.command {
            Commands::Datasets(args) => Ok(args),
        }
    }

    #[test]
    fn datasets_without_subcommand_defaults_to_list() {
        let parsed = parse(&["datasets"]).expect("parse datasets");
        assert!(parsed.command.is_none());
    }

    #[test]
    fn create_parses_positional_name() {
        let parsed = parse(&["datasets", "create", "my-dataset"]).expect("parse create");
        let DatasetsCommands::Create(create) = parsed.command.expect("subcommand") else {
            panic!("expected create command");
        };
        assert_eq!(create.name(), Some("my-dataset"));
    }

    #[test]
    fn create_parses_file_rows_and_id_field() {
        let parsed = parse(&[
            "datasets",
            "create",
            "my-dataset",
            "--description",
            "Dataset for smoke tests",
            "--file",
            "records.jsonl",
            "--id-field",
            "metadata.case_id",
        ])
        .expect("parse create with file");
        let DatasetsCommands::Create(create) = parsed.command.expect("subcommand") else {
            panic!("expected create command");
        };
        assert_eq!(create.name(), Some("my-dataset"));
        assert_eq!(
            create.description.as_deref(),
            Some("Dataset for smoke tests")
        );
        assert_eq!(create.input.file, Some(PathBuf::from("records.jsonl")));
        assert_eq!(create.input.id_field, "metadata.case_id");
        assert!(create.input.rows.is_none());

        let parsed = parse(&[
            "datasets",
            "create",
            "my-dataset",
            "--rows",
            r#"[{"id":"case-1"}]"#,
        ])
        .expect("parse create with rows");
        let DatasetsCommands::Create(create) = parsed.command.expect("subcommand") else {
            panic!("expected create command");
        };
        assert_eq!(create.input.rows.as_deref(), Some(r#"[{"id":"case-1"}]"#));
        assert!(create.input.file.is_none());
    }

    #[test]
    fn update_parses_file_and_id_field() {
        let parsed = parse(&[
            "datasets",
            "update",
            "my-dataset",
            "--file",
            "records.jsonl",
            "--id-field",
            "metadata.case_id",
        ])
        .expect("parse update");
        let DatasetsCommands::Update(update) = parsed.command.expect("subcommand") else {
            panic!("expected update command");
        };
        assert_eq!(update.name.name(), Some("my-dataset"));
        assert_eq!(update.input.file, Some(PathBuf::from("records.jsonl")));
        assert_eq!(update.input.id_field, "metadata.case_id");
    }

    #[test]
    fn update_visible_aliases_parse() {
        for alias in ["add", "refresh"] {
            let parsed = parse(&[
                "datasets",
                alias,
                "my-dataset",
                "--rows",
                r#"[{"id":"case-1"}]"#,
            ])
            .unwrap_or_else(|err| panic!("parse {alias} alias: {err}"));
            let DatasetsCommands::Update(update) = parsed.command.expect("subcommand") else {
                panic!("expected update command");
            };
            assert_eq!(update.name.name(), Some("my-dataset"));
            assert_eq!(update.input.rows.as_deref(), Some(r#"[{"id":"case-1"}]"#));
        }
    }

    #[test]
    fn refresh_alias_parses_file_and_default_id_field() {
        let parsed = parse(&[
            "datasets",
            "refresh",
            "my-dataset",
            "--file",
            "records.jsonl",
        ])
        .expect("parse refresh");
        let DatasetsCommands::Update(update) = parsed.command.expect("subcommand") else {
            panic!("expected update command");
        };
        assert_eq!(update.name.name(), Some("my-dataset"));
        assert_eq!(update.input.file, Some(PathBuf::from("records.jsonl")));
        assert_eq!(update.input.id_field, "id");
    }

    #[test]
    fn view_parses_name_flag_web_and_verbose() {
        let parsed = parse(&[
            "datasets",
            "view",
            "--name",
            "my-dataset",
            "--web",
            "--verbose",
            "--full",
            "--limit",
            "25",
        ])
        .expect("parse view");
        let DatasetsCommands::View(view) = parsed.command.expect("subcommand") else {
            panic!("expected view command");
        };
        assert_eq!(view.name(), Some("my-dataset"));
        assert!(view.web);
        assert!(view.verbose);
        assert!(view.full);
        assert_eq!(view.limit, Some(25));
        assert!(!view.all_rows);
    }

    #[test]
    fn view_parses_all_rows() {
        let parsed = parse(&["datasets", "view", "my-dataset", "--all-rows"]).expect("parse view");
        let DatasetsCommands::View(view) = parsed.command.expect("subcommand") else {
            panic!("expected view command");
        };
        assert_eq!(view.name(), Some("my-dataset"));
        assert!(view.all_rows);
        assert!(view.limit.is_none());
    }

    #[test]
    fn view_limit_defaults_and_all_rows_override() {
        let default_args = ViewArgs {
            name: DatasetNameArgs {
                name_positional: Some("dataset".to_string()),
                name_flag: None,
            },
            web: false,
            verbose: false,
            full: false,
            limit: None,
            all_rows: false,
        };
        assert_eq!(
            resolve_view_row_limit(&default_args),
            Some(DEFAULT_DATASETS_VIEW_ROW_LIMIT)
        );

        let all_rows_args = ViewArgs {
            all_rows: true,
            ..default_args
        };
        assert_eq!(resolve_view_row_limit(&all_rows_args), None);
    }

    #[test]
    fn delete_parses_name_and_force() {
        let parsed = parse(&["datasets", "delete", "my-dataset", "--force"]).expect("parse delete");
        let DatasetsCommands::Delete(delete) = parsed.command.expect("subcommand") else {
            panic!("expected delete command");
        };
        assert_eq!(delete.name(), Some("my-dataset"));
        assert!(delete.force);
    }

    #[test]
    fn dataset_name_positional_takes_precedence_over_flag() {
        let parsed = parse(&[
            "datasets",
            "delete",
            "positional-name",
            "--name",
            "flag-name",
            "--force",
        ])
        .expect("both positional and --name should parse");
        let DatasetsCommands::Delete(delete) = parsed.command.expect("subcommand") else {
            panic!("expected delete command");
        };
        assert_eq!(delete.name(), Some("positional-name"));
    }

    #[test]
    fn datasets_routes_list_and_view_to_read_only_auth() {
        assert!(datasets_command_is_read_only(None));
        assert!(datasets_command_is_read_only(Some(&DatasetsCommands::List)));
        assert!(datasets_command_is_read_only(Some(
            &DatasetsCommands::View(ViewArgs {
                name: DatasetNameArgs {
                    name_positional: Some("dataset".to_string()),
                    name_flag: None,
                },
                web: false,
                verbose: false,
                full: false,
                limit: None,
                all_rows: false,
            })
        )));
        assert!(datasets_command_is_read_only(Some(
            &DatasetsCommands::Snapshots(SnapshotsArgs {
                command: SnapshotsCommands::List(SnapshotListArgs {
                    dataset: SnapshotDatasetArgs {
                        dataset_positional: Some("dataset".to_string()),
                    },
                }),
            })
        )));
    }

    #[test]
    fn datasets_routes_write_commands_to_validated_auth() {
        assert!(!datasets_command_is_read_only(Some(
            &DatasetsCommands::Create(CreateArgs {
                name: DatasetNameArgs {
                    name_positional: Some("dataset".to_string()),
                    name_flag: None,
                },
                description: None,
                input: DatasetInputArgs {
                    file: None,
                    rows: Some("[]".to_string()),
                    id_field: "id".to_string(),
                },
            })
        )));
        assert!(!datasets_command_is_read_only(Some(
            &DatasetsCommands::Update(UpdateArgs {
                name: DatasetNameArgs {
                    name_positional: Some("dataset".to_string()),
                    name_flag: None,
                },
                input: DatasetInputArgs {
                    file: None,
                    rows: Some("[]".to_string()),
                    id_field: "id".to_string(),
                },
            })
        )));
        assert!(!datasets_command_is_read_only(Some(
            &DatasetsCommands::Delete(DeleteArgs {
                name: DatasetNameArgs {
                    name_positional: Some("dataset".to_string()),
                    name_flag: None,
                },
                force: true,
            })
        )));
        assert!(!datasets_command_is_read_only(Some(
            &DatasetsCommands::Snapshots(SnapshotsArgs {
                command: SnapshotsCommands::Create(SnapshotCreateArgs {
                    dataset: SnapshotDatasetArgs {
                        dataset_positional: Some("dataset".to_string()),
                    },
                    snapshot: SnapshotNameArgs {
                        name_positional: Some("baseline".to_string()),
                        name_flag: None,
                    },
                    xact_id: None,
                    description: None,
                }),
            })
        )));
        assert!(!datasets_command_is_read_only(Some(
            &DatasetsCommands::Snapshots(SnapshotsArgs {
                command: SnapshotsCommands::Delete(SnapshotDeleteArgs {
                    dataset: SnapshotDatasetArgs {
                        dataset_positional: Some("dataset".to_string()),
                    },
                    target: SnapshotDeleteTargetArgs {
                        name_positional: Some("baseline".to_string()),
                        name_flag: None,
                        snapshot: None,
                    },
                    force: false,
                }),
            })
        )));
        assert!(!datasets_command_is_read_only(Some(
            &DatasetsCommands::Snapshots(SnapshotsArgs {
                command: SnapshotsCommands::Restore(SnapshotRestoreArgs {
                    dataset: SnapshotDatasetArgs {
                        dataset_positional: Some("dataset".to_string()),
                    },
                    name: Some("baseline".to_string()),
                    snapshot: None,
                    force: false,
                }),
            })
        )));
    }

    #[test]
    fn snapshots_list_parses_dataset_name() {
        let parsed =
            parse(&["datasets", "snapshots", "list", "my-dataset"]).expect("parse snapshots list");
        let DatasetsCommands::Snapshots(snapshots) = parsed.command.expect("subcommand") else {
            panic!("expected snapshots command");
        };
        let SnapshotsCommands::List(list) = snapshots.command else {
            panic!("expected snapshots list command");
        };
        assert_eq!(list.dataset_name(), Some("my-dataset"));
    }

    #[test]
    fn version_alias_parses_create_args_for_compatibility() {
        let parsed = parse(&[
            "datasets",
            "version",
            "create",
            "my-dataset",
            "--name",
            "baseline",
            "--xact-id",
            "1000192656880881099",
            "--description",
            "Initial snapshot",
        ])
        .expect("parse version alias create");
        let DatasetsCommands::Snapshots(snapshots) = parsed.command.expect("subcommand") else {
            panic!("expected snapshots command");
        };
        let SnapshotsCommands::Create(create) = snapshots.command else {
            panic!("expected snapshots create command");
        };
        assert_eq!(create.dataset_name(), Some("my-dataset"));
        assert_eq!(create.snapshot_name(), Some("baseline"));
        assert_eq!(create.xact_id.as_deref(), Some("1000192656880881099"));
        assert_eq!(create.description.as_deref(), Some("Initial snapshot"));
    }

    #[test]
    fn snapshots_create_allows_omitting_xact_id() {
        let parsed = parse(&["datasets", "snapshots", "create", "my-dataset", "baseline"])
            .expect("parse snapshots create without xact id");
        let DatasetsCommands::Snapshots(snapshots) = parsed.command.expect("subcommand") else {
            panic!("expected snapshots command");
        };
        let SnapshotsCommands::Create(create) = snapshots.command else {
            panic!("expected snapshots create command");
        };
        assert_eq!(create.dataset_name(), Some("my-dataset"));
        assert_eq!(create.snapshot_name(), Some("baseline"));
        assert!(create.xact_id.is_none());
    }

    #[test]
    fn snapshots_create_allows_omitting_snapshot_name() {
        let parsed = parse(&["datasets", "snapshots", "create", "my-dataset"])
            .expect("parse snapshots create without snapshot name");
        let DatasetsCommands::Snapshots(snapshots) = parsed.command.expect("subcommand") else {
            panic!("expected snapshots command");
        };
        let SnapshotsCommands::Create(create) = snapshots.command else {
            panic!("expected snapshots create command");
        };
        assert_eq!(create.dataset_name(), Some("my-dataset"));
        assert!(create.snapshot_name().is_none());
    }

    #[test]
    fn snapshots_delete_parses_name_target() {
        let parsed = parse(&[
            "datasets",
            "snapshots",
            "delete",
            "my-dataset",
            "baseline",
            "--force",
        ])
        .expect("parse snapshots delete by name");
        let DatasetsCommands::Snapshots(snapshots) = parsed.command.expect("subcommand") else {
            panic!("expected snapshots command");
        };
        let SnapshotsCommands::Delete(delete) = snapshots.command else {
            panic!("expected snapshots delete command");
        };
        assert_eq!(delete.dataset_name(), Some("my-dataset"));
        assert_eq!(delete.snapshot_name(), Some("baseline"));
        assert!(delete.snapshot_xact_id().is_none());
        assert!(delete.force);
    }

    #[test]
    fn snapshots_delete_parses_snapshot_xact_target() {
        let parsed = parse(&[
            "datasets",
            "snapshots",
            "delete",
            "my-dataset",
            "--snapshot",
            "1000192656880881099",
            "--force",
        ])
        .expect("parse snapshots delete by xact");
        let DatasetsCommands::Snapshots(snapshots) = parsed.command.expect("subcommand") else {
            panic!("expected snapshots command");
        };
        let SnapshotsCommands::Delete(delete) = snapshots.command else {
            panic!("expected snapshots delete command");
        };
        assert_eq!(delete.dataset_name(), Some("my-dataset"));
        assert!(delete.snapshot_name().is_none());
        assert_eq!(delete.snapshot_xact_id(), Some("1000192656880881099"));
        assert!(delete.force);
    }

    #[test]
    fn snapshots_delete_rejects_name_and_snapshot_together() {
        let err = parse(&[
            "datasets",
            "snapshots",
            "delete",
            "my-dataset",
            "baseline",
            "--snapshot",
            "1000192656880881099",
        ])
        .expect_err("delete target conflict should fail");
        let message = err.to_string();
        assert!(
            message.contains("[SNAPSHOT]") && message.contains("--snapshot"),
            "unexpected clap error: {message}"
        );
    }

    #[test]
    fn snapshots_restore_parses_name_target() {
        let parsed = parse(&[
            "datasets",
            "snapshots",
            "restore",
            "my-dataset",
            "--name",
            "baseline",
        ])
        .expect("parse snapshots restore --name");
        let DatasetsCommands::Snapshots(snapshots) = parsed.command.expect("subcommand") else {
            panic!("expected snapshots command");
        };
        let SnapshotsCommands::Restore(restore) = snapshots.command else {
            panic!("expected snapshots restore command");
        };
        assert_eq!(restore.dataset_name(), Some("my-dataset"));
        assert_eq!(restore.snapshot_name(), Some("baseline"));
        assert!(restore.snapshot_xact_id().is_none());
        assert!(!restore.force);
    }

    #[test]
    fn version_alias_parses_restore_version_alias_and_force() {
        let parsed = parse(&[
            "datasets",
            "version",
            "restore",
            "my-dataset",
            "--version",
            "1000192656880881099",
            "--force",
        ])
        .expect("parse version alias restore");
        let DatasetsCommands::Snapshots(snapshots) = parsed.command.expect("subcommand") else {
            panic!("expected snapshots command");
        };
        let SnapshotsCommands::Restore(restore) = snapshots.command else {
            panic!("expected snapshots restore command");
        };
        assert_eq!(restore.dataset_name(), Some("my-dataset"));
        assert_eq!(restore.snapshot_xact_id(), Some("1000192656880881099"));
        assert!(restore.snapshot_name().is_none());
        assert!(restore.force);
    }

    #[test]
    fn snapshots_restore_rejects_name_and_snapshot_together() {
        let err = parse(&[
            "datasets",
            "snapshots",
            "restore",
            "my-dataset",
            "--name",
            "baseline",
            "--snapshot",
            "1000192656880881099",
        ])
        .expect_err("restore target conflict should fail");
        let message = err.to_string();
        assert!(
            message.contains("--name") && message.contains("--snapshot"),
            "unexpected clap error: {message}"
        );
    }
}

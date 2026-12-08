# Agent Guidelines

## Configuration Policy

Configuration lives in the `clap` layer so every setting shows up in `--help` and resolves the same way (flag, then env var). Agents adding commands have tended to add env vars for one-off inputs like a prompt name or a description; those should be flags only.

- Do not introduce new ad-hoc configuration reads via `std::env::var(...)` / `process.env` / `os.getenv(...)` in command logic.
- All user-facing/runtime configuration must be defined in `clap` arguments:
  - a CLI flag, and
  - for persistent configuration, a corresponding environment variable (`#[arg(env = ...)]`).
- User-facing environment variables must use the `BRAINTRUST_` prefix (for example `BRAINTRUST_EVAL_WATCH`), matching the Braintrust SDKs. Do not add new `BT_*` names; `DEPRECATED_BT_ENV_VARS` in `src/env.rs` only keeps old names working. `BT_EVAL_*` / `BT_DATASET_PIPELINE_*` remain the internal protocol for runner subprocesses.
- Entry points/runners should receive configuration from the CLI layer (via args/env that the CLI owns), not from independent, undocumented env lookups.
- Exceptions are for cases where a flag is not feasible (for example, process-internal plumbing). Keep them narrow and document the reason inline.
- Do not infer/transform app URLs from API URLs (for example, replacing `api.` with `www.`); the two hosts don't follow a fixed naming pattern across deployments. Treat `--app-url` / `BRAINTRUST_APP_URL` as the source of truth for app URLs.

## BTQL Safety

- BTQL queries over `project_logs(...)` or the combined `project(...)` source must include a useful segment-elimination constraint, so the backend can skip segments instead of scanning the project's full log history:
  - a selective range on `created`, `_xact_id`, or `_pagination_key`; or
  - scoping to specific `root_span_id` or `id` values.
- This requirement does not apply to other object sources such as `project_functions(...)`, `project_prompts(...)`, `dataset(...)`, or `experiment(...)`.

## Tooling

- This repo is managed with `mise` and `pre-commit`; use the repo-defined toolchain and hooks for local validation. CI runs the pre-commit hooks (`mise run pre-commit`, see `.pre-commit-config.yaml`) and `cargo test --locked`, so those are the checks a change needs to pass.

## Privacy and Test Data

This repo is public, so anything committed is visible to everyone.

- Do not add real customer, organization, profile, project, function, dataset, experiment, or user names/IDs to tests, fixtures, docs, examples, snapshots, or committed files.
- Use synthetic placeholders instead, for example `test-profile`, `test-org`, `test-project`, `fn_test_topic_map`, or UUIDs clearly marked as fake.
- If a user-provided command includes real identifiers, do not copy them into code or tests; translate them to synthetic values before writing files.

## CLI Implementation Conventions

- Follow existing resource-command patterns before adding new structure; `projects/` is a good reference for module layout and command dispatch.
- Guard interactive prompts with `ui::is_interactive()` (stdin is a TTY and `--no-input` is not set), and make non-interactive failures actionable.
- Prefer existing output helpers for status messages, tables, pagers, JSON output, and spinners instead of ad-hoc `println!` / `eprintln!`.
- Keep progress indicators on stderr and machine-readable output on stdout.
- Prefer actionable errors with exact command hints where possible, and add `anyhow::Context` when it improves user-facing debugging.
- For API helpers, follow existing list/get conventions: `ListResponse { objects }`, `get_by_* -> Option<T>`, and URL-encoded query params.
- Use the shared `ApiClient` for authenticated Braintrust requests: `get(path).await`, `post(path, body).await`, `delete(path).await`, and `btql(query).await`. Use `btql_with_options(query, BtqlOptions { .. })` for query settings. Set shared HTTP/BTQL transport settings before the call with `client.with_options(HttpOptions { .. })`; this returns a configured copy and leaves the original client unchanged. `delete` ignores successful response bodies; use `delete_with_response` when the endpoint returns a body you need. Use `header(name, value)` to accumulate request headers. General HTTP requests do not supply an org header automatically; BTQL and invocation paths select it explicitly. Ordinary result types decode JSON; use `Text`, `WithHeaders<T>`, or `NoContent` for text, response headers, or ignored bodies. Keep status handling and JSON decoding in the shared client.
- Use `Pagination::pages` for a lazy stream of pages with cursors and schema; compose reads with `TryStreamExt`, or use `Pagination::collect` for bounded in-memory reads. Checkpointed consumers must finish processing and persisting each page before polling for the next. Pages retain `Vec` row storage for checked access with `.get(index)`.

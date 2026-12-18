# Braintrust CLI (`bt`)

## Install

### Unix (macOS / Linux)

```bash
curl -fsSL https://bt.dev/cli/install.sh | bash
```

Install a specific version:

```bash
curl -fsSL https://bt.dev/cli/install.sh | bash -s -- --version 0.2.0
```

Install the latest canary build (latest `main`):

```bash
curl -fsSL https://bt.dev/cli/install.sh | bash -s -- --canary
```

### Windows (PowerShell)

```powershell
powershell -ExecutionPolicy Bypass -c "irm https://github.com/braintrustdata/bt/releases/latest/download/bt-installer.ps1 | iex"
```

Install a specific version:

```powershell
powershell -ExecutionPolicy Bypass -c "irm https://github.com/braintrustdata/bt/releases/download/v0.18.0/bt-installer.ps1 | iex"
```

Canary:

```powershell
powershell -ExecutionPolicy Bypass -c "irm https://github.com/braintrustdata/bt/releases/download/canary/bt-installer.ps1 | iex"
```

### [mise](https://mise.jdx.dev)

To use the latest stable version:

```toml
[tools."github:braintrustdata/bt"]
version = "latest"
```

To pin a specific version with sha256 hash:

```toml
[tools."github:braintrustdata/bt"]
version = "major.minor.patch"
# The sha are given by the checksum files in https://github.com/braintrustdata/bt/releases#release-vmajor.minor.patch
# https://github.com/braintrustdata/bt/releases/download/vmajor.minor.patch/bt-aarch64-apple-darwin.tar.gz.sha256 for macos-arm64
[tools."github:braintrustdata/bt".platforms]
macos-arm64.checksum = "sha256:the sha256 for macos-arm64"
linux-x64.checksum = "sha256:the sha256 for linux-x64"
```

The supported architectures are macos-arm64, macos-x64, linux-arm64, linux-x64, linux-x64-musl, windows-arm64 and windows-x64.

The version can be `"latest"` for the latest stable version, `"major.minor.patch"` for a specific version, `"canary"` to get the latest canary version, or `"canary-7129692509ab"` (12 character short SHA1) to get a specific canary version.
Don't choose `"latest"` or `"canary"` while pinning SHA256 since they change every release.
The SHA1 is the commit hash while the (optional) SHA256 of `mise.toml` are hashed from the archive with the binaries.

### PR/branch builds (no release)

Non-`main` branch builds are available as GitHub Actions run artifacts (download from the workflow run page or with `gh run download`). They are not published as GitHub Releases.

### npm, Yarn, and pnpm

Install the CLI in your project using your package manager:

```bash
# npm
npm install --save-dev @braintrust/bt

# Yarn
yarn add --dev @braintrust/bt

# pnpm
pnpm add --save-dev @braintrust/bt
```

Once installed, you can invoke `bt` directly from scripts in your `package.json`:

```json
{
  "scripts": {
    "bt": "bt"
  }
}
```

For example, run `npm run bt -- --help`, `yarn run bt --help`, or `pnpm run bt --help`.

To install globally with npm:

```bash
npm install -g @braintrust/bt
bt --version
```

To run without adding a project dependency, use `npx @braintrust/bt --help`.
See the [npm package README](npm/bt/README.md) for supported platforms and fallback download behavior.

## Verify

```bash
bt --version
```

Canary builds include a canary suffix in the reported version string.
Local/dev builds default to `-canary.<shortsha>` when git metadata is available (fallback: `-canary.dev`).

On first install, open a new shell if `bt` is not found immediately.

For manual archive installs, verify checksums before extracting:

```bash
curl -fsSL -O "https://github.com/braintrustdata/bt/releases/download/<tag>/bt-<target>.tar.gz"
curl -fsSL -O "https://github.com/braintrustdata/bt/releases/download/<tag>/bt-<target>.tar.gz.sha256"
shasum -a 256 -c "bt-<target>.tar.gz.sha256"
```

## Update

For npm installations, use `npm install -g @braintrust/bt@latest` globally or `npm install --save-dev @braintrust/bt@latest` in a project.

`bt` can update itself when installed via the official installer.
Before upgrading the CLI or its tracing plugins, it runs `bt trace stop` to
gracefully stop the tracing daemon. If stopping fails, the upgrade is aborted
before anything is installed; an already-stopped daemon is fine.

`bt update` also updates tracing plugins previously installed with `bt trace enable`,
using their saved per-agent tracing settings to discover them. Plugin updates run
even when the stable `bt` release is already current. They preserve tracing
configuration and do not enable tracing or install plugins for other agents.
Restart your coding agents afterward to load the updated plugins.

`--check` only checks the CLI release; it does not stop the daemon or update
plugins. If a plugin update fails, `bt` still attempts the remaining plugins and
exits with an error containing a `bt trace update <agent>` retry command. A
successfully updated CLI is not rolled back.

```bash
# update on the current build channel (canary for local/dev builds, stable for official releases)
bt update

# check without installing
bt update --check

# switch/update to latest mainline canary
bt update --channel canary
```

## Uninstall

For npm installations, use `npm uninstall -g @braintrust/bt` globally or `npm uninstall @braintrust/bt` in a project.

Unix-like systems:

```bash
rm -f "${XDG_BIN_HOME:-${XDG_DATA_HOME:-$HOME/.local}/bin}/bt"
rm -rf "${XDG_CONFIG_HOME:-$HOME/.config}/bt"
hash -r
```

Windows (PowerShell):

```powershell
$cargoHome = if ($env:CARGO_HOME) { $env:CARGO_HOME } else { Join-Path $HOME ".cargo" }
Remove-Item -Force (Join-Path $cargoHome "bin\\bt.exe") -ErrorAction SilentlyContinue
Remove-Item -Recurse -Force (Join-Path $env:APPDATA "bt") -ErrorAction SilentlyContinue
$userProfile = [Environment]::GetFolderPath("UserProfile")
Remove-Item -Recurse -Force (Join-Path $userProfile ".braintrust\auth") -ErrorAction SilentlyContinue
```

## Troubleshooting

- If `bt` is not found after install, start a new shell or add `${XDG_BIN_HOME:-$HOME/.local/bin}` to your `PATH`.
- If `bt update --check --json` hits GitHub API limits in CI, set `GITHUB_TOKEN` in the environment.
- If your network blocks GitHub asset downloads, install from a machine with direct access or configure your proxy/firewall to allow `github.com` and `api.github.com`.

## Commands

| Command            | Description                                                         |
| ------------------ | ------------------------------------------------------------------- |
| `bt init`          | Initialize `.bt/` config directory and link to a project            |
| `bt login`         | Log in to Braintrust or refresh an OAuth login                      |
| `bt logout`        | Remove a saved Braintrust login                                     |
| `bt profiles`      | List, delete, and rename saved login profiles                       |
| `bt switch`        | Switch org and project context                                      |
| `bt status`        | Show current org and project context                                |
| `bt eval`          | Run eval files                                                      |
| `bt loop`          | Chat with Loop in a Braintrust project                              |
| `bt trace`         | Trace coding-agent sessions                                         |
| `bt sql`           | Run SQL queries against Braintrust                                  |
| `bt view`          | View logs, traces, and spans                                        |
| `bt custom-views`  | Bootstrap, preview, and push trace and dataset custom views         |
| `bt preprocessors` | Bootstrap, preview, and push trace preprocessors                    |
| `bt projects`      | Manage projects (list, create, view, delete)                        |
| `bt datasets`      | Manage remote datasets (list, create, update, view, delete)         |
| `bt prompts`       | Manage prompts (list, view, versions, assign, delete)               |
| `bt scorers`       | Manage scorers (list, create, view, invoke, delete)                 |
| `bt environments`  | Manage deployment environments (list, view, create, update, delete) |
| `bt sync`          | Synchronize project logs between Braintrust and local NDJSON files  |
| `bt update`        | Update bt in-place                                                  |

## `bt observability template`

Copy custom facets, their Topics automation settings, and Loop automations between projects:

```bash
bt observability template pull --output observability-template.json --project test-source-project
bt observability template push observability-template.json --project test-destination-project
```

Schema v2 adds `topics_automations`, with each referenced automation's name, description, and API-returned config. Scope, automation-level BTQL filters, sampling, model, status, and timing travel with the facet. Project-specific `facet_functions` and `topic_map_functions` wiring is rebuilt in the destination. Version 1 templates remain readable and use destination/default Topics settings.

New automations use the bundled settings. Existing automations with matching settings and descriptions retain them. Differences require `--force`, which replaces settings in full while preserving destination facet/map wiring; destination-only settings are dropped. `--topics-automation <NAME_OR_ID>` uses that existing automation's settings instead of the template's. Existing resource replacement rules still apply to facet and preprocessor definitions.

Settings scoped to a specific experiment cannot be exported because its ID is project-specific. Timing validation and normalization remain with the server; settings returned by the API may differ from the submitted values. Topic map definitions and generated state are not exported. Topics update when the pipeline runs again.

Push with `--force` replaces an imported facet's topic map binding in the selected automation. It reuses the map with the generated template slug, or creates that map if needed, and detaches superseded maps from that automation. Other automations keep their facet and map bindings. Detached map functions remain in the project and are listed in human and JSON push output. Existing generated state updates when the Topics pipeline runs again.

## `bt custom-views`

Define custom views with `customTraceView` or `customDatasetView` from `braintrust/custom-views` (SDK 3.33.0 or later).
Each file default-exports one definition and React component.

```bash
npm install braintrust@^3.33.0 react@^18
npm install -D @types/react@^18
bt custom-views trace bootstrap 'Trace Review'
bt custom-views dataset bootstrap 'Dataset Review' --dataset test-dataset
bt custom-views trace preview ./braintrust-custom-views/trace-review.trace-view.tsx --project test-project --trace-id <ROOT_SPAN_ID>
bt custom-views dataset preview ./braintrust-custom-views/dataset-review.dataset-view.tsx --project test-project --row-index 0
bt custom-views push ./braintrust-custom-views --project test-project --if-exists replace
```

Preview supports local and installed-package imports, hot reload, `trace.fetchSpanFields`, `trace.update`, and dataset `update`.
Trace URLs select their organization and experiment when present, unless the organization is explicitly overridden.
Resolving a project-log trace URL by span ID searches the last 30 days by default; use `--lookup-window 90d` for older spans, or pass the root span ID with `--trace-id`.
Edits affect only the local preview, return `{ transactionId: null }`, and are discarded on reload.
Pushing publishes the component to Braintrust, where the application provides the editing callbacks.
Set `project` in each definition or use `--project` / your configured project.
Push requires Node.js; preview assets and the SDK helpers are embedded in the CLI.
When building bt from source, run `pnpm install --frozen-lockfile --ignore-scripts` before Cargo to install the embedded assets and their build tools.

## `bt preprocessors`

Preprocessors turn a trace into the messages that prompt-based scorers receive for trace template variables.
Export definitions created with `customPreprocessor` from `braintrust/preprocessors` (SDK 3.36.0 or newer).
Named and default exports are supported, and push publishes all definitions in each file.

```ts
import { customPreprocessor } from "braintrust/preprocessors";

export const conversation = customPreprocessor(
  { name: "Conversation", slug: "conversation" },
  (span) => {
    if (span.span_attributes?.type === "score") return null;
    return typeof span.output === "string" ? span.output : null;
  },
);
```

The handler receives one span, including its `id`, `root_span_id`, `input`, `output`, `error`, `metadata`, and `span_attributes`.
It must synchronously return a JSON-serializable value, or `null` to skip the span.
Deployed handlers run in QuickJS; Node.js APIs, network access, and unbundled imports are unavailable.

```bash
bt preprocessors bootstrap 'Conversation'
bt preprocessors preview ./braintrust-preprocessors/conversation.preprocessor.ts --url <BRAINTRUST_TRACE_URL>
bt preprocessors push ./braintrust-preprocessors --project test-project --if-exists replace
```

Preview runs the local handler on a trace in Braintrust's QuickJS runtime and prints the result.
For files with multiple definitions, select an export with `bt preprocessors preview <PATH> --export conversation` (or `--export default` for the default export).
Push bundles local imports into inline QuickJS code. Set `project` in each definition or use `--project` / your configured project.
Push and preview require Node.js; the CLI embeds the SDK helper, so a local SDK installation is only needed for editor types and typechecking. Use `bt preprocessors list`, `view`, `invoke`, and `delete` to manage published preprocessors.

## `bt scorers`

Create prompt-based LLM scorers or classifiers in the current project:

```bash
bt scorers create "Helpfulness" \
  --model gpt-5.4-nano \
  --messages @messages.json \
  --choice-scores '{"A":1,"B":0}'

bt scorers create "Safety label" \
  --model gpt-5.4-nano \
  --messages @messages.json \
  --classifications '["safe","unsafe"]' \
  --allow-no-match
```

Use `--if-exists error|ignore|replace` to control slug conflicts. Text and structured input flags accept an inline value, `@PATH`, or `-` for stdin; only one flag per command may read stdin. Use `--template-format mustache|jinja|none`; `nunjucks` and `jinja2` are accepted aliases for Jinja. Model options include `--use-cache[=true|false]` and `--response-format text|json-object|<SOURCE>`; structured output accepts a full `response_format` JSON object inline or from `@PATH`.

Before writing a scorer, `bt` sends the complete candidate definition to Braintrust for validation. The backend applies the same model-parameter and replacement checks as the write and returns structured issues with normalization suggestions when available.

Use `--preprocessor <SLUG>` to build trace template variables with a preprocessor pushed to the project, `global:<NAME>` for a built-in preprocessor, `@PATH` to inline a local preprocessor file, or `none` to disable preprocessing. Without it, the project's default preprocessor applies.
When inlining a file with multiple definitions, add `--preprocessor-export <NAME>` to select its named or default export.

For TypeScript and Python code scorers, use the Braintrust SDK and `bt functions push`.

## `bt eval`

**File selection:**

- `bt eval` — discover and run all eval files in the current directory (recursive)
- `bt eval tests/` — discover eval files under a specific directory
- `bt eval "tests/**/*.eval.ts"` — glob pattern
- `bt eval a.eval.ts b.eval.ts` — one or more explicit files

Files inside `node_modules`, `.venv`, `venv`, `site-packages`, `dist-packages`, `__pycache__`, and `vendor` are excluded from automatic discovery. Explicit paths and globs bypass these exclusions.

**Runners:**

- By default, `bt eval` auto-detects a JavaScript runner from your project (`tsx`, `vite-node`, `ts-node`, then `ts-node-esm`).
- Set a runner explicitly with `--runner` / `BRAINTRUST_EVAL_RUNNER`:
  - `bt eval --runner vite-node tutorial.eval.ts`
  - `bt eval --runner tsx tutorial.eval.ts`
- `bt` resolves local `node_modules/.bin` entries automatically — no need for a full path.
- If eval execution fails with ESM/top-level-await related errors, retry with:
  - `bt eval --runner vite-node tutorial.eval.ts`

**Go evals:**

Go works differently from JavaScript and Python. There is no runtime loading in Go, so `bt` does not
supply the program — your compiled package _is_ the eval runner. Write it with the
[Go SDK](https://github.com/braintrustdata/braintrust-sdk-go)'s `evalrunner` package, then:

- `bt eval ./cmd/evals` — point `bt` at the **package directory**. Go's compilation unit is a
  directory, not a file, so all inputs must resolve to a single package.
- `bt eval` — with no arguments, `bt` asks `go list` which packages in the module import the SDK's
  `evalrunner`. It runs them only when they are all in one package directory; if discovery finds
  multiple directories, `bt eval` fails and asks you to pass one package directory (for example,
  `bt eval --language go ./cmd/evals`) or a prebuilt binary with `--runner`. Eval files need no
  special name.
- `bt eval --language go ./cmd/evals` — force Go when a directory holds evals for more than one
  language.
- `bt eval --runner ./bin/evals` — run a prebuilt binary instead of compiling. The binary is spawned
  with no arguments; the Go runner takes all its input from the environment. A Go toolchain is still
  needed to discover packages or expand a package directory; pass `.go` files explicitly to use the
  binary without a Go toolchain.
- `BRAINTRUST_EVAL_GO_BIN` / `BRAINTRUST_EVAL_GO` override which `go` toolchain is used; otherwise
  `bt` looks at `GOROOT` and then `PATH`.

Package layout comes from `go list -json`, so build constraints, `go.work`, and vendoring are
handled by the toolchain rather than guessed from file paths.

Two caveats. The first `go run` of a package with real dependencies pays compile time before
anything is reported. And `--watch` re-runs on changes to the package's own `*.go` files — `bt`
cannot follow Go imports into other packages.

**Passing arguments to the eval file:**

Use `--` to forward extra arguments to the eval file via `process.argv`:

```bash
bt eval foo.eval.ts -- --description "Prod" --shard=1/4
```

**Sampling modes:**

- `bt eval --first 20 qa.eval.ts` — run the first 20 examples and clearly label the summary as a non-final smoke run.
- `bt eval --sample 20 --sample-seed 7 qa.eval.ts` — run a deterministic random sample and clearly label the summary as a non-final smoke run.
- If you do not pass a sampling flag, `bt eval` runs the full dataset and marks the summary as final.

Use `--max-concurrency <n>` to limit how many evaluators run at once. This does not change the concurrency configured inside an individual evaluator.

## `bt datasets`

- `bt datasets` works directly against remote Braintrust datasets — no local `bt sync` artifact flow is required.
- `bt datasets create my-dataset` — create an empty remote dataset in the current project.
- `bt datasets create my-dataset --description "Dataset for smoke tests"` — create a dataset with a description.
- `bt datasets create my-dataset --file records.jsonl` — create the remote dataset and seed it from a JSON/JSONL file.
- `cat records.jsonl | bt datasets create my-dataset` — create the dataset and seed it from stdin.
- `bt datasets create my-dataset --rows '[{"id":"case-1","input":{"text":"hi"},"expected":"hello"}]'` — create the dataset from inline JSON rows.
- `bt datasets create my-dataset --rows '[{"input":{"text":"hi"},"expected":"hello"}]'` — create a dataset when rows do not include `id`; bt auto-generates record IDs.
- `bt datasets update my-dataset --file records.jsonl` — upsert rows by stable record id.
- `bt datasets add my-dataset --rows '[{"id":"case-2","input":{"text":"bye"},"expected":"goodbye"}]'` — alias for `update`.
- `bt datasets refresh my-dataset --file records.jsonl --id-field metadata.case_id` — alias for `update` with explicit id path (fails if the dataset does not exist, and does not delete remote rows missing from the input).
- `bt datasets view my-dataset` — show dataset metadata and previewed row payloads; defaults to loading up to 200 rows. Use `--limit <N>` to adjust, `--all-rows` to load every row, `--full` for exact values, or `bt sync pull dataset:<id>` to export full rows to files.
- `update`/`add`/`refresh` require explicit stable IDs via `id` or `--id-field`.
- To update only tags, run `bt datasets update my-dataset --rows '[{"id":"case-1","tags":["reviewed"]}]'`. The array replaces the row's tags and must contain unique strings. Use `"tags":[]` to clear the tags or omit `tags` to preserve them.
- `--id-field` uses dot-separated paths; escape literal dots as `\.` and literal backslashes as `\\`.
- `update`/`add`/`refresh` submit the provided rows directly and report success/failure without diffing remote rows first.
- Accepted top-level record fields are `id`, `input`, `expected`, `metadata`, `tags`, and `origin` (plus the root field referenced by `--id-field`, if different).
- Inputs may also be a JSON object with a top-level `rows` array, matching `bt datasets view --json`; sibling wrapper fields are ignored, and each row inside `rows` is still validated strictly.

### `bt datasets pipeline`

Run full dataset pipelines declared with `DatasetPipeline(...)`, or stage pull/transform/push.

```bash
# One-shot execution: discover refs, transform, and insert up to 100 new rows.
bt datasets pipeline run ./pipeline.ts --limit 100

# Staged execution for inspection or agent editing.
bt datasets pipeline pull ./pipeline.ts --limit 500
bt datasets pipeline transform ./pipeline.ts
# Inspect or edit the transformed JSONL, then push to the pipeline target.
bt datasets pipeline push ./pipeline.ts

# Python pipelines are supported too.
bt datasets pipeline run ./pipeline.py --project "<source project>" --limit 100
```

The pipeline source `scope` selects what each transform call receives:

- `"span"` (the default) discovers spans and passes `id`, `input`, `output`, `expected`, `metadata`, and `trace`.
- `"trace"` discovers whole traces and passes only `trace`.

Useful flags:

- `--limit <n>` controls how many source refs to discover.
- `--window <duration>` constrains source ref discovery by `created` time; defaults to `1d`.
- `--root-span-id <id>` restricts pulling to one or more specific root spans.
- `--root <path>` controls where staged artifacts are written; it defaults to `bt-sync`. A staged run writes `pulled.jsonl` and `transformed.jsonl` in the same managed directory.
- `--out` can override the managed output path for `pull` and `transform`.
- `--in` can override the latest pull artifact for `transform`, or the latest transform artifact for `push`.
- `push` reads the target from the pipeline and delegates to `bt sync push`; pass `--force` to restart an already completed push spec.
- `--project <name>` supplies the active source project when the pipeline source omits a project.
- `--source-project`, `--source-project-id`, `--source-org`, and `--source-filter` explicitly override source fields on `pull`, `transform`, and `run`.
- `--target-project`, `--target-project-id`, `--target-org`, and `--target-dataset` override target fields on `run` and `push`.
- `--max-concurrency <n>` controls transform concurrency.
- `--name <name>` selects a pipeline when the file defines more than one.

## `bt loop`

Use `bt loop chat --project test-project` to chat in a project where Loop is enabled. Chat loads the default model for a new thread and the saved model when you reopen one. Use `--model` or `BRAINTRUST_LOOP_MODEL` to choose a different model. Specify `--endpoint` if the model uses a named provider endpoint. List threads and copy a thread ID to reopen a chat or read its messages.

```bash
bt loop list --project test-project
bt loop models
bt loop chat --project test-project --thread THREAD_ID --model MODEL_ID
bt loop view THREAD_ID --project test-project
```

Use `bt loop models --json` to see the compatible models, endpoints, and organization default. Chat and send use `--model` or `BRAINTRUST_LOOP_MODEL` when set, then the saved thread model, then the organization default.

Scripts can send a prompt without a terminal. Omit `--thread` to create a private project thread. Use the `next_cursor` from a list or history page with `--cursor` to read another page.

```bash
printf '%s\n' 'What changed in this project today?' |
  bt loop send --message-file - --project test-project --no-input --json
```

Use `--attach PATH` with `send` to attach a file. Repeat it to attach multiple files. In chat, type `@` followed by a path and press Tab to complete a directory or select a file. Selected paths stay visible in the draft and upload when you send.

After Loop accepts the message, `send --json` writes one result to stdout with `thread_id`, `turn_id`, `status`, and `answer`. Failed results also include `dashboard_url`. Only `completed` exits zero. The answer is the last nonempty assistant message. A completed tool-only turn has an empty answer.

`--timeout` starts when Loop acknowledges the submission. It limits the local wait and leaves the remote turn running. Use `--print-accepted` to get a JSON event on stderr as soon as there is a turn ID, or use a caller-managed deadline to bound the whole process, including reading stdin. If an acknowledgment is lost, inspect the thread before submitting again. To make a retry safe, use the same `--thread`, `--idempotency-key`, and prompt on both attempts. The hosted runtime deduplicates submissions with the same key on that thread for the same user within its retention window.

When Loop requests approval, `send` prints a dashboard link to stderr even with `--quiet`. It keeps waiting by default. Use `--fail-on-approval` to exit with `approval_required` and leave the decision to a human. In chat, use Ctrl+R to review an action. After a timeout, use `/resume` to keep following the current turn. To reopen an exact accepted turn, use `bt loop chat --thread THREAD_ID --turn TURN_ID`.

`--trace-parent project_name:NAME` sends the trace to the named project. The runtime owns the trace, so its lifecycle follows the remote turn when the CLI detaches.

## `bt sql`

- Runs interactively on TTY by default.
- Runs non-interactively when stdin is not a TTY, when `--non-interactive` is set, or when a query argument is provided.
- Braintrust SQL queries should include a `FROM` clause against a Braintrust table function (for example `project_logs(...)`).
- In non-interactive mode, provide SQL via:
  - Positional query: `bt sql "SELECT id FROM project_logs('<PROJECT_ID>') LIMIT 1"`
  - stdin pipe: `echo "SELECT id FROM project_logs('<PROJECT_ID>') LIMIT 1" | bt sql`
- Pagination:
  - SQL queries: pass cursor tokens inline with `OFFSET '<CURSOR_TOKEN>'`.
- Quick guidance:
  - Prefer filtering with `WHERE`; use `HAVING` only after aggregation.
  - Unsupported SQL features include joins, subqueries, unions/intersections, and window functions.
  - Use explicit aliases for computed fields and cast timestamps/JSON values when needed.
  - Full reference: `https://docs.braintrust.dev/reference/sql`

## `bt view`

- List logs (interactive on TTY by default, non-interactive otherwise):
  - `bt view logs`
  - `bt view logs --object-ref project_logs:<project-id>`
  - `bt view logs --list-mode spans` (one row per span)
- Fetch one trace (returns truncated span rows by default):
  - `bt view trace --object-ref project_logs:<project-id> --trace-id <root-span-id>`
  - `bt view trace --url <braintrust-trace-url>`
- Fetch one span (full payload):
  - `bt view span --object-ref project_logs:<project-id> --id <row-id>`
- Common flags:
  - `--limit <N>`: max rows per request/page
  - `--cursor <CURSOR>`: continue pagination explicitly
  - `--preview-length <N>`: truncation length for non-single-span fetches
  - `--print-queries`: print SQL/invoke payloads before execution
  - `-j, --json`: machine-readable envelope output
- `logs` filter flags:
  - `--search <TEXT>`
  - `--filter <EXPR>`
  - `--window <DURATION>` (default `1h`)
  - `--since <TIMESTAMP>` (overrides `--window`)
- Interactive controls (`bt view logs` TUI):
  - Table: `Up/Down` to select, `Enter` to open trace, `r` to refresh
  - Search: `/` edit, `Enter` apply, `Esc` cancel, `Ctrl+u` clear
  - Open URL: `Ctrl+k`, then `Enter`
  - Detail view: `t` span/thread, `Left/Right` switch panes, `Backspace`/`Esc` back
  - Global: `q` quit

## `bt util version`

Local version and pagination-key conversion helpers:

- Convert transaction id to pretty version id:
  - `bt util version to-pretty 1000192656880881099`
- Convert pretty version id to transaction id:
  - `bt util version from-pretty 81cd05ee665fdfb3`
- Convert transaction id, pretty version id, or pagination key to timestamp (local timezone by default):
  - `bt util version to-time 1000192656880881099`
  - `bt util version to-time 81cd05ee665fdfb3`
  - `bt util version to-time p07639577379371417602`
  - `bt util version to-time p07639577379371417602 --utc`
  - `bt util version to-time 1000192656880881099 --format unix`
- Convert timestamp to transaction id:
  - `bt util version from-time` (defaults to current time)
  - `bt util version from-time 2025-01-01` (date-only ISO at UTC midnight)
  - `bt util version from-time 2024-03-14T18:00:00Z`
  - `bt util version from-time 1710439200 --input unix --counter 42`
- Convert timestamp to pagination key:
  - `bt util version from-time 2026-05-14T08:00:09-07:00 --pagination-key`
- Inspect any version-like value:
  - `bt util version inspect 1000192656880881099`
  - `bt util version inspect 81cd05ee665fdfb3`
  - `bt util version inspect p07639577379371417602`
  - `bt util version inspect p07639577379371417602 --utc`

## `bt login` and `bt logout`

- Authenticate interactively:
  - `bt login`
  - First prompt chooses: `OAuth (browser)` (default) or `API key`.
  - Login stores an identity and its app URL. OAuth login does not select an organization unless `--org` is passed explicitly.
  - Use `bt switch` to select the active profile, organization, and project context.
- Login with OAuth (browser-based, stores refresh token in secure credential store):
  - `bt login --oauth --profile work`
  - You can pass `--no-browser` to print the URL without auto-opening.
  - On remote/SSH hosts, paste the final callback URL from your local browser if localhost callback cannot be delivered.
- Manage saved profiles:
  - `bt profiles` or `bt profiles list`
  - `bt profiles delete work`
  - `bt profiles rename work renamed-work`
- Check every profile's connection status and the current context:
  - `bt status --all`
- Log out (remove a saved profile):
  - `bt logout`
  - `bt logout --force` (skip confirmation)
- Force-refresh OAuth access token for debugging:
  - `bt login --refresh --profile work`

Auth resolution order for commands is:

1. Explicit `--profile`
2. `BRAINTRUST_API_KEY` (unless `--prefer-profile` is set)
3. `BRAINTRUST_PROFILE`
4. Compatible profile for the selected app URL and organization
5. Single-profile auto-select (if only one compatible profile exists)
6. Interactive profile picker (if multiple compatible profiles exist and a TTY is available)

On Linux, secure storage uses `secret-tool` (libsecret) with a running Secret Service daemon. On macOS, it uses the `security` keychain utility. If a secure store is unavailable, `bt` falls back to a plaintext secrets file with `0600` permissions.

On Windows, profile metadata and credentials share one file,
`<Windows user profile>\.braintrust\auth\credentials.dpapi`, outside MSIX's
AppData virtualization. Windows DPAPI encrypts it for the current user, and
the directory permits only that user and SYSTEM. Windows does not fall back
to plaintext if encryption fails. `bt status --all` shows the storage location.
Other configuration, logs, and tracing journals keep their existing locations.

On upgrade, the first command that accesses saved authentication automatically
migrates the normal Windows roaming AppData `bt\auth.json` and `bt\secrets.json`
together, preserving profile IDs and existing logins. It verifies the encrypted
copy before removing those legacy files. Desktop-launched commands use an
unpackaged migration helper so an app-private stale copy cannot replace the
normal login. If Windows policy blocks that helper, run `bt profiles` once
from a normal Windows terminal, then retry; migration failures retain the
original credentials. App-private legacy copies are never used as a fallback.
Older versions of `bt` do not understand the new store and may require login
again after a downgrade.

## `bt switch`

Interactively switch org and project context:

- `bt switch` — interactive picker for org and project
- `bt switch myproject` — switch to a project by name
- `bt switch myorg/myproject` — switch to a specific org and project
- `bt switch --global` — persist to global config (`~/.config/bt/config.json`)
- `bt switch --local` — persist to local config (`.bt/config.json`)

## `bt status`

Show current org and project context:

- `bt status` — display current org, project, and config source
- `bt status --verbose` — show detailed config resolution
- `bt status -j` — JSON output

## Application SDK setup

To add the Braintrust SDK to an application, run the project setup wizard from
the application's repository:

```bash
curl -fsSL https://braintrust.dev/wizard/setup.sh | sh
```

The wizard detects the project language, installs the appropriate Braintrust
SDK, instruments the application, and verifies that the application emits a
trace. It does not enable tracing of the coding agent itself.

## Coding-agent tracing

Coding-agent session tracing is managed with `bt trace`:

- `bt trace setup <agent>` installs or configures a persistent tracing integration; supported agents are Codex, Claude Code, OpenCode, and Pi.
- `bt trace run <agent> [arguments...]` launches one supported agent invocation with tracing enabled.
- `bt trace import <agent> <session-id>` imports an existing Codex or Claude Code session.

## Legacy `bt setup` and `bt docs`

The older `bt setup` and `bt docs` commands are deprecated. Their compatibility
behavior is documented below.

- Configure skills with default setup flow:
  - `bt setup --local`
  - `bt setup --global`
- Explicit skills subcommand:
  - `bt setup skills --local --agent claude --agent codex`
- Instrument a repo with an agent:
  - `bt setup instrument --agent codex`
  - `bt setup instrument --agent claude --agent-cmd '<your claude command>'`
- Configure MCP:
  - `bt setup mcp --local --agent claude --agent codex`
  - `bt setup mcp --global --yes`
- Diagnose setup:
  - `bt setup doctor`
  - `bt setup doctor --local`
  - `bt setup doctor --global`
- Prefetch specific workflow docs during setup:
  - `bt setup skills --local --workflow instrument --workflow evaluate`
- Skip docs prefetch during setup:
  - `bt setup skills --local --no-fetch-docs`
- Force-refresh prefetched docs during setup (clears existing docs output first):
  - `bt setup skills --local --refresh-docs`
- Non-interactive runs should pass an explicit scope:
  - `bt setup skills --global --yes`
- Sync workflow docs markdown from Braintrust Docs (Mintlify `llms.txt`):
  - `bt docs fetch --workflow instrument --workflow evaluate`
  - `bt docs fetch --refresh` (clear output dir first to avoid stale pages)
  - `bt docs fetch --dry-run`
  - `bt docs fetch --strict` (fail if any page download fails)

Current behavior:

- Supported agents: `claude`, `codex`, `copilot`, `cursor`, `gemini`, `opencode`, `qwen`.
- If no `--agent` values are provided, `bt` auto-detects likely agents from local/global context and falls back to all supported agents when none are detected.
- In interactive TTY mode, skills setup shows a checklist so you can select/deselect agents before install.
- In interactive TTY mode, setup also shows a workflow checklist and prefetches those docs automatically.
- Running bare `bt setup` opens a top-level setup wizard with: `instrument`, `skills`, `mcp`, and `doctor`.
- `bt setup instrument` always targets the local git repo, reuses the `skills` setup flow, and guarantees `instrument` docs are included.
- In interactive mode, `bt setup instrument` always includes `instrument` and lets you multi-select additional docs for `observe` and/or `evaluate`.
- `bt setup instrument` defaults to `codex` when no agent is specified; pass `--agent-cmd` for agents without a built-in default command.
- In setup wizards, press `Esc` to go back to the previous step.
- If `--workflow` is omitted in non-interactive mode, setup defaults to all workflows.
- Use `--refresh-docs` in setup (or `bt docs fetch --refresh`) to clear old docs before re-fetching.
- `cursor` is local-only in this flow. If selected with `--global`, `bt` prints a warning and continues installing the other selected agents.
- Claude integration installs the Braintrust skill file under `.claude/skills/braintrust/SKILL.md`.
- Gemini and Qwen integration symlink `.gemini/skills`/`.qwen/skills` to `.agents/skills/braintrust/SKILL.md`.
- Copilot integration symlinks `.copilot/skills` to `.agents/skills/braintrust/SKILL.md`. MCP config is written via `copilot mcp add` to the project `.copilot` dir (local) or the default user config (global).
- Cursor integration installs `.cursor/rules/braintrust.mdc` with the same shared Braintrust guidance plus an auto-generated command-reference excerpt from this README.
- Setup-time docs prefetch writes to `.bt/skills/docs` for `--local` and `~/.config/bt/skills/docs` (or `$XDG_CONFIG_HOME/bt/skills/docs`) for `--global`.
- Docs fetch writes LLM-friendly local indexes: `.bt/skills/docs/README.md` and per-section `.bt/skills/docs/<section>/_index.md` (or the global equivalents under `~/.config/bt/skills/docs`).
- Setup/docs prefetch always includes SQL reference docs at `.bt/skills/docs/reference/sql.md` (or `~/.config/bt/skills/docs/reference/sql.md` for global setup).

Skill smoke-test harness:

- `scripts/skill-smoke-test.sh --agent codex --bt-bin ./target/debug/bt`
- The script scaffolds a demo repo, installs the selected agent skill, writes `AGENT_TASK.md`, and verifies that post-agent changes include both tracing and an eval file.

## Roadmap / TODO

- Add richer channel controls for `bt update` (for example pinned/branch canary selection).
- Expand release verification and smoke tests for installer flows across more architectures/environments.
- Add signed artifact verification guidance (signature flow) in install and upgrade docs.

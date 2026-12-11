## Purpose

{{purpose}}

## Key Workflows

{{workflows}}

## bt CLI Reference (Generated from README)

{{readme_excerpt}}

## Reference Strategy

- For command syntax, use `bt --help` and `<subcommand> --help` (for example `bt sql --help`, `bt view --help`).
- Prefer prefetched docs in `.bt/skills/docs/README.md` (local setup) or `~/.config/bt/skills/docs/README.md` (global setup), then section indexes like `.bt/skills/docs/evaluate/_index.md`.
- SQL reference is available at `.bt/skills/docs/reference/sql.md` (or `~/.config/bt/skills/docs/reference/sql.md` for global setup).
- For trace-level scorer results, use `shape => 'summary'`: numeric scores are averaged and named scorer spans can contribute null results. Summary does not preserve every null key from a scorer returning multiple scores. For exact score maps, use a bounded spans query by `id`; if null keys are missing, also select `output`. Summary key counts do not establish billed usage; recorded null keys count too.
- Read `.bt/skills/docs/reference/sql/query-structure.md` and `.bt/skills/docs/reference/sql/best-practices.md` for more SQL guidance. The same relative paths apply under the global docs directory.
- If local docs are missing or stale, run `bt docs fetch` (optionally with `--refresh`).

---
name: bt-review
description: >
  This skill should be used to review and audit the bt CLI for adherence to CLI
  best practices from clig.dev AND internal codebase patterns. It checks source
  code for help text, flags, error handling, output formatting, subcommand
  structure, pattern consistency, and more. Use when the user asks to review,
  audit, or check the CLI ("review my code", "audit the CLI", "check CLI best
  practices", /bt-review), including a pre-release CLI quality pass.
---

# CLI Best Practices Review

Audit the `bt` CLI codebase against two reference documents:

1. **clig.dev guidelines** — industry CLI best practices
2. **bt codebase patterns** — established internal conventions for consistency

## Review Process

### 1. Scope the Review

Determine what to review:

- **Full audit**: All commands and subcommands
- **Targeted review**: Specific command or area (e.g., just `prompts`, just error handling)
- **Diff review**: Only changed files on the current branch vs main

To scope a diff review, run `git diff main --name-only -- '*.rs'` and focus on changed files.

### 2. Check Against the References

- `references/clig-checklist.md` — industry CLI guidelines organized by category
- `references/bt-patterns.md` — established codebase patterns to check new or changed code against

Where the clig.dev categories live in the code:

- **Args, flags, help text**: `src/args.rs`, `src/main.rs`, and each command's `#[command]` / `#[arg]` attributes
- **Error handling**: `anyhow` errors, `.context(` calls, `bail!` messages
- **Output**: stdout vs stderr, TTY detection, color, `--json` support
- **Subcommands**: `src/*/mod.rs` naming and structure
- **Interactivity**: `dialoguer` prompts, TTY guards, `--no-input`
- **Robustness**: timeouts, `indicatif` progress, signal handling
- **Config**: `clap` env features, `dotenvy`, XDG paths

### 3. Report Findings

Produce a structured report document to `bt-review.md`:

```
# CLI Review: bt

## Summary
[1-2 sentence overall assessment]

## clig.dev Compliance

### [Category Name] — [PASS / NEEDS WORK / NOT APPLICABLE]

| Guideline | Status | Details |
|-----------|--------|---------|
| [item]    | PASS/FAIL/PARTIAL | [specific finding with file:line references] |

## Pattern Consistency

### [Pattern Name] — [CONSISTENT / INCONSISTENT / NOT APPLICABLE]

| Expected Pattern | Status | Details |
|------------------|--------|---------|
| [pattern]        | OK/DEVIATION | [what differs and where, with file:line] |

## Priority Fixes
1. [Most impactful issue with specific fix suggestion]
2. ...

## Good Practices Already Followed
- [List what's already done well]
```

### 4. Prioritization

Rank findings by impact:

- **P0 — Broken**: Exit codes wrong, secrets in flags, no help text, crashes
- **P1 — Inconsistent**: Deviates from established patterns, missing TTY detection, inconsistent flags
- **P2 — Polish**: Missing `--json`, no pager, could suggest next commands
- **P3 — Nice-to-have**: Man pages, completion scripts, ASCII art

Pattern deviations are typically P1 unless the deviation is an intentional improvement.

## Notes

- `src/projects/` is the reference implementation for resource modules.
- Keep findings to CLI source; test files and build configuration are out of scope for this review.
- Make findings actionable and specific, with file paths and line numbers.
- When a pattern deviation is found, reference both the new code and the established pattern location.

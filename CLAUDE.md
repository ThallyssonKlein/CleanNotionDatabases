# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A Go CLI that bulk-"deletes" every item of a Notion database. Notion has no bulk-delete
endpoint, so each page is **archived** individually via `PATCH /v1/pages/{id}`
`{"archived": true}` (recoverable from the database trash). Pages are discovered by
paginating `POST /v1/databases/{id}/query`. Standard library plus two `golang.org/x` deps: `x/sync/errgroup` (concurrency) and `x/time/rate`
(rate limiting) — required by `.claude/rules/concurrency/`.

## Commands

```bash
# Build
go build -o cleannotiondb .                 # generic tool (root package)
go build -o tarefas-ai ./cmd/tarefas-ai     # Tarefas AI variant
go build ./...                              # compile-check all four packages

# Run (reads NOTION_TOKEN / NOTION_DATABASE_ID from .env or env)
go run . -dry-run          # preview: list what would be archived, delete nothing
go run .                   # archive for real (interactive "yes" confirmation)
go run . -yes              # skip confirmation (automation)
go run . -workers 4 -rate 3

go run ./cmd/tarefas-ai -dry-run   # variant preview
go run ./cmd/tarefas-ai -count     # variant: only count matching items

go run ./cmd/delete-done-archived -dry-run   # archive items whose status is Done/Archived
go run ./cmd/count-not-started -list         # read-only: count (and list) "Not started" items

go vet ./...
```

There is currently **no test suite** — do not claim tests pass; there are none to run.

## Architecture

Four near-identical standalone `main` packages, each a single file (Go 1.26, `go.mod`
module `cleannotiondatabases`):

- **`main.go`** — generic tool: archives *every* page in the target database.
- **`cmd/tarefas-ai/main.go`** — hardcoded to the "Tarefas AI Database"
  (`defaultDatabaseID = "2a2bca5d3ca880eeab9eddc4d56a7e5e"`). Archives **only** items
  whose text property (`-property`, default `"Event Id"`) is non-empty, using a
  **server-side** `rich_text` `is_not_empty` filter so empty items are never fetched.
  Adds a `-count` flag; otherwise mirrors the root file.
- **`cmd/delete-done-archived/main.go`** — targets the "Task Status" board
  (`defaultDatabaseID = "259bca5d3ca880bb8d81edd6fe1127c5"`). Archives items whose status
  property (`-property`, default `"Task Status"`) is in `-statuses` (default
  `"Done,Archived"`) via a server-side `or` filter. "Archived" here is a status *option*,
  not Notion's page-archive state.
- **`cmd/count-not-started/main.go`** — **read-only** (no worker pool, no `PATCH`, no
  `-workers`/`-yes`/`-dry-run`). Counts items whose status equals `-status` (default
  `"Not started"`); `-list` logs titles. Same database as `delete-done-archived`.

Each variant has its own hardcoded default database ID; `NOTION_DATABASE_ID` / `-database`
overrides it. The root tool has no default and requires one.

Because the files are duplicated by design, **a change to the shared machinery
(rate limiter, retry/backoff, `.env` loading, streaming pagination) usually needs to be
made in all four files.**

### Core flow (the three deleting tools; `count-not-started` is a single sequential paginator)
Producer/consumer over channels, owned by one `errgroup` (`g, gctx := errgroup.WithContext(ctx)`):
a producer (`streamPages`) paginates the query endpoint (`queryPageSize = 100`) and streams
`pageRef`s into a buffered channel; `-workers` consumer goroutines call `deletePage` in
parallel. Deletion starts before enumeration finishes. Workers log and count per-item
failures rather than returning them, so `g.Wait()` only surfaces a query error or
cancellation; a producer error cancels `gctx` and stops the workers. The interactive
confirmation runs *before* the errgroup starts, so aborting leaves no goroutines to drain.

### Key invariants
- **Rate limiting is global**, not per-worker: one shared `*rate.Limiter`
  (`rate.NewLimiter(-rate, notionBurst=1)`, default `notionRequestsPerSecond = 3`, Notion's
  ~3 req/s limit) is created in `newNotionClient` and `Wait`ed on before *every* HTTP
  attempt, retries included. Raising `-workers` does not raise throughput past `-rate`.
- **`do()` is the single HTTP chokepoint**: wraps the call in `maxRequestDuration` (5 min,
  retries and backoff included), applies the limiter, then retries transient failures
  (network errors, `5xx`, and `429`/`529`) with exponential backoff + jitter up to
  `maxRetries = 6`. On `429`/`529` it honors the `Retry-After` header (uses the larger of
  Retry-After vs. computed backoff). Non-429 `4xx` is fatal (not retried).
- **Concurrency limits are named constants**: `defaultWorkers = 3`, `maxWorkers = 16`
  (`-workers` is clamped to it).
- **Context cancellation** (Ctrl-C via `signal.NotifyContext`) unwinds everything.
  `run` returns `context.Canceled`, which `main` maps to exit code 130.

### Config precedence
`loadDotEnv(".env")` runs first but **never overwrites variables already in the real
environment**. Flag defaults then read from env (`-token`←`NOTION_TOKEN`,
`-database`←`NOTION_DATABASE_ID`). Explicit flags override everything.

## Secrets

The root `.env` holds the real `NOTION_TOKEN` and is gitignored/unrecoverable — never edit
or overwrite it. `.env.example` documents the expected variables. For testing, use the scratchpad or pass `-token` / `-database` flags.

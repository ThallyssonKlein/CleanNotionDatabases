# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

A Go CLI that bulk-"deletes" every item of a Notion database. Notion has no bulk-delete
endpoint, so each page is **archived** individually via `PATCH /v1/pages/{id}`
`{"archived": true}` (recoverable from the database trash). Pages are discovered by
paginating `POST /v1/databases/{id}/query`. Standard library only — no external deps.

## Commands

```bash
# Build
go build -o cleannotiondb .                 # generic tool (root package)
go build -o tarefas-ai ./cmd/tarefas-ai     # Tarefas AI variant

# Run (reads NOTION_TOKEN / NOTION_DATABASE_ID from .env or env)
go run . -dry-run          # preview: list what would be archived, delete nothing
go run .                   # archive for real (interactive "yes" confirmation)
go run . -yes              # skip confirmation (automation)
go run . -workers 4 -rate 3

go run ./cmd/tarefas-ai -dry-run   # variant preview
go run ./cmd/tarefas-ai -count     # variant: only count matching items

go vet ./...
```

There is currently **no test suite** — do not claim tests pass; there are none to run.

## Architecture

Two near-identical standalone `main` packages, each a single file:

- **`main.go`** — generic tool: archives *every* page in the target database.
- **`cmd/tarefas-ai/main.go`** — specialized copy hardcoded to the "Tarefas AI Database"
  (`defaultDatabaseID = "2a2bca5d3ca880eeab9eddc4d56a7e5e"`). Archives **only** items
  whose text property (`-property`, default `"Event Id"`) is non-empty, using a
  **server-side** `rich_text` `is_not_empty` filter so empty items are never fetched.
  Adds a `-count` flag; otherwise mirrors the root file.

Because the two files are duplicated by design, **a change to the shared machinery
(rate limiter, retry/backoff, `.env` loading, streaming pagination) usually needs to be
made in both files.**

### Core flow (both files)
Producer/consumer over channels: a single producer goroutine (`streamPages`) paginates
the query endpoint (`queryPageSize = 100`) and streams `pageRef`s into a buffered channel;
a pool of `-workers` consumer goroutines call `deletePage` in parallel. Deletion starts
before enumeration finishes. `producerErr` (buffered, cap 1) carries the producer's final
error back to `run` after workers drain.

### Key invariants
- **Rate limiting is global**, not per-worker: one shared token-bucket `rateLimiter`
  (`-rate` req/s, default 3, matching Notion's ~3 req/s limit) gates *every* HTTP request
  across all workers. Raising `-workers` does not raise throughput past `-rate`.
- **`do()` is the single HTTP chokepoint**: applies the limiter, then retries transient
  failures (network errors, `5xx`, and `429`/`529`) with exponential backoff + jitter up
  to `maxRetries = 6`. On `429`/`529` it honors the `Retry-After` header (uses the larger
  of Retry-After vs. computed backoff). Non-429 `4xx` is fatal (not retried).
- **Context cancellation** (Ctrl-C via `signal.NotifyContext`) unwinds everything; on the
  dry-run/abort paths `run` drains the `pages` channel so the producer goroutine can exit.

### Config precedence
`loadDotEnv(".env")` runs first but **never overwrites variables already in the real
environment**. Flag defaults then read from env (`-token`←`NOTION_TOKEN`,
`-database`←`NOTION_DATABASE_ID`). Explicit flags override everything.

## Secrets

The root `.env` holds the real `NOTION_TOKEN` and is gitignored/unrecoverable — never edit
or overwrite it. For testing, use the scratchpad or pass `-token` / `-database` flags.

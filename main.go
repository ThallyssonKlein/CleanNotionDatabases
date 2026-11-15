// Command cleannotiondatabases deletes (archives) every item of a Notion database.
//
// Notion has no bulk-delete endpoint: each page must be archived individually via
// PATCH /v1/pages/{id} {"archived": true}. Pages are discovered by paginating over
// POST /v1/databases/{id}/query.
//
// The Notion API allows an average of ~3 requests/second per integration and returns
// HTTP 429/529 with a Retry-After header when exceeded. This tool respects that with a
// shared token-bucket rate limiter plus exponential backoff, and uses a pool of workers
// for concurrency (throughput is still capped by the shared limiter).
//
// Usage:
//
//	NOTION_TOKEN=secret_xxx NOTION_DATABASE_ID=xxxx go run . [flags]
//
// Flags:
//
//	-token        Notion integration token (or env NOTION_TOKEN)
//	-database     Database ID (or env NOTION_DATABASE_ID)
//	-workers      Number of concurrent delete workers (default 3)
//	-rate         Max requests per second, shared across workers (default 3)
//	-dry-run      List what would be deleted without deleting
//	-yes          Skip the interactive confirmation prompt
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"
)

const (
	notionAPIBase  = "https://api.notion.com/v1"
	notionVersion  = "2022-06-28"
	queryPageSize  = 100 // max allowed by the query endpoint
	maxRetries     = 6
	requestTimeout = 30 * time.Second

	// Notion allows an average of ~3 requests/second per integration; this is the
	// default for -rate and the fallback for invalid values.
	notionRequestsPerSecond = 3
	// Burst of 1 keeps requests evenly spaced (no initial spike).
	notionBurst = 1
	// Total time budget for a single logical request, retries and backoff included.
	maxRequestDuration = 5 * time.Minute
	// Worker pool size: default for -workers and its upper bound. Throughput is still
	// capped by the shared rate limiter, so more workers never help beyond this.
	defaultWorkers = 3
	maxWorkers     = 16
)

func main() {
	// Load .env (if present) before reading env-backed flag defaults.
	loadDotEnv(".env")

	cfg := parseFlags()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if cfg.token == "" || cfg.database == "" {
		logger.Error("missing required configuration",
			"token_set", cfg.token != "", "database_set", cfg.database != "")
		fmt.Fprintln(os.Stderr, "\nSet NOTION_TOKEN and NOTION_DATABASE_ID (or use -token / -database).")
		os.Exit(2)
	}

	// Ctrl-C cancels in-flight work gracefully.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client := newNotionClient(cfg.token, cfg.rate, logger)

	if err := run(ctx, client, cfg, logger); err != nil {
		if errors.Is(err, context.Canceled) {
			logger.Warn("interrupted by user; some items may remain")
			os.Exit(130)
		}
		logger.Error("run failed", "error", err)
		os.Exit(1)
	}
}

type config struct {
	token    string
	database string
	workers  int
	rate     float64
	dryRun   bool
	yes      bool
}

func parseFlags() config {
	var cfg config
	flag.StringVar(&cfg.token, "token", os.Getenv("NOTION_TOKEN"), "Notion integration token (env NOTION_TOKEN)")
	flag.StringVar(&cfg.database, "database", os.Getenv("NOTION_DATABASE_ID"), "Notion database ID (env NOTION_DATABASE_ID)")
	flag.IntVar(&cfg.workers, "workers", defaultWorkers, "number of concurrent delete workers")
	flag.Float64Var(&cfg.rate, "rate", notionRequestsPerSecond, "max requests per second shared across all workers")
	flag.BoolVar(&cfg.dryRun, "dry-run", false, "list what would be deleted without deleting anything")
	flag.BoolVar(&cfg.yes, "yes", false, "skip the interactive confirmation prompt")
	flag.Parse()

	if cfg.workers < 1 {
		cfg.workers = 1
	}
	if cfg.workers > maxWorkers {
		cfg.workers = maxWorkers
	}
	if cfg.rate <= 0 {
		cfg.rate = notionRequestsPerSecond
	}
	return cfg
}

// run orchestrates discovery and deletion of all pages in the database.
func run(ctx context.Context, client *notionClient, cfg config, logger *slog.Logger) error {
	start := time.Now()
	logger.Info("starting", "database", cfg.database, "workers", cfg.workers,
		"rate_per_sec", cfg.rate, "dry_run", cfg.dryRun)

	// Ask before touching anything, so an abort leaves no goroutines behind.
	if !cfg.dryRun && !cfg.yes {
		if err := confirm(cfg.database); err != nil {
			return context.Canceled
		}
	}

	// Producer and workers share one errgroup: the first fatal error cancels gctx and
	// every goroutine unwinds; g.Wait() joins them all.
	g, gctx := errgroup.WithContext(ctx)

	// Producer: stream page IDs from the paginated query endpoint into a channel so
	// deletion can begin before the whole database has been enumerated.
	pages := make(chan pageRef, queryPageSize)
	g.Go(func() error {
		return client.streamPages(gctx, cfg.database, pages)
	})

	if cfg.dryRun {
		var count int
		for p := range pages {
			count++
			logger.Info("would delete", "index", count, "page_id", p.id, "title", p.title)
		}
		if err := g.Wait(); err != nil {
			return err
		}
		logger.Info("dry-run complete", "total", count, "elapsed", time.Since(start).Round(time.Millisecond))
		return nil
	}

	var (
		deleted atomic.Int64
		failed  atomic.Int64
	)
	for i := 0; i < cfg.workers; i++ {
		workerID := i
		g.Go(func() error {
			for p := range pages {
				if gctx.Err() != nil {
					return nil
				}
				if err := client.deletePage(gctx, p.id); err != nil {
					failed.Add(1)
					logger.Error("delete failed", "worker", workerID, "page_id", p.id, "title", p.title, "error", err)
					continue
				}
				n := deleted.Add(1)
				logger.Info("deleted", "worker", workerID, "page_id", p.id, "title", p.title, "total_deleted", n)
			}
			return nil
		})
	}
	// Workers log and count per-item failures instead of returning them, so only a
	// producer (query) error or cancellation surfaces here.
	waitErr := g.Wait()

	logger.Info("finished",
		"deleted", deleted.Load(),
		"failed", failed.Load(),
		"elapsed", time.Since(start).Round(time.Millisecond))

	if waitErr != nil && !errors.Is(waitErr, context.Canceled) {
		return fmt.Errorf("querying database: %w", waitErr)
	}
	if f := failed.Load(); f > 0 {
		return fmt.Errorf("%d page(s) failed to delete", f)
	}
	return ctx.Err()
}

func confirm(database string) error {
	fmt.Fprintf(os.Stderr, "\nThis will ARCHIVE every item in database %s.\nType 'yes' to continue: ", database)
	reader := bufio.NewReader(os.Stdin)
	line, _ := reader.ReadString('\n')
	if strings.TrimSpace(strings.ToLower(line)) != "yes" {
		fmt.Fprintln(os.Stderr, "Aborted.")
		return errors.New("aborted by user")
	}
	return nil
}

// ---------------------------------------------------------------------------
// Notion client
// ---------------------------------------------------------------------------

type pageRef struct {
	id    string
	title string
}

type notionClient struct {
	token   string
	http    *http.Client
	limiter *rate.Limiter
	logger  *slog.Logger
}

func newNotionClient(token string, ratePerSec float64, logger *slog.Logger) *notionClient {
	return &notionClient{
		token:   token,
		http:    &http.Client{Timeout: requestTimeout},
		limiter: rate.NewLimiter(rate.Limit(ratePerSec), notionBurst),
		logger:  logger,
	}
}

// streamPages paginates through the database query endpoint, emitting every page
// reference to out. It closes out when finished (or on error/cancellation).
func (c *notionClient) streamPages(ctx context.Context, database string, out chan<- pageRef) error {
	defer close(out)

	var cursor string
	pageNum := 0
	total := 0
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		pageNum++

		body := map[string]any{"page_size": queryPageSize}
		if cursor != "" {
			body["start_cursor"] = cursor
		}
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}

		resp, err := c.do(ctx, http.MethodPost, "/databases/"+database+"/query", raw)
		if err != nil {
			return fmt.Errorf("query page %d: %w", pageNum, err)
		}

		var qr queryResponse
		if err := json.Unmarshal(resp, &qr); err != nil {
			return fmt.Errorf("decode query page %d: %w", pageNum, err)
		}

		for _, r := range qr.Results {
			total++
			select {
			case out <- pageRef{id: r.ID, title: r.title()}:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		c.logger.Info("queried batch", "batch", pageNum, "in_batch", len(qr.Results),
			"total_found", total, "has_more", qr.HasMore)

		if !qr.HasMore || qr.NextCursor == "" {
			return nil
		}
		cursor = qr.NextCursor
	}
}

// deletePage archives a single page (Notion's form of deletion).
func (c *notionClient) deletePage(ctx context.Context, pageID string) error {
	raw, err := json.Marshal(map[string]any{"archived": true})
	if err != nil {
		return err
	}
	_, err = c.do(ctx, http.MethodPatch, "/pages/"+pageID, raw)
	return err
}

// do performs an HTTP request against the Notion API, applying the shared rate limiter,
// respecting Retry-After on 429/529, and retrying transient errors with exponential
// backoff and jitter.
func (c *notionClient) do(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, maxRequestDuration)
	defer cancel()

	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			c.logger.Warn("retrying request", "method", method, "path", path,
				"attempt", attempt, "last_error", lastErr)
		}

		// Respect the global rate limit before every attempt.
		if err := c.limiter.Wait(ctx); err != nil {
			return nil, fmt.Errorf("waiting for rate limit: %w", err)
		}

		req, err := http.NewRequestWithContext(ctx, method, notionAPIBase+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+c.token)
		req.Header.Set("Notion-Version", notionVersion)
		req.Header.Set("Content-Type", "application/json")

		resp, err := c.http.Do(req)
		if err != nil {
			// Network-level error: retry unless the context is done.
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			lastErr = err
			if err := sleepBackoff(ctx, attempt, 0); err != nil {
				return nil, err
			}
			continue
		}

		respBody, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			if err := sleepBackoff(ctx, attempt, 0); err != nil {
				return nil, err
			}
			continue
		}

		switch {
		case resp.StatusCode >= 200 && resp.StatusCode < 300:
			return respBody, nil

		case resp.StatusCode == 429 || resp.StatusCode == 529:
			retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"))
			lastErr = fmt.Errorf("rate limited: HTTP %d: %s", resp.StatusCode, apiErrMessage(respBody))
			c.logger.Warn("rate limited", "status", resp.StatusCode, "retry_after_sec", retryAfter.Seconds())
			if err := sleepBackoff(ctx, attempt, retryAfter); err != nil {
				return nil, err
			}
			continue

		case resp.StatusCode >= 500:
			lastErr = fmt.Errorf("server error: HTTP %d: %s", resp.StatusCode, apiErrMessage(respBody))
			if err := sleepBackoff(ctx, attempt, 0); err != nil {
				return nil, err
			}
			continue

		default:
			// 4xx other than 429: not retryable.
			return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, apiErrMessage(respBody))
		}
	}
	return nil, fmt.Errorf("exhausted %d retries: %w", maxRetries, lastErr)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

// sleepBackoff waits for either an explicit Retry-After duration or an exponential
// backoff with jitter, whichever is larger.
func sleepBackoff(ctx context.Context, attempt int, retryAfter time.Duration) error {
	backoff := time.Duration(math.Pow(2, float64(attempt))) * time.Second
	jitter := time.Duration(rand.Int63n(int64(500 * time.Millisecond)))
	d := backoff + jitter
	if retryAfter > d {
		d = retryAfter
	}

	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// loadDotEnv reads simple KEY=VALUE lines from the given file and sets them as
// environment variables. Variables already present in the real environment take
// precedence (they are never overwritten). A missing file is not an error.
//
// Supported: blank lines, `#` comments, optional `export ` prefix, and single/double
// quoted values.
func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return // no .env file — rely on the real environment
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")

		key, val, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		if key == "" {
			continue
		}
		// Strip matching surrounding quotes.
		if len(val) >= 2 {
			if (val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'') {
				val = val[1 : len(val)-1]
			}
		}
		if _, exists := os.LookupEnv(key); !exists {
			os.Setenv(key, val)
		}
	}
}

func parseRetryAfter(v string) time.Duration {
	if v == "" {
		return 0
	}
	if secs, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
		return time.Duration(secs * float64(time.Second))
	}
	return 0
}

func apiErrMessage(body []byte) string {
	var e struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if json.Unmarshal(body, &e) == nil && e.Message != "" {
		return fmt.Sprintf("%s (%s)", e.Message, e.Code)
	}
	s := strings.TrimSpace(string(body))
	if len(s) > 300 {
		s = s[:300]
	}
	return s
}

// ---------------------------------------------------------------------------
// Notion response types (only the fields we need)
// ---------------------------------------------------------------------------

type queryResponse struct {
	Results    []pageResult `json:"results"`
	HasMore    bool         `json:"has_more"`
	NextCursor string       `json:"next_cursor"`
}

type pageResult struct {
	ID         string                  `json:"id"`
	Properties map[string]propertyItem `json:"properties"`
}

type propertyItem struct {
	Type  string     `json:"type"`
	Title []richText `json:"title"`
}

type richText struct {
	PlainText string `json:"plain_text"`
}

// title extracts a human-readable title from the page's title property, if any.
func (p pageResult) title() string {
	for _, prop := range p.Properties {
		if prop.Type == "title" {
			var b strings.Builder
			for _, t := range prop.Title {
				b.WriteString(t.PlainText)
			}
			if s := b.String(); s != "" {
				return s
			}
		}
	}
	return "(untitled)"
}

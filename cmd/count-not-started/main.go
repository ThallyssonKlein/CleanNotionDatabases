// Command count-not-started counts how many items of a Notion database have their
// status set to "Not started" (or any status value passed via -status).
//
// It reuses the shared machinery of the root tool — shared rate limiter (~3 req/s),
// Retry-After + exponential backoff, structured logging, .env loading — but only reads:
// it paginates POST /v1/databases/{id}/query with a server-side `status` `equals`
// filter and tallies the matches. Nothing is modified.
//
// Usage:
//
//	NOTION_TOKEN=secret_xxx go run ./cmd/count-not-started [flags]
//
// Flags:
//
//	-token        Notion integration token (or env NOTION_TOKEN)
//	-database     Database ID (defaults to the configured target; env NOTION_DATABASE_ID)
//	-property     Status property to match (default "Task Status")
//	-status       Status value to count (default "Not started")
//	-rate         Max requests per second (default 3)
//	-list         Also log each matching item's title
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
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
	"sync"
	"syscall"
	"time"
)

const (
	notionAPIBase  = "https://api.notion.com/v1"
	notionVersion  = "2022-06-28"
	queryPageSize  = 100 // max allowed by the query endpoint
	maxRetries     = 6
	requestTimeout = 30 * time.Second

	// Target database (the "Task Status" board). Overridable via flag/env.
	defaultDatabaseID = "259bca5d3ca880bb8d81edd6fe1127c5"
	defaultProperty   = "Task Status"
	defaultStatus     = "Not started"
)

func main() {
	loadDotEnv(".env")

	cfg := parseFlags()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	if cfg.token == "" {
		logger.Error("missing NOTION_TOKEN")
		fmt.Fprintln(os.Stderr, "\nSet NOTION_TOKEN (or use -token).")
		os.Exit(2)
	}
	if cfg.database == "" {
		logger.Error("missing database id")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client := newNotionClient(cfg.token, cfg.rate, logger)

	if err := run(ctx, client, cfg, logger); err != nil {
		logger.Error("run failed", "error", err)
		os.Exit(1)
	}
}

type config struct {
	token    string
	database string
	property string
	status   string
	rate     float64
	list     bool
}

func parseFlags() config {
	var cfg config
	flag.StringVar(&cfg.token, "token", os.Getenv("NOTION_TOKEN"), "Notion integration token (env NOTION_TOKEN)")
	flag.StringVar(&cfg.database, "database", envOr("NOTION_DATABASE_ID", defaultDatabaseID), "Notion database ID")
	flag.StringVar(&cfg.property, "property", defaultProperty, "status property to match")
	flag.StringVar(&cfg.status, "status", defaultStatus, "status value to count")
	flag.Float64Var(&cfg.rate, "rate", 3, "max requests per second")
	flag.BoolVar(&cfg.list, "list", false, "also log each matching item's title")
	flag.Parse()

	if cfg.rate <= 0 {
		cfg.rate = 3
	}
	return cfg
}

func envOr(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

// run paginates the database query with a server-side status filter and tallies matches.
func run(ctx context.Context, client *notionClient, cfg config, logger *slog.Logger) error {
	start := time.Now()
	logger.Info("counting", "database", cfg.database, "property", cfg.property,
		"status", cfg.status, "rate_per_sec", cfg.rate)

	var cursor string
	pageNum, total := 0, 0
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		pageNum++

		body := map[string]any{
			"page_size": queryPageSize,
			"filter": map[string]any{
				"property": cfg.property,
				"status":   map[string]any{"equals": cfg.status},
			},
		}
		if cursor != "" {
			body["start_cursor"] = cursor
		}
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}

		resp, err := client.do(ctx, http.MethodPost, "/databases/"+cfg.database+"/query", raw)
		if err != nil {
			return fmt.Errorf("query page %d: %w", pageNum, err)
		}

		var qr queryResponse
		if err := json.Unmarshal(resp, &qr); err != nil {
			return fmt.Errorf("decode query page %d: %w", pageNum, err)
		}

		for _, r := range qr.Results {
			total++
			if cfg.list {
				logger.Info("match", "index", total, "page_id", r.ID, "title", r.title())
			}
		}
		logger.Info("queried batch", "batch", pageNum, "in_batch", len(qr.Results),
			"total_matched", total, "has_more", qr.HasMore)

		if !qr.HasMore || qr.NextCursor == "" {
			break
		}
		cursor = qr.NextCursor
	}

	logger.Info("count complete", "status", cfg.status, "count", total,
		"elapsed", time.Since(start).Round(time.Millisecond))
	fmt.Println(total)
	return nil
}

// ---------------------------------------------------------------------------
// Notion client
// ---------------------------------------------------------------------------

type notionClient struct {
	token   string
	http    *http.Client
	limiter *rateLimiter
	logger  *slog.Logger
}

func newNotionClient(token string, ratePerSec float64, logger *slog.Logger) *notionClient {
	return &notionClient{
		token:   token,
		http:    &http.Client{Timeout: requestTimeout},
		limiter: newRateLimiter(ratePerSec),
		logger:  logger,
	}
}

// do performs an HTTP request against the Notion API with rate limiting, Retry-After
// handling on 429/529, and exponential backoff with jitter for transient errors.
func (c *notionClient) do(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			c.logger.Warn("retrying request", "method", method, "path", path, "attempt", attempt, "last_error", lastErr)
		}

		if err := c.limiter.wait(ctx); err != nil {
			return nil, err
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
			return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, apiErrMessage(respBody))
		}
	}
	return nil, fmt.Errorf("exhausted %d retries: %w", maxRetries, lastErr)
}

// ---------------------------------------------------------------------------
// Rate limiter: shared token bucket refilled at a steady rate.
// ---------------------------------------------------------------------------

type rateLimiter struct {
	interval time.Duration
	mu       sync.Mutex
	next     time.Time
}

func newRateLimiter(ratePerSec float64) *rateLimiter {
	return &rateLimiter{interval: time.Duration(float64(time.Second) / ratePerSec), next: time.Now()}
}

func (r *rateLimiter) wait(ctx context.Context) error {
	r.mu.Lock()
	now := time.Now()
	if r.next.Before(now) {
		r.next = now
	}
	waitUntil := r.next
	r.next = r.next.Add(r.interval)
	r.mu.Unlock()

	d := time.Until(waitUntil)
	if d <= 0 {
		return nil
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

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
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

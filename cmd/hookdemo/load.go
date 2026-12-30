package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/eric861129/Golang-Project/webhook"
)

// load runs a complete round trip: it registers endpoints that point back to
// itself, publishes events, and waits until each event arrived everywhere.
func load(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("load", flag.ExitOnError)
	api := flags.String("api", "http://127.0.0.1:8080", "base URL of the relay")
	key := flags.String("key", os.Getenv("HOOKDEMO_API_KEY"), "API key")
	events := flags.Int("events", 5000, "events to publish")
	endpoints := flags.Int("endpoints", 4, "endpoints that receive every event")
	publishers := flags.Int("publishers", 32, "concurrent publishers")
	failRate := flags.Float64("fail-rate", 0, "share of requests the receiver answers with a 500")
	timeout := flags.Duration("timeout", time.Minute, "limit for the whole run")
	_ = flags.Parse(args) // ExitOnError

	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	c := newCollector(*endpoints, *events**endpoints, *failRate)
	server := &http.Server{Handler: c, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = server.Serve(listener) }()
	defer func() { _ = server.Close() }()

	client := &apiClient{base: *api, key: *key, http: &http.Client{
		Transport: &http.Transport{MaxIdleConnsPerHost: *publishers}, Timeout: 10 * time.Second,
	}}
	eventType := "load.run_" + strconv.FormatInt(time.Now().UnixNano(), 36) // keeps runs apart
	for i := range *endpoints {
		var created struct{ ID, Secret string }
		if err := client.post(ctx, "/v1/endpoints", "", map[string]any{
			"url":         fmt.Sprintf("http://%s/%d", listener.Addr(), i),
			"event_types": []string{eventType}, "rate_per_second": 1000,
		}, &created); err != nil {
			return err
		}
		if c.secrets[i], err = webhook.ParseSecret(created.Secret); err != nil {
			return err
		}
		defer func() {
			_ = client.post(context.WithoutCancel(ctx), "/v1/endpoints/"+created.ID+"/disable", "", nil, nil)
		}()
	}

	start := time.Now()
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(*publishers)
	for n := range *events {
		group.Go(func() error {
			return client.post(groupCtx, "/v1/events", fmt.Sprintf("%s-%d", eventType, n), map[string]any{
				"type": eventType, "payload": message{N: n, SentAt: time.Now().UnixNano()},
			}, nil)
		})
	}
	if err := group.Wait(); err != nil {
		return fmt.Errorf("publish: %w", err)
	}
	published := time.Since(start)

	select {
	case <-c.done:
	case <-ctx.Done():
	}
	return c.report(os.Stdout, *events, published, time.Since(start))
}

type message struct {
	N      int   `json:"n"`
	SentAt int64 `json:"sent_at"`
}

// collector is the receiving side. secrets is filled before the first event
// is published and only read afterwards.
type collector struct {
	secrets  []webhook.Secret
	want     int
	failRate float64
	done     chan struct{}

	forged, failed atomic.Int64
	mu             sync.Mutex
	latencies      map[string]time.Duration // by endpoint and event
	duplicates     int
}

func newCollector(endpoints, want int, failRate float64) *collector {
	return &collector{
		secrets: make([]webhook.Secret, endpoints), want: want, failRate: failRate,
		done: make(chan struct{}), latencies: make(map[string]time.Duration, want),
	}
}

func (c *collector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	index, indexErr := strconv.Atoi(strings.TrimPrefix(r.URL.Path, "/"))
	if err != nil || indexErr != nil || index < 0 || index >= len(c.secrets) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if webhook.Verify(r.Header, c.secrets[index], now, webhook.DefaultTolerance, body) != nil {
		c.forged.Add(1)
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if rand.Float64() < c.failRate { //nolint:gosec // simulates failures
		c.failed.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	var m message
	if json.Unmarshal(body, &m) != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	id := r.URL.Path + " " + r.Header.Get(webhook.HeaderID)
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, seen := c.latencies[id]; seen {
		c.duplicates++
		return
	}
	c.latencies[id] = now.Sub(time.Unix(0, m.SentAt))
	if len(c.latencies) == c.want {
		close(c.done)
	}
}

func (c *collector) report(w io.Writer, events int, published, total time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	sorted := make([]time.Duration, 0, len(c.latencies))
	for _, latency := range c.latencies {
		sorted = append(sorted, latency)
	}
	slices.Sort(sorted)
	percentile := func(p float64) time.Duration {
		if len(sorted) == 0 {
			return 0
		}
		return sorted[int(p*float64(len(sorted)-1))].Round(100 * time.Microsecond)
	}
	_, _ = fmt.Fprintf(w, `events published     %d in %v (%.0f/s)
deliveries received  %d of %d in %v (%.0f/s)
latency p50/p95/p99  %v / %v / %v
simulated failures   %d
duplicates           %d
bad signatures       %d
`,
		events, published.Round(time.Millisecond), float64(events)/published.Seconds(),
		len(sorted), c.want, total.Round(time.Millisecond), float64(len(sorted))/total.Seconds(),
		percentile(.50), percentile(.95), percentile(.99),
		c.failed.Load(), c.duplicates, c.forged.Load())

	if len(sorted) != c.want || c.forged.Load() > 0 {
		return errors.New("some deliveries are missing or not signed correctly")
	}
	return nil
}

type apiClient struct {
	base, key string
	http      *http.Client
}

// post retries when the relay is unreachable or overloaded. For events the
// idempotency key makes that safe.
func (c *apiClient) post(ctx context.Context, path, idempotencyKey string, body, into any) error {
	encoded, err := json.Marshal(body)
	if err != nil {
		return err
	}
	for {
		retry, err := c.try(ctx, path, idempotencyKey, encoded, into)
		if err == nil || !retry {
			return err
		}
		select {
		case <-time.After(200 * time.Millisecond):
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		}
	}
}

func (c *apiClient) try(ctx context.Context, path, idempotencyKey string, body []byte, into any) (retry bool, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(body))
	if err != nil {
		return false, err
	}
	req.Header.Set("Authorization", "Bearer "+c.key)
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return true, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return true, err
	}
	if resp.StatusCode >= 300 {
		return resp.StatusCode >= 500, fmt.Errorf("%s: status %d: %s", path, resp.StatusCode, raw)
	}
	if into == nil {
		return false, nil
	}
	return false, json.Unmarshal(raw, into)
}

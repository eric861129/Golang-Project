package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eric861129/Golang-Project/internal/postgres/pgtest"
	"github.com/eric861129/Golang-Project/webhook"
)

// TestMain lets the test binary act as hookrelay itself, so that a test can
// start a real process and kill it.
func TestMain(m *testing.M) {
	if os.Getenv("RUN_AS_HOOKRELAY") == "1" {
		main()
		return
	}
	os.Exit(m.Run())
}

func TestRunRejectsBadInput(t *testing.T) {
	t.Parallel()
	empty := func(string) string { return "" }
	if err := run(t.Context(), []string{"frobnicate"}, empty, io.Discard); err == nil {
		t.Error("accepted an unknown command")
	}
	if err := run(t.Context(), nil, empty, io.Discard); err == nil || !strings.Contains(err.Error(), "HOOKRELAY_DATABASE_URL") {
		t.Errorf("err = %v, want it to name the missing variable", err)
	}
}

// This is the promise of the whole service: once the API has accepted an
// event, not even killing the process loses it.
func TestKilledProcessLosesNothing(t *testing.T) {
	t.Parallel()
	const events = 300
	addr, apiKey := freeAddr(t), "test-key-0123456789"
	env := append(os.Environ(),
		"RUN_AS_HOOKRELAY=1",
		"HOOKRELAY_DATABASE_URL="+pgtest.NewURL(t),
		"HOOKRELAY_ENCRYPTION_KEY="+base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{9}, 32)),
		"HOOKRELAY_API_KEYS="+apiKey,
		"HOOKRELAY_HTTP_ADDR="+addr,
		"HOOKRELAY_OPS_ADDR=127.0.0.1:0",
		"HOOKRELAY_ALLOW_INSECURE_TARGETS=true",
		"HOOKRELAY_LOG_LEVEL=error",
		"HOOKRELAY_SEND_TIMEOUT=1s", // allows a short lease, which the
		"HOOKRELAY_LEASE=6500ms",    // second process has to wait for
	)

	var mu sync.Mutex
	requests, unique := 0, map[string]bool{}
	var secret webhook.Secret
	receiver := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return // the sender was killed in the middle of the request
		}
		time.Sleep(20 * time.Millisecond) // keeps some requests in flight at any time
		mu.Lock()
		defer mu.Unlock()
		if err := webhook.Verify(r.Header, secret, time.Now(), webhook.DefaultTolerance, body); err != nil {
			t.Errorf("bad signature: %v", err)
		}
		requests++
		unique[r.Header.Get(webhook.HeaderID)] = true
	}))
	defer receiver.Close()
	delivered := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(unique)
	}

	first := startProcess(t, env)
	var endpoint struct{ Secret string }
	post(t, addr, apiKey, "/v1/endpoints", "", map[string]any{"url": receiver.URL, "rate_per_second": 1000}, &endpoint)
	parsed, err := webhook.ParseSecret(endpoint.Secret)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	secret = parsed
	mu.Unlock()

	accepted := map[string]bool{}
	for i := range events {
		var event struct{ ID string }
		post(t, addr, apiKey, "/v1/events", fmt.Sprint("event-", i), map[string]any{"type": "load.test", "payload": i}, &event)
		accepted[event.ID] = true
		if i == events/2 {
			if err := first.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			_ = first.Wait()
			t.Logf("killed the process after %d accepted events and %d deliveries", len(accepted), delivered())
			startProcess(t, env)
		}
	}

	deadline := time.Now().Add(40 * time.Second)
	for delivered() < events && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	for id := range accepted {
		if !unique[id] {
			t.Errorf("event %s was accepted and never delivered", id)
		}
	}
	if len(accepted) != events || len(unique) != events {
		t.Errorf("%d events accepted, %d delivered, want %d", len(accepted), len(unique), events)
	}
	t.Logf("%d events delivered with %d requests, %d of them duplicates", len(unique), requests, requests-len(unique))
}

func startProcess(t *testing.T, env []string) *exec.Cmd {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(context.WithoutCancel(t.Context()), self)
	cmd.Env, cmd.Stdout, cmd.Stderr = env, os.Stderr, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil { // not waited for yet
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	return cmd
}

// post retries while the relay is down, as a producer should. The idempotency
// key makes that safe when only the response was lost.
func post(t *testing.T, addr, apiKey, path, idempotencyKey string, body, into any) {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	var lastErr error
	for range 200 {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+addr+path, bytes.NewReader(encoded))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+apiKey)
		req.Header.Set("Idempotency-Key", idempotencyKey)
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			raw, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr == nil && resp.StatusCode < 300 {
				if err := json.Unmarshal(raw, into); err != nil {
					t.Fatal(err)
				}
				return
			}
			err = fmt.Errorf("status %d: %s", resp.StatusCode, raw)
		}
		lastErr = err
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("POST %s: %v", path, lastErr)
}

func freeAddr(t *testing.T) string {
	t.Helper()
	var lc net.ListenConfig
	l, err := lc.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String()
}

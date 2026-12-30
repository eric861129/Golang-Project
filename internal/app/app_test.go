package app_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eric861129/Golang-Project/internal/app"
	"github.com/eric861129/Golang-Project/internal/config"
	"github.com/eric861129/Golang-Project/internal/domain"
	"github.com/eric861129/Golang-Project/internal/postgres/pgtest"
	"github.com/eric861129/Golang-Project/webhook"
)

// These tests run the assembled relay against a real database and a real
// HTTP receiver, and talk to it only through its public API.

const apiKey = "test-key-0123456789"

type client struct {
	t    *testing.T
	base string
	ops  string
}

func startRelay(t *testing.T) *client {
	t.Helper()
	cfg := config.Default()
	cfg.DatabaseURL = pgtest.NewURL(t)
	cfg.EncryptionKey = bytes.Repeat([]byte{7}, 32)
	cfg.APIKeys = []string{apiKey}
	cfg.HTTPAddr, cfg.OpsAddr = "127.0.0.1:0", "127.0.0.1:0"
	cfg.AllowInsecureTargets = true
	cfg.Dispatch.PollInterval = 20 * time.Millisecond
	cfg.Retry = domain.RetryPolicy{MaxAttempts: 3, BaseDelay: 20 * time.Millisecond, MaxDelay: 50 * time.Millisecond}

	relay, err := app.New(t.Context(), cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan error, 1)
	go func() { stopped <- relay.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Errorf("Run = %v", err)
		}
	})
	return &client{t: t, base: "http://" + relay.APIAddr(), ops: "http://" + relay.OpsAddr()}
}

// do sends a request, checks the status code and decodes the response.
func (c *client) do(method, path string, body any, header map[string]string, want int, into any) {
	c.t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		c.t.Fatal(err)
	}
	req, err := http.NewRequestWithContext(c.t.Context(), method, c.base+path, bytes.NewReader(encoded))
	if err != nil {
		c.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != want {
		c.t.Fatalf("%s %s: status %d, want %d: %s", method, path, resp.StatusCode, want, raw)
	}
	if into != nil {
		if err := json.Unmarshal(raw, into); err != nil {
			c.t.Fatalf("%s %s: %v: %s", method, path, err, raw)
		}
	}
}

type endpoint struct{ ID, Secret, Status string }

func (c *client) addEndpoint(url string) endpoint {
	c.t.Helper()
	var e endpoint
	c.do(http.MethodPost, "/v1/endpoints", map[string]any{"url": url}, nil, http.StatusCreated, &e)
	return e
}

type published struct {
	ID         string
	Deliveries int
	Duplicate  bool
}

func (c *client) publish(key string, payload any) published {
	c.t.Helper()
	var p published
	c.do(http.MethodPost, "/v1/events", map[string]any{"type": "invoice.paid", "payload": payload},
		map[string]string{"Idempotency-Key": key}, http.StatusAccepted, &p)
	return p
}

type delivery struct {
	ID, Status string
	Attempts   int
	History    []struct {
		Number     int
		StatusCode int `json:"status_code"`
	}
}

// waitFor polls until the only delivery of an event has the given status.
func (c *client) waitFor(event, status string) delivery {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var list struct{ Data []delivery }
		c.do(http.MethodGet, "/v1/deliveries?event_id="+event, nil, nil, http.StatusOK, &list)
		if len(list.Data) == 1 && list.Data[0].Status == status {
			var d delivery
			c.do(http.MethodGet, "/v1/deliveries/"+list.Data[0].ID, nil, nil, http.StatusOK, &d)
			return d
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("event %s did not become %s: %+v", event, status, list.Data)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// receiver answers with the given status codes in turn, then with 200.
type receiver struct {
	*httptest.Server
	mu       sync.Mutex
	statuses []int
	requests []received
}

type received struct {
	header http.Header
	body   []byte
}

func newReceiver(t *testing.T, statuses ...int) *receiver {
	t.Helper()
	r := &receiver{statuses: statuses}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		defer r.mu.Unlock()
		r.requests = append(r.requests, received{req.Header.Clone(), body})
		if len(r.statuses) > 0 {
			w.WriteHeader(r.statuses[0])
			r.statuses = r.statuses[1:]
		}
	}))
	t.Cleanup(r.Close)
	return r
}

func (r *receiver) got() []received {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]received{}, r.requests...)
}

func TestFailedDeliveryIsRetriedAndSigned(t *testing.T) {
	t.Parallel()
	c, r := startRelay(t), newReceiver(t, http.StatusInternalServerError, http.StatusBadGateway)
	e := c.addEndpoint(r.URL)
	p := c.publish("", map[string]any{"invoice": 42})

	d := c.waitFor(p.ID, "succeeded")
	if d.Attempts != 3 || len(d.History) != 3 ||
		d.History[0].StatusCode != http.StatusInternalServerError || d.History[2].StatusCode != http.StatusOK {
		t.Errorf("delivery = %+v", d)
	}
	secret, err := webhook.ParseSecret(e.Secret)
	if err != nil {
		t.Fatal(err)
	}
	requests := r.got()
	if len(requests) != 3 {
		t.Fatalf("receiver got %d requests, want 3", len(requests))
	}
	for i, req := range requests {
		if err := webhook.Verify(req.header, secret, time.Now(), webhook.DefaultTolerance, req.body); err != nil {
			t.Errorf("request %d: %v", i+1, err)
		}
		if got := req.header.Get(webhook.HeaderID); got != p.ID {
			t.Errorf("request %d has message id %s, want %s", i+1, got, p.ID)
		}
	}
}

func TestDeadDeliveryCanBeReplayed(t *testing.T) {
	t.Parallel()
	c, r := startRelay(t), newReceiver(t, 500, 500, 500)
	c.addEndpoint(r.URL)
	p := c.publish("", 1)

	dead := c.waitFor(p.ID, "dead")
	c.do(http.MethodPost, "/v1/deliveries/"+dead.ID+"/replay", nil, nil, http.StatusAccepted, nil)
	if d := c.waitFor(p.ID, "succeeded"); d.Attempts != 1 || len(d.History) != 4 {
		t.Errorf("after replay: %+v, want 1 new attempt and 4 in the history", d)
	}
}

func TestIdempotentPublish(t *testing.T) {
	t.Parallel()
	c, r := startRelay(t), newReceiver(t)
	c.addEndpoint(r.URL)

	first, second := c.publish("order-1", "a"), c.publish("order-1", "a")
	if first.Duplicate || !second.Duplicate || first.ID != second.ID {
		t.Errorf("first %+v, second %+v", first, second)
	}
	c.do(http.MethodPost, "/v1/events", map[string]any{"type": "invoice.paid", "payload": "b"},
		map[string]string{"Idempotency-Key": "order-1"}, http.StatusConflict, nil)
	c.waitFor(first.ID, "succeeded")
	if got := len(r.got()); got != 1 {
		t.Errorf("receiver got %d requests, want 1", got)
	}
}

func TestSecretIsShownOnlyOnce(t *testing.T) {
	t.Parallel()
	c := startRelay(t)
	created := c.addEndpoint("http://localhost:1/hook")
	if created.Secret == "" {
		t.Fatal("the response to the creation has no secret")
	}
	var fetched, disabled endpoint
	c.do(http.MethodGet, "/v1/endpoints/"+created.ID, nil, nil, http.StatusOK, &fetched)
	c.do(http.MethodPost, "/v1/endpoints/"+created.ID+"/disable", nil, nil, http.StatusOK, &disabled)
	if fetched.Secret != "" || disabled.Secret != "" {
		t.Error("the secret was returned again")
	}
	if disabled.Status != "disabled" {
		t.Errorf("status = %s", disabled.Status)
	}
}

func TestOpsEndpoints(t *testing.T) {
	t.Parallel()
	c, r := startRelay(t), newReceiver(t)
	c.addEndpoint(r.URL)
	c.waitFor(c.publish("", 1).ID, "succeeded")

	for path, want := range map[string]string{
		"/healthz": "",
		"/readyz":  "",
		"/metrics": `hookrelay_delivery_attempts_total{outcome="success"} 1`,
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, c.ops+path, http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), want) {
			t.Errorf("%s: status %d, body does not contain %q", path, resp.StatusCode, want)
		}
	}
}

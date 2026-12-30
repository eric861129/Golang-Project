package relay_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/eric861129/Golang-Project/internal/domain"
	"github.com/eric861129/Golang-Project/internal/relay"
)

// fakeStore returns canned results. The real store has its own tests.
type fakeStore struct {
	relay.Store
	publish    domain.PublishResult
	publishErr error
	deliveries []domain.Delivery
	asked      relay.DeliveryFilter
}

func (s *fakeStore) InsertEndpoint(_ context.Context, e domain.Endpoint) (domain.Endpoint, error) {
	return e, nil
}

func (s *fakeStore) PublishEvent(context.Context, domain.Event, time.Duration) (domain.PublishResult, error) {
	return s.publish, s.publishErr
}

func (s *fakeStore) ListDeliveries(_ context.Context, f relay.DeliveryFilter) ([]domain.Delivery, error) {
	s.asked = f
	return s.deliveries[:min(f.Limit, len(s.deliveries))], nil
}

func newService(store relay.Store, wakes *int) *relay.Service {
	return relay.NewService(store, func() { *wakes++ }, time.Hour, false)
}

func TestCreateEndpointAppliesDefaults(t *testing.T) {
	t.Parallel()
	var wakes int
	got, err := newService(&fakeStore{}, &wakes).CreateEndpoint(t.Context(), relay.NewEndpoint{URL: "https://example.com"})
	if err != nil {
		t.Fatal(err)
	}
	if got.RatePerSecond != relay.DefaultRate || got.Status != domain.EndpointActive || got.Secret.IsZero() || got.EventTypes == nil {
		t.Errorf("endpoint = %+v", got)
	}
}

func TestCreateEndpointReportsAllInvalidFields(t *testing.T) {
	t.Parallel()
	var wakes int
	_, err := newService(&fakeStore{}, &wakes).CreateEndpoint(t.Context(), relay.NewEndpoint{
		URL:           "http://169.254.169.254/latest/meta-data",
		Description:   "nul \x00",
		EventTypes:    []string{"ok.type", "Not OK"},
		RatePerSecond: -1,
	})
	for _, field := range []string{"url", "description", "event_types", "rate_per_second"} {
		if err == nil || !strings.Contains(err.Error(), field+":") {
			t.Errorf("error does not mention %s: %v", field, err)
		}
	}
}

func TestPublishValidation(t *testing.T) {
	t.Parallel()
	valid := relay.NewEvent{Type: "invoice.paid", Payload: []byte(`{}`)}
	tests := map[string]struct {
		change func(*relay.NewEvent)
		ok     bool
	}{
		"valid":                 {func(*relay.NewEvent) {}, true},
		"falsy payload is fine": {func(e *relay.NewEvent) { e.Payload = []byte(`0`) }, true},
		"no type":               {func(e *relay.NewEvent) { e.Type = "" }, false},
		"empty type segment":    {func(e *relay.NewEvent) { e.Type = "a..b" }, false},
		"type with newline":     {func(e *relay.NewEvent) { e.Type = "a\n" }, false},
		"long type":             {func(e *relay.NewEvent) { e.Type = strings.Repeat("a", relay.MaxEventType+1) }, false},
		"no payload":            {func(e *relay.NewEvent) { e.Payload = nil }, false},
		"null payload":          {func(e *relay.NewEvent) { e.Payload = []byte(`null`) }, false},
		"invalid UTF-8":         {func(e *relay.NewEvent) { e.Payload = []byte("\"\xff\"") }, false},
		"long idempotency key":  {func(e *relay.NewEvent) { e.IdempotencyKey = strings.Repeat("k", relay.MaxIdempotencyKey+1) }, false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var wakes int
			in := valid
			tt.change(&in)
			_, err := newService(&fakeStore{publish: domain.PublishResult{Deliveries: 1}}, &wakes).Publish(t.Context(), in)
			if _, invalid := errors.AsType[*domain.ValidationError](err); invalid == tt.ok || (tt.ok && err != nil) {
				t.Errorf("err = %v, want valid = %v", err, tt.ok)
			}
			if (wakes == 1) != tt.ok {
				t.Errorf("woke the dispatcher %d times", wakes)
			}
		})
	}
}

func TestPublishDoesNotWakeWithoutNewWork(t *testing.T) {
	t.Parallel()
	for name, store := range map[string]*fakeStore{
		"duplicate":      {publish: domain.PublishResult{Deliveries: 3, Duplicate: true}},
		"no subscribers": {},
		"failure":        {publishErr: errors.New("down"), publish: domain.PublishResult{Deliveries: 1}},
	} {
		var wakes int
		_, _ = newService(store, &wakes).Publish(t.Context(), relay.NewEvent{Type: "a", Payload: []byte(`1`)})
		if wakes != 0 {
			t.Errorf("%s: woke the dispatcher %d times", name, wakes)
		}
	}
}

func TestDeliveriesPaging(t *testing.T) {
	t.Parallel()
	list := make([]domain.Delivery, 3)
	for i := range list {
		list[i] = domain.Delivery{ID: uuid.New(), CreatedAt: time.Unix(int64(100-i), 0)}
	}
	var wakes int
	for _, tt := range []struct {
		limit, wantItems int
		wantNext         *relay.Cursor
	}{
		{limit: 2, wantItems: 2, wantNext: &relay.Cursor{CreatedAt: list[1].CreatedAt, ID: list[1].ID}},
		{limit: 3, wantItems: 3}, // exactly full: there is no next page
		{limit: 0, wantItems: 3},
	} {
		got, next, err := newService(&fakeStore{deliveries: list}, &wakes).Deliveries(t.Context(), relay.DeliveryFilter{Limit: tt.limit})
		if err != nil || len(got) != tt.wantItems {
			t.Fatalf("limit %d: %d items, err %v", tt.limit, len(got), err)
		}
		if (next == nil) != (tt.wantNext == nil) || (next != nil && *next != *tt.wantNext) {
			t.Errorf("limit %d: next = %v, want %v", tt.limit, next, tt.wantNext)
		}
	}
	for _, f := range []relay.DeliveryFilter{{Limit: relay.MaxPageSize + 1}, {Limit: -1}, {Status: "lost"}} {
		if _, _, err := newService(&fakeStore{}, &wakes).Deliveries(t.Context(), f); err == nil {
			t.Errorf("accepted filter %+v", f)
		}
	}
}

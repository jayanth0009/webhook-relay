package deliver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/jayanth0009/webhook-relay/internal/store"
)

func newStore(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func queue(t *testing.T, s *store.Store, id string) store.Event {
	t.Helper()
	if _, err := s.Add(store.Event{ID: id, Source: "stripe", Body: `{"id":"` + id + `"}`, ReceivedAt: time.Now().UTC()}); err != nil {
		t.Fatalf("add: %v", err)
	}
	event, _ := s.Get(id)
	return event
}

func TestAttemptDeliversTheOriginalBody(t *testing.T) {
	var gotBody, gotID, gotSource string
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := make([]byte, r.ContentLength)
		r.Body.Read(body)
		gotBody, gotID, gotSource = string(body), r.Header.Get("X-Event-ID"), r.Header.Get("X-Source")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer target.Close()

	s := newStore(t)
	event := queue(t, s, "evt_1")
	d := &Deliverer{Store: s, Client: target.Client(), Target: target.URL}

	after, err := d.Attempt(context.Background(), event)
	if err != nil {
		t.Fatalf("attempt: %v", err)
	}
	if after.State != store.Delivered {
		t.Fatalf("expected delivered, got %s", after.State)
	}
	if gotBody != event.Body || gotID != "evt_1" || gotSource != "stripe" {
		t.Fatalf("the target should see the original body and headers, got body=%q id=%q source=%q", gotBody, gotID, gotSource)
	}
}

func TestAttemptKeepsAFailedEventForRetry(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer target.Close()

	s := newStore(t)
	event := queue(t, s, "evt_1")
	d := &Deliverer{Store: s, Client: target.Client(), Target: target.URL}

	after, err := d.Attempt(context.Background(), event)
	if err != nil {
		t.Fatalf("attempt: %v", err)
	}
	if after.State != store.Retrying {
		t.Fatalf("expected retrying, got %s", after.State)
	}
	if after.LastError != "target answered 500" {
		t.Fatalf("unexpected last error %q", after.LastError)
	}
}

func TestAttemptRecordsAnUnreachableTarget(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := target.URL
	target.Close() // nothing is listening now

	s := newStore(t)
	event := queue(t, s, "evt_1")
	d := &Deliverer{Store: s, Client: &http.Client{Timeout: time.Second}, Target: url}

	after, err := d.Attempt(context.Background(), event)
	if err != nil {
		t.Fatalf("attempt: %v", err)
	}
	if after.State != store.Retrying || after.LastError == "" {
		t.Fatalf("expected a retrying event with an error, got %s %q", after.State, after.LastError)
	}
}

func TestRunDeliversWhatIsDue(t *testing.T) {
	delivered := make(chan string, 4)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		delivered <- r.Header.Get("X-Event-ID")
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	s := newStore(t)
	queue(t, s, "evt_1")
	queue(t, s, "evt_2")
	d := &Deliverer{Store: s, Client: target.Client(), Target: target.URL, Interval: 20 * time.Millisecond}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go d.Run(ctx)

	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case id := <-delivered:
			seen[id] = true
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for a delivery")
		}
	}
	if !seen["evt_1"] || !seen["evt_2"] {
		t.Fatalf("both events should be delivered, saw %v", seen)
	}
	// The handler runs before the attempt is recorded, so wait for the store.
	deadline := time.Now().Add(2 * time.Second)
	for {
		if counts := s.Counts(); counts[store.Delivered] == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected 2 delivered, got %d", s.Counts()[store.Delivered])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

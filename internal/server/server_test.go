package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jayanth0009/webhook-relay/internal/sign"
	"github.com/jayanth0009/webhook-relay/internal/store"
)

const secret = "test-secret"

type harness struct {
	handler http.Handler
	store   *store.Store
	now     time.Time
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	events, err := store.Open(t.TempDir(), 2)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { events.Close() })
	now := time.Unix(1700000000, 0)
	h := &harness{store: events, now: now}
	h.handler = (&Server{
		Store:     events,
		Secret:    secret,
		Tolerance: 5 * time.Minute,
		Target:    "http://target.invalid/hooks",
		Now:       func() time.Time { return h.now },
	}).Handler()
	return h
}

func (h *harness) post(t *testing.T, path, id string, body string, signed bool, ts time.Time) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("X-Event-ID", id)
	if signed {
		req.Header.Set("X-Timestamp", strconv.FormatInt(ts.Unix(), 10))
		req.Header.Set("X-Signature", sign.Compute(secret, ts.Unix(), []byte(body)))
	}
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	return rec
}

func TestAcceptsASignedWebhook(t *testing.T) {
	h := newHarness(t)
	rec := h.post(t, "/hooks/stripe", "evt_1", `{"amount":4200}`, true, h.now)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
	}
	event, ok := h.store.Get("evt_1")
	if !ok {
		t.Fatal("the event should be stored")
	}
	if event.Source != "stripe" || event.Body != `{"amount":4200}` || event.State != store.Queued {
		t.Fatalf("unexpected stored event %+v", event)
	}
}

func TestRejectsABadSignature(t *testing.T) {
	h := newHarness(t)
	req := httptest.NewRequest(http.MethodPost, "/hooks/stripe", strings.NewReader(`{"amount":4200}`))
	req.Header.Set("X-Event-ID", "evt_1")
	req.Header.Set("X-Timestamp", strconv.FormatInt(h.now.Unix(), 10))
	req.Header.Set("X-Signature", "sha256=deadbeef")
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rec.Code)
	}
	if _, ok := h.store.Get("evt_1"); ok {
		t.Fatal("a rejected webhook must not be stored")
	}
}

func TestRejectsAStaleTimestamp(t *testing.T) {
	h := newHarness(t)
	rec := h.post(t, "/hooks/stripe", "evt_1", `{}`, true, h.now.Add(-30*time.Minute))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for a replayed timestamp, got %d", rec.Code)
	}
}

func TestDuplicateEventIsNotQueuedTwice(t *testing.T) {
	h := newHarness(t)
	h.post(t, "/hooks/stripe", "evt_1", `{}`, true, h.now)
	rec := h.post(t, "/hooks/stripe", "evt_1", `{}`, true, h.now)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for a duplicate, got %d", rec.Code)
	}
	var body map[string]string
	json.Unmarshal(rec.Body.Bytes(), &body)
	if body["status"] != "duplicate" {
		t.Fatalf("expected status duplicate, got %q", body["status"])
	}
	if counts := h.store.Counts(); counts[store.Queued] != 1 {
		t.Fatalf("expected one queued event, got %d", counts[store.Queued])
	}
}

func TestMissingEventIDIsABadRequest(t *testing.T) {
	h := newHarness(t)
	body := `{}`
	req := httptest.NewRequest(http.MethodPost, "/hooks/stripe", strings.NewReader(body))
	req.Header.Set("X-Timestamp", strconv.FormatInt(h.now.Unix(), 10))
	req.Header.Set("X-Signature", sign.Compute(secret, h.now.Unix(), []byte(body)))
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
}

func TestStatusReportsCounts(t *testing.T) {
	h := newHarness(t)
	h.post(t, "/hooks/stripe", "evt_1", `{}`, true, h.now)
	req := httptest.NewRequest(http.MethodGet, "/status", nil)
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var payload struct {
		Counts  map[string]int `json:"counts"`
		Pending int            `json:"pending"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("status should be JSON: %v", err)
	}
	if payload.Counts["queued"] != 1 || payload.Pending != 1 {
		t.Fatalf("unexpected status payload %+v", payload)
	}
}

func TestDashboardShowsEventsAndDeadLetters(t *testing.T) {
	h := newHarness(t)
	h.post(t, "/hooks/stripe", "evt_dead", `{}`, true, h.now)
	for i := 0; i < 2; i++ {
		h.store.Record(store.Attempt{EventID: "evt_dead", At: h.now, StatusCode: 500, Error: "target answered 500"})
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)

	page := rec.Body.String()
	for _, want := range []string{"Webhook relay", "evt_dead", "dead", "Retry"} {
		if !strings.Contains(page, want) {
			t.Fatalf("dashboard should contain %q", want)
		}
	}
}

func TestRetryRequeuesAnEvent(t *testing.T) {
	h := newHarness(t)
	h.post(t, "/hooks/stripe", "evt_1", `{}`, true, h.now)
	for i := 0; i < 2; i++ {
		h.store.Record(store.Attempt{EventID: "evt_1", At: h.now, StatusCode: 500, Error: "target answered 500"})
	}
	req := httptest.NewRequest(http.MethodPost, "/retry/evt_1", nil)
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("expected a redirect, got %d", rec.Code)
	}
	event, _ := h.store.Get("evt_1")
	if event.State != store.Queued {
		t.Fatalf("expected the event to be queued again, got %s", event.State)
	}
}

func TestHealthz(t *testing.T) {
	h := newHarness(t)
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
}

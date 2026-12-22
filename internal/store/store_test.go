package store

import (
	"testing"
	"time"
)

func newStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(t.TempDir(), 3)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func event(id string, at time.Time) Event {
	return Event{ID: id, Source: "stripe", Body: `{"id":"` + id + `"}`, ReceivedAt: at}
}

func TestAddAndDuplicate(t *testing.T) {
	s := newStore(t)
	now := time.Now()
	added, err := s.Add(event("evt_1", now))
	if err != nil || !added {
		t.Fatalf("first add should succeed, got added=%v err=%v", added, err)
	}
	added, err = s.Add(event("evt_1", now))
	if err != nil {
		t.Fatalf("duplicate add should not error, got %v", err)
	}
	if added {
		t.Fatal("the same event id must not be queued twice")
	}
	if got := s.Counts()[Queued]; got != 1 {
		t.Fatalf("expected 1 queued event, got %d", got)
	}
}

func TestFailureSchedulesARetry(t *testing.T) {
	s := newStore(t)
	now := time.Now()
	s.Add(event("evt_1", now))
	got, err := s.Record(Attempt{EventID: "evt_1", At: now, StatusCode: 500})
	if err != nil {
		t.Fatalf("record: %v", err)
	}
	if got.State != Retrying {
		t.Fatalf("expected retrying, got %s", got.State)
	}
	if got.Attempts != 1 || got.Failures != 1 {
		t.Fatalf("expected 1 attempt and 1 failure, got %d and %d", got.Attempts, got.Failures)
	}
	want := now.Add(RetryDelay(1))
	if !got.NextAttempt.Equal(want) {
		t.Fatalf("expected next attempt at %s, got %s", want, got.NextAttempt)
	}
	if got.LastError != "target answered 500" {
		t.Fatalf("unexpected last error %q", got.LastError)
	}
}

func TestEventGoesDeadAfterMaxAttempts(t *testing.T) {
	s := newStore(t)
	now := time.Now()
	s.Add(event("evt_1", now))
	for i := 0; i < 3; i++ {
		if _, err := s.Record(Attempt{EventID: "evt_1", At: now.Add(time.Duration(i) * time.Second), StatusCode: 500}); err != nil {
			t.Fatalf("record: %v", err)
		}
	}
	got, _ := s.Get("evt_1")
	if got.State != Dead {
		t.Fatalf("expected dead after 3 failures, got %s", got.State)
	}
	if !got.NextAttempt.IsZero() {
		t.Fatal("a dead event should not be scheduled again")
	}
}

func TestSuccessMarksDelivered(t *testing.T) {
	s := newStore(t)
	now := time.Now()
	s.Add(event("evt_1", now))
	s.Record(Attempt{EventID: "evt_1", At: now, StatusCode: 500})
	got, _ := s.Record(Attempt{EventID: "evt_1", At: now.Add(time.Second), StatusCode: 204, OK: true})
	if got.State != Delivered {
		t.Fatalf("expected delivered, got %s", got.State)
	}
	if got.Attempts != 2 || got.Failures != 1 {
		t.Fatalf("expected 2 tries and 1 failure, got %d and %d", got.Attempts, got.Failures)
	}
}

func TestManualRetryRequeuesADeadEvent(t *testing.T) {
	s := newStore(t)
	now := time.Now()
	s.Add(event("evt_1", now))
	for i := 0; i < 3; i++ {
		s.Record(Attempt{EventID: "evt_1", At: now.Add(time.Duration(i) * time.Second), StatusCode: 500})
	}
	if ok, err := s.Retry("evt_1", now.Add(time.Minute)); err != nil || !ok {
		t.Fatalf("retry: ok=%v err=%v", ok, err)
	}
	got, _ := s.Get("evt_1")
	if got.State != Queued || got.Attempts != 0 {
		t.Fatalf("expected a queued event with no attempts, got %s with %d", got.State, got.Attempts)
	}
	due := s.Due(now.Add(2*time.Minute), 10)
	if len(due) != 1 {
		t.Fatalf("expected the retried event to be due, got %d", len(due))
	}
}

func TestDueRespectsTheSchedule(t *testing.T) {
	s := newStore(t)
	now := time.Now()
	s.Add(event("evt_1", now))
	s.Record(Attempt{EventID: "evt_1", At: now, StatusCode: 500})
	if due := s.Due(now.Add(500*time.Millisecond), 10); len(due) != 0 {
		t.Fatalf("nothing should be due before the backoff elapses, got %d", len(due))
	}
	if due := s.Due(now.Add(2*time.Second), 10); len(due) != 1 {
		t.Fatalf("the retry should be due after the backoff, got %d", len(due))
	}
}

func TestStateSurvivesAReopen(t *testing.T) {
	dir := t.TempDir()
	now := time.Now()
	first, err := Open(dir, 3)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	first.Add(event("evt_1", now))
	first.Record(Attempt{EventID: "evt_1", At: now, StatusCode: 500})
	first.Close()

	second, err := Open(dir, 3)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer second.Close()
	got, ok := second.Get("evt_1")
	if !ok {
		t.Fatal("the event should still be there after a restart")
	}
	if got.State != Retrying || got.Attempts != 1 {
		t.Fatalf("expected a retrying event with 1 attempt, got %s with %d", got.State, got.Attempts)
	}
}

func TestRetryDelayDoublesAndCaps(t *testing.T) {
	cases := map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 3: 4 * time.Second, 10: time.Minute}
	for attempt, want := range cases {
		if got := RetryDelay(attempt); got != want {
			t.Fatalf("attempt %d: expected %s, got %s", attempt, want, got)
		}
	}
}

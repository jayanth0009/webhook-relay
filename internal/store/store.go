// Package store keeps accepted webhooks and their delivery attempts on disk.
//
// Three append-only files, no database: events.jsonl (what arrived),
// attempts.jsonl (what happened when we tried to deliver it) and retries.jsonl
// (manual retries from the dashboard). Current state is derived on read, so a
// crash mid-write loses at most the last line and never rewrites history.
package store

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// State is what the relay knows about one webhook right now.
type State string

const (
	Queued    State = "queued"
	Delivered State = "delivered"
	Retrying  State = "retrying"
	Dead      State = "dead"
)

// Event is one accepted webhook, with the state derived from its attempts.
type Event struct {
	ID          string    `json:"id"`
	Source      string    `json:"source"`
	Body        string    `json:"body"`
	ReceivedAt  time.Time `json:"received_at"`
	State       State     `json:"state"`
	Attempts    int       `json:"attempts"` // every try since the last manual retry
	Failures    int       `json:"failures"` // the ones that did not work
	LastError   string    `json:"last_error,omitempty"`
	NextAttempt time.Time `json:"next_attempt,omitempty"`
	DeliveredAt time.Time `json:"delivered_at,omitempty"`
}

// Attempt is the outcome of one delivery try.
type Attempt struct {
	EventID    string    `json:"event_id"`
	At         time.Time `json:"at"`
	StatusCode int       `json:"status_code"`
	Error      string    `json:"error,omitempty"`
	OK         bool      `json:"ok"`
}

type retry struct {
	EventID string    `json:"event_id"`
	At      time.Time `json:"at"`
}

// Store is safe for concurrent use.
type Store struct {
	mu          sync.Mutex
	dir         string
	maxAttempts int

	events   map[string]*Event
	order    []string
	attempts map[string][]Attempt
	retries  map[string][]time.Time

	eventsFile   *os.File
	attemptsFile *os.File
	retriesFile  *os.File
}

// RetryDelay is how long to wait after the given failed attempt: one second
// doubling each time, capped at a minute.
func RetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	delay := time.Second
	for i := 1; i < attempt; i++ {
		delay *= 2
		if delay >= time.Minute {
			return time.Minute
		}
	}
	return delay
}

// Open replays the files in dir and returns a ready store.
func Open(dir string, maxAttempts int) (*Store, error) {
	if maxAttempts < 1 {
		return nil, errors.New("maxAttempts must be at least 1")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{
		dir:         dir,
		maxAttempts: maxAttempts,
		events:      map[string]*Event{},
		attempts:    map[string][]Attempt{},
		retries:     map[string][]time.Time{},
	}
	if err := s.replay(filepath.Join(dir, "events.jsonl"), func(line []byte) error {
		var e Event
		if err := json.Unmarshal(line, &e); err != nil {
			return nil // a torn last line is expected after a hard crash
		}
		if _, seen := s.events[e.ID]; !seen {
			s.order = append(s.order, e.ID)
		}
		s.events[e.ID] = &e
		return nil
	}); err != nil {
		return nil, err
	}
	if err := s.replay(filepath.Join(dir, "attempts.jsonl"), func(line []byte) error {
		var a Attempt
		if err := json.Unmarshal(line, &a); err != nil {
			return nil
		}
		s.attempts[a.EventID] = append(s.attempts[a.EventID], a)
		return nil
	}); err != nil {
		return nil, err
	}
	if err := s.replay(filepath.Join(dir, "retries.jsonl"), func(line []byte) error {
		var r retry
		if err := json.Unmarshal(line, &r); err != nil {
			return nil
		}
		s.retries[r.EventID] = append(s.retries[r.EventID], r.At)
		return nil
	}); err != nil {
		return nil, err
	}

	var err error
	if s.eventsFile, err = openAppend(filepath.Join(dir, "events.jsonl")); err != nil {
		return nil, err
	}
	if s.attemptsFile, err = openAppend(filepath.Join(dir, "attempts.jsonl")); err != nil {
		return nil, err
	}
	if s.retriesFile, err = openAppend(filepath.Join(dir, "retries.jsonl")); err != nil {
		return nil, err
	}
	return s, nil
}

func openAppend(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
}

func (s *Store) replay(path string, fn func([]byte) error) error {
	file, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		if len(scanner.Bytes()) == 0 {
			continue
		}
		if err := fn(scanner.Bytes()); err != nil {
			return err
		}
	}
	return scanner.Err()
}

func (s *Store) appendJSON(file *os.File, value any) error {
	line, err := json.Marshal(value)
	if err != nil {
		return err
	}
	if _, err := file.Write(append(line, '\n')); err != nil {
		return err
	}
	return file.Sync()
}

// Add records a new webhook. It reports false when the ID was already seen,
// which is how a redelivered webhook avoids being queued twice.
func (s *Store) Add(e Event) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, seen := s.events[e.ID]; seen {
		return false, nil
	}
	stored := e
	stored.State = Queued
	stored.Attempts = 0
	stored.NextAttempt = e.ReceivedAt
	if err := s.appendJSON(s.eventsFile, stored); err != nil {
		return false, err
	}
	s.events[e.ID] = &stored
	s.order = append(s.order, e.ID)
	return true, nil
}

// Record appends one delivery attempt and returns the event's new state.
func (s *Store) Record(a Attempt) (Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	event, ok := s.events[a.EventID]
	if !ok {
		return Event{}, fmt.Errorf("unknown event %q", a.EventID)
	}
	if err := s.appendJSON(s.attemptsFile, a); err != nil {
		return Event{}, err
	}
	s.attempts[a.EventID] = append(s.attempts[a.EventID], a)
	return s.derive(event), nil
}

// Retry clears the failure count for an event and queues it immediately.
func (s *Store) Retry(id string, at time.Time) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.events[id]; !ok {
		return false, nil
	}
	if err := s.appendJSON(s.retriesFile, retry{EventID: id, At: at}); err != nil {
		return false, err
	}
	s.retries[id] = append(s.retries[id], at)
	return true, nil
}

// derive folds the attempts since the last manual retry into a state.
func (s *Store) derive(e *Event) Event {
	out := *e
	since := lastRetry(s.retries[e.ID])
	var attempts, failures int
	out.State = Queued
	out.Attempts = 0
	out.Failures = 0
	out.LastError = ""
	out.NextAttempt = out.ReceivedAt
	out.DeliveredAt = time.Time{}

	for _, a := range s.attempts[e.ID] {
		// Attempts at or before the last manual retry belong to the old run.
		if !a.At.After(since) {
			continue
		}
		attempts++
		out.Attempts = attempts
		if a.OK {
			out.State = Delivered
			out.DeliveredAt = a.At
			out.LastError = ""
			out.NextAttempt = time.Time{}
			return out
		}
		failures++
		out.Failures = failures
		out.LastError = a.Error
		if a.Error == "" {
			out.LastError = fmt.Sprintf("target answered %d", a.StatusCode)
		}
		if failures >= s.maxAttempts {
			out.State = Dead
			out.NextAttempt = time.Time{}
		} else {
			out.State = Retrying
			out.NextAttempt = a.At.Add(RetryDelay(failures))
		}
	}
	return out
}

func lastRetry(times []time.Time) time.Time {
	if len(times) == 0 {
		return time.Time{}
	}
	return times[len(times)-1]
}

// Due returns events that are waiting and whose retry time has arrived.
func (s *Store) Due(now time.Time, limit int) []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	var due []Event
	for _, id := range s.order {
		event := s.derive(s.events[id])
		if event.State != Queued && event.State != Retrying {
			continue
		}
		if event.NextAttempt.After(now) {
			continue
		}
		due = append(due, event)
	}
	sort.Slice(due, func(i, j int) bool { return due[i].NextAttempt.Before(due[j].NextAttempt) })
	if limit > 0 && len(due) > limit {
		due = due[:limit]
	}
	return due
}

// Get returns one event in its current state.
func (s *Store) Get(id string) (Event, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	event, ok := s.events[id]
	if !ok {
		return Event{}, false
	}
	return s.derive(event), true
}

// Recent returns the newest events first.
func (s *Store) Recent(limit int) []Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Event, 0, len(s.order))
	for i := len(s.order) - 1; i >= 0; i-- {
		out = append(out, s.derive(s.events[s.order[i]]))
		if limit > 0 && len(out) == limit {
			break
		}
	}
	return out
}

// Counts returns how many events sit in each state.
func (s *Store) Counts() map[State]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	counts := map[State]int{Queued: 0, Delivered: 0, Retrying: 0, Dead: 0}
	for _, id := range s.order {
		counts[s.derive(s.events[id]).State]++
	}
	return counts
}

// Close releases the open files.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var firstErr error
	for _, file := range []*os.File{s.eventsFile, s.attemptsFile, s.retriesFile} {
		if file == nil {
			continue
		}
		if err := file.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

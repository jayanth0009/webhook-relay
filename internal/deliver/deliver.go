// Package deliver posts stored webhooks to the target and records what happened.
package deliver

import (
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/jayanth0009/webhook-relay/internal/store"
)

// Store is the part of the event store the deliverer needs.
type Store interface {
	Due(now time.Time, limit int) []store.Event
	Record(a store.Attempt) (store.Event, error)
}

// Deliverer delivers due events one at a time.
type Deliverer struct {
	Store    Store
	Client   *http.Client
	Target   string
	Interval time.Duration
	Batch    int
	Log      *log.Logger
}

// Attempt makes one delivery try and records the result.
func (d *Deliverer) Attempt(ctx context.Context, e store.Event) (store.Event, error) {
	attempt := store.Attempt{EventID: e.ID, At: time.Now().UTC()}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.Target, strings.NewReader(e.Body))
	if err != nil {
		attempt.Error = err.Error()
		return d.Store.Record(attempt)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Event-ID", e.ID)
	req.Header.Set("X-Source", e.Source)

	resp, err := d.Client.Do(req)
	if err != nil {
		attempt.Error = err.Error()
		return d.Store.Record(attempt)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 8*1024))

	attempt.StatusCode = resp.StatusCode
	attempt.OK = resp.StatusCode >= 200 && resp.StatusCode < 300
	if !attempt.OK {
		attempt.Error = fmt.Sprintf("target answered %d", resp.StatusCode)
	}
	return d.Store.Record(attempt)
}

// Run delivers whatever is due until the context is cancelled.
func (d *Deliverer) Run(ctx context.Context) {
	interval := d.Interval
	if interval <= 0 {
		interval = time.Second
	}
	batch := d.Batch
	if batch <= 0 {
		batch = 10
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		for _, event := range d.Store.Due(time.Now().UTC(), batch) {
			after, err := d.Attempt(ctx, event)
			if err != nil && d.Log != nil {
				d.Log.Printf("delivery of %s failed to record: %v", event.ID, err)
				continue
			}
			if d.Log != nil {
				d.Log.Printf("event=%s source=%s state=%s attempts=%d", after.ID, after.Source, after.State, after.Attempts)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

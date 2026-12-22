// Package server exposes the webhook endpoint, the status API and a dashboard.
package server

import (
	"encoding/json"
	"html/template"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/jayanth0009/webhook-relay/internal/sign"
	"github.com/jayanth0009/webhook-relay/internal/store"
)

const maxBodyBytes = 1 << 20 // 1 MiB is plenty for a webhook payload

// Server wires the store and the signature check into HTTP handlers.
type Server struct {
	Store     *store.Store
	Secret    string
	Tolerance time.Duration
	Target    string
	Log       *log.Logger
	Now       func() time.Time
}

// Handler returns the full route table.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /hooks/{source}", s.handleHook)
	mux.HandleFunc("GET /status", s.handleStatus)
	mux.HandleFunc("GET /events", s.handleEvents)
	mux.HandleFunc("POST /retry/{id}", s.handleRetry)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /", s.handleDashboard)
	return mux
}

func (s *Server) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func (s *Server) handleHook(w http.ResponseWriter, r *http.Request) {
	source := r.PathValue("source")
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "could not read the body"})
		return
	}

	if err := sign.Verify(s.Secret,
		r.Header.Get("X-Signature"),
		r.Header.Get("X-Timestamp"),
		body, s.Tolerance, s.now()); err != nil {
		s.logf("rejected source=%s reason=%v", source, err)
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
		return
	}

	id := strings.TrimSpace(r.Header.Get("X-Event-ID"))
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "X-Event-ID header is required"})
		return
	}

	added, err := s.Store.Add(store.Event{
		ID:         id,
		Source:     source,
		Body:       string(body),
		ReceivedAt: s.now().UTC(),
	})
	if err != nil {
		s.logf("could not store event=%s: %v", id, err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not store the event"})
		return
	}
	if !added {
		s.logf("duplicate event=%s source=%s", id, source)
		writeJSON(w, http.StatusOK, map[string]string{"status": "duplicate", "id": id})
		return
	}

	s.logf("accepted event=%s source=%s bytes=%d", id, source, len(body))
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "queued", "id": id})
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	counts := s.Store.Counts()
	writeJSON(w, http.StatusOK, map[string]any{
		"counts":      counts,
		"target":      s.Target,
		"pending":     counts[store.Queued] + counts[store.Retrying],
		"recent":      s.Store.Recent(10),
		"server_time": s.now().UTC(),
	})
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"events": s.Store.Recent(100)})
}

func (s *Server) handleRetry(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	ok, err := s.Store.Retry(id, s.now().UTC())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "could not queue the retry"})
		return
	}
	if !ok {
		http.NotFound(w, r)
		return
	}
	s.logf("manual retry event=%s", id)
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (s *Server) logf(format string, args ...any) {
	if s.Log != nil {
		s.Log.Printf(format, args...)
	}
}

type dashboardData struct {
	Counts      map[string]int
	Pending     int
	Events      []store.Event
	Target      string
	Secret      string
	RefreshSecs int
	GeneratedAt time.Time
}

func (s *Server) handleDashboard(w http.ResponseWriter, r *http.Request) {
	counts := s.Store.Counts()
	byName := map[string]int{
		"queued":    counts[store.Queued],
		"retrying":  counts[store.Retrying],
		"delivered": counts[store.Delivered],
		"dead":      counts[store.Dead],
	}
	data := dashboardData{
		Counts:      byName,
		Pending:     counts[store.Queued] + counts[store.Retrying],
		Events:      s.Store.Recent(25),
		Target:      s.Target,
		Secret:      s.Secret,
		RefreshSecs: 3,
		GeneratedAt: s.now(),
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := dashboardTemplate.Execute(w, data); err != nil {
		s.logf("dashboard render failed: %v", err)
	}
}

var dashboardTemplate = template.Must(template.New("dashboard").Funcs(template.FuncMap{
	"when": func(t time.Time) string {
		if t.IsZero() {
			return "-"
		}
		return t.Format("15:04:05")
	},
	"masked": func(secret string) string {
		if len(secret) <= 4 {
			return "****"
		}
		return strings.Repeat("*", len(secret)-4) + secret[len(secret)-4:]
	},
}).Parse(`<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<title>Webhook relay</title>
<meta http-equiv="refresh" content="{{.RefreshSecs}}">
<style>
:root { --ink:#101828; --muted:#667085; --line:#e4e7ec; --good:#067647; --warn:#b54708; --bad:#b42318; --blue:#175cd3; }
* { box-sizing:border-box; }
body { margin:0; padding:36px 40px 48px; max-width:1100px; color:var(--ink); background:#fff;
       font:15px/1.55 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif; }
h1 { font-size:24px; margin:0 0 4px; letter-spacing:-0.01em; }
.sub { color:var(--muted); font-size:13px; margin-bottom:24px; }
.sub code { background:#f2f4f7; padding:1px 5px; border-radius:4px; }
.cards { display:flex; gap:12px; flex-wrap:wrap; margin-bottom:26px; }
.card { border:1px solid var(--line); border-radius:10px; padding:12px 16px; min-width:150px; }
.card .label { font-size:11px; color:var(--muted); text-transform:uppercase; letter-spacing:.05em; }
.card .value { font-size:26px; font-weight:650; }
.queued .value { color:var(--blue); } .retrying .value { color:var(--warn); }
.delivered .value { color:var(--good); } .dead .value { color:var(--bad); }
table { border-collapse:collapse; width:100%; font-size:13.5px; }
th,td { text-align:left; padding:7px 9px; border-bottom:1px solid var(--line); vertical-align:top; }
th { font-size:11px; color:var(--muted); text-transform:uppercase; letter-spacing:.05em; }
td.num { text-align:right; font-variant-numeric:tabular-nums; }
.mono { font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace; font-size:12px; }
.state { display:inline-block; padding:1px 8px; border-radius:10px; font-size:11px; text-transform:uppercase; letter-spacing:.04em; }
.state.delivered { background:#ecfdf3; color:var(--good); }
.state.queued { background:#eff8ff; color:var(--blue); }
.state.retrying { background:#fffaeb; color:var(--warn); }
.state.dead { background:#fef3f2; color:var(--bad); }
.err { color:var(--bad); font-size:12px; }
button { font:inherit; font-size:12px; padding:2px 9px; border:1px solid var(--line); background:#fff; border-radius:6px; cursor:pointer; }
button:hover { background:#f9fafb; }
.empty { color:var(--muted); font-style:italic; }
footer { margin-top:28px; color:var(--muted); font-size:12px; }
</style></head><body>
<h1>Webhook relay</h1>
<div class="sub">{{.Pending}} pending &middot; forwarding to <code>{{.Target}}</code> &middot; signing secret <code>{{masked .Secret}}</code> &middot; updated {{.GeneratedAt.Format "15:04:05"}} &middot; refreshes every {{.RefreshSecs}}s</div>

<div class="cards">
  <div class="card queued"><div class="label">Queued</div><div class="value">{{index .Counts "queued"}}</div></div>
  <div class="card retrying"><div class="label">Retrying</div><div class="value">{{index .Counts "retrying"}}</div></div>
  <div class="card delivered"><div class="label">Delivered</div><div class="value">{{index .Counts "delivered"}}</div></div>
  <div class="card dead"><div class="label">Dead</div><div class="value">{{index .Counts "dead"}}</div></div>
</div>

<table>
<thead><tr><th>received</th><th>source</th><th>event</th><th>state</th><th class="num">tries</th><th>last result</th><th></th></tr></thead>
<tbody>
{{range .Events}}
  <tr>
    <td class="mono">{{when .ReceivedAt}}</td>
    <td>{{.Source}}</td>
    <td class="mono">{{.ID}}</td>
    <td><span class="state {{.State}}">{{.State}}</span></td>
    <td class="num">{{.Attempts}}</td>
    <td>{{if .LastError}}<span class="err">{{.LastError}}</span>{{else if .DeliveredAt}}delivered {{when .DeliveredAt}}{{else}}waiting{{end}}</td>
    <td>{{if eq .State "dead"}}<form method="post" action="/retry/{{.ID}}" style="margin:0"><button type="submit">Retry</button></form>{{end}}</td>
  </tr>
{{else}}
  <tr><td colspan="7" class="empty">No webhooks yet. POST one to /hooks/&lt;source&gt;.</td></tr>
{{end}}
</tbody></table>
<footer>State is derived from the append-only logs in the data directory, so a restart keeps every event and its attempts.</footer>
</body></html>`))

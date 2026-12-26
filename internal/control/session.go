package control

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"sync"
	"time"
)

const sessionCookie = "aether_session"

type gateway struct {
	c       *Controller
	mu      sync.Mutex
	invite  string
	expires time.Time
	id      string
	lease   time.Time
	restore func()
	timer   *time.Timer
	closed  chan struct{}
}

// Browser creates a single-session handler for a separate HTTPS listener.
// The caller hands the invitation to the operator out of band.
func (c *Controller) Browser(restore func()) (http.Handler, string) {
	token := rand.Text()
	g := &gateway{c: c, invite: token, expires: c.now().Add(5 * time.Minute), restore: restore, closed: make(chan struct{})}
	mux := http.NewServeMux()
	c.runs(mux)
	c.experiments(mux)
	mux.HandleFunc("POST /api/v1/session/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		if c.lab != nil {
			go c.lab.Renew(context.Background()) // it can be busy for a while
		}
		w.WriteHeader(204)
	})
	mux.HandleFunc("DELETE /api/v1/session", func(w http.ResponseWriter, r *http.Request) {
		g.finish(false)
		http.SetCookie(w, cookie("", -1))
		w.WriteHeader(204)
	})
	mux.HandleFunc("GET /api/v1/cluster", func(w http.ResponseWriter, r *http.Request) { reply(w, 200, c.Snapshot()) })
	mux.HandleFunc("GET /api/v1/events", g.events)
	mux.Handle("/demo/", c.pool)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("X-Request-ID", rand.Text())
		if r.Method != "GET" && r.Method != "HEAD" && r.Header.Get("Origin") != "https://"+r.Host {
			reply(w, 403, problem{"FORBIDDEN", "Expected same origin", false})
			return
		}
		if r.Method == "POST" && r.URL.Path == "/api/v1/session" {
			g.login(w, r)
			return
		}
		if !g.authorized(r, r.Method == "POST" && r.URL.Path == "/api/v1/session/heartbeat") {
			reply(w, 401, problem{"UNAUTHENTICATED", "Active session required", false})
			return
		}
		mux.ServeHTTP(w, r)
	}), token
}

func cookie(value string, age int) *http.Cookie {
	return &http.Cookie{Name: sessionCookie, Value: value, Path: "/", Secure: true, HttpOnly: true, SameSite: http.SameSiteStrictMode, MaxAge: age}
}

func (g *gateway) login(w http.ResponseWriter, r *http.Request) {
	var input struct {
		Token string `json:"token"`
	}
	if decode(http.MaxBytesReader(w, r.Body, 4096), &input) != nil || input.Token == "" {
		reply(w, 400, problem{"INVALID_INVITATION", "Supply an invitation", false})
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.c.now()
	if g.id != "" && now.Before(g.lease) && input.Token != g.invite {
		reply(w, 409, problem{"SESSION_ACTIVE", "A session is already active", false})
		return
	}
	if g.id != "" || input.Token != g.invite || !now.Before(g.expires) {
		reply(w, 401, problem{"INVALID_INVITATION", "Invitation expired or used", false})
		return
	}
	g.id = rand.Text()
	g.lease = now.Add(15 * time.Second)
	g.expires = now
	if g.restore != nil {
		g.timer = time.AfterFunc(15*time.Second, func() { g.finish(true) })
	}
	http.SetCookie(w, cookie(g.id, 0))
	w.WriteHeader(204)
}

func (g *gateway) authorized(r *http.Request, renew bool) bool {
	ck, err := r.Cookie(sessionCookie)
	if err != nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.c.now()
	if g.id == "" || ck.Value != g.id || !now.Before(g.lease) {
		return false
	}
	if renew {
		g.lease = now.Add(15 * time.Second)
	}
	return true
}

func (g *gateway) finish(expiry bool) {
	g.mu.Lock()
	if expiry && g.c.now().Before(g.lease) {
		g.timer.Reset(g.lease.Sub(g.c.now()))
		g.mu.Unlock()
		return
	}
	active := g.id != ""
	if active {
		close(g.closed)
		if g.timer != nil {
			g.timer.Stop()
		}
	}
	g.id = ""
	g.mu.Unlock()
	if active && g.restore != nil {
		g.restore()
	}
}

func (c *Controller) replay(stream string, after uint64) ([]Event, <-chan struct{}, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := &c.dashboard
	if stream != d.id || after > d.cursor || d.cursor-after > uint64(len(d.history)) {
		return []Event{{Seq: d.cursor, At: c.now().UTC(), Type: "reset"}}, nil, true
	}
	n := int(d.cursor - after)
	return append([]Event(nil), d.history[len(d.history)-n:]...), d.changed, false
}

func (g *gateway) events(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	stream := q.Get("streamId")
	pos := r.Header.Get("Last-Event-ID")
	if pos == "" {
		pos = q.Get("after")
	}
	after, err := strconv.ParseUint(pos, 10, 64)
	if err != nil {
		stream = ""
	}
	w.Header().Set("Content-Type", "text/event-stream")
	rc := http.NewResponseController(w)
	for g.authorized(r, false) {
		events, changed, reset := g.c.replay(stream, after)
		_ = rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
		for _, e := range events {
			data, err := json.Marshal(e)
			if err != nil {
				return
			}
			if _, err = fmt.Fprintf(w, "id: %d\ndata: %s\n\n", e.Seq, data); err != nil {
				return
			}
			after = e.Seq
		}
		if rc.Flush() != nil || reset {
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-g.closed:
			return
		case <-changed:
		}
	}
}

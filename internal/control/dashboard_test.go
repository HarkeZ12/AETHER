package control

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func browserRequest(t *testing.T, h http.Handler, method, path, token string, ck *http.Cookie, status int) *http.Response {
	t.Helper()
	req := httptest.NewRequest(method, "https://localhost"+path, strings.NewReader(fmt.Sprintf(`{"token":%q}`, token)))
	req.Header.Set("Origin", "https://localhost")
	if ck != nil {
		req.AddCookie(ck)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != status {
		t.Fatalf("%s got %d want %d: %s", path, rec.Code, status, rec.Body)
	}
	resp := rec.Result()
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

const loginPath = "/api/v1/session"
const clusterPath = "/api/v1/cluster"

func TestBrowserSession(t *testing.T) {
	c, _ := setup(t)
	now := time.Now()
	c.now = func() time.Time { return now }
	restored := 0
	h, token := c.Browser(func() { restored++ })
	browserRequest(t, h, "GET", clusterPath, "", nil, 401)
	browserRequest(t, h, "POST", loginPath, "bad", nil, 401)
	req := httptest.NewRequest("POST", "https://localhost"+loginPath, nil)
	req.Header.Set("Origin", "https://other")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 403 {
		t.Fatal(rec.Code)
	}
	ck := browserRequest(t, h, "POST", loginPath, token, nil, 204).Cookies()[0]
	if !ck.HttpOnly || !ck.Secure || ck.Path != "/" || ck.SameSite != http.SameSiteStrictMode {
		t.Fatal("invalid session cookie")
	}
	browserRequest(t, h, "POST", loginPath, token, nil, 401)
	browserRequest(t, h, "POST", loginPath, "another", nil, 409)
	now = now.Add(14 * time.Second)
	browserRequest(t, h, "POST", loginPath+"/heartbeat", "", ck, 204)
	now = now.Add(14 * time.Second)
	browserRequest(t, h, "GET", clusterPath, "", ck, 200)
	browserRequest(t, h, "DELETE", loginPath, "", ck, 204)
	if restored != 1 {
		t.Fatal("restore was not requested")
	}
	browserRequest(t, h, "GET", clusterPath, "", ck, 401)
	browserRequest(t, h, "POST", loginPath, token, nil, 401)
}

func TestExpiry(t *testing.T) {
	c, _ := setup(t)
	now := time.Now()
	c.now = func() time.Time { return now }
	h, token := c.Browser(nil)
	now = now.Add(5 * time.Minute)
	browserRequest(t, h, "POST", loginPath, token, nil, 401)
	h, token = c.Browser(nil)
	ck := browserRequest(t, h, "POST", loginPath, token, nil, 204).Cookies()[0]
	now = now.Add(15 * time.Second)
	browserRequest(t, h, "POST", loginPath+"/heartbeat", "", ck, 401)
	browserRequest(t, h, "GET", clusterPath, "", ck, 401)
}

func TestDashboardFixture(t *testing.T) {
	c, s := setup(t)
	var raw json.RawMessage
	fixture(t, "dashboard", &raw)
	var expected Snapshot
	if err := json.Unmarshal(raw, &expected); err != nil {
		t.Fatal(err)
	}
	c.now = func() time.Time { return expected.At }
	d := &c.dashboard
	d.id, d.cursor, d.runID = expected.StreamID, expected.Cursor, expected.RunID
	d.leader, d.term, d.quorum = expected.Leader, expected.Term, expected.Quorum
	for i, w := range expected.Workers {
		r := *s.Exchanges[1].Request
		r.Replicas = w.Replicas
		id := fmt.Sprintf("w%d", i+1)
		call(t, c, "/internal/v1/workers/"+id+"/report", id+".worker.aether", r, 200)
	}
	// Inject the two successful probes at the snapshot boundary.
	got := c.snapshotLocked(expected.At, map[string]bool{"p1": true, "p2": true})
	equalJSON(t, raw, got)
	expired := c.snapshotLocked(expected.At.Add(6*time.Second), nil)
	if expired.Workers[0].Health != "stale" || expired.Services[0].Running != 0 || expired.Services[0].Ready != 0 {
		t.Fatal(expired)
	}
}

func TestStreamFixture(t *testing.T) {
	c, _ := setup(t)
	var f struct {
		StreamID string
		After    uint64
		Events   []json.RawMessage
	}
	fixture(t, "stream", &f)
	d := &c.dashboard
	d.id, d.cursor = f.StreamID, f.After
	for _, raw := range f.Events {
		var e Event
		if json.Unmarshal(raw, &e) != nil {
			t.Fatal("invalid event fixture")
		}
		d.runID, d.experimentID = e.RunID, e.ExperimentID
		d.emit(e.At, e.Type, e.Target, e.Payload)
	}
	h, token := c.Browser(nil)
	ck := browserRequest(t, h, "POST", loginPath, token, nil, 204).Cookies()[0]
	srv := httptest.NewTLSServer(h)
	defer srv.Close()
	client := srv.Client()
	client.Timeout = 3 * time.Second
	for _, resume := range []bool{false, true} {
		req, _ := http.NewRequest("GET", srv.URL+"/api/v1/events?streamId=s1&after=40", nil)
		req.AddCookie(ck)
		first := 0
		if resume {
			req.Header.Set("Last-Event-ID", "41")
			first = 1
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.Header.Get("Content-Type") != "text/event-stream" {
			resp.Body.Close()
			t.Fatal(resp.Status)
		}
		reader := bufio.NewReader(resp.Body)
		for i := first; i < len(f.Events); i++ {
			id, _ := reader.ReadString('\n')
			data, _ := reader.ReadBytes('\n')
			blank, _ := reader.ReadString('\n')
			if id != fmt.Sprintf("id: %d\n", 41+i) || blank != "\n" {
				resp.Body.Close()
				t.Fatal(id)
			}
			equalJSON(t, bytes.TrimPrefix(data, []byte("data: ")), f.Events[i])
		}
		resp.Body.Close()
	}
	c.mu.Lock()
	for range historyLimit {
		d.emit(time.Now(), "heartbeat", nil, nil)
	}
	c.mu.Unlock()
	for _, query := range []string{"streamId=s1&after=40", "streamId=old&after=42", "streamId=s1&after=9999", "after=bad"} {
		resp := browserRequest(t, h, "GET", "/api/v1/events?"+query, "", ck, 200)
		b, _ := io.ReadAll(resp.Body)
		if !bytes.Contains(b, []byte(`"type":"reset"`)) {
			t.Fatal(string(b))
		}
	}
}

func TestObservedChanges(t *testing.T) {
	c, s := setup(t)
	now := time.Now()
	c.now = func() time.Time { return now }
	c.observe()
	before := c.Snapshot()
	call(t, c, s.Path, workerIdentity, s.Exchanges[1].Request, 200)
	c.observe()
	c.observe()
	now = now.Add(6 * time.Second)
	c.observe()
	events, _, reset := c.replay(before.StreamID, before.Cursor)
	if reset || len(events) != 2 || events[0].Type != "worker.ready" || events[1].Type != "worker.stale" {
		t.Fatal(events)
	}
}

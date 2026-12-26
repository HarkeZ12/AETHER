package proxy

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"
)

func lab(t *testing.T, handlers ...http.HandlerFunc) (*Pool, []Target, []*httptest.Server) {
	t.Helper()
	p := New(map[string]netip.Addr{"w1": netip.MustParseAddr("127.0.0.1")})
	var targets []Target
	var servers []*httptest.Server
	for i, h := range handlers {
		s := httptest.NewServer(h)
		t.Cleanup(s.Close)
		servers = append(servers, s)
		targets = append(targets, Target{WorkerID: "w1", ReplicaID: []string{"p1", "p2"}[i], InstanceID: "first", Port: uint16(22000 + i), ReadinessPath: "/readyz", Ready: true, FreshUntil: time.Now().Add(time.Minute)})
	}
	dial := p.transport.DialContext
	p.transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		i := netip.MustParseAddrPort(addr).Port() - 22000
		return dial(ctx, network, servers[i].Listener.Addr().String())
	}
	if err := p.Replace(targets); err != nil {
		t.Fatal(err)
	}
	return p, targets, servers
}

func send(t *testing.T, p *Pool, method string, status int, id string) *http.Response {
	t.Helper()
	req := httptest.NewRequest(method, "https://lab/demo/api/tickets?q=1", nil)
	req.Header.Set("Cookie", "tickets_auth=test; aether_session=hidden")
	req.Header.Set("X-Forwarded-Host", "untrusted")
	req.Header.Set("X-Forwarded-Other", "untrusted")
	req.Header.Set("Idempotency-Key", "op-1")
	w := httptest.NewRecorder()
	p.ServeHTTP(w, req)
	res := w.Result()
	t.Cleanup(func() { res.Body.Close() })
	if res.StatusCode != status || res.Header.Get("X-Replica-ID") != id || res.Header.Get("X-Request-ID") == "" {
		t.Fatalf("expected %d %q, got %d %v %s", status, id, res.StatusCode, res.Header, w.Body)
	}
	return res
}

func TestFailureAndRecovery(t *testing.T) {
	var unhealthy atomic.Bool
	var writes atomic.Int32
	app := func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" && unhealthy.Load() {
			w.WriteHeader(503)
		}
		if r.Method == "POST" {
			writes.Add(1)
		}
	}
	p, _, servers := lab(t, app, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			writes.Add(1)
		}
	})
	var body struct{ Code string }
	res := send(t, p, "GET", 503, "")
	if json.NewDecoder(res.Body).Decode(&body) != nil || body.Code != "NO_READY_REPLICA" {
		t.Fatal(body)
	}
	p.Probe(t.Context())
	send(t, p, "GET", 200, "p1")
	send(t, p, "GET", 200, "p2")
	servers[0].Close()
	send(t, p, "POST", 502, "p1")
	if writes.Load() != 0 {
		t.Fatal("write was replayed")
	}
	for range 3 {
		send(t, p, "GET", 200, "p2")
	}
	unhealthy.Store(true)
	replacement := httptest.NewServer(http.HandlerFunc(app))
	defer replacement.Close()
	servers[0] = replacement
	p.Probe(t.Context())
	for range 2 {
		send(t, p, "GET", 200, "p2")
	}
	unhealthy.Store(false)
	for range 2 {
		send(t, p, "GET", 200, "p2")
	}
	p.Probe(t.Context())
	send(t, p, "GET", 200, "p1")
}

func TestHeadersAndHTTPError(t *testing.T) {
	p, _, _ := lab(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/readyz" {
			return
		}
		if r.RequestURI != "/api/tickets?q=1" || r.Header.Get("Cookie") != "tickets_auth=test" || r.Header.Get("X-Forwarded-Host") != "" || r.Header.Get("X-Forwarded-Other") != "" || r.Header.Get("X-Forwarded-Prefix") != "/demo" || r.Header.Get("X-Request-ID") == "" {
			t.Errorf("unexpected upstream request %s %v", r.RequestURI, r.Header)
		}
		w.Header().Add("Set-Cookie", "aether_session=bad")
		w.Header().Add("Set-Cookie", "tickets_auth=; Max-Age=0")
		w.Header().Set("X-Replica-ID", "bogus")
		w.WriteHeader(500)
	})
	p.Probe(t.Context())
	for range 2 {
		c := send(t, p, "GET", 500, "p1").Cookies()
		if len(c) != 1 || c[0].Name != "tickets_auth" || c[0].Path != "/demo/" || c[0].MaxAge >= 0 || !c[0].Secure || !c[0].HttpOnly || c[0].SameSite != http.SameSiteStrictMode {
			t.Fatal(c)
		}
	}
}

func TestAgentAndInventory(t *testing.T) {
	p, targets, _ := lab(t, func(http.ResponseWriter, *http.Request) {})
	p.Probe(t.Context())
	for _, change := range []func(*Target){
		func(x *Target) { x.WorkerID = "unknown" }, func(x *Target) { x.Port = 21999 }, func(x *Target) { x.Port = 22100 },
	} {
		x := targets[0]
		change(&x)
		if p.Replace([]Target{x}) == nil {
			t.Fatal("accepted invalid target")
		}
		send(t, p, "GET", 200, "p1")
	}
	for _, change := range []func(*Target){
		func(x *Target) { x.Ready = false }, func(x *Target) { x.InstanceID = "second" }, func(x *Target) { x.FreshUntil = time.Now().Add(-time.Second) },
	} {
		x := targets[0]
		change(&x)
		if err := p.Replace([]Target{x}); err != nil {
			t.Fatal(err)
		}
		send(t, p, "GET", 503, "")
		if err := p.Replace(targets); err != nil {
			t.Fatal(err)
		}
		p.Probe(t.Context())
		send(t, p, "GET", 200, "p1")
	}
}

func TestLateProbeCannotUndoWithdrawal(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	p, targets, _ := lab(t, func(http.ResponseWriter, *http.Request) { close(entered); <-release })
	done := make(chan struct{})
	go func() { p.Probe(t.Context()); close(done) }()
	<-entered
	p.withdraw(p.routes[0])
	err := p.Replace(targets)
	close(release)
	<-done
	if err != nil {
		t.Fatal(err)
	}
	send(t, p, "GET", 503, "")
}

func TestRunCancellation(t *testing.T) {
	entered := make(chan struct{})
	p, _, _ := lab(t, func(w http.ResponseWriter, r *http.Request) { close(entered); <-r.Context().Done() })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() { p.Run(ctx); close(done) }()
	<-entered
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("probe did not stop")
	}
}

func TestDisconnectAfterWrite(t *testing.T) {
	var writes atomic.Int32
	p, _, _ := lab(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" {
			return
		}
		writes.Add(1)
		conn, _, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		conn.Close()
	})
	p.Probe(t.Context())
	send(t, p, "POST", 502, "p1")
	send(t, p, "GET", 503, "")
	if writes.Load() != 1 {
		t.Fatalf("received %d writes", writes.Load())
	}
	p.Probe(t.Context())
	send(t, p, "GET", 200, "p1")
}

func TestHeartbeatRefreshIsAtomicAndRequiresContinuousHealth(t *testing.T) {
	app := func(http.ResponseWriter, *http.Request) {}
	p, targets, _ := lab(t, app, app)
	p.Probe(t.Context())
	old := p.routes[0]
	until := old.target.FreshUntil
	targets[0].FreshUntil = until.Add(time.Minute)
	targets[1].Port = 1
	if err := p.Replace(targets); err == nil || !old.target.FreshUntil.Equal(until) {
		t.Fatal("invalid batch partially renewed the first route")
	}
	targets[1].Port = 22001
	if err := p.Replace(targets); err != nil || p.routes[0] != old || !old.healthy || !old.target.FreshUntil.Equal(targets[0].FreshUntil) {
		t.Fatal("heartbeat discarded a valid probe or failed to renew")
	}
	old.target.FreshUntil = time.Now().Add(-time.Second)
	if err := p.Replace(targets); err != nil {
		t.Fatal(err)
	}
	if ready := p.ReadyIDs(); ready["p1"] || !ready["p2"] {
		t.Fatal("expired health reused", ready)
	}
	p.Probe(t.Context())
	if !p.ReadyIDs()["p1"] {
		t.Fatal("fresh probe did not readmit route")
	}
}

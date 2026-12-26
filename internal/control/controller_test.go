package control

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

type exchange struct {
	Request        *Report
	Response       json.RawMessage
	Expected       string
	DelayedFromSeq uint64
}
type scenario struct {
	Catalog   Catalog
	Path      string
	Exchanges []exchange
}

func fixture(t *testing.T, name string, dst any) {
	t.Helper()
	data, err := os.ReadFile("../../docs/fixtures/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(data, dst); err != nil {
		t.Fatal(err)
	}
}

func setup(t *testing.T) (*Controller, scenario) {
	t.Helper()
	var s scenario
	fixture(t, "worker", &s)
	ip := netip.MustParseAddr("127.0.0.1")
	c, err := New(Config{Workers: map[string]netip.Addr{"w1": ip, "w2": ip, "w3": ip}, Catalog: s.Catalog, Voters: map[string]int{"w1": 1, "w2": 2, "w3": 3}})
	if err != nil {
		t.Fatal(err)
	}
	return c, s
}

func tlsIdentity(name string) *tls.ConnectionState {
	return &tls.ConnectionState{VerifiedChains: [][]*x509.Certificate{{{DNSNames: []string{name}}}}}
}

// call supplies the verified identity normally populated by the TLS listener.
func call(t *testing.T, c *Controller, path, identity string, body any, status int) []byte {
	t.Helper()
	data, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("POST", path, bytes.NewReader(data))
	if identity != "" {
		req.TLS = tlsIdentity(identity)
	}
	rec := httptest.NewRecorder()
	c.Handler().ServeHTTP(rec, req)
	if rec.Code != status || rec.Header().Get("X-Request-ID") == "" {
		t.Fatalf("wanted %d, got %d %s", status, rec.Code, rec.Body.String())
	}
	return rec.Body.Bytes()
}

func equalJSON(t *testing.T, a []byte, b any) {
	t.Helper()
	data, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	var left, right any
	if json.Unmarshal(a, &left) != nil || json.Unmarshal(data, &right) != nil || !reflect.DeepEqual(left, right) {
		t.Fatalf("got %s, expected %s", a, data)
	}
}

func move(t *testing.T, c *Controller) {
	t.Helper()
	next := c.catalog
	next.Generation++
	next.Placements = slices.Clone(next.Placements)
	next.Placements[0].WorkerID = "w3"
	next.Placements[0].ReplicaID = "p3"
	if err := c.Apply(next); err != nil {
		t.Fatal(err)
	}
}

const workerIdentity = "w1.worker.aether"

func TestWorkerExchanges(t *testing.T) {
	c, s := setup(t)
	pending := map[uint64][]byte{}
	var accepted uint64
	for _, x := range s.Exchanges {
		switch x.Expected {
		case "ignore-stale":
			delayed := pending[x.DelayedFromSeq]
			equalJSON(t, delayed, x.Response)
			var d Desired
			if json.Unmarshal(delayed, &d) != nil || d.Generation >= accepted {
				t.Fatal("expected stale generation")
			}
			continue
		case "stop":
			move(t, c)
		}
		got := call(t, c, s.Path, workerIdentity, x.Request, 200)
		if x.Expected == "timeout-keep" {
			pending[x.Request.Seq] = got
			continue
		}
		equalJSON(t, got, x.Response)
		var d Desired
		if err := json.Unmarshal(got, &d); err != nil {
			t.Fatal(err)
		}
		accepted = d.Generation
	}
	if accepted != 8 {
		t.Fatal(accepted)
	}
}

func TestReportOrdering(t *testing.T) {
	var f struct {
		Path, ActiveBootID string
		RetiredBootIDs     []string
		Cases              []struct {
			Name    string
			Request Report
			Error   problem
			Status  int
		}
	}
	fixture(t, "report-order", &f)
	c, s := setup(t)
	r := *s.Exchanges[1].Request
	r.BootID = f.RetiredBootIDs[0]
	call(t, c, f.Path, workerIdentity, r, 200)
	r.BootID = f.ActiveBootID
	call(t, c, f.Path, workerIdentity, r, 200)
	before := c.workers["w1"].until
	c.now = func() time.Time { return before.Add(time.Second) }
	call(t, c, f.Path, workerIdentity, r, 200)
	for _, tc := range f.Cases {
		equalJSON(t, call(t, c, f.Path, workerIdentity, tc.Request, tc.Status), tc.Error)
		tc.Request.Conflict = &Conflict{"other", 3}
		equalJSON(t, call(t, c, f.Path, workerIdentity, tc.Request, 409), stale)
	}
	r.Replicas[0].Ready = false
	equalJSON(t, call(t, c, f.Path, workerIdentity, r, 409), stale)
	w := c.workers["w1"]
	if !w.until.Equal(before) || w.quarantined || !w.report.Replicas[0].Ready {
		t.Fatal("stale or duplicate report changed state")
	}
}

func TestRecovery(t *testing.T) {
	var f struct {
		Cases []struct {
			Name        string
			Request     Report
			Response    json.RawMessage
			NextRequest *Report
			NextError   problem
			NextStatus  int
		}
	}
	fixture(t, "recovery", &f)
	for _, tc := range f.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			c, s := setup(t)
			call(t, c, s.Path, workerIdentity, s.Exchanges[1].Request, 200)
			if tc.Name == "vmRebootAfterMove" {
				move(t, c)
			}
			got := call(t, c, s.Path, workerIdentity, tc.Request, 200)
			if tc.NextRequest == nil {
				equalJSON(t, got, tc.Response)
				if !reflect.DeepEqual(c.workers["w1"].report, tc.Request) {
					t.Fatal("lost diagnostics")
				}
				return
			}
			// Conflicting responses in this fixture are injected at the agent.
			// The correct server must not itself issue the contradictory payload.
			equalJSON(t, got, s.Exchanges[1].Response)
			equalJSON(t, call(t, c, s.Path, workerIdentity, tc.NextRequest, tc.NextStatus), tc.NextError)
			tc.Request.Seq = 10
			equalJSON(t, call(t, c, s.Path, workerIdentity, tc.Request, 409), conflict)
		})
	}
}

func TestValidation(t *testing.T) {
	c, s := setup(t)
	r := s.Exchanges[1].Request
	call(t, c, s.Path, "", r, 401)
	call(t, c, s.Path, "w2.worker.aether", r, 403)
	call(t, c, "/internal/v1/workers/other/report", "other.worker.aether", r, 404)
	call(t, c, s.Path, workerIdentity, map[string]int{"unknown": 1}, 400)
	for _, bad := range []uint16{21999, 22100} {
		r.Replicas[0].HostPort = &bad
		call(t, c, s.Path, workerIdentity, r, 400)
	}
	if len(c.workers) != 0 {
		t.Fatal("invalid report changed state")
	}
	if _, err := ReadConfig(strings.NewReader("{} {}")); err == nil {
		t.Fatal("accepted trailing JSON")
	}
	if c.Apply(s.Catalog) == nil {
		t.Fatal("reused generation")
	}
	s.Catalog.Generation++
	s.Catalog.Placements[0].WorkerID = "w3"
	if c.Apply(s.Catalog) == nil {
		t.Fatal("moved existing replica ID")
	}
}

func TestProxyIntegration(t *testing.T) {
	c, s := setup(t)
	var ln net.Listener
	var err error
	var port uint16
	for port = 22000; port <= 22099; port++ {
		ln, err = net.Listen("tcp4", "127.0.0.1:"+strconv.Itoa(int(port)))
		if err == nil {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })}
	go srv.Serve(ln)
	defer srv.Close()
	get := func(want int) {
		t.Helper()
		rec := httptest.NewRecorder()
		c.Pool().ServeHTTP(rec, httptest.NewRequest("GET", "/demo/", nil))
		if rec.Code != want {
			t.Fatalf("got %d, want %d", rec.Code, want)
		}
	}
	r := s.Exchanges[1].Request
	r.Replicas[0].HostPort = &port
	call(t, c, s.Path, workerIdentity, r, 200)
	get(503)
	c.Pool().Probe(t.Context())
	get(200)
	move(t, c)
	get(503)
	r.Seq++
	r.Replicas[0].ID = "p3"
	path := "/internal/v1/workers/w3/report"
	call(t, c, path, "w3.worker.aether", r, 200)
	c.Pool().Probe(t.Context())
	get(503)
	r.Seq++
	r.Accepted = 8
	call(t, c, path, "w3.worker.aether", r, 200)
	c.Pool().Probe(t.Context())
	get(200)
	r.Seq++
	r.Conflict = &Conflict{"other", 1}
	call(t, c, path, "w3.worker.aether", r, 409)
	get(503)
}

func TestLocalConfig(t *testing.T) {
	f, err := os.Open("../../deploy/control/local.example.json")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cfg, err := ReadConfig(f)
	if err != nil {
		t.Fatal(err)
	}
	c, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var s scenario
	fixture(t, "worker", &s)
	got := call(t, c, s.Path, workerIdentity, s.Exchanges[0].Request, 200)
	var d Desired
	if err := json.Unmarshal(got, &d); err != nil || len(d.Assignments) != 2 || d.ClusterID != cfg.Catalog.ClusterID {
		t.Fatalf("invalid initial response %s", got)
	}
}

func TestOnlyFreshSequenceRenewsWorkerTTL(t *testing.T) {
	c, s := setup(t)
	now := time.Now().Add(-7 * time.Second)
	c.now = func() time.Time { return now }
	r := s.Exchanges[1].Request
	call(t, c, s.Path, workerIdentity, r, 200)
	until := c.workers["w1"].until
	if until.Sub(now) != 6*time.Second {
		t.Fatal("incorrect worker TTL")
	}
	now = time.Now()
	call(t, c, s.Path, workerIdentity, r, 200)
	if !until.Equal(c.workers["w1"].until) {
		t.Fatal("duplicate extended TTL")
	}
	r.Seq++
	call(t, c, s.Path, workerIdentity, r, 200)
	if !c.workers["w1"].until.After(now) {
		t.Fatal("new report did not renew TTL")
	}
}

func BenchmarkSteadyReport(b *testing.B) {
	for _, n := range []int{2, 100} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			cat := Catalog{ClusterID: "lab", Generation: 1, Services: []Service{{ID: "echo", Revision: 1, Image: "echo", Replicas: n, Port: 8080, CPUMilli: 1, MemoryMiB: 1, ReadinessPath: "/readyz"}}}
			report := Report{BootID: "agent", VMBootID: "vm", Capacity: Capacity{1000, 512}, ClusterID: &cat.ClusterID, Accepted: 1}
			for i := range n {
				id := strconv.Itoa(i)
				port := uint16(22000 + i)
				cat.Placements = append(cat.Placements, Placement{Slot: id, ServiceID: "echo", WorkerID: "w1", ReplicaID: id})
				report.Replicas = append(report.Replicas, Replica{ID: id, State: "running", Ready: true, HostPort: &port, InstanceID: &id})
			}
			c, err := New(Config{Workers: map[string]netip.Addr{"w1": netip.MustParseAddr("127.0.0.1")}, Catalog: cat})
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				report.Seq++
				if status, _ := c.accept("w1", report); status != 200 {
					b.Fatal(status)
				}
			}
		})
	}
}

package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HarkeZ12/AETHER/internal/lab"
	"github.com/HarkeZ12/AETHER/tools/traffic"
)

type fakeLab struct {
	mu       sync.Mutex
	ops      []lab.Experiment // for watchLab, the latest last
	op       lab.Experiment
	err      error
	baseline lab.Baseline
	reset    chan bool
}

func (f *fakeLab) Start(_ context.Context, _ string, _ []byte, b lab.Baseline) (lab.Experiment, error) {
	f.baseline = b
	return f.op, f.err
}
func (f *fakeLab) Find(_ context.Context, id string) (lab.Experiment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := len(f.ops) - 1; i >= 0; i-- {
		if id == "" || id == f.ops[i].ID {
			return f.ops[i], nil
		}
	}
	if id != f.op.ID {
		return lab.Experiment{}, lab.ErrNotFound
	}
	return f.op, nil
}
func (f *fakeLab) Renew(context.Context) error { return nil }
func (f *fakeLab) Reset(context.Context) error { f.reset <- true; return nil }

// api returns a function that sends requests in a signed-in session.
func api(t *testing.T, c *Controller) func(method, path, key, body string, status int) []byte {
	t.Helper()
	h, token := c.Browser(nil)
	ck := browserRequest(t, h, "POST", loginPath, token, nil, 204).Cookies()[0]
	return func(method, path, key, body string, status int) []byte {
		t.Helper()
		req := httptest.NewRequest(method, "https://localhost"+path, strings.NewReader(body))
		req.Header.Set("Origin", "https://localhost")
		req.Header.Set("Idempotency-Key", key)
		req.AddCookie(ck)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != status {
			t.Fatalf("%s %s got %d want %d: %s", method, path, rec.Code, status, rec.Body)
		}
		return rec.Body.Bytes()
	}
}

func poll(t *testing.T, c *Controller, identity string) (int, traffic.Command) {
	t.Helper()
	req := httptest.NewRequest("GET", "/internal/v1/traffic", nil)
	req.TLS = tlsIdentity(identity)
	rec := httptest.NewRecorder()
	c.Handler().ServeHTTP(rec, req)
	var cmd traffic.Command
	if rec.Code == http.StatusOK {
		if err := json.Unmarshal(rec.Body.Bytes(), &cmd); err != nil {
			t.Fatal(err)
		}
	}
	return rec.Code, cmd
}

const start = `{"workload":"echo","rate":10,"durationSeconds":60}`

func startRun(t *testing.T, send func(method, path, key, body string, status int) []byte, key string) string {
	t.Helper()
	var out struct{ RunID string }
	if err := json.Unmarshal(send("POST", "/api/v1/runs", key, start, 202), &out); err != nil || out.RunID == "" {
		t.Fatal(err)
	}
	return out.RunID
}

func echoCatalog(c *Controller) { c.catalog.Services[0].ID = "echo" }

func TestRunLifecycle(t *testing.T) {
	c, _ := setup(t)
	echoCatalog(c)
	now := time.Now()
	c.now = func() time.Time { return now }
	send := api(t, c)
	if code, _ := poll(t, c, "generator.aether"); code != 204 {
		t.Fatal(code)
	}
	if code, _ := poll(t, c, "w1.worker.aether"); code != 403 {
		t.Fatal(code)
	}
	for _, bad := range []string{`{}`, `{"workload":"echo","rate":101,"durationSeconds":5}`, `{"workload":"echo","rate":5,"durationSeconds":601}`, `{"workload":"rm","rate":5,"durationSeconds":5}`} {
		send("POST", "/api/v1/runs", "bad", bad, 400)
	}
	send("POST", "/api/v1/runs", "", start, 400)
	id := startRun(t, send, "a")
	if again := startRun(t, send, "a"); again != id {
		t.Fatal("a repeated key started another run")
	}
	send("POST", "/api/v1/runs", "a", strings.Replace(start, "10", "11", 1), 409)
	send("POST", "/api/v1/runs", "b", start, 409)

	if code, cmd := poll(t, c, "generator.aether"); code != 200 || cmd.RunID != id || cmd.Rate != 10 {
		t.Fatal(code, cmd)
	}
	path := "/internal/v1/runs/" + id
	for range 2 { // a repeat is not counted twice
		call(t, c, path+"/samples", "generator.aether", traffic.Sample{Seq: 1, Success: 10}, 204)
	}
	call(t, c, path+"/samples", "generator.aether", traffic.Sample{Seq: 1, Success: 11}, 409)
	call(t, c, path+"/samples", "w1.worker.aether", traffic.Sample{Seq: 2}, 403)
	call(t, c, "/internal/v1/runs/other/samples", "generator.aether", traffic.Sample{Seq: 1}, 404)

	send("DELETE", "/api/v1/runs/"+id, "", "", 202)
	send("DELETE", "/api/v1/runs/"+id, "", "", 202)
	if code, _ := poll(t, c, "generator.aether"); code != 204 {
		t.Fatal("still sending after a stop")
	}
	call(t, c, path+"/summary", "generator.aether", traffic.Summary{Success: 10}, 204)
	var got run
	if err := json.Unmarshal(send("GET", "/api/v1/runs/"+id, "", "", 200), &got); err != nil {
		t.Fatal(err)
	}
	if got.State != "finished" || len(got.Samples) != 1 || got.Summary == nil || len(got.Timeline) != 2 || got.Timeline[1].Type != "run.finished" {
		t.Fatalf("%+v", got)
	}

	// Without a summary the run must not block the next one forever.
	lost := startRun(t, send, "c")
	now = now.Add(60 * time.Second)
	c.observe()
	now = now.Add(9 * time.Second)
	send("POST", "/api/v1/session/heartbeat", "", "", 401) // the session is long over
	c.observe()
	if c.dashboard.runs[lost].State != "draining" {
		t.Fatal(c.dashboard.runs[lost].State)
	}
	now = now.Add(time.Second)
	c.observe()
	if c.dashboard.runs[lost].State != "failed" {
		t.Fatal(c.dashboard.runs[lost].State)
	}
}

func TestExperimentAPI(t *testing.T) {
	c, _ := setup(t)
	send := api(t, c)
	body := `{"action":"stopWorker","target":"w1","durationSeconds":20}`
	send("POST", "/api/v1/experiments", "k", body, 503)
	f := &fakeLab{op: lab.Experiment{ID: "e1", Action: "stopWorker", Target: "w1", State: "active"}, reset: make(chan bool, 1)}
	c.UseLab(f)
	send("POST", "/api/v1/experiments", "", body, 400)
	send("POST", "/api/v1/experiments", "k", body, 202)
	if f.baseline.Healthy {
		t.Fatal("a cluster without workers was called healthy")
	}
	for err, want := range map[error]int{lab.ErrInvalid: 400, lab.ErrKeyReused: 409, lab.ErrUnavailable: 409, context.DeadlineExceeded: 503} {
		f.err = err
		send("POST", "/api/v1/experiments", "k", body, want)
	}
	send("GET", "/api/v1/experiments/e1", "", "", 200)
	send("GET", "/api/v1/experiments/e2", "", "", 404)
	send("POST", "/api/v1/restore", "", `{"all":true}`, 400)
	send("POST", "/api/v1/restore", "", `{}`, 202)
	select {
	case <-f.reset:
	case <-time.After(time.Second):
		t.Fatal("no restoration")
	}
}

func TestExperimentEventsAndSpike(t *testing.T) {
	c, _ := setup(t)
	echoCatalog(c)
	now := time.Now()
	c.now = func() time.Time { return now }
	id := startRun(t, api(t, c), "a")
	op := lab.Experiment{ID: "e1", Action: "trafficSpike", Target: id, Limit: 50, Deadline: now.Add(10 * time.Second)}
	for _, state := range []string{"pending", "active", "active", "pending"} { // repeats and a late answer
		op.State = state
		c.noteExperiment(op)
	}
	if _, cmd := poll(t, c, "generator.aether"); cmd.Rate != 50 {
		t.Fatal(cmd.Rate)
	}
	op.State = "restoring"
	c.noteExperiment(op)
	if _, cmd := poll(t, c, "generator.aether"); cmd.Rate != 10 {
		t.Fatal("the spike outlasted its experiment")
	}
	op.State = "restored"
	c.noteExperiment(op)
	var kinds []string
	for _, e := range c.dashboard.runs[id].Timeline {
		kinds = append(kinds, e.Type)
	}
	if got := strings.Join(kinds, " "); got != "run.started experiment.started experiment.restoring experiment.restored" {
		t.Fatal(got)
	}
	if c.Snapshot().ExperimentID != nil {
		t.Fatal("a restored experiment is still shown as active")
	}
}

func TestEndIsReportedWhenTheNextStartsAtOnce(t *testing.T) {
	c, _ := setup(t)
	f := &fakeLab{ops: []lab.Experiment{{ID: "old", Target: "w1", State: "restored"}}}
	c.UseLab(f)
	go c.watchLab(t.Context())
	step := func(kinds ...string) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		var got []string
		for time.Now().Before(deadline) {
			got = nil
			c.mu.Lock()
			for _, e := range c.dashboard.history {
				got = append(got, *e.Target+" "+e.Type)
			}
			c.mu.Unlock()
			if slices.Equal(got, kinds) {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal(got)
	}
	time.Sleep(250 * time.Millisecond) // what ended before this controller is no news
	f.mu.Lock()
	f.ops = append(f.ops, lab.Experiment{ID: "a", Target: "w2", State: "active"})
	f.mu.Unlock()
	step("w2 experiment.started")
	f.mu.Lock()
	f.ops[1].State = "restored"
	f.ops = append(f.ops, lab.Experiment{ID: "b", Target: "w3", State: "active"})
	f.mu.Unlock()
	step("w2 experiment.started", "w2 experiment.restored", "w3 experiment.started")
}

// Otherwise the dashboard says that all is well while the supervisor refuses
// everything, and nobody is offered the repair that would unlock it.
func TestLockedLabIsShownAfterARestart(t *testing.T) {
	c, _ := setup(t)
	c.UseLab(&fakeLab{ops: []lab.Experiment{{ID: "old", Target: "w1", State: "failed"}}})
	go c.watchLab(t.Context())
	for range 300 {
		if id := c.Snapshot().ExperimentID; id != nil && *id == "old" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the failed restoration is not shown")
}

package control

import (
	"crypto/rand"
	"encoding/json"
	"net/http"
	"reflect"
	"time"

	"github.com/HarkeZ12/AETHER/tools/traffic"
)

type runRequest struct {
	Workload string `json:"workload"`
	Rate     int    `json:"rate"`
	Duration int    `json:"durationSeconds"`
}
type timelineEvent struct {
	Event
	StreamID string `json:"streamId"`
}
type run struct {
	ID         string           `json:"runId"`
	State      string           `json:"state"`
	Samples    []traffic.Sample `json:"samples"`
	Timeline   []timelineEvent  `json:"timeline"`
	Summary    *traffic.Summary `json:"summary"`
	command    traffic.Command
	request    runRequest
	drainUntil time.Time
}

func (d *dashboard) activeRun() *run {
	if d.runID == nil {
		return nil
	}
	return d.runs[*d.runID]
}
func (d *dashboard) stopTraffic(now time.Time) {
	if r := d.activeRun(); r != nil && r.State == "running" {
		r.State = "draining"
		r.drainUntil = now.Add(10 * time.Second)
	}
}
func (d *dashboard) expireRun(now time.Time) {
	r := d.activeRun()
	if r == nil {
		return
	}
	if !now.Before(r.command.Deadline) {
		d.stopTraffic(now)
	}
	if r.State == "draining" && !now.Before(r.drainUntil) {
		r.State = "failed"
		d.emit(now, "run.finished", nil, nil)
	}
}
func (d *dashboard) trafficRate(now time.Time) int {
	r := d.activeRun()
	if r == nil || r.State != "running" || !now.Before(r.command.Deadline) {
		return 0
	}
	if now.Before(d.spikeUntil) && d.spikeRun == r.ID {
		return d.spikeRate
	}
	return r.command.Rate
}

var badInput = problem{"INVALID_INPUT", "Invalid request", false}
var busy = problem{"CONFLICT", "Operation already active or key reused", false}
var missing = problem{"NOT_FOUND", "Unknown operation", false}

func (c *Controller) runs(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/runs", func(w http.ResponseWriter, r *http.Request) {
		var input runRequest
		key := r.Header.Get("Idempotency-Key")
		if key == "" || len(key) > 128 || decode(http.MaxBytesReader(w, r.Body, 4096), &input) != nil || input.Rate < 1 || input.Rate > 100 || input.Duration < 1 || input.Duration > 600 || (input.Workload != "tickets.list" && input.Workload != "echo") {
			reply(w, 400, badInput)
			return
		}
		status, result := c.startRun(key, input)
		reply(w, status, result)
	})
	mux.HandleFunc("GET /api/v1/runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		entry := c.dashboard.runs[r.PathValue("id")]
		var data []byte
		if entry != nil {
			data, _ = json.Marshal(entry)
		}
		c.mu.Unlock()
		if entry == nil {
			reply(w, 404, missing)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write(data)
	})
	mux.HandleFunc("DELETE /api/v1/runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		entry := c.dashboard.runs[r.PathValue("id")]
		if entry != nil && entry == c.dashboard.activeRun() {
			c.dashboard.stopTraffic(c.now())
		}
		c.mu.Unlock()
		if entry == nil {
			reply(w, 404, missing)
			return
		}
		w.WriteHeader(202)
	})
}
func (c *Controller) startRun(key string, input runRequest) (int, any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := &c.dashboard
	now := c.now()
	d.expireRun(now)
	if id := d.keys[key]; id != "" {
		if d.runs[id].request != input {
			return 409, busy
		}
		return 202, map[string]string{"runId": id}
	}
	if r := d.activeRun(); r != nil && (r.State == "running" || r.State == "draining") {
		return 409, busy
	}
	workload := input.Workload
	if c.catalog.Services[0].ID == "echo" {
		workload = "echo"
	} else if workload == "echo" {
		return 400, badInput
	}
	id := rand.Text()
	cmd := traffic.Command{RunID: id, Workload: workload, Rate: input.Rate, Deadline: now.Add(time.Duration(input.Duration) * time.Second).UTC(), RequestTimeoutMs: 2000, MaxInFlight: 32}
	d.runs[id] = &run{ID: id, State: "running", Samples: []traffic.Sample{}, Timeline: []timelineEvent{}, command: cmd, request: input}
	d.keys[key] = id
	d.runID = &id
	d.emit(now, "run.started", nil, nil)
	return 202, map[string]string{"runId": id}
}

func (c *Controller) generator(mux *http.ServeMux) {
	auth := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Request-ID", rand.Text())
			if identity(r) != "generator.aether" {
				reply(w, 403, problem{"FORBIDDEN", "Generator certificate required", false})
				return
			}
			h(w, r)
		}
	}
	mux.HandleFunc("GET /internal/v1/traffic", auth(func(w http.ResponseWriter, r *http.Request) {
		c.mu.Lock()
		now := c.now()
		d := &c.dashboard
		d.expireRun(now)
		var cmd traffic.Command
		if rate := d.trafficRate(now); rate > 0 {
			cmd = d.activeRun().command
			cmd.Rate = rate
		}
		c.mu.Unlock()
		if cmd.RunID == "" {
			w.WriteHeader(204)
			return
		}
		reply(w, 200, cmd)
	}))
	mux.HandleFunc("POST /internal/v1/runs/{id}/{kind}", auth(func(w http.ResponseWriter, r *http.Request) {
		var sample traffic.Sample
		var summary traffic.Summary
		kind := r.PathValue("kind")
		var v any
		switch kind {
		case "samples":
			v = &sample
		case "summary":
			v = &summary
		default:
			reply(w, 404, missing)
			return
		}
		if decode(http.MaxBytesReader(w, r.Body, 65536), v) != nil {
			reply(w, 400, badInput)
			return
		}
		status := c.record(r.PathValue("id"), kind, sample, summary)
		switch status {
		case 404:
			reply(w, 404, missing)
		case 409:
			reply(w, 409, busy)
		case 400:
			reply(w, 400, badInput)
		default:
			w.WriteHeader(204)
		}
	}))
}
func (c *Controller) record(id, kind string, sample traffic.Sample, summary traffic.Summary) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := &c.dashboard
	r := d.runs[id]
	if r == nil {
		return 404
	}
	if kind == "summary" {
		if r.Summary != nil && reflect.DeepEqual(*r.Summary, summary) {
			return 204
		}
		if r != d.activeRun() || r.Summary != nil {
			return 409
		}
		r.Summary = &summary
		r.State = "finished"
		d.emit(c.now(), "run.finished", nil, nil)
		return 204
	}
	if sample.Seq < 1 || sample.Seq > 10000 {
		return 400
	}
	for i := len(r.Samples) - 1; i >= 0; i-- {
		old := r.Samples[i]
		if old.Seq < sample.Seq {
			break
		}
		if old.Seq == sample.Seq && reflect.DeepEqual(sample, old) {
			return 204
		}
	}
	if r != d.activeRun() || r.Summary != nil || len(r.Samples) > 0 && r.Samples[len(r.Samples)-1].Seq >= sample.Seq {
		return 409
	}
	r.Samples = append(r.Samples, sample)
	data, _ := json.Marshal(sample)
	d.emit(c.now(), "traffic.sample", nil, data)
	return 204
}

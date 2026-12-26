package control

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/HarkeZ12/AETHER/internal/lab"
)

// Lab is the supervisor in its own process.
type Lab interface {
	Start(ctx context.Context, key string, body []byte, b lab.Baseline) (lab.Experiment, error)
	Find(ctx context.Context, id string) (lab.Experiment, error)
	Renew(context.Context) error
	Reset(context.Context) error
}

// UseLab enables experiments. Call it before serving.
func (c *Controller) UseLab(l Lab) { c.lab = l }

var noLab = problem{"LAB_UNAVAILABLE", "No supervisor is available", true}

func (c *Controller) experiments(mux *http.ServeMux) {
	mux.HandleFunc("POST /api/v1/experiments", func(w http.ResponseWriter, r *http.Request) {
		if c.lab == nil {
			reply(w, 503, noLab)
			return
		}
		key := r.Header.Get("Idempotency-Key")
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
		if err != nil || key == "" || len(key) > 128 {
			reply(w, 400, badInput)
			return
		}
		// A browser that closes must not cancel an accepted experiment halfway.
		op, err := c.lab.Start(context.WithoutCancel(r.Context()), key, body, c.baseline())
		switch {
		case errors.Is(err, lab.ErrInvalid):
			reply(w, 400, badInput)
		case errors.Is(err, lab.ErrKeyReused):
			reply(w, 409, busy)
		case errors.Is(err, lab.ErrUnavailable):
			reply(w, 409, problem{"LAB_BUSY", "An experiment is active or the cluster is not healthy yet", true})
		case err != nil:
			log.Printf("experiment: %v", err)
			reply(w, 503, noLab)
		default:
			// watchLab reports it. This can be the replay of an old one.
			reply(w, 202, op)
		}
	})
	mux.HandleFunc("GET /api/v1/experiments/{id}", func(w http.ResponseWriter, r *http.Request) {
		if c.lab == nil {
			reply(w, 503, noLab)
			return
		}
		op, err := c.lab.Find(r.Context(), r.PathValue("id"))
		switch {
		case errors.Is(err, lab.ErrNotFound):
			reply(w, 404, missing)
		case err != nil:
			reply(w, 503, noLab)
		default:
			reply(w, 200, op)
		}
	})
	mux.HandleFunc("POST /api/v1/restore", func(w http.ResponseWriter, r *http.Request) {
		if c.lab == nil {
			reply(w, 503, noLab)
			return
		}
		if decode(http.MaxBytesReader(w, r.Body, 4096), &struct{}{}) != nil {
			reply(w, 400, badInput)
			return
		}
		go c.Restore()
		w.WriteHeader(202)
	})
}

// baseline is what an experiment starts from. Only a healthy cluster may be
// disturbed, or the result would say nothing.
func (c *Controller) baseline() lab.Baseline {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	s := c.snapshotLocked(now, c.pool.ReadyIDs())
	b := lab.Baseline{Links: lab.Links(), Healthy: s.Quorum && s.Leader != nil}
	if s.Leader != nil {
		b.Leader = *s.Leader
	}
	for _, w := range s.Workers {
		b.Healthy = b.Healthy && w.Health == "ready"
	}
	for _, v := range s.Services {
		b.Healthy = b.Healthy && v.Ready == v.Desired
	}
	if r := c.dashboard.activeRun(); r != nil && r.State == "running" {
		b.RunID, b.Rate, b.RunDeadline = r.ID, r.command.Rate, r.command.Deadline
	}
	return b
}

// Restore stops the traffic and removes every fault. It returns when the lab is
// healthy, or gives up with a log entry.
func (c *Controller) Restore() {
	c.mu.Lock()
	c.dashboard.stopTraffic(c.now())
	c.dashboard.spikeRun = ""
	c.mu.Unlock()
	if c.lab == nil {
		return
	}
	if err := c.lab.Reset(context.Background()); err != nil {
		log.Printf("restore: %v", err)
	}
}

// watchLab follows the supervisor, which also acts on its own.
func (c *Controller) watchLab(ctx context.Context) {
	for first := true; ctx.Err() == nil; {
		if op, err := c.lab.Find(ctx, ""); err == nil {
			if first && op.State == "restored" {
				c.mu.Lock()
				c.dashboard.experiment = op // from before this controller started
				c.mu.Unlock()
			}
			c.mu.Lock()
			old := c.dashboard.experiment
			c.mu.Unlock()
			if old.ID != "" && old.ID != op.ID && !finished(old) {
				// The next one started between two looks. Report the end first.
				if end, err := c.lab.Find(ctx, old.ID); err == nil {
					c.noteExperiment(end)
				}
			}
			c.noteExperiment(op)
			first = false
		} else if errors.Is(err, lab.ErrNotFound) {
			first = false
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func finished(op lab.Experiment) bool { return op.State == "restored" || op.State == "failed" }

// noteExperiment turns a change of the supervisor's state into events.
func (c *Controller) noteExperiment(op lab.Experiment) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := &c.dashboard
	old := d.experiment
	order := map[string]int{"pending": 1, "active": 2, "restoring": 3, "restored": 4, "failed": 4}
	// An answer can arrive after a newer one. Only a retried restoration goes back.
	if old.ID == op.ID && order[op.State] <= order[old.State] && old.State != "failed" {
		return
	}
	if old == op {
		return
	}
	d.experiment = op
	now := c.now()
	target := fmt.Sprint(op.Target)
	d.experimentID = &op.ID
	if old.ID != op.ID {
		d.emit(now, "experiment.started", &target, nil)
	}
	switch op.State {
	case "active":
		if op.Action == "trafficSpike" {
			d.spikeRun, d.spikeRate, d.spikeUntil = target, op.Limit, op.Deadline
		}
	case "restoring", "restored", "failed":
		d.spikeRun = ""
		d.emit(now, "experiment."+op.State, &target, nil)
		if op.State == "restored" {
			d.experimentID = nil
		}
	}
}

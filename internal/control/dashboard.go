package control

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/HarkeZ12/AETHER/internal/lab"
)

type WorkerView struct {
	WorkerID string    `json:"workerId"`
	VoterID  *int      `json:"voterId"`
	Health   string    `json:"health"`
	Replicas []Replica `json:"replicas"`
	Conflict *Conflict `json:"conflict"`
}
type ServiceView struct {
	ID         string      `json:"id"`
	Desired    int         `json:"desired"`
	Running    int         `json:"running"`
	Ready      int         `json:"ready"`
	Placements []Placement `json:"placements"`
}
type Snapshot struct {
	StreamID     string        `json:"streamId"`
	Cursor       uint64        `json:"cursor"`
	At           time.Time     `json:"at"`
	Leader       *int          `json:"leader"`
	Term         uint64        `json:"term"`
	Quorum       bool          `json:"quorum"`
	Generation   uint64        `json:"generation"`
	Workers      []WorkerView  `json:"workers"`
	Services     []ServiceView `json:"services"`
	RunID        *string       `json:"runId"`
	ExperimentID *string       `json:"experimentId"`
	ClusterID    string        `json:"clusterId"`
}

type Event struct {
	Seq          uint64          `json:"seq"`
	At           time.Time       `json:"at"`
	Type         string          `json:"type"`
	Target       *string         `json:"target"`
	RunID        *string         `json:"runId"`
	ExperimentID *string         `json:"experimentId"`
	Payload      json.RawMessage `json:"payload,omitempty"`
}

// All dashboard state is protected by Controller.mu. Subscribers take copies
// of events under the lock but never perform network writes while holding it.
type dashboard struct {
	runs                map[string]*run
	keys                map[string]string
	experiment          lab.Experiment // the latest known
	spikeRun            string
	spikeRate           int
	spikeUntil          time.Time
	id                  string
	cursor              uint64
	history             []Event
	changed             chan struct{}
	previous            Snapshot
	routes              map[string]bool
	leader              *int
	term                uint64
	quorum              bool
	runID, experimentID *string
}

const historyLimit = 512

func newDashboard() dashboard {
	return dashboard{runs: map[string]*run{}, keys: map[string]string{}, id: rand.Text(), changed: make(chan struct{})}
}

func (d *dashboard) emit(now time.Time, kind string, target *string, payload json.RawMessage) {
	d.cursor++
	e := Event{d.cursor, now.UTC(), kind, target, d.runID, d.experimentID, slices.Clone(payload)}
	if r := d.activeRun(); r != nil && kind != "heartbeat" && kind != "traffic.sample" && (r.Summary == nil && r.State != "failed" || kind == "run.finished") {
		r.Timeline = append(r.Timeline, timelineEvent{e, d.id})
	}
	if len(d.history) == historyLimit {
		d.history = d.history[1:]
	}
	d.history = append(d.history, e)
	close(d.changed)
	d.changed = make(chan struct{})
}

func (c *Controller) snapshotLocked(now time.Time, ready map[string]bool) Snapshot {
	d := &c.dashboard
	spec := c.catalog.Services[0]
	service := ServiceView{ID: spec.ID, Desired: spec.Replicas, Placements: c.catalog.Placements}
	s := Snapshot{StreamID: d.id, Cursor: d.cursor, At: now.UTC(), Leader: d.leader, Term: d.term, Quorum: d.quorum, Generation: c.catalog.Generation, ClusterID: c.catalog.ClusterID, RunID: d.runID, ExperimentID: d.experimentID}
	owners := map[string]string{}
	for _, p := range c.catalog.Placements {
		owners[p.ReplicaID] = p.WorkerID
	}
	for _, id := range slices.Sorted(maps.Keys(c.inventory)) {
		view := WorkerView{WorkerID: id, VoterID: c.voters[id], Health: "stale", Replicas: []Replica{}}
		if w := c.workers[id]; w != nil {
			view.Conflict = w.report.Conflict
			if w.quarantined {
				view.Health = "degraded"
			} else if now.Before(w.until) {
				view.Health = "ready"
			}
			for _, r := range w.report.Replicas {
				current := owners[r.ID] == id && view.Health == "ready" && w.report.Accepted >= c.since[r.ID]
				if current && r.State == "running" {
					service.Running++
				}
				r.Ready = current && ready[r.ID] && r.Ready
				if r.Ready {
					service.Ready++
				}
				view.Replicas = append(view.Replicas, r)
			}
		}
		s.Workers = append(s.Workers, view)
	}
	s.Services = []ServiceView{service}
	return s
}

func (c *Controller) Snapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.snapshotLocked(c.now(), c.pool.ReadyIDs())
}

// Observe expirations and readiness changes even if a worker stops reporting.
func (c *Controller) observe() {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := &c.dashboard
	now := c.now()
	d.expireRun(now)
	ready := c.pool.ReadyIDs()
	s := c.snapshotLocked(now, ready)
	prev := d.previous
	if s.Generation != prev.Generation {
		d.emit(now, "assignment.committed", nil, nil)
	}
	if s.Term != prev.Term || !reflect.DeepEqual(s.Leader, prev.Leader) || s.Quorum != prev.Quorum {
		d.emit(now, "raft.leaderChanged", nil, nil)
	}
	for i, w := range s.Workers {
		kind := "worker.updated"
		if i < len(prev.Workers) {
			old := prev.Workers[i]
			if reflect.DeepEqual(old, w) {
				continue
			}
			if old.Health != w.Health {
				kind = "worker." + w.Health
			}
		} else {
			kind = "worker." + w.Health
		}
		d.emit(now, kind, &w.WorkerID, nil)
	}
	for id := range d.routes {
		if !ready[id] {
			d.emit(now, "route.removed", &id, nil)
		}
	}
	for id := range ready {
		if !d.routes[id] {
			d.emit(now, "route.added", &id, nil)
		}
	}
	d.previous = s
	d.routes = ready
}

func (c *Controller) Monitor(ctx context.Context) {
	poll := time.NewTicker(250 * time.Millisecond)
	beat := time.NewTicker(4 * time.Second)
	defer poll.Stop()
	defer beat.Stop()
	c.observe()
	if c.lab != nil {
		go c.watchLab(ctx)
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-poll.C:
			c.observe()
		case <-beat.C:
			c.mu.Lock()
			c.dashboard.emit(c.now(), "heartbeat", nil, nil)
			c.mu.Unlock()
		}
	}
}

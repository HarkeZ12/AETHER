package control

import (
	"fmt"
	"maps"
	"net/netip"
	"reflect"
	"slices"
	"sync"
	"time"

	"github.com/HarkeZ12/AETHER/internal/proxy"
)

type worker struct {
	report      Report
	index       map[string]int
	until       time.Time
	retired     map[string]bool
	quarantined bool
}

type Controller struct {
	dashboard   dashboard
	voters      map[string]*int
	mu          sync.Mutex
	inventory   map[string]netip.Addr
	catalog     Catalog
	assignments map[string]Desired
	since       map[string]uint64 // first generation of each continuous placement
	workers     map[string]*worker
	pool        *proxy.Pool
	lab         Lab // nil without a supervisor
	now         func() time.Time
}

func New(cfg Config) (*Controller, error) {
	if len(cfg.Workers) == 0 {
		return nil, fmt.Errorf("missing worker inventory")
	}
	for name, addr := range cfg.Workers {
		if !identifier.MatchString(name) || (!addr.IsPrivate() && !addr.IsLoopback()) {
			return nil, fmt.Errorf("invalid worker %q", name)
		}
	}
	c := &Controller{inventory: maps.Clone(cfg.Workers), workers: map[string]*worker{}, pool: proxy.New(cfg.Workers), now: time.Now}
	c.dashboard = newDashboard()
	c.voters = map[string]*int{}
	used := map[int]bool{}
	for workerID, id := range cfg.Voters {
		if _, ok := cfg.Workers[workerID]; !ok || id <= 0 || used[id] {
			return nil, fmt.Errorf("invalid voter mapping for %q", workerID)
		}
		used[id] = true
		c.voters[workerID] = &id
	}
	if err := c.Apply(cfg.Catalog); err != nil {
		return nil, err
	}
	return c, nil
}

func (c *Controller) Pool() *proxy.Pool { return c.pool }

// Apply validates and publishes a complete placement revision before agents
// can receive it. A moved or revised slot needs a new replica ID.
func (c *Controller) Apply(next Catalog) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := next.validate(c.inventory); err != nil {
		return err
	}
	old := c.catalog
	if old.Generation != 0 {
		if next.ClusterID != old.ClusterID || next.Generation <= old.Generation {
			return fmt.Errorf("expected a newer generation in the same cluster")
		}
		before, after := old.Services[0], next.Services[0]
		before.Replicas = after.Replicas
		if before.ID != after.ID || after.Revision < before.Revision || (after.Revision == before.Revision && before != after) {
			return fmt.Errorf("invalid service revision")
		}
		prior := map[string]Placement{}
		for _, p := range old.Placements {
			prior[p.ReplicaID] = p
		}
		for _, p := range next.Placements {
			if prev, ok := prior[p.ReplicaID]; ok && (prev != p || before != after) {
				return fmt.Errorf("replica %s must be replaced", p.ReplicaID)
			}
		}
	}
	next.Services = slices.Clone(next.Services)
	next.Placements = slices.Clone(next.Placements)
	since := make(map[string]uint64)
	for _, p := range next.Placements {
		g := c.since[p.ReplicaID]
		if g == 0 {
			g = next.Generation
		}
		since[p.ReplicaID] = g
	}
	if err := c.publish(next, since); err != nil {
		return err
	}
	// The full response only changes when the catalog changes. Keep its
	// slices immutable because an HTTP response may still be encoding them.
	assignments := make(map[string]Desired, len(c.inventory))
	for id := range c.inventory {
		assignments[id] = Desired{ClusterID: next.ClusterID, Generation: next.Generation, Assignments: []Assignment{}}
	}
	for _, p := range next.Placements {
		out := assignments[p.WorkerID]
		out.Assignments = append(out.Assignments, Assignment{p.Slot, p.ReplicaID, next.Services[0]})
		assignments[p.WorkerID] = out
	}
	c.catalog, c.since, c.assignments = next, since, assignments
	return nil
}

// publish is called under mu. The proxy checks FreshUntil on every request,
// so a silent worker ages out even when no more reports arrive.
func (c *Controller) publish(cat Catalog, since map[string]uint64) error {
	routes := make([]proxy.Target, 0, len(cat.Placements))
	for _, p := range cat.Placements {
		w := c.workers[p.WorkerID]
		if w == nil || w.quarantined || w.report.Accepted < since[p.ReplicaID] {
			continue
		}
		if i, ok := w.index[p.ReplicaID]; ok {
			r := w.report.Replicas[i]
			if r.Ready {
				routes = append(routes, proxy.Target{
					WorkerID: p.WorkerID, ReplicaID: r.ID, InstanceID: *r.InstanceID, Port: *r.HostPort,
					ReadinessPath: cat.Services[0].ReadinessPath, Ready: true, FreshUntil: w.until,
				})
			}
		}
	}
	return c.pool.Replace(routes)
}

type problem struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

var (
	stale       = problem{"STALE_REPORT", "Report superseded", false}
	conflict    = problem{"ASSIGNMENT_CONFLICT", "Worker requires review", false}
	invalid     = problem{"INVALID_REPORT", "Invalid worker report", false}
	unavailable = problem{"ROUTING_UNAVAILABLE", "Cannot update routing", true}
)

func (c *Controller) accept(id string, r Report) (int, any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	w := c.workers[id]
	if w == nil {
		w = &worker{retired: map[string]bool{}}
	}
	same := r.BootID == w.report.BootID
	if w.retired[r.BootID] || (same && r.Seq < w.report.Seq) {
		return 409, stale
	}
	if w.quarantined {
		return 409, conflict
	}
	index := make(map[string]int, len(r.Replicas))
	if !r.valid(index) {
		return 400, invalid
	}
	if same && r.Seq == w.report.Seq {
		if !reflect.DeepEqual(r, w.report) {
			return 409, stale
		}
		return 200, c.assignments[id]
	}
	if same && w.report.VMBootID != r.VMBootID {
		return 400, invalid
	}
	if !same && w.report.BootID != "" {
		w.retired[w.report.BootID] = true
	}
	w.quarantined = r.Conflict != nil || (r.ClusterID != nil && *r.ClusterID != c.catalog.ClusterID) || r.Accepted > c.catalog.Generation
	w.report, w.index = r, index
	w.until = c.now().Add(6 * time.Second)
	c.workers[id] = w
	if err := c.publish(c.catalog, c.since); err != nil {
		return 503, unavailable
	}
	if w.quarantined {
		return 409, conflict
	}
	return 200, c.assignments[id]
}

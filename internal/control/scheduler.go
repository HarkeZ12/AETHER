package control

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"reflect"
	"slices"
	"time"
)

type catalogStore interface {
	Observe(context.Context) (int, uint64)
	Load(context.Context, int) (Catalog, bool, error)
	Save(context.Context, int, Catalog) error
}

// Scheduler has one writer. Run and Step must not be invoked concurrently.
type Scheduler struct {
	controller *Controller
	store      catalogStore
	pending    *Catalog
	started    time.Time
	blocked    error
}

// Recover requires an existing document unless the operator explicitly
// initializes an empty cluster. Never seed from defaults after a failed GET.
// With deploy, a service in cfg that differs from the committed one replaces it.
func Recover(ctx context.Context, cfg Config, store catalogStore, initialize, deploy bool) (*Controller, *Scheduler, error) {
	leader, _ := store.Observe(ctx)
	if leader == 0 {
		return nil, nil, ErrNoQuorum
	}
	saved, found, err := store.Load(ctx, leader)
	if err != nil {
		return nil, nil, err
	}
	if initialize {
		if found {
			return nil, nil, errors.New("refusing to initialize an existing catalog")
		}
		cfg.Catalog.ClusterID = rand.Text()
		cfg.Catalog.Generation = 1
		if _, err := New(cfg); err != nil {
			return nil, nil, err
		}
		if err := store.Save(ctx, leader, cfg.Catalog); err != nil {
			return nil, nil, fmt.Errorf("initialization uncertain, restart without -init-cluster and verify: %w", err)
		}
	} else {
		if !found {
			return nil, nil, errors.New("missing committed catalog")
		}
		wanted := cfg.Catalog.Services
		cfg.Catalog = saved
		if deploy && !slices.Equal(wanted, saved.Services) {
			if cfg.Catalog, err = replaceService(saved, wanted, cfg.Workers); err != nil {
				return nil, nil, err
			}
			if err := store.Save(ctx, leader, cfg.Catalog); err != nil {
				return nil, nil, fmt.Errorf("deployment uncertain, start again to verify: %w", err)
			}
		}
	}
	c, err := New(cfg)
	if err != nil {
		return nil, nil, err
	}
	return c, &Scheduler{controller: c, store: store, started: c.now()}, nil
}

// replaceService drops the old placements, so all old replicas stop before new
// ones are placed. There is no rolling update in v1.
func replaceService(old Catalog, wanted []Service, workers map[string]netip.Addr) (Catalog, error) {
	next := Catalog{ClusterID: old.ClusterID, Generation: old.Generation + 1, Services: wanted, Placements: []Placement{}}
	if err := next.validate(workers); err != nil {
		return Catalog{}, err
	}
	if wanted[0].ID == old.Services[0].ID && wanted[0].Revision <= old.Services[0].Revision {
		return Catalog{}, fmt.Errorf("service %s changed: raise its revision above %d", wanted[0].ID, old.Services[0].Revision)
	}
	return next, nil
}

// plan preserves existing slots when possible and reserves capacity for each
// selection before deciding where to put the next replica.
func plan(cat Catalog, capacity map[string]Capacity) Catalog {
	spec := cat.Services[0]
	ids := slices.Sorted(maps.Keys(capacity))
	counts := map[string]int{}
	fits := func(id string) bool {
		cap := capacity[id]
		return counts[id] < cap.CPUMilli/spec.CPUMilli && counts[id] < cap.MemoryMiB/spec.MemoryMiB
	}
	next := cat
	next.Placements = []Placement{}
	var missing []string
	used := map[string]bool{}
	for _, p := range cat.Placements {
		used[p.Slot] = true
		if fits(p.WorkerID) {
			counts[p.WorkerID]++
			next.Placements = append(next.Placements, p)
		} else {
			missing = append(missing, p.Slot)
		}
	}
	for i := 1; len(used) < spec.Replicas; i++ {
		slot := fmt.Sprintf("%s-%d", spec.ID, i)
		if !used[slot] {
			missing = append(missing, slot)
			used[slot] = true
		}
	}
	for _, slot := range missing {
		best := ""
		for _, id := range ids {
			if fits(id) && (best == "" || counts[id] < counts[best]) {
				best = id
			}
		}
		if best == "" {
			break
		}
		counts[best]++
		next.Placements = append(next.Placements, Placement{Slot: slot, ServiceID: spec.ID, WorkerID: best, ReplicaID: rand.Text()})
	}
	if !slices.Equal(cat.Placements, next.Placements) {
		next.Generation++
	}
	return next
}

func (c *Controller) schedulingInput(leader int, term uint64) (Catalog, map[string]Capacity, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	// A delayed observation cannot establish leadership in a newer term.
	if term < c.dashboard.term {
		leader = 0
	}
	if leader != 0 {
		c.dashboard.term = term // terms without a confirmed leader prove nothing
	}
	c.dashboard.quorum = leader != 0
	c.dashboard.leader = nil
	if leader != 0 {
		c.dashboard.leader = &leader
	}
	cap := map[string]Capacity{}
	now := c.now()
	for id, w := range c.workers {
		if !w.quarantined && now.Before(w.until) {
			cap[id] = w.report.Capacity
		}
	}
	return c.catalog, cap, leader
}

func (s *Scheduler) Step(ctx context.Context) error {
	if s.blocked != nil {
		return s.blocked
	}
	leader, term := s.store.Observe(ctx)
	c := s.controller
	current, cap, leader := c.schedulingInput(leader, term)
	if leader == 0 {
		return ErrNoQuorum
	}
	if s.pending != nil {
		saved, found, err := s.store.Load(ctx, leader)
		if err != nil {
			return err
		}
		switch {
		case found && reflect.DeepEqual(saved, *s.pending):
			return s.publish()
		case found && reflect.DeepEqual(saved, current):
		// Retry the exact same document below, including its replica IDs.
		default:
			s.blocked = errors.New("catalog changed during write recovery, operator review required")
			return s.blocked
		}
	} else {
		if len(cap) == 0 || (len(cap) < len(c.inventory) && c.now().Sub(s.started) < 6*time.Second) {
			return nil
		}
		next := plan(current, cap)
		if current.Generation == next.Generation {
			return nil
		}
		if err := next.validate(c.inventory); err != nil {
			return err
		}
		s.pending = &next
	}
	if err := s.store.Save(ctx, leader, *s.pending); err != nil {
		c.schedulingInput(0, term)
		return err
	}
	return s.publish()
}

func (s *Scheduler) publish() error {
	if err := s.controller.Apply(*s.pending); err != nil {
		s.blocked = err
		return err
	}
	s.pending = nil
	return nil
}

func (s *Scheduler) Run(ctx context.Context, report func(error)) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var last string
	for ctx.Err() == nil {
		err := s.Step(ctx)
		if err == nil {
			last = ""
		} else if err.Error() != last && ctx.Err() == nil {
			report(err)
			last = err.Error()
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

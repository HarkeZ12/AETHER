package agent

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/HarkeZ12/AETHER/internal/runtime"
)

const (
	// Reporting more often would not speed up a failover: work arrives sooner,
	// but the lost worker's last sign of life is also more recent.
	reportEvery   = 2 * time.Second
	reportTimeout = 2 * time.Second
	// minReportGap collects changes that happen together into one report.
	minReportGap = 50 * time.Millisecond
)

// Errors a Send function returns for the controller's refusals. Any other error
// means that there was no usable answer.
var (
	ErrStale      = errors.New("the controller already has a newer report")
	ErrQuarantine = errors.New("the controller quarantined this worker until an operator resolves the conflict")
)

// membership is what this worker accepted from its controller. It is on disk
// before the agent acts on it.
type membership struct {
	ClusterID   string       `json:"clusterId"`
	VMBootID    string       `json:"vmBootId"`
	Generation  uint64       `json:"generation"`
	Assignments []Assignment `json:"assignments"`
}

// LinkConfig configures a link.
type LinkConfig struct {
	BootID   string // unique to this agent process
	VMBootID string // unique to this start of the machine
	Capacity Capacity
	Send     func(context.Context, Report) (Desired, error)
}

// Link connects an agent to its controller: it reports what the agent observes
// and passes on what the controller wants.
type Link struct {
	LinkConfig
	agent    *Agent
	accepted *membership // nil until this worker joins a cluster
	conflict *Conflict   // not yet delivered
	seq      uint64
	problem  string // last logged, so that a long outage is one line
}

// NewLink restores what the worker accepted earlier. If only the agent
// restarted, that set stays in force. If the machine restarted, the set may be
// out of date, for example because the replicas moved while it was off, so
// nothing runs until the controller confirms it.
func NewLink(a *Agent, c LinkConfig) (*Link, error) {
	l := &Link{LinkConfig: c, agent: a}
	data, err := os.ReadFile(l.path())
	if os.IsNotExist(err) {
		return l, nil
	}
	if err != nil {
		return nil, err
	}
	var m membership
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("read %s: %w", l.path(), err)
	}
	if m.ClusterID == "" || m.Generation == 0 {
		return nil, fmt.Errorf("%s is incomplete", l.path())
	}
	l.accepted = &m
	if m.VMBootID != c.VMBootID {
		a.Log.Info("the machine restarted, waiting for the controller", "generation", m.Generation)
		return l, nil
	}
	return l, a.SetDesired(m.Assignments)
}

func (l *Link) path() string { return filepath.Join(l.agent.Dir, "membership.json") }

// Run reports until ctx ends: at once, after every change and every 2 seconds.
func (l *Link) Run(ctx context.Context) {
	// A first report without readiness would needlessly take healthy replicas out
	// of routing when only the agent restarted.
	for limit := time.Now().Add(checkTimeout + interval); !l.agent.observed() && time.Now().Before(limit); {
		if !sleep(ctx, 20*time.Millisecond) {
			return
		}
	}
	for {
		next := time.After(reportEvery)
		l.exchange(ctx)
		if !sleep(ctx, minReportGap) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-l.agent.Changed():
		case <-next:
		}
	}
}

func sleep(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

func (l *Link) exchange(ctx context.Context) {
	sendCtx, cancel := context.WithTimeout(ctx, reportTimeout)
	defer cancel()
	desired, err := l.Send(sendCtx, l.report())
	switch {
	case err == nil:
		err = l.accept(desired)
	case errors.Is(err, ErrQuarantine):
		// Delivered, and the controller remembers it. Repeating it would get this
		// worker quarantined again after an operator resolved the conflict.
		l.conflict = nil
	}
	if ctx.Err() != nil {
		return
	}
	problem := ""
	if err != nil {
		problem = err.Error()
	}
	if problem != l.problem {
		if err != nil {
			l.agent.Log.Warn("keeping the accepted assignments", "error", err)
		} else {
			l.agent.Log.Info("the controller answers again")
		}
		l.problem = problem
	}
}

func (l *Link) report() Report {
	l.seq++
	r := Report{
		BootID: l.BootID, VMBootID: l.VMBootID, Seq: l.seq, Capacity: l.Capacity,
		Replicas: []Status{}, Conflict: l.conflict,
	}
	if l.accepted != nil {
		r.ClusterID, r.AcceptedGeneration = &l.accepted.ClusterID, l.accepted.Generation
		r.Replicas = append(r.Replicas, l.agent.Statuses()...)
	}
	return r
}

// accept checks an answer against what was accepted before. Only a newer set, or
// the same one again, may take effect.
func (l *Link) accept(d Desired) error {
	// A missing array must not be read as an empty one, which stops everything.
	if d.ClusterID == "" || d.Generation == 0 || d.Assignments == nil {
		return errors.New("incomplete answer from the controller")
	}
	old := l.accepted
	if old != nil {
		differs := !sameAssignments(old.Assignments, d.Assignments)
		if d.ClusterID != old.ClusterID || (d.Generation == old.Generation && differs) {
			l.conflict = &Conflict{d.ClusterID, d.Generation}
			return fmt.Errorf("generation %d of cluster %s contradicts the accepted generation %d of cluster %s",
				d.Generation, d.ClusterID, old.Generation, old.ClusterID)
		}
		if d.Generation < old.Generation {
			return nil // delayed, already superseded
		}
		for _, was := range old.Assignments {
			for _, is := range d.Assignments {
				was.Service.Replicas = is.Service.Replicas // may change alone
				if was.ReplicaID == is.ReplicaID && was != is {
					return fmt.Errorf("replica %s changed without a new ID", is.ReplicaID)
				}
			}
		}
	}
	if err := validate(d.Assignments); err != nil {
		return err
	}
	m := &membership{d.ClusterID, l.VMBootID, d.Generation, d.Assignments}
	if old == nil || !reflect.DeepEqual(old, m) {
		data, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			return err
		}
		if err := runtime.ReplaceFile(l.path(), data); err != nil {
			return err
		}
		l.agent.Log.Info("accepted", "cluster", m.ClusterID, "generation", m.Generation, "replicas", len(m.Assignments))
	}
	l.accepted, l.conflict = m, nil
	return l.agent.SetDesired(m.Assignments)
}

func sameAssignments(x, y []Assignment) bool {
	order := func(a, b Assignment) int { return cmp.Compare(a.ReplicaID, b.ReplicaID) }
	return slices.Equal(slices.SortedFunc(slices.Values(x), order), slices.SortedFunc(slices.Values(y), order))
}

// MachineBootID returns the kernel's ID for this start of the machine.
func MachineBootID() (string, error) {
	data, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(data)), err
}

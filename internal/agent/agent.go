// Package agent keeps the replicas assigned to this worker running.
//
// It works by reconciliation: again and again it compares what should run with
// what does run and corrects the difference. It never relies on remembering
// what it did before, so a restarted agent simply continues.
package agent

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/HarkeZ12/AETHER/internal/runtime"
)

const (
	interval = 200 * time.Millisecond

	firstDelay = time.Second
	maxDelay   = 30 * time.Second
	// stableAfter is how long a replica must run before earlier failures are
	// forgotten and the delays start small again.
	stableAfter = 30 * time.Second
)

// Runtime is what the agent needs from package runtime. Tests replace it.
type Runtime interface {
	Start(runtime.Spec) (runtime.Instance, runtime.Result, error)
	List() ([]runtime.Instance, error)
	Stop(id string) error
	Remove(id string) error
	Cleanup() ([]string, error)
}

// Config configures an agent.
type Config struct {
	Runtime Runtime
	Dir     string // the agent's own state
	Secrets string // directory with <service>.json files
	Log     *slog.Logger
	// Check reports whether an application says it is ready.
	Check func(ctx context.Context, url string) bool
}

// record is what the agent must remember about a replica across restarts.
type record struct {
	HostPort    int       `json:"hostPort"`
	Launched    bool      `json:"launched"`
	Restarts    int       `json:"restarts"`
	Failures    int       `json:"failures"` // since it was last stable
	NextAttempt time.Time `json:"nextAttempt"`
	Current     string    `json:"current"`  // the running instance
	Previous    string    `json:"previous"` // the last ended one, kept for its log
	LastExit    *Exit     `json:"lastExit"`
	LastRun     string    `json:"lastRun"` // the instance LastExit is about, if any
}

// Agent runs replicas on one worker.
type Agent struct {
	Config
	lock *os.File

	// Used only by the goroutine that calls step.
	records map[string]*record
	saved   []byte
	probes  map[string]context.CancelFunc // by instance
	problem map[string]string             // last logged, by what failed

	mu       sync.Mutex
	desired  map[string]Assignment // nil until known
	ready    map[string]bool       // by instance
	stopping map[string]bool       // by instance
	statuses []Status
	stepped  bool // statuses reflect the desired set
	changed  chan struct{}
	wake     chan struct{} // the desired set changed
	probing  sync.WaitGroup
}

// New loads the agent's state. Only one agent may use a directory at a time.
func New(c Config) (*Agent, error) {
	if err := os.MkdirAll(c.Dir, 0o700); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(c.Dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, errors.New("another agent is already running")
	}
	a := &Agent{
		Config: c, lock: lock,
		records: map[string]*record{}, probes: map[string]context.CancelFunc{},
		ready: map[string]bool{}, stopping: map[string]bool{},
		changed: make(chan struct{}, 1), wake: make(chan struct{}, 1),
		problem: map[string]string{},
	}
	a.saved, err = os.ReadFile(a.statePath())
	if err == nil {
		err = json.Unmarshal(a.saved, &a.records)
	} else if os.IsNotExist(err) {
		err = nil
	}
	if err != nil {
		lock.Close()
		return nil, fmt.Errorf("read agent state: %w", err)
	}
	for _, r := range a.records {
		// The clock was set back since. Waiting it out could take hours.
		if time.Until(r.NextAttempt) > maxDelay {
			r.NextAttempt = time.Now()
		}
	}
	return a, nil
}

func (a *Agent) statePath() string { return filepath.Join(a.Dir, "replicas.json") }

// Close releases the directory.
func (a *Agent) Close() error { return a.lock.Close() }

// SetDesired replaces the complete set of replicas that should run here. An
// invalid set is refused as a whole and the previous one stays.
func (a *Agent) SetDesired(assignments []Assignment) error {
	if err := validate(assignments); err != nil {
		return err
	}
	desired := map[string]Assignment{}
	for _, as := range assignments {
		desired[as.ReplicaID] = as
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.desired == nil || !maps.Equal(a.desired, desired) {
		signal(a.wake)
	}
	a.desired = desired
	return nil
}

// Statuses returns the observed state of all assigned replicas.
func (a *Agent) Statuses() []Status {
	a.mu.Lock()
	defer a.mu.Unlock()
	statuses := slices.Clone(a.statuses)
	for i, s := range statuses {
		statuses[i].Ready = s.State == Running && a.ready[*s.InstanceID]
	}
	return statuses
}

// Changed receives a value after the statuses changed.
func (a *Agent) Changed() <-chan struct{} { return a.changed }

func (a *Agent) notify() { signal(a.changed) }

func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default: // one is already waiting
	}
}

// report logs an error that can come back in every step only when it changes.
func (a *Agent) report(what, message string, err error) {
	text := ""
	if err != nil {
		text = err.Error()
	}
	if text != "" && text != a.problem[what] {
		a.Log.Error(message, "error", err)
	}
	if text == "" {
		delete(a.problem, what)
	} else {
		a.problem[what] = text
	}
}

// observed reports whether the agent has looked at every replica, including its
// readiness, since it started.
func (a *Agent) observed() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.desired == nil {
		return true
	}
	return a.stepped && !slices.ContainsFunc(a.statuses, func(s Status) bool {
		if _, assigned := a.desired[s.ReplicaID]; !assigned || s.State != Running {
			return false
		}
		_, checked := a.ready[*s.InstanceID]
		return !checked
	})
}

// Run reconciles until ctx ends. The replicas keep running afterwards.
func (a *Agent) Run(ctx context.Context) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		a.step(ctx)
		select {
		case <-ctx.Done():
			for _, cancel := range a.probes {
				cancel()
			}
			a.probing.Wait()
			return
		case <-ticker.C:
		case <-a.wake:
		}
	}
}

// step compares once and corrects.
func (a *Agent) step(ctx context.Context) {
	a.mu.Lock()
	desired := a.desired
	a.mu.Unlock()
	if desired == nil {
		return // not knowing what should run is no reason to stop anything
	}
	instances, err := a.Runtime.List()
	a.report("list", "cannot read all instances", err)
	if err != nil && instances == nil {
		return // knowing nothing, it could only start duplicates
	}
	for id := range desired {
		if a.records[id] == nil {
			a.records[id] = &record{}
		}
	}

	alive := a.observe(desired, instances)
	for _, id := range slices.Sorted(maps.Keys(desired)) {
		if _, ok := alive[id]; !ok && !time.Now().Before(a.records[id].NextAttempt) {
			if i, ok := a.launch(desired[id], instances); ok {
				alive[id] = i
			}
		}
	}
	a.forget(desired, instances)
	a.probe(ctx, desired, alive)
	a.save()
	a.publish(desired, alive, instances)
}

// observe matches the instances to the assigned replicas, records ends and gets
// rid of instances that should not exist. It returns the running replicas.
func (a *Agent) observe(desired map[string]Assignment, instances []runtime.Instance) map[string]runtime.Instance {
	alive := map[string]runtime.Instance{}
	found := map[string]bool{}
	lost := false
	// The known instance comes first, so that it wins against a duplicate.
	instances = slices.Clone(instances)
	slices.SortStableFunc(instances, func(x, y runtime.Instance) int {
		return cmp.Compare(a.rank(x), a.rank(y))
	})
	for _, i := range instances {
		if i.Replica == "" {
			continue // started by hand, not ours
		}
		found[i.ID] = true
		if _, ok := desired[i.Replica]; !ok {
			a.dispose(i, "not assigned")
			continue
		}
		r := a.records[i.Replica]
		_, taken := alive[i.Replica]
		switch {
		case i.Running && taken:
			a.dispose(i, "duplicate")
		case i.Running:
			alive[i.Replica] = i
			if r.Current != i.ID { // started just before the agent was killed
				r.Current, r.HostPort, r.Launched = i.ID, i.Port.Host, true
				a.Log.Info("adopted", "replica", i.Replica, "instance", i.ID)
			}
			if time.Since(i.Started) >= stableAfter {
				r.Failures = 0
			}
		case r.Current == i.ID:
			a.recordEnd(i.Replica, r, exitOf(i), i.ID)
			if r.Previous != "" {
				a.remove(r.Previous)
			}
			r.Previous = i.ID
			lost = lost || i.Result == nil
		case r.Previous != i.ID:
			a.remove(i.ID)
		}
	}
	for id := range desired {
		if r := a.records[id]; r.Current != "" && !found[r.Current] {
			a.recordEnd(id, r, Exit{Reason: runtime.Exited, At: time.Now()}, r.Current) // removed by hand
		}
	}
	if lost {
		if _, err := a.Runtime.Cleanup(); err != nil {
			a.Log.Error("cannot clean up", "error", err)
		}
	}
	return alive
}

func (a *Agent) rank(i runtime.Instance) int {
	if r := a.records[i.Replica]; r != nil && r.Current == i.ID {
		return 0
	}
	return 1
}

func exitOf(i runtime.Instance) Exit {
	if i.Result == nil {
		return Exit{Reason: runtime.Exited, At: time.Now()} // its supervisor was killed
	}
	return Exit{Reason: i.Result.Reason, ExitCode: &i.Result.Code, At: *i.Finished}
}

// recordEnd notes that a replica ended, or could not start and has no instance,
// and when to try again.
func (a *Agent) recordEnd(id string, r *record, e Exit, instance string) {
	e.At = e.At.UTC()
	delay := min(firstDelay<<min(r.Failures, 10), maxDelay)
	r.Current, r.LastExit, r.LastRun = "", &e, instance
	r.Failures++
	r.NextAttempt = time.Now().Add(delay)
	attrs := []any{"replica", id, "reason", e.Reason, "retryIn", delay.String()}
	if e.ExitCode != nil {
		attrs = append(attrs, "exitCode", *e.ExitCode)
	}
	a.Log.Warn("ended", attrs...)
}

func (a *Agent) launch(as Assignment, instances []runtime.Instance) (runtime.Instance, bool) {
	r := a.records[as.ReplicaID]
	if r.Launched {
		r.Restarts++
	}
	r.Launched = true
	instance, result, err := func() (runtime.Instance, runtime.Result, error) {
		failed := runtime.Result{Reason: runtime.StartFailed}
		if r.HostPort == 0 {
			if r.HostPort = a.freePort(instances); r.HostPort == 0 {
				return runtime.Instance{}, failed, errors.New("no free port")
			}
		}
		env, err := a.environment(as)
		if err != nil {
			return runtime.Instance{}, failed, err
		}
		return a.Runtime.Start(runtime.Spec{
			Hostname: as.ReplicaID[:min(len(as.ReplicaID), 64)], // the kernel's limit
			Image:    as.Service.Image,
			Replica:  as.ReplicaID,
			Env:      env,
			Limits:   runtime.Limits{CPUMilli: as.Service.CPUMilli, MemoryMiB: as.Service.MemoryMiB},
			Port:     runtime.Port{Host: r.HostPort, App: as.Service.Port},
		})
	}()
	if err != nil {
		a.Log.Error("cannot start", "replica", as.ReplicaID, "error", err)
		a.recordEnd(as.ReplicaID, r, Exit{Reason: cmp.Or(result.Reason, runtime.StartFailed), At: time.Now()}, "")
		return instance, false
	}
	r.Current = instance.ID
	a.Log.Info("started", "replica", as.ReplicaID, "instance", instance.ID, "port", r.HostPort, "restarts", r.Restarts)
	return instance, true
}

// freePort returns the lowest port no replica or instance has, or 0.
func (a *Agent) freePort(instances []runtime.Instance) int {
	used := map[int]bool{}
	for _, r := range a.records {
		used[r.HostPort] = true
	}
	for _, i := range instances {
		used[i.Port.Host] = true
	}
	for p := runtime.FirstPort; p <= runtime.LastPort; p++ {
		if !used[p] {
			return p
		}
	}
	return 0
}

// environment adds the service's secrets from a file only root can read.
func (a *Agent) environment(as Assignment) (map[string]string, error) {
	env := map[string]string{}
	path := filepath.Join(a.Secrets, as.Service.ID+".json")
	info, err := os.Stat(path)
	switch {
	case os.IsNotExist(err): // the service has none
	case err != nil:
		return nil, err
	case info.Mode().Perm()&0o077 != 0:
		return nil, fmt.Errorf("%s must be readable by its owner only", path)
	default:
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if json.Unmarshal(data, &env) != nil {
			// The parser's message could quote a part of the secret.
			return nil, fmt.Errorf("%s must be a JSON object of strings", path)
		}
	}
	env["AETHER_REPLICA_ID"] = as.ReplicaID
	return env, nil
}

// dispose stops an instance in the background, since that can take a while, and
// removes it once it has ended.
func (a *Agent) dispose(i runtime.Instance, why string) {
	a.mu.Lock()
	busy := a.stopping[i.ID]
	if !busy && i.Running {
		a.stopping[i.ID] = true
	}
	a.mu.Unlock()
	if busy {
		return
	}
	if !i.Running {
		a.remove(i.ID)
		return
	}
	a.Log.Info("stopping", "replica", i.Replica, "instance", i.ID, "why", why)
	go func() {
		if err := a.Runtime.Stop(i.ID); err != nil {
			a.Log.Error("cannot stop", "instance", i.ID, "error", err)
		}
		a.mu.Lock()
		defer a.mu.Unlock()
		delete(a.stopping, i.ID) // the next step removes it, or tries again
	}()
}

func (a *Agent) remove(id string) {
	err := a.Runtime.Remove(id)
	if errors.Is(err, runtime.ErrNotFound) {
		err = nil
	}
	a.report("remove "+id, "cannot remove an instance", err)
}

// forget drops records of replicas that are neither assigned nor present.
func (a *Agent) forget(desired map[string]Assignment, instances []runtime.Instance) {
	for id := range a.records {
		_, wanted := desired[id]
		present := slices.ContainsFunc(instances, func(i runtime.Instance) bool { return i.Replica == id })
		if !wanted && !present {
			delete(a.records, id)
		}
	}
}

func (a *Agent) save() {
	data, err := json.MarshalIndent(a.records, "", "  ")
	if err == nil && !bytes.Equal(data, a.saved) {
		if err = runtime.ReplaceFile(a.statePath(), data); err == nil {
			a.saved = data
		}
	}
	a.report("save", "cannot save state", err)
}

func (a *Agent) publish(desired map[string]Assignment, alive map[string]runtime.Instance, instances []runtime.Instance) {
	statuses := []Status{}
	for _, id := range slices.Sorted(maps.Keys(desired)) {
		r := a.records[id]
		s := Status{ReplicaID: id, State: Starting, Restarts: r.Restarts}
		if r.LastExit != nil {
			e := *r.LastExit
			s.LastExit = &e
			s.State = Backoff
			if r.LastRun != "" {
				run := r.LastRun
				s.InstanceID = &run
			}
		}
		if r.HostPort != 0 {
			port := r.HostPort
			s.HostPort = &port
		}
		if i, ok := alive[id]; ok {
			s.InstanceID, s.State = &i.ID, Running
		}
		statuses = append(statuses, s)
	}
	// Replicas that are no longer assigned but still stopping.
	for _, i := range instances {
		known := slices.ContainsFunc(statuses, func(s Status) bool { return s.ReplicaID == i.Replica })
		if i.Replica == "" || !i.Running || known {
			continue
		}
		s := Status{ReplicaID: i.Replica, InstanceID: &i.ID, State: Running}
		if i.Port.Host != 0 {
			s.HostPort = &i.Port.Host
		}
		if r := a.records[i.Replica]; r != nil {
			s.Restarts, s.LastExit = r.Restarts, r.LastExit
		}
		statuses = append(statuses, s)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !reflect.DeepEqual(a.statuses, statuses) {
		a.notify()
	}
	a.statuses, a.stepped = statuses, true
}

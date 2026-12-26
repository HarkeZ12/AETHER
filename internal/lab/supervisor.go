package lab

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Driver must honor cancellation. Restore is idempotent even for partially
// applied work and returns success only after baseline health is verified.
type Driver interface {
	Apply(context.Context, Experiment) error
	Restore(context.Context, Experiment) error
}

type record struct {
	Body []byte
	Op   Experiment
}

type journal struct {
	Current    string
	Operations map[string]record
}

var (
	ErrKeyReused   = errors.New("idempotency key reused with a different request")
	ErrUnavailable = errors.New("the lab is busy or not healthy")
)

// restoreTimeout includes starting a stopped VM.
const restoreTimeout = 90 * time.Second

type Supervisor struct {
	mu     sync.Mutex
	path   string
	driver Driver
	state  journal
	lease  time.Time
	now    func() time.Time

	// The rest can be read while Apply or Restore holds mu for a long time.
	viewMu sync.Mutex
	views  map[string]Experiment
	latest string
}

// set updates an operation and what others see of it. The caller holds mu.
func (s *Supervisor) set(key string, r record) {
	s.state.Operations[key] = r
	s.viewMu.Lock()
	defer s.viewMu.Unlock()
	s.views[r.Op.ID] = r.Op
	if key == s.state.Current {
		s.latest = r.Op.ID
	}
}

// Find returns an experiment, or the latest one for an empty ID.
func (s *Supervisor) Find(id string) (Experiment, bool) {
	s.viewMu.Lock()
	defer s.viewMu.Unlock()
	if id == "" {
		id = s.latest
	}
	op, ok := s.views[id]
	return op, ok
}

// Open restores unfinished work before accepting requests after a restart.
// A failed restoration stays locked until an explicit Restore succeeds.
func Open(path string, driver Driver) (*Supervisor, error) {
	if driver == nil || path == "" {
		return nil, errors.New("journal path and driver required")
	}
	s := &Supervisor{path: path, driver: driver, now: time.Now, views: map[string]Experiment{}, state: journal{Operations: map[string]record{}}}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(raw, &s.state); err != nil || s.state.Operations == nil {
		return nil, errors.New("invalid supervisor journal")
	}
	// JSON numbers in an interface decode as float64. Restore the same
	// concrete voter ID type that Resolve passes to the driver before restart.
	for key, entry := range s.state.Operations {
		if entry.Op.Action == "stopLeader" || entry.Op.Action == "isolateVoter" {
			id, ok := entry.Op.Target.(float64)
			if !ok || (id != 1 && id != 2 && id != 3) {
				return nil, errors.New("invalid voter in supervisor journal")
			}
			entry.Op.Target = int(id)
			s.set(key, entry)
		}
	}
	for key, entry := range s.state.Operations {
		s.set(key, entry)
	}
	if key := s.state.Current; key != "" {
		entry, ok := s.state.Operations[key]
		if !ok || entry.Op.ID == "" {
			return nil, errors.New("missing active experiment")
		}
		if entry.Op.State != "failed" {
			return s, s.Restore()
		}
	}
	return s, nil
}

// Persist the deadline before invoking the driver. Rename in one directory.
func (s *Supervisor) persist() error {
	dir := filepath.Dir(s.path)
	temp, err := os.CreateTemp(dir, ".supervisor-*")
	if err != nil {
		return err
	}
	defer os.Remove(temp.Name())
	err = json.NewEncoder(temp).Encode(s.state)
	if err == nil {
		err = temp.Sync()
	}
	if err = errors.Join(err, temp.Close()); err != nil {
		return err
	}
	if err = os.Rename(temp.Name(), s.path); err != nil {
		return err
	}
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func (s *Supervisor) renewLocked(now time.Time) { s.lease = now.Add(15 * time.Second) }

// Renew is called by the authenticated session owner only.
func (s *Supervisor) Renew() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	if s.state.Current == "" || !now.Before(s.lease) {
		return false
	}
	s.renewLocked(now)
	return true
}

func (s *Supervisor) Start(ctx context.Context, key string, body []byte, b Baseline) (Experiment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if key == "" || len(key) > 128 || len(body) > 4096 {
		return Experiment{}, ErrInvalid
	}
	if old, ok := s.state.Operations[key]; ok {
		if !bytes.Equal(old.Body, body) {
			return Experiment{}, ErrKeyReused
		}
		return old.Op, nil
	}
	if err := ctx.Err(); err != nil {
		return Experiment{}, err
	}
	if s.state.Current != "" || !b.Healthy {
		return Experiment{}, ErrUnavailable
	}
	now := s.now()
	op, err := Resolve(body, b, now)
	if err != nil {
		return Experiment{}, err
	}
	op.ID = rand.Text()
	s.renewLocked(now)
	s.state.Current = key
	entry := record{bytes.Clone(body), op}
	s.set(key, entry)
	if err = s.persist(); err != nil {
		delete(s.state.Operations, key)
		s.state.Current = ""
		s.viewMu.Lock()
		delete(s.views, op.ID)
		s.latest = ""
		s.viewMu.Unlock()
		return Experiment{}, err
	}
	deadline := op.Deadline
	if s.lease.Before(deadline) {
		deadline = s.lease
	}
	bounded, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	// Persistence can outlast the request or the experiment itself.
	if err = bounded.Err(); err == nil {
		err = s.driver.Apply(bounded, op)
	}
	if err == nil {
		err = bounded.Err()
	}
	if err == nil {
		entry.Op.State = "active"
		s.set(key, entry)
		err = s.persist()
	}
	if err != nil {
		return Experiment{}, errors.Join(err, s.restoreLocked())
	}
	return entry.Op, nil
}

func (s *Supervisor) Restore() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.restoreLocked()
}

// Reset restores the whole lab, whether or not an experiment is known.
func (s *Supervisor) Reset() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.Current != "" {
		return s.restoreLocked()
	}
	ctx, cancel := context.WithTimeout(context.Background(), restoreTimeout)
	defer cancel()
	return s.driver.Restore(ctx, Experiment{})
}

func (s *Supervisor) restoreLocked() error {
	key := s.state.Current
	if key == "" {
		return nil
	}
	entry := s.state.Operations[key]
	entry.Op.State = "restoring"
	s.set(key, entry)
	saveErr := s.persist()
	ctx, cancel := context.WithTimeout(context.Background(), restoreTimeout)
	defer cancel()
	err := s.driver.Restore(ctx, entry.Op)
	entry.Op.State = "failed"
	if err == nil {
		entry.Op.State = "restored"
		s.state.Current = ""
	}
	s.set(key, entry)
	return errors.Join(saveErr, err, s.persist())
}

func (s *Supervisor) check() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.Current == "" {
		return nil
	}
	op := s.state.Operations[s.state.Current].Op
	now := s.now()
	if op.State == "active" && (!now.Before(op.Deadline) || !now.Before(s.lease)) {
		return s.restoreLocked()
	}
	return nil
}

// Watch belongs in the independent supervisor process, outside the controller.
func (s *Supervisor) Watch(ctx context.Context) error {
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return s.Restore()
		case <-tick.C:
			if err := s.check(); err != nil {
				return err
			}
		}
	}
}

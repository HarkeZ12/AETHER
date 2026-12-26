package lab

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type fakeDriver struct {
	applied, restored      int
	failApply, failRestore bool
}

func (d *fakeDriver) Apply(context.Context, Experiment) error {
	d.applied++
	if d.failApply {
		return errors.New("partial apply")
	}
	return nil
}
func (d *fakeDriver) Restore(context.Context, Experiment) error {
	d.restored++
	if d.failRestore {
		return errors.New("health check failed")
	}
	return nil
}

func fixture(t *testing.T) ([][]byte, Baseline) {
	t.Helper()
	raw, err := os.ReadFile("../../docs/fixtures/experiments.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct{ Requests []json.RawMessage }
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	var bodies [][]byte
	for _, body := range doc.Requests {
		bodies = append(bodies, body)
	}
	return bodies, Baseline{Healthy: true, Leader: 2, Links: map[string]bool{"link12": true}, RunID: "r1", Rate: 10, RunDeadline: time.Now().Add(12 * time.Second)}
}
func setup(t *testing.T) (*Supervisor, *fakeDriver) {
	t.Helper()
	d := new(fakeDriver)
	s, err := Open(filepath.Join(t.TempDir(), "state.json"), d)
	if err != nil {
		t.Fatal(err)
	}
	return s, d
}

func TestExperiments(t *testing.T) {
	inputs, b := fixture(t)
	if len(inputs) != 7 {
		t.Fatal(len(inputs))
	}
	for _, raw := range inputs {
		s, d := setup(t)
		now := time.Now()
		s.now = func() time.Time { return now }
		op, err := s.Start(t.Context(), "op", raw, b)
		if err != nil || op.State != "active" {
			t.Fatal(err)
		}
		if op.Action == "trafficSpike" && !op.Deadline.Equal(b.RunDeadline) {
			t.Fatal("spike outlasted run")
		}
		if op.Action == "stopLeader" && op.Target != 2 {
			t.Fatal(op)
		}
		changed := b
		changed.Leader = 1
		replay, err := s.Start(t.Context(), "op", raw, changed)
		if err != nil || replay != op || d.applied != 1 {
			t.Fatal("replayed side effect")
		}
		if _, err := s.Start(t.Context(), "op", []byte("{}"), b); err == nil {
			t.Fatal("accepted conflicting request")
		}
		if _, err := s.Start(t.Context(), "another", raw, b); err == nil {
			t.Fatal("overlap")
		}
		now = now.Add(10 * time.Second)
		if !s.Renew() {
			t.Fatal("renew failed")
		}
		now = op.Deadline
		if err := s.check(); err != nil || d.restored != 1 {
			t.Fatal(err)
		}
		if err := s.Restore(); err != nil || d.restored != 1 {
			t.Fatal("double restoration")
		}
	}
}

func TestLimits(t *testing.T) {
	_, b := fixture(t)
	for _, raw := range []string{
		`{"action":"stopWorker","target":"host","durationSeconds":1}`,
		`{"action":"stopWorker","target":"w2","durationSeconds":61}`,
		`{"action":"stopLeader","target":2,"durationSeconds":1}`,
		`{"action":"isolateVoter","target":"1","durationSeconds":1}`,
		`{"action":"delayLink","target":"link12","delayMs":501,"durationSeconds":2}`,
		`{"action":"cpuPressure","target":"w1","percent":81,"durationSeconds":1}`,
		`{"action":"memoryPressure","target":"w2","percent":71,"durationSeconds":1}`,
		`{"action":"trafficSpike","target":"r1","rate":101,"durationSeconds":1}`,
		`{"action":"stopWorker","target":"w1","command":"x","durationSeconds":5}`,
	} {
		if _, err := Resolve([]byte(raw), b, time.Now()); !errors.Is(err, ErrInvalid) {
			t.Fatal(raw)
		}
	}
}

func TestRestartAndLockout(t *testing.T) {
	s, d := setup(t)
	input, b := fixture(t)
	if _, err := s.Start(t.Context(), "k", input[0], b); err != nil {
		t.Fatal(err)
	}
	d.failRestore = true
	recovered, err := Open(s.path, d)
	if err == nil || d.restored != 1 || recovered == nil {
		t.Fatal("missing recovery failure")
	}
	s, err = Open(s.path, d)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.Start(t.Context(), "k2", input[1], b); err == nil {
		t.Fatal("unhealthy lab reopened")
	}
	d.failRestore = false
	if err = s.Restore(); err != nil {
		t.Fatal(err)
	}
	if replay, err := s.Start(t.Context(), "k", input[0], b); err != nil || replay.State != "restored" || d.applied != 1 {
		t.Fatal("replayed old request")
	}
}

func TestLeaseExpiryAndPartialFailure(t *testing.T) {
	s, d := setup(t)
	now := time.Now()
	s.now = func() time.Time { return now }
	input, b := fixture(t)
	if _, err := s.Start(t.Context(), "k", input[0], b); err != nil {
		t.Fatal(err)
	}
	now = now.Add(15 * time.Second)
	if s.Renew() {
		t.Fatal("expired lease revived")
	}
	if err := s.check(); err != nil || d.restored != 1 {
		t.Fatal("lease expiry")
	}
	d.failApply = true
	if _, err := s.Start(t.Context(), "k2", input[0], b); err == nil || d.restored != 2 {
		t.Fatal("partial application did not restore")
	}
}

func TestFailClosedAndShutdown(t *testing.T) {
	s, d := setup(t)
	input, b := fixture(t)
	path := s.path
	s.path = filepath.Join(path, "absent", "journal")
	if _, err := s.Start(t.Context(), "op", input[1], b); err == nil || d.applied != 0 {
		t.Fatal("applied without a journal")
	}
	s.path = path
	if _, err := s.Start(t.Context(), "op", input[1], b); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Watch(ctx); err != nil || d.restored != 1 {
		t.Fatal("shutdown did not restore")
	}
}

func TestWatchRestoresWithoutController(t *testing.T) {
	s, d := setup(t)
	_, b := fixture(t)
	if _, err := s.Start(t.Context(), "short", []byte(`{"action":"stopWorker","target":"w1","durationSeconds":1}`), b); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.Watch(ctx) }()
	deadline := time.After(4 * time.Second)
	for {
		select {
		case <-deadline:
			t.Fatal("watchdog did not restore the experiment")
		case <-time.After(25 * time.Millisecond):
			s.mu.Lock()
			finished := s.state.Operations["short"].Op.State == "restored"
			s.mu.Unlock()
			if finished {
				cancel()
				if err := <-done; err != nil || d.restored != 1 {
					t.Fatal("watchdog", err)
				}
				return
			}
		}
	}
}

func TestRestoredLeaderTargetKeepsType(t *testing.T) {
	s, d := setup(t)
	inputs, b := fixture(t)
	original, err := s.Start(t.Context(), "op", inputs[1], b)
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := Open(s.path, d)
	if err != nil {
		t.Fatal(err)
	}
	replay, err := restarted.Start(t.Context(), "op", inputs[1], b)
	if err != nil || replay.Target != original.Target {
		t.Fatalf("target changed after restart: %T -> %T, err=%v", original.Target, replay.Target, err)
	}
}

func TestCanceledExperimentNeverApplied(t *testing.T) {
	s, d := setup(t)
	inputs, b := fixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := s.Start(ctx, "op", inputs[0], b)
	if !errors.Is(err, context.Canceled) || d.applied != 0 {
		t.Fatalf("canceled start: %d apply calls, %v", d.applied, err)
	}
}

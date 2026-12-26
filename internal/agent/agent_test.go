package agent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/HarkeZ12/AETHER/internal/runtime"
)

// fake is a runtime without processes. Inside synctest its clock is fake too.
type fake struct {
	mu        sync.Mutex
	instances []runtime.Instance
	starts    []time.Time
	specs     []runtime.Spec
	fail      runtime.Reason // if set, starting fails
	stopTime  time.Duration
	cleanups  int
	damaged   error // returned by List with the readable instances
}

func (f *fake) Start(s runtime.Spec) (runtime.Instance, runtime.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.starts = append(f.starts, time.Now())
	f.specs = append(f.specs, s)
	if f.fail != "" {
		return runtime.Instance{}, runtime.Result{Reason: f.fail, Code: 125}, errors.New("cannot start")
	}
	i := runtime.Instance{ID: fmt.Sprintf("i%d", len(f.starts)), Replica: s.Replica, Port: s.Port, Started: time.Now(), Running: true}
	f.instances = append(f.instances, i)
	return i, runtime.Result{}, nil
}

func (f *fake) List() ([]runtime.Instance, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]runtime.Instance{}, f.instances...), f.damaged
}

func (f *fake) Stop(id string) error {
	if !slices.Contains(f.running(), id) {
		return nil // like the real one
	}
	time.Sleep(f.stopTime)
	f.end(id, &runtime.Result{Reason: runtime.Exited, Code: 143})
	return nil
}

func (f *fake) end(id string, r *runtime.Result) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for n := range f.instances {
		if i := &f.instances[n]; i.ID == id {
			now := time.Now()
			i.Running, i.Finished, i.Result = false, &now, r
		}
	}
}

func (f *fake) Remove(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, i := range f.instances {
		if i.ID == id && i.Running {
			return errors.New("still running")
		}
	}
	f.instances = slices.DeleteFunc(f.instances, func(i runtime.Instance) bool { return i.ID == id })
	return nil
}

func (f *fake) Cleanup() ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cleanups++
	return nil, nil
}

func (f *fake) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.starts)
}

func (f *fake) running() (ids []string) {
	list, _ := f.List()
	for _, i := range list {
		if i.Running {
			ids = append(ids, i.ID)
		}
	}
	return ids
}

func assignment(id string) Assignment {
	return Assignment{Slot: "slot-" + id, ReplicaID: id, Service: Service{
		ID: "tickets", Image: "tickets-v1", Port: 8080, CPUMilli: 500, MemoryMiB: 256, ReadinessPath: "/readyz"}}
}

// newAgent starts an agent. stop ends it but not the replicas.
func newAgent(t *testing.T, f *fake, dir string, desired ...string) (a *Agent, stop func()) {
	t.Helper()
	a, err := New(Config{
		Runtime: f, Dir: dir, Secrets: dir, Log: slog.New(slog.DiscardHandler),
		Check: func(context.Context, string) bool { return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	set(t, a, desired...)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); a.Run(ctx) }()
	return a, func() { cancel(); <-done; a.Close() }
}

func set(t *testing.T, a *Agent, ids ...string) {
	t.Helper()
	assignments := []Assignment{}
	for _, id := range ids {
		assignments = append(assignments, assignment(id))
	}
	if err := a.SetDesired(assignments); err != nil {
		t.Fatal(err)
	}
}

// settle gives the agent a few rounds.
func settle() { time.Sleep(3 * interval); synctest.Wait() }

func expect(t *testing.T, f *fake, want ...string) {
	t.Helper()
	if got := f.running(); !slices.Equal(got, want) {
		t.Fatalf("running %v, want %v", got, want)
	}
}

func TestRestartsAfterExit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{}
		a, stop := newAgent(t, f, t.TempDir(), "p1", "p2")
		defer stop()
		settle()
		expect(t, f, "i1", "i2")

		f.end("i1", &runtime.Result{Reason: runtime.OOMKilled, Code: 137})
		settle()
		s := a.Statuses()[0]
		if s.State != Backoff || *s.InstanceID != "i1" || s.Ready || s.Restarts != 0 ||
			s.LastExit.Reason != runtime.OOMKilled || *s.LastExit.ExitCode != 137 {
			t.Fatalf("while waiting: %+v", s)
		}
		time.Sleep(firstDelay)
		settle()
		expect(t, f, "i2", "i3")
		s = a.Statuses()[0]
		if s.State != Running || !s.Ready || s.Restarts != 1 || *s.HostPort != 22000 || s.LastExit == nil {
			t.Fatalf("after recovery: %+v", s)
		}
		if other := a.Statuses()[1]; other.Restarts != 0 || *other.HostPort != 22001 {
			t.Fatalf("the other replica: %+v", other)
		}
	})
}

func TestDelaysGrowAndReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{fail: runtime.ImageMissing}
		a, stop := newAgent(t, f, t.TempDir(), "p1")
		defer stop()
		time.Sleep(125 * time.Second)
		synctest.Wait()
		var delays []int
		for n := 1; n < f.count(); n++ {
			delays = append(delays, int(f.starts[n].Sub(f.starts[n-1]).Round(time.Second).Seconds()))
		}
		if want := []int{1, 2, 4, 8, 16, 30, 30, 30}; !slices.Equal(delays, want) {
			t.Fatalf("delays %v, want %v", delays, want)
		}
		s := a.Statuses()[0]
		if s.State != Backoff || s.LastExit.Reason != runtime.ImageMissing || s.LastExit.ExitCode != nil || s.Restarts != 8 {
			t.Fatalf("status %+v", s)
		}

		f.mu.Lock()
		f.fail = ""
		f.mu.Unlock()
		time.Sleep(maxDelay + stableAfter + time.Second) // starts, then becomes stable
		synctest.Wait()
		f.end(f.running()[0], &runtime.Result{Reason: runtime.Exited, Code: 1})
		ended := time.Now()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if d := f.starts[f.count()-1].Sub(ended); d < firstDelay || d > firstDelay+2*interval {
			t.Fatalf("restarted after %v, want about %v", d, firstDelay)
		}
	})
}

func TestRestartedAgentAdopts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, dir := &fake{}, t.TempDir()
		_, stop := newAgent(t, f, dir, "p1", "p2")
		settle()
		f.end("i2", &runtime.Result{Reason: runtime.Exited, Code: 3})
		settle()
		stop()
		expect(t, f, "i1")

		a, stop := newAgent(t, f, dir, "p1", "p2")
		defer stop()
		time.Sleep(firstDelay)
		settle()
		expect(t, f, "i1", "i3")
		// The end it saw before must not count twice.
		if s := a.Statuses()[1]; s.Restarts != 1 || *s.HostPort != 22001 || *s.LastExit.ExitCode != 3 {
			t.Fatalf("status %+v", s)
		}
	})
}

// The agent is killed after starting an instance but before saving that it did.
func TestAdoptsWithoutRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, dir := &fake{}, t.TempDir()
		_, stop := newAgent(t, f, dir, "p1")
		settle()
		stop()
		if err := os.Remove(filepath.Join(dir, "replicas.json")); err != nil {
			t.Fatal(err)
		}
		a, stop := newAgent(t, f, dir, "p1", "p2")
		defer stop()
		settle()
		expect(t, f, "i1", "i2")
		if p1, p2 := *a.Statuses()[0].HostPort, *a.Statuses()[1].HostPort; p1 != 22000 || p2 != 22001 {
			t.Fatalf("ports %d and %d", p1, p2)
		}
	})
}

func TestStopsDuplicateAndUnassigned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{stopTime: 5 * time.Second}
		a, stop := newAgent(t, f, t.TempDir(), "p1", "p2")
		defer stop()
		settle()
		f.Start(runtime.Spec{Replica: "p1", Port: runtime.Port{Host: 22005}}) // i3
		f.Start(runtime.Spec{})                                               // i4, started by hand
		set(t, a, "p1", "p3")
		settle()
		if s := a.Statuses()[2]; s.ReplicaID != "p2" || s.State != Running || s.Ready {
			t.Fatalf("while stopping: %+v", s)
		}
		// A slow stop must not hold up the new replica, nor give it a used port.
		expect(t, f, "i1", "i2", "i3", "i4", "i5")
		if s := a.Statuses()[1]; s.ReplicaID != "p3" || *s.HostPort != 22002 {
			t.Fatalf("status %+v", s)
		}
		time.Sleep(f.stopTime)
		settle()
		expect(t, f, "i1", "i4", "i5")
		if list, _ := f.List(); len(list) != 3 {
			t.Fatalf("records left: %+v", list)
		}
		set(t, a)
		time.Sleep(f.stopTime)
		settle()
		expect(t, f, "i4")
		if len(a.Statuses()) != 0 {
			t.Fatalf("statuses %+v", a.Statuses())
		}
	})
}

func TestLostInstanceIsCleanedUpAndReplaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{}
		a, stop := newAgent(t, f, t.TempDir(), "p1")
		defer stop()
		settle()
		f.end("i1", nil)
		settle()
		if e := a.Statuses()[0].LastExit; f.cleanups != 1 || e.ExitCode != nil || e.Reason != runtime.Exited {
			t.Fatalf("%d cleanups, last exit %+v", f.cleanups, e)
		}
		time.Sleep(firstDelay)
		settle()
		expect(t, f, "i2")
	})
}

func TestKeepsOnlyTheLastEndedInstance(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{}
		_, stop := newAgent(t, f, t.TempDir(), "p1")
		defer stop()
		for range 4 {
			settle()
			f.end(f.running()[0], &runtime.Result{Reason: runtime.Exited, Code: 1})
			time.Sleep(maxDelay)
		}
		settle()
		if list, _ := f.List(); len(list) != 2 || list[0].ID != "i4" || list[1].ID != "i5" {
			t.Fatalf("instances %+v", list)
		}
	})
}

func TestNothingHappensBeforeDesiredIsKnown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, dir := &fake{}, t.TempDir()
		_, stop := newAgent(t, f, dir, "p1")
		settle()
		stop()
		a, err := New(Config{Runtime: f, Dir: dir, Log: slog.New(slog.DiscardHandler)})
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		a.step(t.Context())
		expect(t, f, "i1")
	})
}

func TestReadinessNeverRestarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, dir := &fake{}, t.TempDir()
		var mu sync.Mutex
		healthy := true
		a, err := New(Config{Runtime: f, Dir: dir, Secrets: dir, Log: slog.New(slog.DiscardHandler),
			Check: func(_ context.Context, url string) bool {
				mu.Lock()
				defer mu.Unlock()
				return healthy && url == "http://10.200.0.10:8080/readyz"
			}})
		if err != nil {
			t.Fatal(err)
		}
		set(t, a, "p1")
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); a.Run(ctx) }()
		defer func() { cancel(); <-done; a.Close() }()
		settle()
		if !a.Statuses()[0].Ready {
			t.Fatal("not ready")
		}
		mu.Lock()
		healthy = false
		mu.Unlock()
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if s := a.Statuses()[0]; s.Ready || s.State != Running || f.count() != 1 {
			t.Fatalf("status %+v after %d starts", s, f.count())
		}
	})
}

func TestSecretsReachOnlyTheirService(t *testing.T) {
	dir := t.TempDir()
	a := &Agent{Config: Config{Secrets: dir}}
	path := filepath.Join(dir, "tickets.json")
	os.WriteFile(path, []byte(`{"DB":"password"}`), 0o600)
	env, err := a.environment(assignment("p1"))
	if err != nil || env["DB"] != "password" || env["AETHER_REPLICA_ID"] != "p1" {
		t.Fatalf("%v, %v", env, err)
	}
	other := assignment("p2")
	other.Service.ID = "other"
	if env, err := a.environment(other); err != nil || len(env) != 1 {
		t.Fatalf("%v, %v", env, err)
	}
	os.Chmod(path, 0o644)
	if _, err := a.environment(assignment("p1")); err == nil {
		t.Fatal("accepted a file everyone can read")
	}
}

func TestSetDesiredRefusesInvalidSets(t *testing.T) {
	change := func(f func(*Assignment)) []Assignment {
		as := assignment("p2")
		f(&as)
		return []Assignment{assignment("p1"), as}
	}
	a := &Agent{}
	set(t, a, "p1")
	for name, bad := range map[string][]Assignment{
		"duplicate":    change(func(a *Assignment) { a.ReplicaID = "p1" }),
		"replica path": change(func(a *Assignment) { a.ReplicaID = "../x" }),
		"service path": change(func(a *Assignment) { a.Service.ID = "../x" }),
		"no port":      change(func(a *Assignment) { a.Service.Port = 0 }),
		"no memory":    change(func(a *Assignment) { a.Service.MemoryMiB = 0 }),
		"other host":   change(func(a *Assignment) { a.Service.ReadinessPath = "@example.com/" }),
	} {
		if err := a.SetDesired(bad); err == nil || len(a.desired) != 1 {
			t.Errorf("%s: error %v, desired %v", name, err, a.desired)
		}
	}
}

func TestSecondAgentIsRefused(t *testing.T) {
	dir := t.TempDir()
	a, err := New(Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := New(Config{Dir: dir}); err == nil {
		t.Fatal("two agents share a directory")
	}
	a.Close()
	b, err := New(Config{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	b.Close()
}

func TestDamagedRecordDoesNotStopTheOthers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, dir := &fake{damaged: errors.New("damaged record")}, t.TempDir()
		var log bytes.Buffer
		a, err := New(Config{Runtime: f, Dir: dir, Secrets: dir, Log: slog.New(slog.NewTextHandler(&log, nil)),
			Check: func(context.Context, string) bool { return true }})
		if err != nil {
			t.Fatal(err)
		}
		set(t, a, "p1")
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); a.Run(ctx) }()
		settle()
		f.end("i1", &runtime.Result{Reason: runtime.Exited, Code: 1})
		time.Sleep(time.Minute)
		cancel()
		<-done
		a.Close()
		if expect(t, f, "i2"); strings.Count(log.String(), "damaged record") != 1 {
			t.Errorf("log:\n%s", log.String())
		}
	})
}

func TestClockSetBackDoesNotDelayRestarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, dir := &fake{}, t.TempDir()
		data := fmt.Sprintf(`{"p1":{"hostPort":22000,"nextAttempt":%q}}`, time.Now().Add(5*time.Hour).Format(time.RFC3339))
		if err := os.WriteFile(filepath.Join(dir, "replicas.json"), []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		_, stop := newAgent(t, f, dir, "p1")
		defer stop()
		settle()
		expect(t, f, "i1")
	})
}

func TestNewAssignmentsStartAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fake{}
		a, stop := newAgent(t, f, t.TempDir())
		defer stop()
		time.Sleep(interval / 4)
		set(t, a, "p1")
		synctest.Wait() // no time passes
		expect(t, f, "i1")
	})
}

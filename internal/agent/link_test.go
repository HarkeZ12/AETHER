package agent

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/HarkeZ12/AETHER/internal/runtime"
)

type exchange struct {
	Name         string         `json:"name"`
	Request      map[string]any `json:"request"`
	Response     *Desired       `json:"response"`
	NextRequest  map[string]any `json:"nextRequest"`
	NextError    *struct{ Code string }
	DelayedFrom  int    `json:"delayedFromSeq"`
	ExpectedNote string `json:"expected"`
}

func fixture(t *testing.T, name string, v any) {
	t.Helper()
	data, err := os.ReadFile("../../docs/fixtures/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, v); err != nil {
		t.Fatal(err)
	}
}

var labCapacity = Capacity{CPUMilli: 1000, MemoryMiB: 512}

// lab is a worker on the fixtures' port 22001. Its processes are fake.
type lab struct {
	*Link
	t    *testing.T
	f    *fake
	dir  string
	stop func()
}

func newLab(t *testing.T) *lab {
	l := &lab{t: t, f: &fake{}, dir: t.TempDir()}
	if err := os.WriteFile(filepath.Join(l.dir, "replicas.json"), []byte(`{"p1":{"hostPort":22001}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	l.boot("b1", "vm1")
	return l
}

// boot starts an agent that is driven by hand instead of by Link.Run.
func (l *lab) boot(boot, vm string) {
	l.t.Helper()
	a, err := New(Config{Runtime: l.f, Dir: l.dir, Secrets: l.dir, Log: slog.New(slog.DiscardHandler),
		Check: func(context.Context, string) bool { return true }})
	if err != nil {
		l.t.Fatal(err)
	}
	if l.Link, err = NewLink(a, LinkConfig{BootID: boot, VMBootID: vm, Capacity: labCapacity}); err != nil {
		l.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(l.t.Context())
	done := make(chan struct{})
	go func() { defer close(done); a.Run(ctx) }()
	l.stop = func() { cancel(); <-done; a.Close() }
	settle()
}

// reboot loses all processes, like a machine that restarts.
func (l *lab) reboot(boot, vm string) {
	l.stop()
	for _, id := range l.f.running() {
		l.f.end(id, nil)
	}
	l.boot(boot, vm)
}

// expectReport compares the next report with the fixture, field by field.
func (l *lab) expectReport(want map[string]any) {
	l.t.Helper()
	data, _ := json.Marshal(l.report())
	var got map[string]any
	json.Unmarshal(data, &got)
	hideTimes(l.t, got)
	hideTimes(l.t, want)
	if !reflect.DeepEqual(got, want) {
		g, _ := json.MarshalIndent(got, "", " ")
		w, _ := json.MarshalIndent(want, "", " ")
		l.t.Fatalf("report %s\nwant %s", g, w)
	}
}

func hideTimes(t *testing.T, report map[string]any) {
	t.Helper()
	for _, r := range report["replicas"].([]any) {
		if exit, ok := r.(map[string]any)["lastExit"].(map[string]any); ok {
			if at, err := time.Parse(time.RFC3339, exit["at"].(string)); err != nil || at.IsZero() || at.Location() != time.UTC {
				t.Fatalf("time %v", exit["at"])
			}
			exit["at"] = ""
		}
	}
}

func (l *lab) receive(d *Desired) error {
	err := l.accept(*d)
	settle()
	return err
}

func TestWorkerFixture(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var f struct{ Exchanges []exchange }
		fixture(t, "worker", &f)
		l := newLab(t)
		defer func() { l.stop() }()
		seen := 0
		for _, e := range f.Exchanges {
			if e.Request != nil {
				l.expectReport(e.Request)
			}
			if e.Response != nil {
				if err := l.receive(e.Response); err != nil {
					t.Fatalf("%s: %v", e.ExpectedNote, err)
				}
			}
			switch e.ExpectedNote {
			case "start", "reconcile", "timeout-keep":
				expect(t, l.f, "i1")
			case "stop", "ignore-stale":
				expect(t, l.f)
				if l.accepted.Generation != 8 {
					t.Fatalf("generation %d", l.accepted.Generation)
				}
			default:
				t.Fatalf("unknown expectation %q", e.ExpectedNote)
			}
			seen++
		}
		if seen != 5 || l.f.count() != 1 {
			t.Fatalf("%d exchanges, %d starts", seen, l.f.count())
		}
	})
}

func TestRecoveryFixture(t *testing.T) {
	var base struct{ Exchanges []exchange }
	var f struct{ Cases []exchange }
	fixture(t, "worker", &base)
	fixture(t, "recovery", &f)
	if len(f.Cases) != 6 {
		t.Fatalf("%d cases", len(f.Cases))
	}
	for _, c := range f.Cases {
		t.Run(c.Name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := newLab(t)
				defer func() { l.stop() }()
				if c.Name == "failedStart" {
					l.f.fail = runtime.ImageMissing
				}
				l.report()
				if err := l.receive(base.Exchanges[0].Response); err != nil {
					t.Fatal(err)
				}
				l.report()
				starts := l.f.count()

				switch c.Name {
				case "oomKilled":
					l.f.end("i1", &runtime.Result{Reason: runtime.OOMKilled, Code: 137})
					settle()
				case "agentRestart":
					l.stop()
					l.boot("b2", "vm1")
				case "vmRebootAfterMove":
					l.reboot("b2", "vm2")
				}
				l.expectReport(c.Request)
				err := l.accept(*c.Response) // settling here would use up the delay
				synctest.Wait()

				switch c.ExpectedNote {
				case "retry-with-backoff":
					if err != nil || l.f.count() != starts {
						t.Fatalf("%v, started before the delay", err)
					}
					time.Sleep(firstDelay)
					synctest.Wait()
					if l.f.count() != starts+1 {
						t.Fatalf("%d starts", l.f.count())
					}
				case "adopt-i1":
					settle()
					expect(t, l.f, "i1")
				case "remain-empty":
					time.Sleep(time.Minute)
					expect(t, l.f)
					if err != nil || l.f.count() != starts {
						t.Fatalf("%v, %d starts", err, l.f.count())
					}
				case "quarantine":
					settle()
					expect(t, l.f, "i1")
					if err == nil {
						t.Fatal("accepted a contradiction")
					}
					l.expectReport(c.NextRequest)
				default:
					t.Fatalf("unknown expectation %q", c.ExpectedNote)
				}
			})
		})
	}
}

func desired(generation uint64, replicas ...string) *Desired {
	d := &Desired{ClusterID: "lab", Generation: generation, Assignments: []Assignment{}}
	for _, id := range replicas {
		d.Assignments = append(d.Assignments, assignment(id))
	}
	return d
}

func TestRebootWaitsForAValidAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLab(t)
		defer func() { l.stop() }()
		if err := l.receive(desired(7, "p1")); err != nil {
			t.Fatal(err)
		}
		l.reboot("b2", "vm2")
		// Restarting the agent again must not count as a confirmation.
		l.stop()
		l.boot("b3", "vm2")
		time.Sleep(time.Hour)
		l.receive(desired(6, "p1")) // older
		l.receive(desired(7, "p2")) // contradicts
		l.receive(&Desired{ClusterID: "lab", Generation: 8})
		time.Sleep(time.Minute)
		if expect(t, l.f); l.f.count() != 1 {
			t.Fatalf("%d starts", l.f.count())
		}
		if err := l.receive(desired(7, "p1")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(firstDelay)
		settle()
		expect(t, l.f, "i2")
		if r := l.report(); r.Conflict != nil || r.Replicas[0].Restarts != 1 {
			t.Fatalf("report %+v", r)
		}
	})
}

func TestAnswersThatMustNotTakeEffect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLab(t)
		defer func() { l.stop() }()
		if err := l.receive(desired(7, "p1", "p2")); err != nil {
			t.Fatal(err)
		}
		changed := desired(8, "p1", "p2")
		changed.Assignments[0].Service.Image = "other"
		invalid := desired(8, "p1", "../x")
		for name, d := range map[string]*Desired{
			"no assignments": {ClusterID: "lab", Generation: 8},
			"no cluster":     {Generation: 8, Assignments: []Assignment{}},
			"changed spec":   changed,
			"invalid ID":     invalid,
		} {
			if err := l.receive(d); err == nil || l.conflict != nil || l.accepted.Generation != 7 {
				t.Errorf("%s: %v, accepted %+v", name, err, l.accepted)
			}
		}
		expect(t, l.f, "i1", "i2")
		// The order does not matter, and the replica count may change alone.
		if err := l.receive(desired(7, "p2", "p1")); err != nil {
			t.Error(err)
		}
		scaled := desired(8, "p1", "p2")
		scaled.Assignments[0].Service.Replicas = 5
		if err := l.receive(scaled); err != nil || l.f.count() != 2 {
			t.Errorf("%v, %d starts", err, l.f.count())
		}
	})
}

func TestActsOnlyOnWhatItSaved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLab(t)
		defer func() { l.stop() }()
		// A directory in the way makes writing fail, even for root.
		if err := os.Mkdir(l.path()+".tmp", 0o700); err != nil {
			t.Fatal(err)
		}
		if err := l.receive(desired(7, "p1")); err == nil || l.f.count() != 0 || l.accepted != nil {
			t.Fatalf("%v, %d starts", err, l.f.count())
		}
	})
}

func TestDamagedMembershipIsNotIgnored(t *testing.T) {
	for _, data := range []string{`{`, `{}`} {
		dir := t.TempDir()
		os.WriteFile(filepath.Join(dir, "membership.json"), []byte(data), 0o600)
		if _, err := NewLink(&Agent{Config: Config{Dir: dir}}, LinkConfig{}); err == nil {
			t.Errorf("accepted %s", data)
		}
	}
}

// The scheduler creates IDs with rand.Text.
func TestAcceptsSchedulerIDs(t *testing.T) {
	if err := validate([]Assignment{assignment("JBSWY3DPEHPK3PXPJBSWY3DPEH")}); err != nil {
		t.Fatal(err)
	}
}

func TestReportsOnChangeAndRegularly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLab(t)
		defer func() { l.stop() }()
		type sent struct {
			at time.Time
			r  Report
		}
		var mu sync.Mutex
		var log []sent
		down := false
		l.Send = func(ctx context.Context, r Report) (Desired, error) {
			mu.Lock()
			defer mu.Unlock()
			log = append(log, sent{time.Now(), r})
			if down {
				return Desired{}, errors.New("no answer")
			}
			return *desired(7, "p1"), nil
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); l.Run(ctx) }()
		defer func() { cancel(); <-done }()

		time.Sleep(20 * time.Second)
		mu.Lock()
		down = true
		mu.Unlock()
		ended := time.Now()
		l.f.end("i1", &runtime.Result{Reason: runtime.Exited, Code: 1})
		time.Sleep(20 * time.Second)
		synctest.Wait()
		mu.Lock()
		defer mu.Unlock()
		told := false
		for n, s := range log {
			if s.r.Seq != uint64(n+1) {
				t.Fatalf("report %d has seq %d", n, s.r.Seq)
			}
			if n > 0 && s.at.Sub(log[n-1].at) > reportEvery {
				t.Fatalf("%v without a report", s.at.Sub(log[n-1].at))
			}
			if d := s.at.Sub(ended); d >= 0 && d <= 2*interval && s.r.Replicas[0].State == Backoff {
				told = true
			}
		}
		if !told {
			t.Error("the end was not reported at once")
		}
		if len(log) > 30 {
			t.Errorf("%d reports in 40 seconds", len(log))
		}
		// It recovers without the controller.
		expect(t, l.f, "i2")
	})
}

// Otherwise restarting the agent would take healthy replicas out of routing.
func TestFirstReportAfterRestartIsReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLab(t)
		if err := l.receive(desired(7, "p1")); err != nil {
			t.Fatal(err)
		}
		l.stop()
		a, err := New(Config{Runtime: l.f, Dir: l.dir, Secrets: l.dir, Log: slog.New(slog.DiscardHandler),
			Check: func(context.Context, string) bool { time.Sleep(300 * time.Millisecond); return true }})
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		first := make(chan Report, 100)
		link, err := NewLink(a, LinkConfig{BootID: "b2", VMBootID: "vm1", Capacity: labCapacity,
			Send: func(_ context.Context, r Report) (Desired, error) { first <- r; return *desired(7, "p1"), nil }})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() { a.Run(ctx) })
		wg.Go(func() { link.Run(ctx) })
		if r := <-first; len(r.Replicas) != 1 || !r.Replicas[0].Ready {
			t.Errorf("first report %+v", r)
		}
		cancel()
		wg.Wait()
	})
}

func TestConflictIsReportedUntilDeliveredAndCanBeResolved(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLab(t)
		defer func() { l.stop() }()
		var got *Conflict
		answer, failure := desired(7, "p1"), error(nil)
		l.Send = func(_ context.Context, r Report) (Desired, error) {
			got = r.Conflict
			return *answer, failure
		}
		exchange := func(wantConflict bool) {
			t.Helper()
			l.exchange(t.Context())
			if (got != nil) != wantConflict {
				t.Fatalf("reported conflict %+v", got)
			}
		}
		exchange(false)
		answer = desired(7, "p2")
		exchange(false) // sees the contradiction
		failure = errors.New("no answer")
		exchange(true)
		exchange(true) // still not delivered
		failure = ErrQuarantine
		exchange(true)
		exchange(false)
		answer, failure = desired(8, "p1", "p3"), nil // resolved
		exchange(false)
		settle()
		expect(t, l.f, "i1", "i2")
	})
}

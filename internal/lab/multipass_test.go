package lab

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// recorder stands in for the multipass command.
type recorder struct {
	mu    sync.Mutex
	calls []string
	fail  int // this many calls fail first
}

func (r *recorder) run(_ context.Context, args ...string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, strings.Join(args, " "))
	if r.fail > 0 {
		r.fail--
		return errors.New("still booting")
	}
	return nil
}

func voters(t *testing.T, status func(n int) string) map[int]netip.AddrPort {
	t.Helper()
	all := map[int]netip.AddrPort{}
	for n := 1; n <= 3; n++ {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, status(n)) }))
		t.Cleanup(srv.Close)
		all[n] = netip.MustParseAddrPort(srv.Listener.Addr().String())
	}
	return all
}

func agreed(int) string { return `{"term":3,"leader":2,"commitIndex":9}` }

func TestEachExperimentTouchesOnlyItsTarget(t *testing.T) {
	inputs, b := fixture(t)
	want := []string{"stop --force aether-w1", "exec aether-w2 -- sudo", "exec aether-w1 -- sudo", "exec aether-w1 -- sudo", "exec aether-w2 -- sudo", "exec aether-w2 -- sudo", ""}
	for i, raw := range inputs {
		op, err := Resolve(raw, b, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		r := &recorder{}
		m := &Multipass{Voters: voters(t, agreed), command: r.run}
		if err := m.Apply(t.Context(), op); err != nil {
			t.Fatal(op.Action, err)
		}
		if want[i] == "" && len(r.calls) == 0 {
			continue
		}
		if len(r.calls) != 1 || !strings.HasPrefix(r.calls[0], want[i]) {
			t.Fatalf("%s ran %q", op.Action, r.calls)
		}
	}
	if err := (&Multipass{command: (&recorder{}).run}).Apply(t.Context(), Experiment{Action: "other"}); !errors.Is(err, ErrInvalid) {
		t.Fatal("unknown action accepted")
	}
}

func TestRestoreCoversAllWorkersAndRetries(t *testing.T) {
	r := &recorder{fail: 1}
	m := &Multipass{Voters: voters(t, agreed), command: r.run}
	if err := m.Restore(t.Context(), Experiment{}); err != nil {
		t.Fatal(err)
	}
	for n := 1; n <= 3; n++ {
		if !slices.Contains(r.calls, "start "+vmName(n)) || !slices.ContainsFunc(r.calls, func(c string) bool { return strings.HasPrefix(c, "exec "+vmName(n)) }) {
			t.Fatalf("worker %d not restored: %q", n, r.calls)
		}
	}
}

func TestRestoreFailsWithoutAgreement(t *testing.T) {
	m := &Multipass{command: (&recorder{}).run, Voters: voters(t, func(n int) string {
		return fmt.Sprintf(`{"term":3,"leader":2,"commitIndex":%d}`, n) // never caught up
	})}
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	if m.Restore(ctx, Experiment{}) == nil {
		t.Fatal("restored while the voters disagree")
	}
}

func TestClient(t *testing.T) {
	s, d := setup(t)
	socket := filepath.Join(t.TempDir(), "s")
	l, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: s.Handler(t.Logf)}
	go srv.Serve(l)
	defer srv.Close()
	c := NewClient(socket)
	inputs, b := fixture(t)
	if _, err := c.Find(t.Context(), ""); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	if _, err := c.Start(t.Context(), "bad", []byte(`{}`), b); !errors.Is(err, ErrInvalid) {
		t.Fatal(err)
	}
	op, err := c.Start(t.Context(), "k", inputs[0], b)
	if err != nil || op.State != "active" || op.Target != "w1" {
		t.Fatal(op, err)
	}
	if _, err := c.Start(t.Context(), "k", inputs[1], b); !errors.Is(err, ErrKeyReused) {
		t.Fatal(err)
	}
	if _, err := c.Start(t.Context(), "k2", inputs[1], b); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if err := c.Renew(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Restoring twice is safe, and without an experiment it still cleans up.
	for want := 1; want <= 2; want++ {
		if err := c.Reset(t.Context()); err != nil || d.restored != want {
			t.Fatal(err, d.restored)
		}
	}
	if got, err := c.Find(t.Context(), op.ID); err != nil || got.State != "restored" {
		t.Fatal(got, err)
	}
	d.failRestore = true
	if c.Reset(t.Context()) == nil {
		t.Fatal("a failed restoration was reported as success")
	}
}

package control

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"reflect"
	"strings"
	"testing"
	"time"
)

type testStore struct {
	saved                  Catalog
	attempts               []Catalog
	reads                  int
	loseReply, commitFirst bool
}

func (s *testStore) Observe(context.Context) (int, uint64) { return 1, 2 }
func (s *testStore) Load(context.Context, int) (Catalog, bool, error) {
	s.reads++
	return s.saved, s.saved.Generation != 0, nil
}
func (s *testStore) Save(_ context.Context, _ int, cat Catalog) error {
	s.attempts = append(s.attempts, cat)
	if s.loseReply {
		s.loseReply = false
		if s.commitFirst {
			s.saved = cat
		}
		return context.DeadlineExceeded
	}
	s.saved = cat
	return nil
}

func TestAmbiguousCommit(t *testing.T) {
	for _, scenario := range []string{"committed", "not committed", "conflicting"} {
		t.Run(scenario, func(t *testing.T) {
			c, f := setup(t)
			store := &testStore{saved: f.Catalog, loseReply: true, commitFirst: scenario == "committed"}
			s := Scheduler{controller: c, store: store, started: c.now()}
			ctx := t.Context()
			if err := s.Step(ctx); err != nil || len(store.attempts) != 0 {
				t.Fatal("startup discarded unreported workers")
			}
			s.started = s.started.Add(-7 * time.Second)
			for _, id := range []string{"w2", "w3"} {
				c.accept(id, *f.Exchanges[0].Request)
			}
			if !errors.Is(s.Step(ctx), context.DeadlineExceeded) || !reflect.DeepEqual(c.catalog, f.Catalog) {
				t.Fatal("unconfirmed placement visible")
			}
			if scenario == "conflicting" {
				store.saved.Generation++
				first, retry := s.Step(ctx), s.Step(ctx)
				if first == nil || retry == nil || len(store.attempts) != 1 {
					t.Fatal("conflicting write was overwritten")
				}
				return
			}
			if err := s.Step(ctx); err != nil {
				t.Fatal(err)
			}
			if store.reads != 1 || !reflect.DeepEqual(c.catalog, store.attempts[0]) {
				t.Fatal("did not reconcile exact pending document")
			}
			if scenario == "committed" && len(store.attempts) != 1 {
				t.Fatal("committed write retried")
			}
			if scenario == "not committed" && (len(store.attempts) != 2 || !reflect.DeepEqual(store.attempts[0], store.attempts[1])) {
				t.Fatal("retry changed")
			}
			if err := s.Step(ctx); err != nil || store.reads != 1 {
				t.Fatal("steady state polled the log")
			}
		})
	}
}

func TestCapacityAndStability(t *testing.T) {
	_, f := setup(t)
	cat := f.Catalog
	cat.Placements = []Placement{}
	cat.Services[0].Replicas = 4
	cap := map[string]Capacity{"w1": {1000, 512}, "w2": {500, 256}, "w3": {1000, 128}}
	got := plan(cat, cap)
	if len(got.Placements) != 3 {
		t.Fatal(got)
	}
	for i, want := range []string{"w1", "w2", "w1"} {
		if got.Placements[i].WorkerID != want {
			t.Fatal(got)
		}
	}
	if next := plan(got, cap); !reflect.DeepEqual(got, next) {
		t.Fatal("unnecessary generation change")
	}
	cap["w3"] = Capacity{1000, 512}
	if next := plan(got, cap); len(next.Placements) != 4 || next.Placements[3].WorkerID != "w3" {
		t.Fatal(next)
	}
}

func TestCatalogGuards(t *testing.T) {
	c, f := setup(t)
	cfg := Config{Workers: c.inventory, Catalog: f.Catalog}
	store := &testStore{}
	if _, _, err := Recover(t.Context(), cfg, store, false, false); err == nil || len(store.attempts) > 0 {
		t.Fatal("silently reinitialized missing state")
	}
	if _, err := NewRaftStore(map[int]netip.AddrPort{1: netip.MustParseAddrPort("127.0.0.1:9000")}); err == nil {
		t.Fatal("accepted single voter")
	}
	f.Catalog.Services[0].ReadinessPath = strings.Repeat("x", 1<<20)
	if err := (&RaftStore{}).Save(t.Context(), 1, f.Catalog); err == nil || !strings.Contains(err.Error(), "1 MiB") {
		t.Fatal(err)
	}
}

func TestDoNotDisplayLeaderFromAnOlderTerm(t *testing.T) {
	c, _ := setup(t)
	c.schedulingInput(2, 7)
	c.schedulingInput(1, 6)
	if got := c.Snapshot(); got.Leader != nil || got.Quorum || got.Term != 7 {
		t.Fatalf("stale leader reported for term %d", got.Term)
	}
}

func TestDeploy(t *testing.T) {
	c, f := setup(t)
	recover := func(store *testStore, s Service, deploy bool) (Catalog, error) {
		cfg := Config{Workers: c.inventory, Catalog: Catalog{Generation: 1, Services: []Service{s}, Placements: []Placement{}}}
		got, _, err := Recover(t.Context(), cfg, store, false, deploy)
		if err != nil {
			return Catalog{}, err
		}
		return got.catalog, nil
	}
	old := f.Catalog.Services[0]
	other := old
	other.ID, other.Image = "other", "other-v1"
	changed := old
	changed.Image = "tickets-v2"
	raised := changed
	raised.Revision++
	for _, tc := range []struct {
		name          string
		service       Service
		deploy, fails bool
		saves         int
	}{
		{"same service", old, true, false, 0},
		{"without the flag", other, false, false, 0},
		{"other service", other, true, false, 1},
		{"same revision", changed, true, true, 0},
		{"new revision", raised, true, false, 1},
	} {
		store := &testStore{saved: f.Catalog}
		got, err := recover(store, tc.service, tc.deploy)
		if (err != nil) != tc.fails || len(store.attempts) != tc.saves {
			t.Fatal(tc.name, err, len(store.attempts))
		}
		if tc.saves == 0 {
			if !reflect.DeepEqual(store.saved, f.Catalog) {
				t.Fatal(tc.name, "changed the catalog")
			}
			continue
		}
		if got.Generation != f.Catalog.Generation+1 || got.ClusterID != f.Catalog.ClusterID || len(got.Placements) != 0 || got.Services[0] != tc.service || !reflect.DeepEqual(got, store.saved) {
			t.Fatal(tc.name, got)
		}
	}
}

func TestLeaderDespiteAnIsolatedVoter(t *testing.T) {
	for _, tc := range []struct {
		name         string
		voters       [3]string // state, term, leader
		leader, term int
	}{
		{"all agree", [3]string{"FOLLOWER 5 2", "LEADER 5 2", "FOLLOWER 5 2"}, 2, 5},
		{"an isolated voter raises its own term", [3]string{"CANDIDATE 9 0", "LEADER 5 2", "FOLLOWER 5 2"}, 2, 5},
		{"an isolated leader still believes in itself", [3]string{"LEADER 5 1", "LEADER 6 2", "FOLLOWER 6 2"}, 2, 6},
		{"a leader alone", [3]string{"LEADER 5 1", "CANDIDATE 6 0", "CANDIDATE 7 0"}, 0, 7},
	} {
		endpoints := map[int]netip.AddrPort{}
		for i, v := range tc.voters {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				var state string
				var term, leader int
				fmt.Sscan(v, &state, &term, &leader)
				fmt.Fprintf(w, `{"id":%d,"state":%q,"term":%d,"leader":%d}`, i+1, state, term, leader)
			}))
			defer srv.Close()
			endpoints[i+1] = netip.MustParseAddrPort(srv.Listener.Addr().String())
		}
		store, err := NewRaftStore(endpoints)
		if err != nil {
			t.Fatal(err)
		}
		if leader, term := store.Observe(t.Context()); leader != tc.leader || int(term) != tc.term {
			t.Errorf("%s: got leader %d in term %d", tc.name, leader, term)
		}
	}
	// The term of a vote that nobody won must not hide the real leader.
	c, _ := setup(t)
	c.schedulingInput(0, 9)
	if _, _, leader := c.schedulingInput(2, 5); leader != 2 {
		t.Error("an unconfirmed term hid the leader")
	}
}

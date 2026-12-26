package control

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"
)

// TestLabVoters exercises the pinned implementation with separate processes,
// storage directories and real loopback sockets. No VM privileges are needed.
func TestLabVoters(t *testing.T) {
	bin := os.Getenv("AETHER_VOTER_BIN")
	if bin == "" {
		t.Skip("set AETHER_VOTER_BIN to the pinned aether-voter binary")
	}
	dir := t.TempDir()
	var sockets []net.Listener
	address := func() netip.AddrPort {
		ln, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		sockets = append(sockets, ln)
		t.Cleanup(func() { ln.Close() })
		return ln.Addr().(*net.TCPAddr).AddrPort()
	}
	members := map[int]map[string]netip.AddrPort{}
	endpoints := map[int]netip.AddrPort{}
	for i := 1; i <= 3; i++ {
		endpoints[i] = address()
		members[i] = map[string]netip.AddrPort{"peer": address(), "api": endpoints[i]}
	}
	raw, err := json.Marshal(map[string]any{"manager": "127.0.0.1", "members": members})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "voters.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	for _, ln := range sockets {
		ln.Close()
	}
	live := map[int]*exec.Cmd{}
	stop := func(id int) {
		cmd := live[id]
		if cmd == nil {
			return
		}
		if err := cmd.Process.Kill(); err != nil {
			t.Error(err)
		}
		cmd.Wait()
		delete(live, id)
	}
	t.Cleanup(func() {
		for id := range live {
			stop(id)
		}
	})
	start := func(id int) {
		n := strconv.Itoa(id)
		cmd := exec.Command(bin, "-inventory", path, "-id", n, "-data", filepath.Join(dir, n))
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		live[id] = cmd
	}
	store, err := NewRaftStore(endpoints)
	if err != nil {
		t.Fatal(err)
	}
	defer store.client.CloseIdleConnections()
	ctx := t.Context()
	await := func() int {
		t.Helper()
		for end := time.Now().Add(14 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
			id, _ := store.Observe(ctx)
			if id != 0 {
				return id
			}
		}
		t.Fatal("no majority elected a leader")
		return 0
	}
	for i := 1; i <= 3; i++ {
		start(i)
	}
	first := await()
	base, s := setup(t)
	cfg := Config{Workers: base.inventory, Catalog: s.Catalog}
	c, sch, err := Recover(ctx, cfg, store, true, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := Recover(ctx, cfg, store, true, false); err == nil {
		t.Fatal("reinitialized live cluster")
	}
	initial := c.catalog
	verify := func(want Catalog) {
		t.Helper()
		got, found, err := store.Load(ctx, await())
		if err != nil || !found || !reflect.DeepEqual(got, want) {
			t.Fatalf("catalog mismatch %v %v %v", got, found, err)
		}
	}
	follower := first%3 + 1
	stop(follower)
	verify(initial)
	if id := await(); id != first {
		t.Fatalf("leader changed on follower loss: %d -> %d", first, id)
	}
	t.Logf("follower %d stopped, leader %d served a committed read", follower, first)
	start(follower)
	time.Sleep(time.Second)
	stop(first)
	second := await()
	if second == first {
		t.Fatal("failed to replace leader")
	}
	verify(initial)
	t.Logf("leader %d stopped, voter %d elected", first, second)
	// Simulate a worker timeout while two real voters are still available.
	now := time.Now()
	c.now = func() time.Time { return now }
	for _, id := range []string{"w2", "w3"} {
		r := *s.Exchanges[0].Request
		if status, _ := c.accept(id, r); status != 200 {
			t.Fatal(status)
		}
	}
	sch.started = now.Add(-7 * time.Second)
	if err := sch.Step(ctx); err != nil {
		t.Fatal(err)
	}
	moved := c.catalog
	if moved.Generation != initial.Generation+1 || len(moved.Placements) != 2 {
		t.Fatal(moved)
	}
	for _, p := range moved.Placements {
		if p.Slot == "tickets-1" && (p.WorkerID != "w3" || p.ReplicaID == "p1") {
			t.Fatal(p)
		}
	}
	verify(moved)
	t.Logf("lost worker slot moved, generation %d", moved.Generation)
	other := 6 - first - second
	stop(other)
	now = now.Add(10 * time.Second)
	if !errors.Is(sch.Step(ctx), ErrNoQuorum) || !reflect.DeepEqual(moved, c.catalog) {
		t.Fatal("placement changed without majority")
	}
	candidate := moved
	candidate.Generation++
	deadline, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	if store.Save(deadline, second, candidate) == nil {
		t.Fatal("minority acknowledged a write")
	}
	t.Log("isolated leader failed to acknowledge a write")
	// A timed-out write could commit on reconnection. Elect from the two
	// replicas which never received it before bringing the old leader back.
	stop(second)
	start(first)
	start(other)
	verify(moved)
	start(second)
	restored, _, err := Recover(ctx, cfg, store, false, false)
	if err != nil || !reflect.DeepEqual(restored.catalog, moved) || len(restored.workers) != 0 {
		t.Fatalf("restart failed: %v", err)
	}
	t.Log("controller and voters restarted with the committed catalog")
}

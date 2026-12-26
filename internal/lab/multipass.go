package lab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"os/exec"
	"strings"
	"sync"
	"time"
)

// Multipass applies experiments to the VMs aether-w1 to aether-w3. Voter N runs
// on worker N, as set up by deploy/worker/provision.sh.
type Multipass struct {
	Voters map[int]netip.AddrPort // their HTTP addresses, to verify the baseline

	command func(ctx context.Context, args ...string) error // tests replace it
}

// AppMemoryMiB is the lab memory allocation that memoryPressure refers to. The
// workers advertise the same amount.
const AppMemoryMiB = 384

func vmName(n int) string { return fmt.Sprintf("aether-w%d", n) }

// inVM runs a script as root in a worker. Scripts are built only from constants
// and numbers that Resolve has checked.
func (m *Multipass) inVM(ctx context.Context, n int, script string) error {
	return m.multipass(ctx, "exec", vmName(n), "--", "sudo", "bash", "-c", "set -e; "+script)
}

func (m *Multipass) multipass(ctx context.Context, args ...string) error {
	if m.command != nil {
		return m.command(ctx, args...)
	}
	cmd := exec.CommandContext(ctx, "multipass", args...)
	cmd.WaitDelay = time.Second
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("multipass %s %s: %w: %s", args[0], args[1], err, strings.TrimSpace(string(out)))
	}
	return nil
}

var links = map[string][2]int{"link12": {1, 2}, "link23": {2, 3}, "link13": {1, 3}}

// Links lists the valid delayLink targets.
func Links() map[string]bool {
	names := map[string]bool{}
	for name := range links {
		names[name] = true
	}
	return names
}

// Apply starts a fault. Traffic spikes need nothing here: the controller raises
// the rate itself and stops doing so at the deadline.
func (m *Multipass) Apply(ctx context.Context, op Experiment) error {
	worker := 0
	if name, ok := op.Target.(string); ok && len(name) == 2 && name[0] == 'w' {
		worker = int(name[1] - '0')
	}
	voter, _ := op.Target.(int)
	switch op.Action {
	case "stopWorker":
		// Forced, like a power cut. A clean shutdown would announce itself.
		return m.multipass(ctx, "stop", "--force", vmName(worker))
	case "stopLeader":
		return m.inVM(ctx, voter, fmt.Sprintf("systemctl kill -s KILL aether-voter@%[1]d; systemctl stop aether-voter@%[1]d", voter))
	case "isolateVoter":
		return m.inVM(ctx, voter, `nft -f - <<'EOF'
add table inet aether_lab
add chain inet aether_lab in { type filter hook input priority -20; }
add chain inet aether_lab out { type filter hook output priority -20; }
add rule inet aether_lab in tcp dport 9000 drop
add rule inet aether_lab in tcp sport 9000 drop
add rule inet aether_lab out tcp dport 9000 drop
add rule inet aether_lab out tcp sport 9000 drop
EOF`)
	case "delayLink":
		ends := links[fmt.Sprint(op.Target)]
		peer, ok := m.Voters[ends[1]]
		if !ok {
			return ErrInvalid
		}
		// Delaying one direction adds the full amount to every round trip.
		return m.inVM(ctx, ends[0], fmt.Sprintf(`d=$(ip -o route get %[1]s | grep -oP ' dev \K\S+')
tc qdisc add dev $d root handle 1: prio bands 4 priomap 1 2 2 2 1 2 0 0 1 1 1 1 1 1 1 1
tc qdisc add dev $d parent 1:4 handle 40: netem delay %[2]dms
tc filter add dev $d parent 1: protocol ip u32 match ip dst %[1]s/32 flowid 1:4`, peer.Addr(), op.Limit))
	case "cpuPressure":
		return m.inVM(ctx, worker, pressure(fmt.Sprintf("-p CPUQuota=%d%%", op.Limit), "while :; do :; done"))
	case "memoryPressure":
		mib := AppMemoryMiB * op.Limit / 100
		return m.inVM(ctx, worker, pressure(fmt.Sprintf("-p MemoryMax=%dM -p MemorySwapMax=0", mib+32),
			fmt.Sprintf(`exec python3 -c "x=bytearray(b\"x\")*(%d<<20); import time; time.sleep(120)"`, mib)))
	case "trafficSpike":
		return nil
	}
	return ErrInvalid
}

// pressure runs load in a limited unit of its own, outside the instances'
// cgroups. It ends by itself even if nobody restores.
func pressure(limits, script string) string {
	return "systemd-run --quiet --collect --unit=aether-pressure " + limits + " -p RuntimeMaxSec=75 sh -c '" + script + "'"
}

// undo removes every possible fault from one worker. Removing what is not there
// is no error.
const undo = `systemctl stop aether-pressure 2>/dev/null || true
nft destroy table inet aether_lab
d=$(ip -o -4 route show default | grep -oP ' dev \K\S+' | head -1)
tc qdisc del dev $d root 2>/dev/null || true
systemctl reset-failed aether-voter@%[1]d 2>/dev/null || true
systemctl start aether-voter-firewall aether-voter@%[1]d aether-agent
systemctl is-active --quiet aether-voter@%[1]d
systemctl is-active --quiet aether-agent`

// Restore brings all three workers back to normal, whatever the experiment was,
// and returns once the voters agree on a leader again.
func (m *Multipass) Restore(ctx context.Context, _ Experiment) error {
	var wg sync.WaitGroup
	errs := make([]error, 3)
	for i := range errs {
		n := i + 1
		wg.Go(func() {
			for {
				err := m.multipass(ctx, "start", vmName(n))
				if err == nil {
					err = m.inVM(ctx, n, fmt.Sprintf(undo, n))
				}
				// A VM that was just cut off or is booting refuses for a while.
				if err == nil || !pause(ctx, time.Second) {
					errs[i] = err
					return
				}
			}
		})
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return err
	}
	for !m.agree(ctx) {
		if !pause(ctx, 200*time.Millisecond) {
			return errors.New("the voters did not agree on a leader")
		}
	}
	return nil
}

func pause(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// agree reports whether all voters follow the same leader and have caught up.
func (m *Multipass) agree(ctx context.Context) bool {
	type status struct{ Term, Leader, CommitIndex int }
	var first status
	for i, addr := range m.sorted() {
		reqCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, "http://"+addr.String()+"/status", nil)
		if err != nil {
			return false
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return false
		}
		defer res.Body.Close()
		var s status
		if json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&s) != nil || s.Leader == 0 {
			return false
		}
		if i == 0 {
			first = s
		} else if s != first {
			return false
		}
	}
	return true
}

func (m *Multipass) sorted() []netip.AddrPort {
	var list []netip.AddrPort
	for n := 1; n <= 3; n++ {
		if a, ok := m.Voters[n]; ok {
			list = append(list, a)
		}
	}
	return list
}

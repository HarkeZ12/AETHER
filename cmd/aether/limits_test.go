package main

import (
	"bytes"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

type stats struct {
	reason                        string
	code, cpu, throttled, peakKiB int
}

var statsLine = regexp.MustCompile(`aether: reason=(\w+) code=(\d+) cpu=(\d+)ms throttled=(\d+)ms peak=(\d+)KiB`)

func parseStats(t *testing.T, stderr string) stats {
	t.Helper()
	m := statsLine.FindStringSubmatch(stderr)
	if m == nil {
		t.Fatalf("no statistics in %q", stderr)
	}
	n := make([]int, 4)
	for i := range n {
		n[i], _ = strconv.Atoi(m[i+2])
	}
	return stats{m[1], n[0], n[1], n[2], n[3]}
}

// cgroups lists the instances' groups. Tests that kill aether leave theirs
// behind, so callers compare before and after instead of expecting none.
func cgroups(t *testing.T) string {
	t.Helper()
	entries, err := os.ReadDir("/sys/fs/cgroup/aether")
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	var names []string
	for _, e := range entries {
		if e.IsDir() {
			names = append(names, e.Name())
		}
	}
	return strings.Join(names, " ")
}

func expectCgroups(t *testing.T, before string) {
	t.Helper()
	if after := cgroups(t); after != before {
		t.Errorf("cgroups changed from [%s] to [%s]", before, after)
	}
}

// eatMemory doubles a string until something stops it.
const eatMemory = `awk 'BEGIN { x = "a"; while (1) x = x x }'`

func TestOutOfMemoryIsReported(t *testing.T) {
	root := newImage(t, boxManifest)
	neighbour := start(t, "--root", root, "--image", "box", "--memory", "32", "sh", "-c", "echo ready; sleep 98766")
	waitCount(t, "98766", 1)

	// The shell itself uses little memory, but must go down with its child.
	got := run(t, "--root", root, "--image", "box", "--memory", "32", "--stats", "sh", "-c", eatMemory+"; echo survived")
	s := parseStats(t, got.stderr)
	if got.code != 137 || s.reason != "oomKilled" || got.stdout != "" {
		t.Errorf("got %+v", got)
	}
	if !strings.Contains(got.stderr, "out of memory (limit 32 MiB)") {
		t.Errorf("no explanation in %q", got.stderr)
	}
	if s.peakKiB > 32<<10 || s.peakKiB < 16<<10 {
		t.Errorf("peak of %d KiB with a 32 MiB limit", s.peakKiB)
	}
	waitCount(t, "98766", 1) // the neighbour is unaffected
	neighbour.Process.Kill()
	waitCount(t, "98766", 0)
}

func TestReasons(t *testing.T) {
	root := newImage(t, boxManifest)
	before := cgroups(t)
	for _, tt := range []struct {
		name, image, script string
		want                stats
	}{
		{"exit", "box", "exit 3", stats{reason: "exited", code: 3}},
		// The code alone cannot tell these from an OOM kill or a missing command.
		{"exit 137", "box", "exit 137", stats{reason: "exited", code: 137}},
		{"exit 127", "box", "no-such-command", stats{reason: "exited", code: 127}},
		{"missing image", "none", "", stats{reason: "imageMissing", code: 125}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, "--root", root, "--image", tt.image, "--memory", "32", "--stats", "sh", "-c", tt.script)
			s := parseStats(t, got.stderr)
			if s.reason != tt.want.reason || s.code != tt.want.code || got.code != tt.want.code {
				t.Errorf("got %+v, want %+v", s, tt.want)
			}
		})
	}
	t.Run("missing command", func(t *testing.T) {
		got := run(t, "--root", root, "--image", "box", "--stats", "no-such-command")
		if s := parseStats(t, got.stderr); s.reason != "startFailed" || got.code != 127 {
			t.Errorf("got %+v", got)
		}
	})
	t.Run("killed by someone else", func(t *testing.T) {
		cmd := command(t, "--root", root, "--image", "box", "--memory", "32", "--stats", "sh", "-c", "echo ready; sleep 98767")
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		startReady(t, cmd)
		pid, _ := strconv.Atoi(childPID(t, cmd.Process.Pid))
		syscall.Kill(pid, syscall.SIGKILL)
		cmd.Wait()
		if s := parseStats(t, stderr.String()); s.reason != "exited" || s.code != 137 {
			t.Errorf("got %+v", s)
		}
	})
	expectCgroups(t, before)
}

func TestCPULimitHolds(t *testing.T) {
	root := newImage(t, boxManifest)
	const limit = 200
	cmd := command(t, "--root", root, "--image", "box", "--cpu", fmt.Sprint(limit), "--stats",
		"sh", "-c", "trap 'exit 0' TERM; echo ready; while :; do :; done")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	began := time.Now()
	startReady(t, cmd)
	time.Sleep(3 * time.Second)
	cmd.Process.Signal(syscall.SIGTERM)
	cmd.Wait()
	s := parseStats(t, stderr.String())
	used := 1000 * s.cpu / int(time.Since(began).Milliseconds())
	t.Logf("used %d of %d millicores, %+v", used, limit, s)
	// One extra period may be spent before the limit first applies.
	if used < limit*3/4 || used > limit*5/4 || s.throttled == 0 {
		t.Errorf("used %d millicores with a limit of %d", used, limit)
	}
}

func TestInstanceSeesItsOwnLimits(t *testing.T) {
	root := newImage(t, boxManifest)
	before := cgroups(t)
	got := run(t, "--root", root, "--image", "box", "--cpu", "500", "--memory", "64", "sh", "-c",
		"cat /proc/self/cgroup; cd /sys/fs/cgroup; cat memory.max cpu.max memory.oom.group pids.max")
	if want := "0::/\n67108864\n50000 100000\n1\n512"; got.stdout != want {
		t.Errorf("got %+v, want %q", got, want)
	}
	if got := run(t, "--root", root, "--image", "box", "--memory", "64", "sh", "-c",
		"echo max >/sys/fs/cgroup/memory.max"); got.code == 0 {
		t.Error("the instance could raise its own limit")
	}
	expectCgroups(t, before)
}

func TestProcessLimitStopsForkBomb(t *testing.T) {
	root := newImage(t, boxManifest)
	before := cgroups(t)
	got := run(t, "--root", root, "--image", "box", "sh", "-c",
		"i=0; while [ $i -lt 600 ]; do sleep 5 & i=$((i+1)); done; echo all started")
	if strings.Contains(got.stdout, "all started") {
		t.Error("600 processes were allowed")
	}
	expectCgroups(t, before)
}

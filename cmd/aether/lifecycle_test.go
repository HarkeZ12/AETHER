package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HarkeZ12/AETHER/internal/runtime"
)

func aether(t *testing.T, args ...string) (stdout string, code int, stderr string) {
	t.Helper()
	cmd := exec.Command(vmBinary(t), args...)
	var errOut strings.Builder
	cmd.Stderr = &errOut
	out, _ := cmd.Output()
	return strings.TrimSpace(string(out)), cmd.ProcessState.ExitCode(), strings.TrimSpace(errOut.String())
}

func must(t *testing.T, args ...string) string {
	t.Helper()
	out, code, stderr := aether(t, args...)
	if code != 0 {
		t.Fatalf("aether %q: code %d: %s", args, code, stderr)
	}
	return out
}

func detach(t *testing.T, root string, args ...string) (id string) {
	t.Helper()
	id = must(t, append([]string{"run", "--detach", "--root", root, "--image", "box"}, args...)...)
	t.Cleanup(func() { aether(t, "stop", "--root", root, id); aether(t, "remove", "--root", root, id) })
	return id
}

type inspected struct {
	runtime.Instance
	State string
	Log   string
}

func inspectID(t *testing.T, root, id string) (i inspected) {
	t.Helper()
	if err := json.Unmarshal([]byte(must(t, "inspect", "--root", root, id)), &i); err != nil {
		t.Fatal(err)
	}
	return i
}

func waitState(t *testing.T, root, id, want string) inspected {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		i := inspectID(t, root, id)
		if i.State == want {
			return i
		}
		if time.Now().After(deadline) {
			t.Fatalf("state %q after 3s, want %q", i.State, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// leftovers describes everything instances create on the worker.
func leftovers(t *testing.T, root string) string {
	t.Helper()
	instances, _ := os.ReadDir(filepath.Join(root, "instances"))
	links, _ := filepath.Glob("/sys/class/net/aep*")
	ports, _ := exec.Command("nft", "list", "map", "inet", "aether", "ports").Output()
	return fmt.Sprintf("instances %v\nlinks %v\ncgroups [%s]\nports %s\nmounts %s",
		instances, links, cgroups(t), ports, read(t, "/proc/self/mountinfo"))
}

func TestDetachedLifecycle(t *testing.T) {
	root := newImage(t, boxManifest)
	before := leftovers(t, root)
	id := detach(t, root, "--memory", "32", "sh", "-c", "echo hello; trap 'exit 42' TERM; while :; do sleep 0.05; done")

	i := waitState(t, root, id, "running")
	if !strings.Contains(must(t, "list", "--root", root), id) {
		t.Error("the instance is not listed")
	}
	if comm := read(t, fmt.Sprintf("/proc/%d/comm", i.ContainerPID)); strings.TrimSpace(comm) != "sh" {
		t.Errorf("container PID belongs to %q", comm)
	}
	if _, code, stderr := aether(t, "remove", "--root", root, id); code != 1 || !strings.Contains(stderr, "stop it first") {
		t.Errorf("remove while running: code %d, %s", code, stderr)
	}

	must(t, "stop", "--root", root, id)
	i = inspectID(t, root, id)
	if i.State != "exited (42)" || i.Finished == nil || i.Result.Usage.PeakMemory == 0 {
		t.Errorf("after stop: %+v", i)
	}
	if log := read(t, i.Log); log != "hello\n" {
		t.Errorf("log %q", log)
	}
	if left, _ := filepath.Glob(filepath.Join(root, "instances", id, "*")); len(left) != 3 {
		t.Errorf("want only lock, log and state, got %v", left)
	}
	must(t, "stop", "--root", root, id) // stopping twice is fine
	must(t, "remove", "--root", root, id)
	if after := leftovers(t, root); after != before {
		t.Errorf("left behind:\n%s\nbefore:\n%s", after, before)
	}
	if _, code, stderr := aether(t, "inspect", "--root", root, id); code != 1 || !strings.Contains(stderr, "no such instance") {
		t.Errorf("inspect after remove: code %d, %s", code, stderr)
	}
}

func TestDetachedOutOfMemoryIsRecorded(t *testing.T) {
	root := newImage(t, boxManifest)
	id := detach(t, root, "--memory", "32", "sh", "-c", eatMemory)
	waitState(t, root, id, "oomKilled (137)")
}

func TestFailedDetachedStartLeavesNothing(t *testing.T) {
	root := newLab(t)
	before := leftovers(t, root)
	taken := detach(t, root, "--publish", "22003:8080",
		"sh", "-c", "trap 'exit 0' TERM; while :; do sleep 0.05; done")
	for name, tt := range map[string]struct {
		args   []string
		code   int
		stderr string
	}{
		"command": {[]string{"--image", "box", "no-such-command"}, 127, "no-such-command"},
		"image":   {[]string{"--image", "none"}, 125, "not installed"},
		"port":    {[]string{"--image", "box", "--publish", "22003:8080"}, 125, "already in use"},
	} {
		out, code, stderr := aether(t, append([]string{"run", "--detach", "--root", root}, tt.args...)...)
		if out != "" || code != tt.code || !strings.Contains(stderr, tt.stderr) {
			t.Errorf("%s: got %q, code %d, %s", name, out, code, stderr)
		}
	}
	must(t, "stop", "--root", root, taken)
	must(t, "remove", "--root", root, taken)
	if after := leftovers(t, root); after != before {
		t.Errorf("left behind:\n%s\nbefore:\n%s", after, before)
	}
}

func TestCleanupAfterKilledSupervisor(t *testing.T) {
	root := newLab(t)
	before := leftovers(t, root)
	serve := []string{"tool", "net-tool", "serve"}
	lost := detach(t, root, append([]string{"--publish", "22001:8080"}, append(serve, "lost", ":8080")...)...)
	other := detach(t, root, append([]string{"--publish", "22002:8080"}, append(serve, "other", ":8080")...)...)

	i := inspectID(t, root, lost)
	sh(t, "kill -9 "+strconv.Itoa(i.PID))
	waitState(t, root, lost, "lost")
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if _, err := os.Stat(fmt.Sprintf("/proc/%d", i.ContainerPID)); err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the instance outlived its supervisor")
		}
	}

	// The port gets a new owner before anyone cleans up after the old one.
	next := detach(t, root, append([]string{"--publish", "22001:8080"}, append(serve, "next", ":8080")...)...)
	if cleaned := must(t, "cleanup", "--root", root); cleaned != lost {
		t.Errorf("cleaned %q, want only %s", cleaned, lost)
	}
	if _, err := os.Stat("/sys/fs/cgroup/aether/" + lost); err == nil {
		t.Error("the cgroup of the lost instance remains")
	}
	if _, err := os.Stat(filepath.Join(root, "instances", lost, "upper")); err == nil {
		t.Error("the files of the lost instance remain")
	}
	time.Sleep(200 * time.Millisecond) // the servers may still be starting
	expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22001", "next")
	expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22002", "other")

	for _, id := range []string{lost, next, other} {
		must(t, "stop", "--root", root, id)
		must(t, "remove", "--root", root, id)
	}
	if after := leftovers(t, root); after != before {
		t.Errorf("left behind:\n%s\nbefore:\n%s", after, before)
	}
}

func TestCleanupAfterKilledForeground(t *testing.T) {
	root := newLab(t)
	before := leftovers(t, root)
	cmd := start(t, "--root", root, "--image", "box", "--publish", "22001:8080", "sh", "-c", "echo ready; sleep 98768")
	cmd.Process.Kill()
	cmd.Wait()
	waitCount(t, "98768", 0)
	if left := leftovers(t, root); left == before {
		t.Fatal("nothing to clean up: the test proves nothing")
	}
	must(t, "cleanup", "--root", root)
	if after := leftovers(t, root); after != before {
		t.Errorf("left behind:\n%s\nbefore:\n%s", after, before)
	}
}

// Many instances come and go at once while cleanup keeps running. Cleanup must
// never take a starting instance for a dead one.
func TestConcurrentCyclesLeaveNothing(t *testing.T) {
	root := newLab(t)
	before := leftovers(t, root)
	stop := make(chan struct{})
	var cleaner, cycles sync.WaitGroup
	cleaner.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				if out, code, stderr := aether(t, "cleanup", "--root", root); code != 0 || out != "" {
					t.Errorf("cleanup touched %q: code %d, %s", out, code, stderr)
				}
			}
		}
	})
	for n := range 5 {
		cycles.Go(func() {
			for range 6 {
				id, code, stderr := aether(t, "run", "--detach", "--root", root, "--image", "box",
					"--publish", fmt.Sprintf("%d:8080", 22010+n), "sh", "-c", "trap 'exit 0' TERM; echo x >f; while :; do sleep 0.05; done")
				if code != 0 {
					t.Errorf("run: code %d, %s", code, stderr)
					return
				}
				for _, action := range []string{"stop", "remove"} {
					if _, code, stderr := aether(t, action, "--root", root, id); code != 0 {
						t.Errorf("%s: code %d, %s", action, code, stderr)
					}
				}
			}
		})
	}
	cycles.Wait()
	close(stop)
	cleaner.Wait()
	if after := leftovers(t, root); after != before {
		t.Errorf("left behind:\n%s\nbefore:\n%s", after, before)
	}
}

func TestNoisyLogIsCappedAndComplete(t *testing.T) {
	root := newImage(t, boxManifest)
	id := detach(t, root, "--", "/bin/sh", "-c", "while :; do echo 0123456789012345678901234567890123456789; done")
	dir := filepath.Join(root, "instances", id)
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if _, err := os.Stat(filepath.Join(dir, "log.old")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("never set aside")
		}
	}
	must(t, "stop", "--root", root, id)
	for _, name := range []string{"log", "log.old"} {
		if info, err := os.Stat(filepath.Join(dir, name)); err != nil || info.Size() > 6<<20 {
			t.Errorf("%s: %v, %v", name, info, err)
		}
	}
	// The last words of an instance matter most.
	id = detach(t, root, "--", "/bin/sh", "-c", "echo out; echo err >&2; exit 3")
	waitState(t, root, id, "exited (3)")
	if data, err := os.ReadFile(filepath.Join(root, "instances", id, "log")); err != nil || string(data) != "out\nerr\n" {
		t.Errorf("log %q, %v", data, err)
	}
}

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HarkeZ12/AETHER/internal/agent"
)

const serverManifest = `{"command":"/bin/tool","args":["net-tool","serve","@replica",":8080"],"workdir":"/","user":"10001:10001","env":{}}`

type agentLab struct {
	root, file string
	log        syncBuffer
	cmd        *exec.Cmd
}

// syncBuffer can be read while the agent still writes to it.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func newAgentLab(t *testing.T) *agentLab {
	t.Helper()
	root := newLab(t)
	if err := os.WriteFile(filepath.Join(root, "images/box/image.json"), []byte(serverManifest), 0o644); err != nil {
		t.Fatal(err)
	}
	l := &agentLab{root: root, file: filepath.Join(root, "assignments.json")}
	t.Cleanup(func() {
		l.kill()
		for _, id := range l.running(t) {
			aether(t, "stop", "--root", root, id)
		}
		aether(t, "cleanup", "--root", root)
	})
	return l
}

func (l *agentLab) assign(t *testing.T, image string, replicas ...string) {
	t.Helper()
	list := []agent.Assignment{}
	for _, id := range replicas {
		list = append(list, agent.Assignment{Slot: id, ReplicaID: id, Service: agent.Service{
			ID: "web", Revision: 1, Image: image, Replicas: len(replicas), Port: 8080,
			CPUMilli: 300, MemoryMiB: 64, ReadinessPath: "/readyz"}})
	}
	data, _ := json.Marshal(map[string]any{"assignments": list})
	if err := os.WriteFile(l.file, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func (l *agentLab) start(t *testing.T) {
	t.Helper()
	l.cmd = exec.Command(vmBinary(t), "agent", "--root", l.root, "--assignments", l.file,
		"--secrets", l.root, "--database", database, "--proxy", mgmtAddr)
	l.cmd.Stdout, l.cmd.Stderr = &l.log, &l.log
	if err := l.cmd.Start(); err != nil {
		t.Fatal(err)
	}
}

func (l *agentLab) kill() {
	if l.cmd != nil {
		l.cmd.Process.Kill()
		l.cmd.Wait()
		l.cmd = nil
	}
}

// waitLog waits until the log has n lines containing text.
func (l *agentLab) waitLog(t *testing.T, text string, n int) {
	t.Helper()
	for deadline := time.Now().Add(8 * time.Second); strings.Count(l.log.String(), text) < n; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no %d lines with %q in:\n%s", n, text, l.log.String())
		}
	}
}

func (l *agentLab) running(t *testing.T) (ids []string) {
	t.Helper()
	out, _, _ := aether(t, "list", "--root", l.root)
	for line := range strings.Lines(out) {
		if strings.HasSuffix(strings.TrimSpace(line), "running") {
			ids = append(ids, strings.Fields(line)[0])
		}
	}
	return ids
}

func TestAgentRecoversKilledReplica(t *testing.T) {
	l := newAgentLab(t)
	l.assign(t, "box", "p1", "p2")
	l.start(t)
	l.waitLog(t, "msg=ready", 2)
	expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22000", "p1")
	expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22001", "p2")

	victim, survivor := l.running(t)[0], l.running(t)[1]
	sh(t, "kill -9 "+strconv.Itoa(inspectID(t, l.root, victim).ContainerPID))
	killed := time.Now()
	l.waitLog(t, "msg=ready", 3)
	t.Logf("ready again %v after the kill", time.Since(killed).Round(10*time.Millisecond))

	expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22000", "p1") // same replica, same port
	now := l.running(t)
	if len(now) != 2 || now[0] != survivor || now[1] == victim {
		t.Errorf("running %v, want %s and a new instance", now, survivor)
	}
	if !strings.Contains(l.log.String(), "reason=exited retryIn=1s exitCode=137") {
		t.Errorf("the end is not explained in:\n%s", l.log.String())
	}
}

func TestReplicasSurviveAgentRestart(t *testing.T) {
	l := newAgentLab(t)
	l.assign(t, "box", "p1", "p2")
	l.start(t)
	l.waitLog(t, "msg=ready", 2)
	before := l.running(t)
	l.kill()
	expectBody(t, mgmtNS, mgmtAddr, workerAddr+":22000", "p1") // nobody needs the agent to serve

	l.start(t)
	l.waitLog(t, "msg=ready", 4)
	time.Sleep(500 * time.Millisecond) // time to do something wrong
	if after := l.running(t); fmt.Sprint(after) != fmt.Sprint(before) {
		t.Errorf("running %v, before the restart %v", after, before)
	}
}

// The agent dies at random moments, also while it starts instances.
func TestAgentKilledAtAnyMoment(t *testing.T) {
	l := newAgentLab(t)
	before := leftovers(t, l.root)
	l.assign(t, "box", "p1", "p2", "p3")
	for range 15 {
		l.start(t)
		time.Sleep(time.Duration(rand.IntN(450)) * time.Millisecond)
		l.kill()
		if ids := l.running(t); len(ids) > 0 && rand.IntN(2) == 0 {
			// Zero while it is still starting, and kill -9 0 would end this test.
			if pid := inspectID(t, l.root, ids[0]).ContainerPID; pid != 0 {
				sh(t, "kill -9 "+strconv.Itoa(pid)+" || true")
			}
		}
	}
	l.start(t)
	deadline := time.Now().Add(40 * time.Second)
	for {
		ports := map[int]bool{}
		ids := l.running(t)
		for _, id := range ids {
			ports[inspectID(t, l.root, id).Port.Host] = true
		}
		if len(ids) == 3 && len(ports) == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("running %v on ports %v:\n%s", ids, ports, l.log.String())
		}
		time.Sleep(100 * time.Millisecond)
	}

	l.assign(t, "box")
	for deadline := time.Now().Add(15 * time.Second); leftovers(t, l.root) != before; time.Sleep(50 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("left behind:\n%s\nbefore:\n%s", leftovers(t, l.root), before)
		}
	}
}

func TestBrokenImageBacksOff(t *testing.T) {
	l := newAgentLab(t)
	l.assign(t, "none", "p1")
	l.start(t)
	l.waitLog(t, "msg=ended", 3)
	delays := regexp.MustCompile(`reason=imageMissing retryIn=(\w+)`).FindAllStringSubmatch(l.log.String(), -1)
	if len(delays) < 3 || delays[0][1] != "1s" || delays[1][1] != "2s" || delays[2][1] != "4s" {
		t.Errorf("delays %v in:\n%s", delays, l.log.String())
	}
	// A wrong file must not disturb anything either.
	os.WriteFile(l.file, []byte(`{"assignment": []}`), 0o644)
	l.waitLog(t, "keeping the previous one", 1)
}

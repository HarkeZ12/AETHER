package runtime

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	cgroupMount = "/sys/fs/cgroup"
	// All instances live in one top-level group of their own. Nothing else is
	// put there, and restarting a systemd service cannot end them.
	cgroupParent = cgroupMount + "/aether"

	cpuPeriod = 100_000 // microseconds
	// maxProcesses counts threads too. It stops a fork bomb from using up the
	// machine's process IDs.
	maxProcesses = 512
)

// Limits bounds what an instance may use. Zero means unlimited.
type Limits struct {
	CPUMilli  int `json:"cpuMilli"` // thousandths of one CPU
	MemoryMiB int `json:"memoryMiB"`
}

func (l Limits) validate() error {
	// The kernel accepts no CPU quota below 1 ms per period.
	if l.CPUMilli != 0 && l.CPUMilli < 10 {
		return errors.New("CPU limit must be at least 10 millicores")
	}
	if l.MemoryMiB < 0 {
		return errors.New("memory limit must not be negative")
	}
	return nil
}

// Usage is what an instance consumed over its lifetime.
type Usage struct {
	CPU        time.Duration `json:"cpuNs"`
	Throttled  time.Duration `json:"throttledNs"`     // time spent waiting because of the CPU limit
	PeakMemory int64         `json:"peakMemoryBytes"` // including cached files
}

// cgroup is the kernel's accounting and limiting group of one instance.
type cgroup struct{ path string }

func createCgroup(id string, l Limits) (cgroup, error) {
	if err := os.Mkdir(cgroupParent, 0o755); err != nil && !os.IsExist(err) {
		return cgroup{}, err
	}
	// A group offers a controller's files only if its parent hands it down.
	for _, dir := range []string{cgroupMount, cgroupParent} {
		if err := writeFile(dir, "cgroup.subtree_control", "+cpu +memory +pids"); err != nil {
			return cgroup{}, err
		}
	}
	g := cgroup{filepath.Join(cgroupParent, id)}
	if err := os.Mkdir(g.path, 0o755); err != nil {
		return cgroup{}, err
	}
	if err := g.limit(l); err != nil {
		g.remove()
		return cgroup{}, err
	}
	return g, nil
}

func (g cgroup) limit(l Limits) error {
	settings := [][2]string{
		{"pids.max", strconv.Itoa(maxProcesses)},
		// Out of memory ends the whole instance, not one process of it. A half
		// alive instance would look healthy from the outside.
		{"memory.oom.group", "1"},
	}
	if l.CPUMilli > 0 {
		settings = append(settings, [2]string{"cpu.max", fmt.Sprintf("%d %d", l.CPUMilli*cpuPeriod/1000, cpuPeriod)})
	}
	if l.MemoryMiB > 0 {
		settings = append(settings,
			[2]string{"memory.max", strconv.FormatInt(int64(l.MemoryMiB)<<20, 10)},
			[2]string{"memory.swap.max", "0"}) // swapping would hide the limit
	}
	for _, s := range settings {
		if err := writeFile(g.path, s[0], s[1]); err != nil {
			return err
		}
	}
	return nil
}

func writeFile(dir, name, value string) error {
	if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0); err != nil {
		return fmt.Errorf("set cgroup limit: %w", err)
	}
	return nil
}

// kill ends every process in the group.
func (g cgroup) kill() {
	os.WriteFile(filepath.Join(g.path, "cgroup.kill"), []byte("1"), 0)
}

// remove deletes the group. The kernel may need a moment after the last
// process is gone.
func (g cgroup) remove() error {
	var err error
	for range 50 {
		if err = os.Remove(g.path); err == nil || os.IsNotExist(err) {
			return nil
		}
		time.Sleep(10 * time.Millisecond)
	}
	return err
}

// outOfMemory reports whether the kernel killed anything here for memory.
func (g cgroup) outOfMemory() bool {
	return g.counters("memory.events")["oom_kill"] > 0
}

func (g cgroup) usage() Usage {
	cpu := g.counters("cpu.stat")
	data, _ := os.ReadFile(filepath.Join(g.path, "memory.peak"))
	peak, _ := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	return Usage{
		CPU:        time.Duration(cpu["usage_usec"]) * time.Microsecond,
		Throttled:  time.Duration(cpu["throttled_usec"]) * time.Microsecond,
		PeakMemory: peak,
	}
}

// counters reads a cgroup file with one "name value" pair per line.
func (g cgroup) counters(name string) map[string]int64 {
	values := map[string]int64{}
	f, err := os.Open(filepath.Join(g.path, name))
	if err != nil {
		return values
	}
	defer f.Close()
	for lines := bufio.NewScanner(f); lines.Scan(); {
		if key, value, ok := strings.Cut(lines.Text(), " "); ok {
			values[key], _ = strconv.ParseInt(value, 10, 64)
		}
	}
	return values
}

// mountCgroup shows the instance its own group, read-only. Runtimes such as
// .NET read their memory limit there and would otherwise size themselves for
// the whole machine.
func mountCgroup() error {
	// The namespace takes the caller's current group as its root. It has to be
	// created here: made during clone, it would get the parent's group.
	if err := syscall.Unshare(syscall.CLONE_NEWCGROUP); err != nil {
		return fmt.Errorf("create cgroup namespace: %w", err)
	}
	for _, dir := range []string{"/sys", "/sys/fs", cgroupMount} {
		if err := makeMountPoint(dir); err != nil {
			return err
		}
	}
	if err := syscall.Mount("cgroup2", cgroupMount, "cgroup2",
		syscall.MS_RDONLY|syscall.MS_NOSUID|syscall.MS_NODEV|syscall.MS_NOEXEC, ""); err != nil {
		return fmt.Errorf("mount %s: %w", cgroupMount, err)
	}
	return nil
}

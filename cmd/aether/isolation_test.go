package main

import (
	"bytes"
	"errors"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// These tests run a real aether binary as root. deploy/worker/test-in-vm.sh
// sets AETHER_VM_BIN inside a disposable VM. Everywhere else they are skipped.
func vmBinary(t *testing.T) string {
	t.Helper()
	bin := os.Getenv("AETHER_VM_BIN")
	if bin == "" || os.Geteuid() != 0 {
		t.Skip("needs root in a disposable VM: run deploy/worker/test-in-vm.sh")
	}
	return bin
}

type result struct {
	stdout, stderr string
	code           int
}

func run(t *testing.T, args ...string) result {
	t.Helper()
	cmd := exec.Command(vmBinary(t), append([]string{"run"}, args...)...)
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err := cmd.Run()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	return result{strings.TrimSpace(out.String()), strings.TrimSpace(errOut.String()), cmd.ProcessState.ExitCode()}
}

func read(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestCommandIsPID1WithOwnHostname(t *testing.T) {
	vmBinary(t)
	hostBefore, _ := os.Hostname()
	mountsBefore := read(t, "/proc/self/mountinfo")

	got := run(t, "--hostname", "box", "/bin/sh", "-c", "echo $$ $(hostname)")
	if got.stdout != "1 box" || got.code != 0 {
		t.Fatalf("got %+v, want PID 1 on host box", got)
	}
	if after, _ := os.Hostname(); after != hostBefore {
		t.Errorf("VM hostname changed from %q to %q", hostBefore, after)
	}
	if read(t, "/proc/self/mountinfo") != mountsBefore {
		t.Error("the VM's mounts changed")
	}
}

func TestOnlyOwnProcessesAreVisible(t *testing.T) {
	// The shell lists /proc itself, so every number belongs to its own tree.
	got := run(t, "/bin/sh", "-c", "cd /proc; for p in [0-9]*; do echo $p; done")
	if got.stdout != "1" {
		t.Fatalf("visible PIDs %q, want only 1", got.stdout)
	}
}

func TestNamespacesDifferFromVM(t *testing.T) {
	vmBinary(t)
	for _, ns := range []string{"pid", "uts", "mnt"} {
		host, err := os.Readlink("/proc/self/ns/" + ns)
		if err != nil {
			t.Fatal(err)
		}
		got := run(t, "readlink", "/proc/self/ns/"+ns)
		if got.code != 0 || got.stdout == "" || got.stdout == host {
			t.Errorf("%s namespace: inside %q, VM %q", ns, got.stdout, host)
		}
	}
}

func TestMountsDoNotReachVM(t *testing.T) {
	vmBinary(t)
	dir := t.TempDir()
	got := run(t, "/bin/sh", "-c", "mount -t tmpfs inner "+dir+" && touch "+dir+"/inside && ls "+dir)
	if got.stdout != "inside" {
		t.Fatalf("mount inside failed: %+v", got)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("the VM sees %v from the inner mount", entries)
	}
}

func TestExitCodes(t *testing.T) {
	vmBinary(t)
	plain := t.TempDir() + "/plain"
	if err := os.WriteFile(plain, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		command []string
		code    int
		stderr  string
	}{
		{"success", []string{"true"}, 0, ""},
		{"own code", []string{"/bin/sh", "-c", "exit 7"}, 7, ""},
		{"missing in PATH", []string{"no-such-command"}, 127, "no-such-command"},
		{"missing path", []string{"/no/such/command"}, 127, "/no/such/command"},
		{"not executable", []string{plain}, 126, "permission denied"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, tt.command...)
			if got.code != tt.code || !strings.Contains(got.stderr, tt.stderr) || (tt.stderr == "" && got.stderr != "") {
				t.Fatalf("got %+v, want code %d and stderr with %q", got, tt.code, tt.stderr)
			}
		})
	}
}

func command(t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	return exec.Command(vmBinary(t), append([]string{"run"}, args...)...)
}

// start runs a command that prints "ready" once it is set up.
func start(t *testing.T, args ...string) *exec.Cmd {
	t.Helper()
	cmd := command(t, args...)
	startReady(t, cmd)
	return cmd
}

func startReady(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	buf := make([]byte, len("ready"))
	if _, err := io.ReadFull(out, buf); err != nil || string(buf) != "ready" {
		t.Fatalf("script did not start: %q, %v", buf, err)
	}
}

// countArg counts VM processes with this exact argument.
func countArg(t *testing.T, arg string) int {
	t.Helper()
	entries, err := os.ReadDir("/proc")
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range entries {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		data, _ := os.ReadFile("/proc/" + e.Name() + "/cmdline")
		for _, a := range strings.Split(string(data), "\x00") {
			if a == arg {
				n++
			}
		}
	}
	return n
}

// childPID returns the VM's PID of the only child of pid.
func childPID(t *testing.T, pid int) string {
	t.Helper()
	out, err := exec.Command("pgrep", "-P", strconv.Itoa(pid)).Output()
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(out))
}

// waitCount waits until exactly want VM processes have this argument.
func waitCount(t *testing.T, arg string, want int) {
	t.Helper()
	got := countArg(t, arg)
	for deadline := time.Now().Add(3 * time.Second); got != want; got = countArg(t, arg) {
		if time.Now().After(deadline) {
			t.Fatalf("%d processes with argument %s after 3s, want %d", got, arg, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestExitOfPID1EndsItsChildren(t *testing.T) {
	const arg = "98761"
	cmd := start(t, "/bin/sh", "-c", "trap 'exit 3' TERM; sleep "+arg+" & echo ready; wait")
	// The shell can print ready before its child has become sleep.
	waitCount(t, arg, 1)
	cmd.Process.Signal(syscall.SIGTERM) // reaches only the shell, which then exits
	cmd.Wait()
	if code := cmd.ProcessState.ExitCode(); code != 3 {
		t.Fatalf("exit code %d, want 3", code)
	}
	waitCount(t, arg, 0)
}

func TestKillingAetherEndsTheCommand(t *testing.T) {
	t.Cleanup(func() { aether(t, "cleanup") })
	const arg = "98762"
	cmd := start(t, "/bin/sh", "-c", "sleep "+arg+" & echo ready; wait")
	waitCount(t, arg, 1)
	cmd.Process.Kill()
	waitCount(t, arg, 0)
}

func TestTermReachesTheCommand(t *testing.T) {
	cmd := start(t, "/bin/sh", "-c", "trap 'exit 42' TERM; echo ready; while :; do sleep 0.05; done")
	cmd.Process.Signal(syscall.SIGTERM)
	cmd.Wait()
	if code := cmd.ProcessState.ExitCode(); code != 42 {
		t.Fatalf("exit code %d, want 42 from the command's own handler", code)
	}
}

func TestCommandIgnoringTermIsKilled(t *testing.T) {
	t.Parallel() // waits for the full grace period
	cmd := start(t, "/bin/sh", "-c", "echo ready; while :; do sleep 0.05; done")
	began := time.Now()
	cmd.Process.Signal(syscall.SIGTERM)
	cmd.Wait()
	if code := cmd.ProcessState.ExitCode(); code != 137 {
		t.Fatalf("exit code %d, want 137", code)
	}
	if took := time.Since(began); took < 9*time.Second || took > 15*time.Second {
		t.Fatalf("killed after %v, want about 10s", took)
	}
}

func TestInteractiveShellKeepsExitCode(t *testing.T) {
	// script gives the shell a real terminal and passes its exit code on.
	cmd := exec.Command("script", "-qec", vmBinary(t)+" run --hostname box /bin/sh", "/dev/null")
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	timer := time.AfterFunc(10*time.Second, func() { cmd.Process.Kill() })
	defer timer.Stop()

	var screen strings.Builder
	waitFor := func(text string) {
		t.Helper()
		buf := make([]byte, 256)
		for !strings.Contains(screen.String(), text) {
			n, err := out.Read(buf)
			screen.Write(buf[:n])
			if err != nil {
				t.Fatalf("no %q on screen: %q", text, screen.String())
			}
		}
		screen.Reset()
	}
	waitFor("# ")
	in.Write([]byte("sleep 98763\n"))
	waitCount(t, "98763", 1)
	in.Write([]byte("\x03")) // Ctrl-C ends sleep, not the shell
	waitFor("# ")
	in.Write([]byte("exit 5\n"))
	rest, _ := io.ReadAll(out)
	cmd.Wait()
	if code := cmd.ProcessState.ExitCode(); code != 5 {
		t.Fatalf("exit code %d, want 5; screen %q", code, rest)
	}
}

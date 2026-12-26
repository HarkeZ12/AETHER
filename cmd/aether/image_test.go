package main

import (
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// newImage installs a small busybox image under a fresh data directory.
func newImage(t *testing.T, manifest string) (root string) {
	t.Helper()
	vmBinary(t)
	busybox, err := exec.LookPath("busybox")
	if err != nil {
		t.Fatal(err)
	}
	root = t.TempDir()
	t.Cleanup(func() { aether(t, "cleanup", "--root", root) }) // for tests that kill aether
	rootfs := filepath.Join(root, "images", "box", "rootfs")
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(os.MkdirAll(filepath.Join(rootfs, "bin"), 0o755))
	must(exec.Command("cp", busybox, filepath.Join(rootfs, "bin", "busybox")).Run())
	for _, name := range []string{"sh", "ls", "cat", "id", "sleep", "readlink", "rm", "grep", "awk"} {
		must(os.Symlink("busybox", filepath.Join(rootfs, "bin", name)))
	}
	must(os.Mkdir(filepath.Join(rootfs, "data"), 0o755))
	must(os.Chmod(filepath.Join(rootfs, "data"), 0o777)) // not limited by umask
	must(os.WriteFile(filepath.Join(rootfs, "data", "base"), []byte("original"), 0o644))
	must(os.Chown(filepath.Join(rootfs, "data", "base"), 10001, 10001))
	must(os.WriteFile(filepath.Join(rootfs, "root-only"), []byte("x"), 0o600))
	must(os.WriteFile(filepath.Join(root, "images", "box", "image.json"), []byte(manifest), 0o644))
	return root
}

const boxManifest = `{"command":"/bin/sh","args":["-c","echo from the manifest"],"workdir":"/data","user":"10001:10001","env":{"GREETING":"hi"}}`

func runImage(t *testing.T, root, script string) result {
	t.Helper()
	return run(t, "--root", root, "--image", "box", "sh", "-c", script)
}

// tree describes every file below dir, including its content.
func tree(t *testing.T, dir string) string {
	t.Helper()
	var b strings.Builder
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		b.WriteString(path + " " + info.Mode().String() + " " + info.ModTime().String())
		if info.Mode().IsRegular() && info.Size() < 1024 {
			b.WriteString(" " + read(t, path))
		}
		b.WriteString("\n")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return b.String()
}

func expectNoInstances(t *testing.T, root string) {
	t.Helper()
	if left, _ := os.ReadDir(filepath.Join(root, "instances")); len(left) != 0 {
		t.Errorf("instance directories left behind: %v", left)
	}
}

func TestInstancesDoNotShareFileChanges(t *testing.T) {
	root := newImage(t, boxManifest)
	before, mounts := tree(t, filepath.Join(root, "images")), read(t, "/proc/self/mountinfo")

	// The first instance changes everything and stays alive while the second looks.
	first := start(t, "--root", root, "--image", "box", "sh", "-c",
		"echo mine >new && echo changed >base && rm base && echo again >base && echo ready && sleep 98764")
	second := runImage(t, root, "ls; cat base; echo other >new; cat new")
	if second.stdout != "base\noriginalother" {
		t.Errorf("second instance saw %q (%s)", second.stdout, second.stderr)
	}
	// The first still has its own version, seen through its root directory.
	inner := childPID(t, first.Process.Pid)
	if got := read(t, "/proc/"+inner+"/root/data/new"); got != "mine\n" {
		t.Errorf("first instance now has %q", got)
	}
	if read(t, "/proc/self/mountinfo") != mounts {
		t.Error("the VM's mounts changed while an instance was running")
	}
	first.Process.Signal(os.Interrupt) // absorbed: must not end it
	first.Process.Kill()
	first.Wait()
	waitCount(t, "98764", 0)

	if got := runImage(t, root, "ls; cat base"); got.stdout != "base\noriginal" {
		t.Errorf("a new instance saw %q", got.stdout)
	}
	if after := tree(t, filepath.Join(root, "images")); after != before {
		t.Errorf("the image changed:\n%s\nwas:\n%s", after, before)
	}
}

func TestInstanceDirectoryIsRemoved(t *testing.T) {
	root := newImage(t, boxManifest)
	for _, script := range []string{"echo x >new", "exit 4", "no-such-command"} {
		runImage(t, root, script)
		expectNoInstances(t, root)
	}
}

func TestImageManifestIsApplied(t *testing.T) {
	root := newImage(t, boxManifest)
	if got := run(t, "--root", root, "--image", "box"); got.stdout != "from the manifest" {
		t.Errorf("default command: %+v", got)
	}
	t.Setenv("AETHER_TEST_SECRET", "must-not-leak")
	got := runImage(t, root, `echo "$GREETING $PWD [$AETHER_TEST_SECRET]"`)
	if got.stdout != "hi /data []" {
		t.Errorf("environment: %+v", got)
	}
}

func TestInstanceHasNoPrivileges(t *testing.T) {
	root := newImage(t, boxManifest)
	got := runImage(t, root, "id -u; id -g; grep -E '^(Groups|CapPrm|CapEff|NoNewPrivs):' /proc/self/status")
	want := "10001\n10001\nGroups:\t \nCapPrm:\t0000000000000000\nCapEff:\t0000000000000000\nNoNewPrivs:\t1"
	if got.stdout != want {
		t.Errorf("got %q (%s)\nwant %q", got.stdout, got.stderr, want)
	}
	for _, script := range []string{"cat /root-only", "echo x >/etc-file", "echo x >/proc/sys/kernel/hostname"} {
		if got := runImage(t, root, script); got.code == 0 {
			t.Errorf("%q was allowed", script)
		}
	}
}

func TestVMFilesAreUnreachable(t *testing.T) {
	root := newImage(t, boxManifest)
	got := runImage(t, root, "ls /; echo --; while read -r _ _ _ _ point _; do echo $point; done </proc/self/mountinfo; ls "+root)
	want := "bin\ndata\ndev\nproc\nroot-only\nsys\n--\n/\n/dev\n/sys/fs/cgroup\n/proc"
	if got.stdout != want || got.code == 0 {
		t.Errorf("got %+v\nwant %q and a failing last ls", got, want)
	}
}

func TestDevicesWork(t *testing.T) {
	root := newImage(t, boxManifest)
	got := runImage(t, root, "ls /dev && echo x >/dev/null && cat /dev/null && ls -l /proc/self/fd | grep -c /")
	if !strings.HasPrefix(got.stdout, "fd\nfull\nnull\nrandom\nstderr\nstdin\nstdout\ntty\nurandom\nzero\n") {
		t.Errorf("got %+v", got)
	}
}

// Changing user cancels the kernel's parent death signal, so this needs its
// own test besides the one without an image.
func TestKillingAetherEndsTheInstance(t *testing.T) {
	root := newImage(t, boxManifest)
	const arg = "98765"
	cmd := start(t, "--root", root, "--image", "box", "sh", "-c", "sleep "+arg+" & echo ready; wait")
	waitCount(t, arg, 1)
	cmd.Process.Kill()
	waitCount(t, arg, 0)
}

func TestImageFailures(t *testing.T) {
	root := newImage(t, boxManifest)
	tests := []struct {
		name   string
		args   []string
		code   int
		stderr string
	}{
		{"missing image", []string{"--image", "none"}, 125, "none"},
		{"missing command", []string{"--image", "box", "no-such-command"}, 127, "no-such-command"},
		{"host command", []string{"--image", "box", "/usr/bin/python3"}, 127, "python3"},
		{"not executable", []string{"--image", "box", "/data/base"}, 126, "permission denied"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, append([]string{"--root", root}, tt.args...)...)
			if got.code != tt.code || !strings.Contains(got.stderr, tt.stderr) {
				t.Errorf("got %+v, want code %d and %q", got, tt.code, tt.stderr)
			}
		})
	}
	t.Run("missing workdir", func(t *testing.T) {
		root := newImage(t, strings.Replace(boxManifest, "/data", "/nowhere", 1))
		if got := runImage(t, root, "true"); got.code != 125 || !strings.Contains(got.stderr, "workdir") {
			t.Errorf("got %+v", got)
		}
	})
	expectNoInstances(t, root)
}

package runtime

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// prNoNewPrivs is PR_SET_NO_NEW_PRIVS, which package syscall does not define.
const prNoNewPrivs = 38

// rootConfig tells Init which filesystem to switch to and which user to become.
type rootConfig struct {
	Lower   string // the image, never written to
	Dir     string // this instance's own directory
	Workdir string
	UID     int
	GID     int
}

func (r rootConfig) upper() string  { return filepath.Join(r.Dir, "upper") }
func (r rootConfig) work() string   { return filepath.Join(r.Dir, "work") }
func (r rootConfig) merged() string { return filepath.Join(r.Dir, "merged") }

// createLayers makes the directories OverlayFS needs in an instance's directory.
func createLayers(dir string) error {
	r := rootConfig{Dir: dir}
	for _, d := range []string{r.upper(), r.work(), r.merged()} {
		if err := os.Mkdir(d, 0o755); err != nil {
			return err
		}
	}
	return nil
}

// removeLayers deletes everything the instance wrote.
func removeLayers(dir string) error {
	r := rootConfig{Dir: dir}
	return errors.Join(os.RemoveAll(r.upper()), os.RemoveAll(r.work()), os.RemoveAll(r.merged()))
}

// enter makes the image, covered by the instance's writable layer, the root
// filesystem. Every mount is made inside this mount namespace, so the kernel
// removes them all with the last process and the host never sees them.
func (r rootConfig) enter() error {
	merged := r.merged()
	options := "lowerdir=" + r.Lower + ",upperdir=" + r.upper() + ",workdir=" + r.work()
	if err := syscall.Mount("overlay", merged, "overlay", syscall.MS_NOSUID|syscall.MS_NODEV, options); err != nil {
		return fmt.Errorf("mount overlay: %w", err)
	}
	if err := os.Chdir(merged); err != nil {
		return err
	}
	// With both arguments ".", the old root ends up mounted on top of the new
	// one. Detaching "." then removes it, and no extra directory is needed.
	if err := syscall.PivotRoot(".", "."); err != nil {
		return fmt.Errorf("switch root: %w", err)
	}
	if err := syscall.Unmount(".", syscall.MNT_DETACH); err != nil {
		return fmt.Errorf("detach old root: %w", err)
	}
	return os.Chdir("/")
}

// mountDev gives the instance a /dev with only harmless devices.
func mountDev() error {
	if err := makeMountPoint("/dev"); err != nil {
		return err
	}
	if err := syscall.Mount("tmpfs", "/dev", "tmpfs", syscall.MS_NOSUID|syscall.MS_NOEXEC, "mode=755,size=64k"); err != nil {
		return fmt.Errorf("mount /dev: %w", err)
	}
	for _, d := range []struct {
		name         string
		major, minor int
	}{
		{"null", 1, 3}, {"zero", 1, 5}, {"full", 1, 7},
		{"random", 1, 8}, {"urandom", 1, 9}, {"tty", 5, 0},
	} {
		if err := syscall.Mknod("/dev/"+d.name, syscall.S_IFCHR|0o666, d.major<<8|d.minor); err != nil {
			return fmt.Errorf("create /dev/%s: %w", d.name, err)
		}
	}
	for name, target := range map[string]string{
		"fd": "/proc/self/fd", "stdin": "/proc/self/fd/0",
		"stdout": "/proc/self/fd/1", "stderr": "/proc/self/fd/2",
	} {
		if err := os.Symlink(target, "/dev/"+name); err != nil {
			return err
		}
	}
	return nil
}

// makeMountPoint creates path if the image lacks it. A symlink there is refused.
func makeMountPoint(path string) error {
	if err := os.Mkdir(path, 0o755); err != nil && !os.IsExist(err) {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s in the image is not a directory", path)
	}
	return nil
}

// dropPrivileges permanently switches to the image's user. Leaving UID 0 also
// clears the capabilities, and no_new_privs keeps setuid programs in the image
// from giving any back.
func (r rootConfig) dropPrivileges() error {
	if err := prctl(prNoNewPrivs, 1); err != nil {
		return fmt.Errorf("set no_new_privs: %w", err)
	}
	if err := syscall.Setgroups(nil); err != nil {
		return fmt.Errorf("clear groups: %w", err)
	}
	if err := syscall.Setgid(r.GID); err != nil {
		return fmt.Errorf("set group: %w", err)
	}
	if err := syscall.Setuid(r.UID); err != nil {
		return fmt.Errorf("set user: %w", err)
	}
	return nil
}

// prctl changes only the calling thread, so the caller must stay locked to it
// until exec.
func prctl(option, value uintptr) error {
	if _, _, errno := syscall.RawSyscall6(syscall.SYS_PRCTL, option, value, 0, 0, 0, 0); errno != 0 {
		return errno
	}
	return nil
}

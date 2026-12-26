package runtime

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"syscall"
	"time"
)

// SuperviseCommand is the hidden first argument that makes the aether binary
// call Supervise.
const SuperviseCommand = "supervise"

// Instance is the record of one run, stored in <root>/instances/<id>/state.json.
//
// Whoever runs an instance, a foreground aether or a supervisor, holds a lock
// on the "lock" file next to it. The kernel releases the lock when that process
// ends for any reason, so a held lock proves it is alive. A stored PID alone
// could belong to an unrelated process by now.
type Instance struct {
	ID           string     `json:"id"`
	Image        string     `json:"image,omitempty"`
	Command      []string   `json:"command"`
	Limits       Limits     `json:"limits"`
	Port         Port       `json:"port"`
	Replica      string     `json:"replica,omitempty"`
	Detached     bool       `json:"detached"`
	PID          int        `json:"pid"`          // the process holding the lock
	ContainerPID int        `json:"containerPid"` // the instance's PID 1
	Started      time.Time  `json:"started"`
	Finished     *time.Time `json:"finished"`
	// Result stays nil if the supervisor was killed and saw no end.
	Result *Result `json:"result"`

	Running bool `json:"running"` // determined when read
	dir     string
}

var idPattern = regexp.MustCompile(`^[0-9a-f]{12}$`)

// ErrNotFound means there is no instance with the given ID.
var ErrNotFound = errors.New("no such instance")

func instanceDir(root, id string) string { return filepath.Join(root, "instances", id) }

// LogPath is where the output of a detached instance goes.
func (i Instance) LogPath() string { return filepath.Join(i.dir, "log") }

func (i Instance) save() error {
	data, err := json.MarshalIndent(i, "", "  ")
	if err != nil {
		return err
	}
	path := filepath.Join(i.dir, "state.json")
	return ReplaceFile(path, data)
}

// ReplaceFile writes a file so that readers, and a machine that crashes, only
// ever see the old or the complete new content.
func ReplaceFile(path string, data []byte) error {
	if err := writeSynced(path+".tmp", data); err != nil {
		return err
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return err
	}
	// The new name is on disk only once its directory is.
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// writeSynced returns once the data is on disk. Without that, a power failure
// after the rename can leave an empty file under the final name.
func writeSynced(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Sync(), f.Close())
}

// lockFile waits for an exclusive lock. Closing the file releases it.
func lockFile(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	for {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
		if err != syscall.EINTR {
			break
		}
	}
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("lock %s: %w", path, err)
	}
	return f, nil
}

// lockWorker serializes the short steps in which cleaning up could mistake a
// starting instance for a dead one.
func lockWorker() (*os.File, error) { return lockFile("/run/aether.lock") }

// claim records a new instance and marks it as alive. It comes before every
// other resource, so that whatever a crash leaves behind has a record.
func claim(root string, i Instance) (Instance, *os.File, error) {
	worker, err := lockWorker()
	if err != nil {
		return i, nil, err
	}
	defer worker.Close()
	i.dir = instanceDir(root, i.ID)
	if err := os.MkdirAll(filepath.Dir(i.dir), 0o700); err != nil {
		return i, nil, err
	}
	if err := os.Mkdir(i.dir, 0o700); err != nil {
		return i, nil, err
	}
	lock, err := lockFile(filepath.Join(i.dir, "lock"))
	if err == nil {
		if err = i.save(); err != nil {
			lock.Close()
		}
	}
	if err != nil {
		os.RemoveAll(i.dir)
		return i, nil, err
	}
	return i, lock, nil
}

func alive(dir string) bool {
	f, err := os.Open(filepath.Join(dir, "lock"))
	if err != nil {
		return false
	}
	defer f.Close()
	return errors.Is(syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB), syscall.EWOULDBLOCK)
}

// Inspect returns one instance, with its current usage while it runs.
func Inspect(root, id string) (Instance, Usage, error) {
	var i Instance
	if !idPattern.MatchString(id) {
		return i, Usage{}, ErrNotFound
	}
	dir := instanceDir(root, id)
	running := alive(dir) // before reading, so a final record is never missed
	data, err := os.ReadFile(filepath.Join(dir, "state.json"))
	if os.IsNotExist(err) {
		return i, Usage{}, ErrNotFound
	}
	if err != nil {
		return i, Usage{}, err
	}
	if err := json.Unmarshal(data, &i); err != nil {
		return i, Usage{}, fmt.Errorf("instance %s: %w", id, err)
	}
	i.dir = dir
	i.Running = running && i.Result == nil
	if i.Result != nil {
		return i, i.Result.Usage, nil
	}
	return i, cgroup{filepath.Join(cgroupParent, id)}.usage(), nil
}

// List returns all recorded instances, oldest first. An unreadable record causes
// an error but does not hide the others. The list is nil only if nothing could be
// read at all.
func List(root string) ([]Instance, error) {
	entries, err := os.ReadDir(filepath.Join(root, "instances"))
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	list := []Instance{}
	var errs []error
	for _, e := range entries {
		i, _, err := Inspect(root, e.Name())
		if errors.Is(err, ErrNotFound) {
			continue // just starting or just removed
		}
		if err != nil {
			errs = append(errs, err)
			continue
		}
		list = append(list, i)
	}
	slices.SortStableFunc(list, func(a, b Instance) int { return a.Started.Compare(b.Started) })
	return list, errors.Join(errs...)
}

// Stop asks an instance to end and waits until it has and its resources are
// free. Its supervisor sends SIGKILL after StopGrace.
func Stop(root, id string) error {
	i, _, err := Inspect(root, id)
	if err != nil {
		return err
	}
	// The process handle cannot move on to another process with the same PID.
	// Checking the lock afterwards proves that it is the right one.
	if p, err := os.FindProcess(i.PID); err == nil {
		defer p.Release()
		if alive(i.dir) {
			if err := p.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
				return err
			}
		}
	}
	for deadline := time.Now().Add(StopGrace + 5*time.Second); alive(i.dir); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			return fmt.Errorf("instance %s did not stop", id)
		}
	}
	return nil
}

// Remove deletes a stopped instance with its record and log.
func Remove(root, id string) error {
	worker, err := lockWorker()
	if err != nil {
		return err
	}
	defer worker.Close()
	i, _, err := Inspect(root, id)
	if err != nil {
		return err
	}
	if alive(i.dir) {
		return fmt.Errorf("instance %s is running: stop it first", id)
	}
	if err := release(i); err != nil {
		return err
	}
	return os.RemoveAll(i.dir)
}

// Cleanup frees what instances left behind whose aether process was killed. It
// returns their IDs. Running instances are not touched. Records of detached
// instances are kept until Remove.
func Cleanup(root string) ([]string, error) {
	worker, err := lockWorker()
	if err != nil {
		return nil, err
	}
	defer worker.Close()
	entries, err := os.ReadDir(filepath.Join(root, "instances"))
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	var cleaned []string
	var errs []error
	for _, e := range entries {
		id := e.Name()
		dir := instanceDir(root, id)
		if !idPattern.MatchString(id) || alive(dir) {
			continue
		}
		i, _, err := Inspect(root, id)
		if err != nil {
			// Killed before the record was complete, so before anything else
			// was created.
			i = Instance{ID: id, dir: dir}
		}
		if i.Result != nil {
			continue // ended normally and cleaned up after itself
		}
		if err := release(i); err != nil {
			errs = append(errs, fmt.Errorf("instance %s: %w", id, err))
			continue
		}
		if !i.Detached {
			errs = append(errs, os.RemoveAll(dir))
		}
		cleaned = append(cleaned, id)
	}
	return cleaned, errors.Join(errs...)
}

// release frees the resources of a dead instance. Doing it twice is harmless.
// The caller holds the worker lock.
func release(i Instance) error {
	g := cgroup{filepath.Join(cgroupParent, i.ID)}
	g.kill()
	return errors.Join(g.remove(), i.Port.forget(), removeLayers(i.dir))
}

// reply is what Supervise tells Start.
type reply struct {
	Instance Instance
	Result   Result
	Error    string
}

// Start runs an instance in the background and returns once its command is
// running. A supervisor process of its own looks after it, so the instance
// outlives the caller. If the command could not be started, nothing is left.
func Start(s Spec) (Instance, Result, error) {
	failed := Result{Reason: StartFailed, Code: ExitSetupFailed}
	specRead, specWrite, err := os.Pipe()
	if err != nil {
		return Instance{}, failed, err
	}
	defer specRead.Close()
	defer specWrite.Close()
	replyRead, replyWrite, err := os.Pipe()
	if err != nil {
		return Instance{}, failed, err
	}
	defer replyRead.Close()
	defer replyWrite.Close()

	cmd := exec.Command("/proc/self/exe", SuperviseCommand)
	cmd.Dir = "/"
	cmd.ExtraFiles = []*os.File{specRead, replyWrite} // configFD, statusFD
	// A session of its own keeps it safe from the caller's terminal.
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		return Instance{}, failed, fmt.Errorf("start supervisor: %w", err)
	}
	specRead.Close()
	replyWrite.Close()
	go cmd.Wait() // no zombie if the caller lives longer

	if err := json.NewEncoder(specWrite).Encode(s); err != nil {
		return Instance{}, failed, fmt.Errorf("start supervisor: %w", err)
	}
	var r reply
	if err := json.NewDecoder(replyRead).Decode(&r); err != nil {
		return Instance{}, failed, errors.New("the supervisor ended unexpectedly")
	}
	if r.Error != "" {
		return Instance{}, r.Result, errors.New(r.Error)
	}
	r.Instance.dir = instanceDir(s.root(), r.Instance.ID)
	r.Instance.Running = true
	return r.Instance, Result{}, nil
}

// Supervise is the background process behind Start.
func Supervise() error {
	syscall.CloseOnExec(configFD)
	syscall.CloseOnExec(statusFD)
	var s Spec
	if err := json.NewDecoder(os.NewFile(configFD, "spec")).Decode(&s); err != nil {
		return errors.New("supervise is internal: use aether run --detach")
	}
	out := os.NewFile(statusFD, "reply")
	started := false
	result, err := s.run(true, func(i Instance) {
		started = true
		json.NewEncoder(out).Encode(reply{Instance: i})
		out.Close()
	})
	if !started {
		r := reply{Result: result, Error: "the command ended during setup"}
		if err != nil {
			r.Error = err.Error()
		}
		json.NewEncoder(out).Encode(r)
	}
	return nil
}

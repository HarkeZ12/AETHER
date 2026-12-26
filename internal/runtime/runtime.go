// Package runtime starts commands in their own Linux namespaces.
//
// Starting one takes two steps, because some of the work can only be done
// from inside the new namespaces:
//
//   - Run (outside) clones a child into new namespaces and waits for it.
//   - Init (inside, as PID 1) prepares the filesystem, hostname and user, then
//     replaces itself with the requested command.
//
// The kernel is shared and there is no system call filter, so only trusted
// images may be run.
package runtime

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"os/signal"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// InitCommand is the hidden first argument that makes the aether binary call Init.
const InitCommand = "init"

// Exit codes for failures that are not the command's own.
const (
	ExitSetupFailed   = 125
	ExitCannotExecute = 126
	ExitNotFound      = 127
)

// StopGrace is how long a command may take to exit after SIGTERM.
const StopGrace = 10 * time.Second

// defaultPath is where commands are searched for inside an image.
const defaultPath = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

// File descriptors Init receives.
const (
	configFD = 3 // its configuration
	statusFD = 4 // where it reports why it could not start the command
)

// Reason says why an instance ended. The values are part of the wire contract.
type Reason string

const (
	Exited       Reason = "exited"
	OOMKilled    Reason = "oomKilled"
	StartFailed  Reason = "startFailed"
	ImageMissing Reason = "imageMissing"
)

// Result describes a finished run. Code is meant for the shell: it is the
// command's own only if the command was started.
type Result struct {
	Reason Reason `json:"reason"`
	Code   int    `json:"code"`
	Usage  Usage  `json:"usage"`
}

// startFailure is how Init tells Run what went wrong.
type startFailure struct {
	Code    int
	Message string
}

// Spec describes one isolated process.
type Spec struct {
	Hostname string
	// Command replaces the image's own command and arguments if given.
	Command []string
	// Image is an installed alias. Without one the command runs as root on the
	// host's filesystem.
	Image  string
	Limits Limits
	// Port needs an image. Without a port the instance has no network.
	Port Port
	// Env overrides the image's variables. It may hold secrets, so it is never
	// recorded.
	Env map[string]string
	// Replica is a label by which the node agent recognizes its instances.
	Replica string
	// Root is the data directory, DefaultRoot if empty.
	Root string
}

// config is what Run sends to Init. It travels through a pipe, because
// arguments are visible to every user of the machine.
type config struct {
	Hostname string
	Command  []string
	Env      []string
	Root     *rootConfig // nil keeps the host's filesystem and user
}

func (s Spec) validate() error {
	if len(s.Command) == 0 && s.Image != "" {
		// The image provides the command.
	} else if len(s.Command) == 0 || s.Command[0] == "" {
		return errors.New("no command given")
	}
	if len(s.Hostname) == 0 || len(s.Hostname) > 64 {
		return errors.New("hostname must be 1 to 64 bytes")
	}
	for name := range s.Env {
		if name == "" || strings.Contains(name, "=") {
			return fmt.Errorf("invalid environment name %q", name)
		}
	}
	if s.Port != (Port{}) && s.Image == "" {
		return errors.New("publishing a port needs an image")
	}
	return errors.Join(s.Limits.validate(), s.Port.validate())
}

// Run starts the command with the caller's standard streams and waits for it.
// Nothing remains afterwards. An error means the command never ran, or that
// waiting for it failed.
func Run(s Spec) (Result, error) { return s.run(false, nil) }

func (s Spec) root() string {
	if s.Root == "" {
		return DefaultRoot
	}
	return s.Root
}

// run does the work of Run and Supervise. It calls started once the command is
// running. The record of a detached instance is kept if it got that far.
func (s Spec) run(detached bool, started func(Instance)) (Result, error) {
	failed := func(err error) (Result, error) {
		return Result{Reason: StartFailed, Code: ExitSetupFailed}, err
	}
	if err := s.validate(); err != nil {
		return failed(err)
	}
	if os.Geteuid() != 0 {
		return failed(errors.New("creating namespaces requires root"))
	}
	cfg, err := s.prepare()
	if errors.Is(err, errImageMissing) {
		return Result{Reason: ImageMissing, Code: ExitSetupFailed}, err
	}
	if err != nil {
		return failed(err)
	}

	instance, lock, err := claim(s.root(), Instance{
		ID: newID(), Image: s.Image, Command: cfg.Command, Limits: s.Limits, Port: s.Port, Replica: s.Replica,
		Detached: detached, PID: os.Getpid(), Started: time.Now(),
	})
	if err != nil {
		return failed(fmt.Errorf("record instance: %w", err))
	}
	keep := false
	defer func() {
		if !keep {
			os.RemoveAll(instance.dir)
		}
		lock.Close() // last: tells Stop that everything is free
	}()
	var output io.Writer // nil means this process's own streams
	if detached {
		log, err := openLog(instance.LogPath())
		if err != nil {
			return failed(err)
		}
		defer log.Close()
		output = log
	}
	if cfg.Root != nil {
		cfg.Root.Dir = instance.dir
		defer removeLayers(instance.dir)
		if err := createLayers(instance.dir); err != nil {
			return failed(err)
		}
	}
	group, err := createCgroup(instance.ID, s.Limits)
	if err != nil {
		return failed(err)
	}
	defer group.remove()

	failure, status, err := runInit(cfg, group, s.Port, output, func(pid int) error {
		instance.ContainerPID, instance.Started = pid, time.Now()
		if err := instance.save(); err != nil {
			return err
		}
		keep = detached
		if started != nil {
			started(instance)
		}
		return nil
	})
	if err != nil {
		return failed(err)
	}
	result := Result{Reason: Exited, Code: exitCode(status), Usage: group.usage()}
	switch {
	// Both are needed: SIGKILL alone can come from anyone.
	case status.Signaled() && status.Signal() == syscall.SIGKILL && group.outOfMemory():
		result.Reason = OOMKilled
	case failure != nil:
		result.Reason, result.Code = StartFailed, failure.Code
		return result, errors.New(failure.Message)
	}
	if keep {
		now := time.Now()
		instance.Finished, instance.Result = &now, &result
		if err := instance.save(); err != nil {
			return result, err
		}
	}
	return result, nil
}

// runInit starts Init in new namespaces, already inside group, and waits for
// the process to end. It calls started with the PID once the command is running.
// Otherwise failure says why it is not.
func runInit(cfg config, group cgroup, port Port, output io.Writer, started func(pid int) error) (failure *startFailure, status syscall.WaitStatus, err error) {
	// Pdeathsig fires when the creating thread exits, not the whole process,
	// so keep this goroutine on one thread until the child is gone.
	goruntime.LockOSThread()
	defer goruntime.UnlockOSThread()

	// Catch signals before starting the child, so none can end this process
	// in between. Notify is used instead of Ignore because ignored signals
	// would stay ignored in the command.
	signals := make(chan os.Signal, 8)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGTERM, syscall.SIGHUP)
	defer signal.Stop(signals)

	// The write end stays open until the child is gone: Init takes a closed pipe
	// as a sign that this process died.
	configRead, configWrite, err := os.Pipe()
	if err != nil {
		return nil, 0, err
	}
	defer configRead.Close()
	defer configWrite.Close()
	// Exec closes the write end, so end of file without a message means success.
	statusRead, statusWrite, err := os.Pipe()
	if err != nil {
		return nil, 0, err
	}
	defer statusRead.Close()
	defer statusWrite.Close()
	groupDir, err := os.Open(group.path)
	if err != nil {
		return nil, 0, err
	}
	defer groupDir.Close()

	cmd := exec.Command("/proc/self/exe", InitCommand)
	cmd.ExtraFiles = []*os.File{configRead, statusWrite} // configFD, statusFD
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if output != nil {
		cmd.Stdout, cmd.Stderr = output, output
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: syscall.CLONE_NEWUTS | syscall.CLONE_NEWPID | syscall.CLONE_NEWNS,
		Pdeathsig:  syscall.SIGKILL,
		// Joining the group later would leave a moment without limits.
		UseCgroupFD: true,
		CgroupFD:    int(groupDir.Fd()),
	}
	if cfg.Root != nil {
		cmd.SysProcAttr.Cloneflags |= syscall.CLONE_NEWNET
	}
	// An interactive shell remembers the terminal's foreground group and restores
	// it on exit. Ours does not exist in its PID namespace, so give the child a
	// group of its own and take the terminal back afterwards.
	stdin := int(os.Stdin.Fd())
	if group, ok := foregroundGroup(stdin); ok && group == syscall.Getpgrp() {
		cmd.SysProcAttr.Foreground = true
		cmd.SysProcAttr.Ctty = stdin
		defer reclaimTerminal(stdin)
	}
	if err := cmd.Start(); err != nil {
		return nil, 0, fmt.Errorf("start isolated process: %w", err)
	}
	configRead.Close()
	statusWrite.Close()

	done := make(chan struct{})
	defer close(done)
	go forward(signals, done, cmd.Process)

	// The child waits for its configuration, so the network is ready first.
	if cfg.Root != nil {
		if err := port.setupNetwork(cmd.Process.Pid); err != nil {
			cmd.Process.Kill()
			cmd.Wait()
			return nil, 0, fmt.Errorf("set up network: %w", err)
		}
		if port != (Port{}) {
			defer port.disconnect()
		}
	}
	// If the child dies early this fails, and Wait reports the reason.
	json.NewEncoder(configWrite).Encode(cfg)
	var message startFailure
	if json.NewDecoder(statusRead).Decode(&message) == nil {
		failure = &message
	} else if err := started(cmd.Process.Pid); err != nil {
		cmd.Process.Kill()
		cmd.Wait()
		return nil, 0, err
	}

	err = cmd.Wait()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		return nil, 0, fmt.Errorf("wait for isolated process: %w", err)
	}
	return failure, cmd.ProcessState.Sys().(syscall.WaitStatus), nil
}

func newID() string {
	id := make([]byte, 6)
	rand.Read(id)
	return hex.EncodeToString(id)
}

// prepare resolves the image. Root.Dir is still missing in the result.
func (s Spec) prepare() (config, error) {
	cfg := config{Hostname: s.Hostname, Command: s.Command, Env: os.Environ()}
	if s.Image == "" {
		return cfg, nil
	}
	img, err := FindImage(s.root(), s.Image)
	if err != nil {
		return cfg, err
	}
	if len(cfg.Command) == 0 {
		cfg.Command = append([]string{img.Manifest.Command}, img.Manifest.Args...)
	}
	extra := maps.Clone(s.Env)
	if extra == nil {
		extra = map[string]string{}
	}
	if s.Port.App != 0 {
		extra["PORT"] = strconv.Itoa(s.Port.App)
	}
	cfg.Env = img.env(os.Getenv("TERM"), extra)
	cfg.Root = &rootConfig{Lower: img.Rootfs, Workdir: img.Manifest.Workdir, UID: img.uid, GID: img.gid}
	return cfg, nil
}

// env is the complete environment. Nothing else is inherited from the host,
// where variables may hold credentials.
//
// extra comes from the runtime and overrides the manifest.
func (img Image) env(term string, extra map[string]string) []string {
	values := map[string]string{"PATH": defaultPath}
	if term != "" {
		values["TERM"] = term
	}
	maps.Copy(values, img.Manifest.Env)
	maps.Copy(values, extra)
	var env []string
	for name, value := range values {
		env = append(env, name+"="+value)
	}
	slices.Sort(env)
	return env
}

// forward passes stop requests on to the child. The kernel drops a SIGTERM sent
// to a PID 1 that has no handler for it, so SIGKILL follows after StopGrace.
//
// SIGINT and SIGQUIT are only absorbed: when typed, the terminal delivers them
// to the child itself, and this process has to outlive it to report the exit code.
func forward(signals <-chan os.Signal, done <-chan struct{}, child *os.Process) {
	var kill <-chan time.Time
	for {
		select {
		case <-done:
			return
		case sig := <-signals:
			if sig != syscall.SIGTERM && sig != syscall.SIGHUP {
				continue
			}
			child.Signal(sig)
			if kill == nil {
				kill = time.After(StopGrace)
			}
		case <-kill:
			child.Kill()
		}
	}
}

func exitCode(ws syscall.WaitStatus) int {
	if ws.Signaled() {
		return 128 + int(ws.Signal())
	}
	return ws.ExitStatus()
}

// Init runs inside the new namespaces and only returns if it fails. The caller
// should exit with the code. Run reports the error itself, unless Init was
// started by someone else and returns one.
func Init() (int, error) {
	// Anywhere else this would rename the host and change its mounts.
	if os.Getpid() != 1 {
		return ExitSetupFailed, errors.New("init is internal: use aether run")
	}
	syscall.CloseOnExec(configFD)
	syscall.CloseOnExec(statusFD)
	code, err := startCommand()
	json.NewEncoder(os.NewFile(statusFD, "status")).Encode(startFailure{code, err.Error()})
	return code, nil
}

// startCommand turns this process into the command.
func startCommand() (int, error) {
	// Some of the settings below belong to a thread, and exec keeps only those
	// of the thread that calls it.
	goruntime.LockOSThread()

	var cfg config
	if err := json.NewDecoder(os.NewFile(configFD, "config")).Decode(&cfg); err != nil {
		return ExitSetupFailed, fmt.Errorf("read configuration: %w", err)
	}
	if err := cfg.apply(); err != nil {
		return ExitSetupFailed, err
	}

	path, err := exec.LookPath(cfg.Command[0])
	if err != nil {
		return lookupCode(err), err
	}
	// Exec keeps the PID, so the command itself becomes PID 1.
	err = syscall.Exec(path, cfg.Command, cfg.Env)
	return ExitCannotExecute, fmt.Errorf("execute %s: %w", path, err)
}

func (cfg config) apply() error {
	// The new mount namespace starts as a copy whose mounts still propagate to
	// the host. Cut that link first, or the mounts below would appear there too.
	if err := syscall.Mount("", "/", "", syscall.MS_REC|syscall.MS_PRIVATE, ""); err != nil {
		return fmt.Errorf("make mounts private: %w", err)
	}
	if err := syscall.Sethostname([]byte(cfg.Hostname)); err != nil {
		return fmt.Errorf("set hostname: %w", err)
	}
	syscall.Umask(0) // the modes used for the mounts are exact
	if cfg.Root != nil {
		if err := cfg.Root.enter(); err != nil {
			return err
		}
		if err := mountDev(); err != nil {
			return err
		}
		if err := makeMountPoint("/proc"); err != nil {
			return err
		}
		if err := mountCgroup(); err != nil {
			return err
		}
	}
	// A proc mount shows the PID namespace of the process that mounted it.
	if err := syscall.Mount("proc", "/proc", "proc",
		syscall.MS_NOSUID|syscall.MS_NODEV|syscall.MS_NOEXEC, ""); err != nil {
		return fmt.Errorf("mount /proc: %w", err)
	}
	syscall.Umask(0o022)
	if cfg.Root == nil {
		return nil
	}

	if err := cfg.Root.dropPrivileges(); err != nil {
		return err
	}
	// Changing user cancelled the signal Run asked for with Pdeathsig.
	if err := prctl(syscall.PR_SET_PDEATHSIG, uintptr(syscall.SIGKILL)); err != nil {
		return fmt.Errorf("restore parent death signal: %w", err)
	}
	if parentGone() {
		return errors.New("aether exited during setup")
	}
	// As the new user, so that its permissions decide.
	if err := os.Chdir(cfg.Root.Workdir); err != nil {
		return fmt.Errorf("enter workdir: %w", err)
	}
	for _, v := range cfg.Env {
		if name, value, _ := strings.Cut(v, "="); name == "PATH" {
			os.Setenv(name, value) // LookPath must search inside the image
		}
	}
	return nil
}

// parentGone reports whether Run's end of the configuration pipe is closed.
// It catches a parent that died while no death signal was set.
func parentGone() bool {
	syscall.SetNonblock(configFD, true)
	n, err := syscall.Read(configFD, make([]byte, 1))
	return n == 0 && err == nil
}

func lookupCode(err error) int {
	if errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) {
		return ExitNotFound
	}
	return ExitCannotExecute
}

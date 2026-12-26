// Command aether runs a program isolated from the rest of the machine.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/HarkeZ12/AETHER/internal/runtime"
)

const usage = `Usage:
  aether run [options] --image alias [command args...]
  aether run [options] command [args...]
  aether list | cleanup [--root dir]
  aether inspect | stop | remove [--root dir] id
  aether image check dir
  aether network up --database ip:port --proxy ip [--proxy ip...]
  aether agent --controller url --cert file --key file --ca file
               --database ip:port --proxy ip [--cpu millicores] [--memory MiB]
               [--root dir] [--secrets dir]
  aether agent --assignments file --database ip:port --proxy ip [...]

Options:
  --hostname name   hostname inside (default aether)
  --cpu n           CPU limit in thousandths of one CPU
  --memory n        memory limit in MiB
  --publish h:a     reach application port a through worker port h (22000-22099)
  --detach          run in the background and print the ID
  --stats           print why it ended and what it used
  --root dir        data directory (default /var/lib/aether)

With an image, the command sees only the image's files, writes to a private
layer that is deleted when it exits, and runs as the image's non-root user.
It has no network unless a port is published, and then only as network up allows.
Without one it runs as root on this machine's files: trusted commands only.

A detached instance keeps its record and log until it is removed. cleanup frees
what is left of instances whose aether process was killed.

The agent keeps the replicas assigned by the controller, or listed in a file,
running. They survive when the agent stops, and it takes them over again when it
returns.
`

const exitUsage = 2

func main() {
	code, err := dispatch(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "aether:", err)
	}
	os.Exit(code)
}

func dispatch(args []string) (int, error) {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usage)
		return exitUsage, nil
	}
	switch args[0] {
	case "run":
		spec, mode, err := parseRun(args[1:])
		if errors.Is(err, flag.ErrHelp) {
			fmt.Print(usage)
			return 0, nil
		}
		if err != nil {
			return exitUsage, err
		}
		if mode.detach {
			instance, result, err := runtime.Start(spec)
			if err != nil {
				return result.Code, err
			}
			fmt.Println(instance.ID)
			return 0, nil
		}
		result, err := runtime.Run(spec)
		if err == nil && result.Reason == runtime.OOMKilled {
			err = fmt.Errorf("killed: out of memory (limit %d MiB)", spec.Limits.MemoryMiB)
		}
		if mode.stats {
			fmt.Fprintf(os.Stderr, "aether: reason=%s code=%d cpu=%dms throttled=%dms peak=%dKiB\n",
				result.Reason, result.Code, result.Usage.CPU.Milliseconds(),
				result.Usage.Throttled.Milliseconds(), result.Usage.PeakMemory>>10)
		}
		return result.Code, err
	case runtime.InitCommand:
		return runtime.Init()
	case runtime.SuperviseCommand:
		if err := runtime.Supervise(); err != nil {
			return 1, err
		}
		return 0, nil
	case "list", "cleanup", "inspect", "stop", "remove":
		return manage(args[0], args[1:])
	case "image":
		if len(args) != 3 || args[1] != "check" {
			return exitUsage, errors.New("usage: aether image check dir")
		}
		if _, err := runtime.LoadImage(args[2]); err != nil {
			return 1, err
		}
		return 0, nil
	case "agent":
		return runAgent(args[1:])
	case "network":
		rules, err := parseNetwork(args[1:])
		if err != nil {
			return exitUsage, err
		}
		if err := runtime.SetupNetwork(rules); err != nil {
			return 1, err
		}
		return 0, nil
	case "help", "-h", "--help":
		fmt.Print(usage)
		return 0, nil
	default:
		return exitUsage, fmt.Errorf("unknown command %q", args[0])
	}
}

type runMode struct{ stats, detach bool }

// parseRun stops at the first argument that is not a flag, so flags after the
// command belong to the command.
func parseRun(args []string) (spec runtime.Spec, mode runMode, err error) {
	flags := flag.NewFlagSet("run", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	hostname := flags.String("hostname", "aether", "")
	image := flags.String("image", "", "")
	root := flags.String("root", runtime.DefaultRoot, "")
	cpu := flags.Int("cpu", 0, "")
	memory := flags.Int("memory", 0, "")
	var port runtime.Port
	flags.Func("publish", "", func(value string) error {
		host, app, ok := strings.Cut(value, ":")
		var hostErr, appErr error
		port.Host, hostErr = strconv.Atoi(host)
		port.App, appErr = strconv.Atoi(app)
		if !ok || hostErr != nil || appErr != nil {
			return errors.New("want host:application, for example 22001:8080")
		}
		return nil
	})
	flags.BoolVar(&mode.stats, "stats", false, "")
	flags.BoolVar(&mode.detach, "detach", false, "")
	if err := flags.Parse(args); err != nil {
		return runtime.Spec{}, mode, err
	}
	if flags.NArg() == 0 && *image == "" {
		return runtime.Spec{}, mode, errors.New("run needs a command or an image")
	}
	return runtime.Spec{
		Hostname: *hostname,
		Command:  flags.Args(),
		Image:    *image,
		Limits:   runtime.Limits{CPUMilli: *cpu, MemoryMiB: *memory},
		Port:     port,
		Root:     *root,
	}, mode, nil
}

func parseNetwork(args []string) (rules runtime.NetworkRules, err error) {
	if len(args) == 0 || args[0] != "up" {
		return rules, errors.New("usage: aether network up --database ip:port --proxy ip")
	}
	flags := flag.NewFlagSet("network up", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	networkFlags(flags, &rules)
	if err := flags.Parse(args[1:]); err != nil {
		return rules, err
	}
	if flags.NArg() != 0 {
		return rules, fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	return rules, nil
}

func networkFlags(flags *flag.FlagSet, rules *runtime.NetworkRules) {
	flags.Func("database", "", func(value string) (err error) {
		rules.Database, err = netip.ParseAddrPort(value)
		return err
	})
	flags.Func("proxy", "", func(value string) error {
		proxy, err := netip.ParseAddr(value)
		rules.Proxies = append(rules.Proxies, proxy)
		return err
	})
}

func manage(action string, args []string) (int, error) {
	flags := flag.NewFlagSet(action, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	root := flags.String("root", runtime.DefaultRoot, "")
	if err := flags.Parse(args); err != nil {
		return exitUsage, err
	}
	want, id := 1, flags.Arg(0)
	if action == "list" || action == "cleanup" {
		want = 0
	}
	if flags.NArg() != want {
		return exitUsage, fmt.Errorf("%s takes %d arguments", action, want)
	}
	if os.Geteuid() != 0 {
		return 1, fmt.Errorf("%s requires root", action)
	}
	var err error
	switch action {
	case "list":
		err = list(*root)
	case "inspect":
		err = inspect(*root, id)
	case "stop":
		err = runtime.Stop(*root, id)
	case "remove":
		err = runtime.Remove(*root, id)
	case "cleanup":
		var cleaned []string
		cleaned, err = runtime.Cleanup(*root)
		for _, id := range cleaned {
			fmt.Println(id)
		}
	}
	if err != nil {
		return 1, err
	}
	return 0, nil
}

func list(root string) error {
	instances, err := runtime.List(root)
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 3, ' ', 0)
	fmt.Fprintln(w, "ID\tIMAGE\tPORT\tSTARTED\tSTATE")
	for _, i := range instances {
		image, port := i.Image, "-"
		if image == "" {
			image = "-"
		}
		if i.Port.Host != 0 {
			port = fmt.Sprintf("%d:%d", i.Port.Host, i.Port.App)
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", i.ID, image, port, i.Started.Format(time.DateTime), state(i))
	}
	return errors.Join(w.Flush(), err)
}

func state(i runtime.Instance) string {
	switch {
	case i.Running:
		return "running"
	case i.Result != nil:
		return fmt.Sprintf("%s (%d)", i.Result.Reason, i.Result.Code)
	}
	return "lost" // its supervisor was killed
}

func inspect(root, id string) error {
	i, usage, err := runtime.Inspect(root, id)
	if err != nil {
		return err
	}
	out := json.NewEncoder(os.Stdout)
	out.SetIndent("", "  ")
	return out.Encode(struct {
		runtime.Instance
		State string        `json:"state"`
		Usage runtime.Usage `json:"usage"`
		Log   string        `json:"log"`
	}{i, state(i), usage, i.LogPath()})
}

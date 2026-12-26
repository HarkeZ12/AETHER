package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/HarkeZ12/AETHER/internal/agent"
	"github.com/HarkeZ12/AETHER/internal/runtime"
)

func runAgent(args []string) (int, error) {
	flags := flag.NewFlagSet("agent", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	assignments := flags.String("assignments", "", "")
	controller := flags.String("controller", "", "")
	cert := flags.String("cert", "", "")
	key := flags.String("key", "", "")
	ca := flags.String("ca", "", "")
	capacity := agent.Capacity{}
	flags.IntVar(&capacity.CPUMilli, "cpu", 1000, "")
	flags.IntVar(&capacity.MemoryMiB, "memory", 512, "")
	root := flags.String("root", runtime.DefaultRoot, "")
	secrets := flags.String("secrets", "/etc/aether/secrets", "")
	var rules runtime.NetworkRules
	networkFlags(flags, &rules)
	if err := flags.Parse(args); err != nil {
		return exitUsage, err
	}
	if (*assignments == "") == (*controller == "") || flags.NArg() != 0 {
		return exitUsage, errors.New("agent needs either --assignments or --controller and takes no arguments")
	}
	if capacity.CPUMilli <= 0 || capacity.MemoryMiB <= 0 {
		return exitUsage, errors.New("--cpu and --memory must be positive")
	}
	if os.Geteuid() != 0 {
		return 1, errors.New("agent requires root")
	}

	a, err := agent.New(agent.Config{
		Runtime: agent.Local{Root: *root},
		Dir:     filepath.Join(*root, "agent"),
		Secrets: *secrets,
		Log:     slog.New(slog.NewTextHandler(os.Stdout, nil)),
		Check:   agent.HTTPCheck,
	})
	if err != nil {
		return 1, err
	}
	defer a.Close()
	follow := func(ctx context.Context) { a.FollowFile(ctx, *assignments) }
	if *controller != "" {
		client, err := agent.NewClient(*controller, *cert, *key, *ca)
		if err != nil {
			return 1, err
		}
		machine, err := agent.MachineBootID()
		if err != nil {
			return 1, err
		}
		link, err := agent.NewLink(a, agent.LinkConfig{
			BootID: rand.Text(), VMBootID: machine, Capacity: capacity, Send: client.Send,
		})
		if err != nil {
			return 1, err
		}
		follow = link.Run
	}
	// A reboot removes the bridge and the firewall, so set them up every time.
	if err := runtime.SetupNetwork(rules); err != nil {
		return 1, err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go follow(ctx)
	a.Run(ctx)
	return 0, nil
}

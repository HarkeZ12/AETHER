// Command lab is the supervisor that injects faults into the lab's VMs and
// removes them again. It is separate from the controller, so that the lab is
// restored even if the controller or the browser is gone.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/HarkeZ12/AETHER/internal/lab"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	spec := flag.String("spec", "", "the controller's configuration, for the voters' addresses")
	socket := flag.String("socket", "", "Unix socket for the controller")
	journal := flag.String("journal", "", "file that remembers a running experiment")
	flag.Parse()
	raw, err := os.ReadFile(*spec)
	if err != nil {
		return err
	}
	var cfg struct {
		RaftAPI map[int]netip.AddrPort `json:"raftApi"`
	}
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return err
	}
	if len(cfg.RaftAPI) != 3 {
		return errors.New("expected three voters in raftApi")
	}

	syscall.Umask(0o077) // the socket and the journal are for this user only
	conn, err := net.Dial("unix", *socket)
	if err == nil {
		conn.Close()
		return errors.New("a supervisor is already running")
	}
	os.Remove(*socket)
	// Restores first if an experiment was running when the last one ended.
	s, err := lab.Open(*journal, &lab.Multipass{Voters: cfg.RaftAPI})
	if s == nil {
		return err
	}
	if err != nil {
		log.Printf("the lab stays locked until it is restored: %v", err)
	}
	listener, err := net.Listen("unix", *socket)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	server := &http.Server{Handler: s.Handler(log.Printf), ReadHeaderTimeout: 5 * time.Second}
	go server.Serve(listener)
	log.Printf("supervisor ready on %s", *socket)
	for ctx.Err() == nil {
		// It ends with an error when a restoration failed. The lab is locked
		// then, and an operator can still ask for another one.
		if err := s.Watch(ctx); err != nil {
			log.Printf("restore: %v", err)
		}
	}
	return server.Close()
}

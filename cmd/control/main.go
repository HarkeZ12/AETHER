// Command control runs the single-service controller with an optional Raft-backed scheduler.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/HarkeZ12/AETHER/internal/control"
	"github.com/HarkeZ12/AETHER/internal/lab"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	listen := flag.String("listen", "127.0.0.1:8443", "private listen address")
	spec := flag.String("spec", "", "local JSON configuration")
	cert := flag.String("cert", "", "server certificate")
	key := flag.String("key", "", "server key")
	ca := flag.String("client-ca", "", "private client CA bundle")
	browser := flag.String("browser", "", "optional loopback HTTPS address for dashboard API")
	invite := flag.String("invite-file", "", "new private file for the single-use invitation")
	assets := flag.String("dashboard", "", "optional dashboard asset directory")
	labSocket := flag.String("lab", "", "optional socket of the supervisor, enables experiments")
	seed := flag.Bool("init-cluster", false, "initialize an empty Raft catalog once")
	deploy := flag.Bool("deploy", false, "replace the committed service if the configuration has another one")
	flag.Parse()
	f, err := os.Open(*spec)
	if err != nil {
		return err
	}
	cfg, err := control.ReadConfig(f)
	f.Close()
	if err != nil {
		return err
	}
	pem, err := os.ReadFile(*ca)
	if err != nil {
		return err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return fmt.Errorf("invalid client CA bundle")
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	var c *control.Controller
	var scheduler *control.Scheduler
	if cfg.RaftAPI != nil {
		store, e := control.NewRaftStore(cfg.RaftAPI)
		if e != nil {
			return e
		}
		startup, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		for {
			c, scheduler, err = control.Recover(startup, cfg, store, *seed, *deploy)
			if !errors.Is(err, control.ErrNoQuorum) {
				break
			}
			select {
			case <-startup.Done():
				return fmt.Errorf("waiting for Raft election: %w", startup.Err())
			case <-time.After(500 * time.Millisecond):
			}
		}
		cancel()
	} else {
		if *seed {
			return errors.New("-init-cluster requires raftApi")
		}
		c, err = control.New(cfg)
	}
	if err != nil {
		return err
	}
	srv := &http.Server{
		Addr:         *listen,
		Handler:      c.Handler(),
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  30 * time.Second,
		TLSConfig: &tls.Config{
			MinVersion: tls.VersionTLS13,
			ClientAuth: tls.RequireAndVerifyClientCert,
			ClientCAs:  roots,
		},
	}
	var restore func()
	if *labSocket != "" {
		c.UseLab(lab.NewClient(*labSocket))
		restore = func() { go c.Restore() } // when the session ends
	}
	go c.Pool().Run(ctx)
	servers := []*http.Server{srv}
	if *browser != "" {
		addr, err := net.ResolveTCPAddr("tcp", *browser)
		if err != nil || !addr.IP.IsLoopback() || *invite == "" {
			return fmt.Errorf("browser requires a loopback address and a new invite file")
		}
		handler, token := c.Browser(restore)
		if *assets != "" {
			handler = withDashboard(handler, *assets)
		}
		out, err := os.OpenFile(*invite, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		_, writeErr := fmt.Fprintln(out, token)
		if err := errors.Join(writeErr, out.Close()); err != nil {
			return err
		}
		servers = append(servers, &http.Server{
			Addr: addr.String(), Handler: handler, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second,
			TLSConfig:   &tls.Config{MinVersion: tls.VersionTLS13},
			BaseContext: func(net.Listener) context.Context { return ctx },
		})
		go c.Monitor(ctx)
	}
	if scheduler != nil {
		go scheduler.Run(ctx, func(err error) { log.Printf("scheduler: %v", err) })
	}
	done := make(chan error, len(servers))
	for _, server := range servers {
		go func() { done <- server.ListenAndServeTLS(*cert, *key) }()
	}
	var result error
	select {
	case result = <-done:
		stop()
	case <-ctx.Done():
	}
	timeout, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, server := range servers {
		result = errors.Join(result, server.Shutdown(timeout))
	}
	return result
}

// Only publish the dashboard bundle. Configuration, tests and other files
// in the supplied directory must stay private.
func withDashboard(api http.Handler, dir string) http.Handler {
	mux := http.NewServeMux()
	files := http.FileServer(http.Dir(dir))
	for _, path := range []string{"/styles.css", "/src/app.js", "/src/experiments.js", "/src/charts.js", "/src/state.js", "/src/render.js", "/src/story.js", "/fonts/schibsted-grotesk.woff2", "/fixtures/dashboard.json", "/fixtures/stream.json", "/fixtures/recovery-demo.json"} {
		mux.Handle("GET "+path, files)
	}
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFileFS(w, r, os.DirFS(dir), "index.html")
	})
	mux.Handle("/", api)
	return mux
}

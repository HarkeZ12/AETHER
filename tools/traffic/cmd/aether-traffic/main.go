package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/HarkeZ12/AETHER/tools/traffic"
)

func main() {
	var (
		controlURL = flag.String("control-url", envOrDefault("AETHER_CONTROL_URL", "https://127.0.0.1:8443"), "Private mTLS control plane base URL")
		targetURL  = flag.String("target-url", envOrDefault("AETHER_TARGET_URL", "https://127.0.0.1:8443"), "Private mTLS gateway/proxy base URL for /demo/*")
		fixedPath  = flag.String("fixed-path", envOrDefault("AETHER_FIXED_TARGET_PATH", "/"), "Fixed path used for workloads other than tickets.list")
		username   = flag.String("username", envOrDefault("AETHER_TRAFFIC_USER", "traffic"), "Synthetic app username")
		password   = flag.String("password", envOrDefault("AETHER_TRAFFIC_PASSWORD", "traffic-pass"), "Synthetic app password")
		rawDir     = flag.String("raw-dir", envOrDefault("AETHER_RAW_LOG_DIR", "./traffic-raw"), "Directory for raw per-attempt JSONL logs")
		certFile   = flag.String("tls-cert", os.Getenv("AETHER_TLS_CERT"), "mTLS client certificate file")
		keyFile    = flag.String("tls-key", os.Getenv("AETHER_TLS_KEY"), "mTLS client private key file")
		caFile     = flag.String("tls-ca", os.Getenv("AETHER_TLS_CA"), "CA certificate file")
		pollEvery  = flag.Duration("poll-interval", traffic.DefaultPollInterval, "Control poll interval")
	)
	flag.Parse()

	runner, err := traffic.NewRunner(traffic.Config{
		ControlBaseURL:  *controlURL,
		TargetBaseURL:   *targetURL,
		FixedTargetPath: *fixedPath,
		Username:        *username,
		Password:        *password,
		RawLogDir:       *rawDir,
		PollInterval:    *pollEvery,
		PollLossTimeout: 3 * time.Second,
		SampleInterval:  time.Second,
		TLS: traffic.TLSConfig{
			CertFile: *certFile,
			KeyFile:  *keyFile,
			CAFile:   *caFile,
		},
	})
	if err != nil {
		log.Fatalf("init traffic runner: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("aether-traffic polling %s/internal/v1/traffic (target=%s, rawDir=%s)", *controlURL, *targetURL, *rawDir)
	if err := runner.Run(ctx); err != nil && ctx.Err() == nil {
		log.Fatalf("traffic runner exited with error: %v", err)
	}
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

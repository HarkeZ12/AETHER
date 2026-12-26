package traffic

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var errAuthLost = errors.New("control plane authorization lost")

type Config struct {
	ControlBaseURL  string
	TargetBaseURL   string
	FixedTargetPath string
	Username        string
	Password        string
	RawLogDir       string
	TLS             TLSConfig
	PollInterval    time.Duration
	PollLossTimeout time.Duration
	SampleInterval  time.Duration

	// Optional HTTP clients for testing.
	ControlHTTPClient *http.Client
	TargetHTTPClient  *http.Client
}

func (c *Config) normalize() {
	c.ControlBaseURL = strings.TrimRight(c.ControlBaseURL, "/")
	c.TargetBaseURL = strings.TrimRight(c.TargetBaseURL, "/")
	if c.Username == "" {
		c.Username = "traffic"
	}
	if c.Password == "" {
		c.Password = "traffic-pass"
	}
	if c.PollInterval <= 0 {
		c.PollInterval = DefaultPollInterval
	}
	if c.PollLossTimeout <= 0 {
		c.PollLossTimeout = DefaultPollLossTimeout
	}
	if c.SampleInterval <= 0 {
		c.SampleInterval = DefaultSampleInterval
	}
	if c.RawLogDir == "" {
		c.RawLogDir = "."
	}
}

type Runner struct {
	cfg           Config
	controlClient *http.Client
	workload      *workloadClient

	mu        sync.Mutex
	active    *activeRun
	lastGood  time.Time
	hasPolled bool
	refused   string // the run whose log could not be created, to say so once
}

func NewRunner(cfg Config) (*Runner, error) {
	cfg.normalize()
	if cfg.ControlBaseURL == "" {
		return nil, errors.New("ControlBaseURL is required")
	}
	if cfg.TargetBaseURL == "" {
		return nil, errors.New("TargetBaseURL is required")
	}

	ctrlClient := cfg.ControlHTTPClient
	if ctrlClient == nil {
		var err error
		ctrlClient, err = BuildHTTPClient(cfg.TLS, nil)
		if err != nil {
			return nil, fmt.Errorf("build control HTTP client: %w", err)
		}
	}

	wc, err := newWorkloadClient(cfg.TargetBaseURL, cfg.FixedTargetPath, cfg.Username, cfg.Password, cfg.TLS, cfg.TargetHTTPClient)
	if err != nil {
		return nil, fmt.Errorf("build workload client: %w", err)
	}

	return &Runner{
		cfg:           cfg,
		controlClient: ctrlClient,
		workload:      wc,
	}, nil
}

// Run polls GET /internal/v1/traffic until ctx is canceled.
func (r *Runner) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()

	// Poll immediately on start.
	r.pollOnce(ctx)

	for {
		select {
		case <-ctx.Done():
			r.stopActiveRun(context.Background())
			return ctx.Err()
		case <-ticker.C:
			r.pollOnce(ctx)
		}
	}
}

func (r *Runner) pollOnce(ctx context.Context) {
	cmd, status, err := r.fetchCommand(ctx)
	now := time.Now()

	if errors.Is(err, errAuthLost) {
		r.stopActiveRun(ctx)
		return
	}

	if err != nil {
		r.mu.Lock()
		hadGood := r.hasPolled
		lastGood := r.lastGood
		hasActive := r.active != nil
		r.mu.Unlock()

		if hasActive && (!hadGood || now.Sub(lastGood) >= r.cfg.PollLossTimeout) {
			r.stopActiveRun(ctx)
		}
		return
	}

	r.mu.Lock()
	r.lastGood = now
	r.hasPolled = true
	r.mu.Unlock()

	if status == http.StatusNoContent || cmd == nil {
		r.stopActiveRun(ctx)
		return
	}

	if cmd.Rate <= 0 || cmd.RunID == "" {
		return
	}

	if !cmd.Deadline.IsZero() && !time.Now().Before(cmd.Deadline) {
		r.stopActiveRun(ctx)
		return
	}

	r.mu.Lock()
	cur := r.active
	if cur != nil && cur.runID == cmd.RunID {
		cur.updateRate(cmd.Rate)
		r.mu.Unlock()
		return
	}
	r.mu.Unlock()

	if cur != nil {
		r.stopActiveRun(ctx)
	}

	r.startActiveRun(ctx, *cmd)
}

func (r *Runner) fetchCommand(ctx context.Context) (*Command, int, error) {
	pollCtx, cancel := context.WithTimeout(ctx, r.cfg.PollInterval*2)
	defer cancel()

	req, err := http.NewRequestWithContext(pollCtx, http.MethodGet, r.cfg.ControlBaseURL+"/internal/v1/traffic", nil)
	if err != nil {
		return nil, 0, err
	}

	resp, err := r.controlClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, resp.StatusCode, errAuthLost
	}
	if resp.StatusCode == http.StatusNoContent {
		return nil, resp.StatusCode, nil
	}
	if resp.StatusCode != http.StatusOK {
		return nil, resp.StatusCode, fmt.Errorf("unexpected poll status %d", resp.StatusCode)
	}

	var cmd Command
	if err := json.NewDecoder(resp.Body).Decode(&cmd); err != nil {
		return nil, resp.StatusCode, fmt.Errorf("decode command: %w", err)
	}
	return &cmd, resp.StatusCode, nil
}

func (r *Runner) postSample(ctx context.Context, runID string, sample Sample) error {
	return r.postJSON(ctx, fmt.Sprintf("%s/internal/v1/runs/%s/samples", r.cfg.ControlBaseURL, runID), sample)
}

func (r *Runner) postSummary(ctx context.Context, runID string, summary Summary) error {
	return r.postJSON(ctx, fmt.Sprintf("%s/internal/v1/runs/%s/summary", r.cfg.ControlBaseURL, runID), summary)
}

func (r *Runner) postJSON(ctx context.Context, url string, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-ID", newRequestID())

	resp, err := r.controlClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("POST %s returned %d", url, resp.StatusCode)
	}
	return nil
}

func (r *Runner) startActiveRun(parentCtx context.Context, cmd Command) {
	runCtx, cancel := context.WithCancel(parentCtx)
	rawWriter, err := NewRawLogWriter(r.cfg.RawLogDir, cmd.RunID)
	if err != nil {
		cancel()
		if r.refused != cmd.RunID {
			log.Printf("run %s is not started: %v", cmd.RunID, err)
			r.refused = cmd.RunID
		}
		return
	}

	ar := &activeRun{
		runner:         r,
		runID:          cmd.RunID,
		workload:       cmd.Workload,
		deadline:       cmd.Deadline,
		requestTimeout: cmd.EffectiveTimeout(),
		maxInFlight:    cmd.EffectiveMaxInFlight(),
		sampleInterval: r.cfg.SampleInterval,
		cancel:         cancel,
		done:           make(chan struct{}),
		rateCh:         make(chan int, 8),
		rawWriter:      rawWriter,
	}
	ar.rate.Store(int64(cmd.Rate))

	r.mu.Lock()
	r.active = ar
	r.mu.Unlock()

	go ar.execute(runCtx)
}

func (r *Runner) stopActiveRun(ctx context.Context) {
	r.mu.Lock()
	ar := r.active
	r.active = nil
	r.mu.Unlock()

	if ar == nil {
		return
	}
	ar.cancel()
	select {
	case <-ar.done:
	case <-ctx.Done():
	}
}

type activeRun struct {
	runner         *Runner
	runID          string
	workload       string
	deadline       time.Time
	requestTimeout time.Duration
	maxInFlight    int
	sampleInterval time.Duration

	rate   atomic.Int64
	rateCh chan int

	cancel context.CancelFunc
	done   chan struct{}

	rawWriter *RawLogWriter

	mu            sync.Mutex
	allAttempts   []AttemptRecord
	windowBuffer  []AttemptRecord
	windowSkipped int
	totalSkipped  int
}

func (a *activeRun) updateRate(newRate int) {
	if newRate <= 0 {
		return
	}
	old := int(a.rate.Swap(int64(newRate)))
	if old == newRate {
		return
	}
	select {
	case a.rateCh <- newRate:
	default:
		select {
		case <-a.rateCh:
		default:
		}
		select {
		case a.rateCh <- newRate:
		default:
		}
	}
}

func (a *activeRun) execute(ctx context.Context) {
	defer close(a.done)
	defer func() {
		a.runner.mu.Lock()
		if a.runner.active == a {
			a.runner.active = nil
		}
		a.runner.mu.Unlock()
	}()

	startTime := time.Now()
	sem := make(chan struct{}, a.maxInFlight)
	var wg sync.WaitGroup

	arrivalInterval := rateToInterval(int(a.rate.Load()))
	arrivalTicker := time.NewTicker(arrivalInterval)
	defer arrivalTicker.Stop()

	sampleTicker := time.NewTicker(a.sampleInterval)
	defer sampleTicker.Stop()

	var deadlineCh <-chan time.Time
	var deadlineTimer *time.Timer
	if !a.deadline.IsZero() {
		wait := time.Until(a.deadline)
		if wait <= 0 {
			wait = time.Millisecond
		}
		deadlineTimer = time.NewTimer(wait)
		defer deadlineTimer.Stop()
		deadlineCh = deadlineTimer.C
	}

	seq := 0
	windowStart := startTime

	// Dedicated ordered sample sender so slow control-plane POSTs never stall the arrival loop.
	sampleCh := make(chan Sample, 32)
	var sampleWg sync.WaitGroup
	sampleWg.Add(1)
	go func() {
		defer sampleWg.Done()
		for s := range sampleCh {
			_ = a.runner.postSample(context.Background(), a.runID, s)
		}
	}()

	flushWindow := func(now time.Time) {
		a.mu.Lock()
		attempts := a.windowBuffer
		a.windowBuffer = nil
		skipped := a.windowSkipped
		a.windowSkipped = 0
		a.mu.Unlock()

		seq++
		elapsed := now.Sub(windowStart)
		windowStart = now
		sample := ComputeSample(seq, elapsed, attempts, skipped)
		select {
		case sampleCh <- sample:
		default:
			// Drop only if control plane is stalled >32 windows behind.
		}
	}

	dispatch := func() {
		select {
		case sem <- struct{}{}:
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				rec := a.runner.workload.executeAttempt(context.Background(), a.runID, a.workload, a.requestTimeout)
				_ = a.rawWriter.Write(rec)

				a.mu.Lock()
				a.allAttempts = append(a.allAttempts, rec)
				a.windowBuffer = append(a.windowBuffer, rec)
				a.mu.Unlock()
			}()
		default:
			a.mu.Lock()
			a.windowSkipped++
			a.totalSkipped++
			a.mu.Unlock()
		}
	}

loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-deadlineCh:
			break loop
		case newRate := <-a.rateCh:
			arrivalTicker.Reset(rateToInterval(newRate))
		case <-arrivalTicker.C:
			dispatch()
		case now := <-sampleTicker.C:
			flushWindow(now)
		}
	}

	// Drain all in-flight requests before computing and sending the final summary.
	wg.Wait()

	a.mu.Lock()
	hasTrailing := len(a.windowBuffer) > 0 || a.windowSkipped > 0
	a.mu.Unlock()
	if hasTrailing {
		flushWindow(time.Now())
	}

	close(sampleCh)
	sampleWg.Wait()

	_ = a.rawWriter.Close()

	a.mu.Lock()
	all := a.allAttempts
	totalSkipped := a.totalSkipped
	a.mu.Unlock()

	summary := ComputeSummary(time.Since(startTime), all, totalSkipped)
	_ = a.runner.postSummary(context.Background(), a.runID, summary)
}

func rateToInterval(rate int) time.Duration {
	if rate <= 0 {
		rate = 1
	}
	interval := time.Second / time.Duration(rate)
	if interval < time.Millisecond {
		return time.Millisecond
	}
	return interval
}

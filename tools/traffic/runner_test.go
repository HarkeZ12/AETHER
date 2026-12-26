package traffic

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type mockControl struct {
	mu        sync.Mutex
	cmd       *Command
	status    int
	samples   []Sample
	summaries []Summary
	summaryCh chan Summary
}

func newMockControl() *mockControl {
	return &mockControl{
		status:    http.StatusNoContent,
		summaryCh: make(chan Summary, 4),
	}
}

func (m *mockControl) setCommand(cmd *Command, status int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cmd = cmd
	m.status = status
}

func (m *mockControl) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/internal/v1/traffic", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		cmd := m.cmd
		status := m.status
		m.mu.Unlock()

		if status != http.StatusOK || cmd == nil {
			w.WriteHeader(status)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(cmd)
	})
	mux.HandleFunc("/internal/v1/runs/", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/samples") {
			var s Sample
			if err := json.NewDecoder(r.Body).Decode(&s); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			m.mu.Lock()
			m.samples = append(m.samples, s)
			m.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/summary") {
			var sum Summary
			if err := json.NewDecoder(r.Body).Decode(&sum); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			m.mu.Lock()
			m.summaries = append(m.summaries, sum)
			m.mu.Unlock()
			select {
			case m.summaryCh <- sum:
			default:
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	return mux
}

func readRawJSONL(t *testing.T, path string) []AttemptRecord {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open raw log %s: %v", path, err)
	}
	defer func() { _ = f.Close() }()

	var out []AttemptRecord
	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var rec AttemptRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("decode raw record: %v", err)
		}
		out = append(out, rec)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan raw log: %v", err)
	}
	return out
}

func TestRunnerTicketsListAndRawVerification(t *testing.T) {
	ctrl := newMockControl()
	ctrlSrv := httptest.NewServer(ctrl.handler())
	defer ctrlSrv.Close()

	var reqCount atomic.Int64
	appSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if rid := r.Header.Get("X-Request-ID"); rid != "" {
			w.Header().Set("X-Request-ID", rid)
		}
		if r.URL.Path == "/demo/api/login" && r.Method == http.MethodPost {
			http.SetCookie(w, &http.Cookie{Name: "tickets_auth", Value: "ok-token", Path: "/demo/"})
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.URL.Path == "/demo/api/tickets" && r.Method == http.MethodGet {
			cookie, err := r.Cookie("tickets_auth")
			if err != nil || cookie.Value != "ok-token" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			n := reqCount.Add(1)
			switch n % 4 {
			case 0:
				// HTTP 504 must count as error, not timeout, with unknown replica.
				w.WriteHeader(http.StatusGatewayTimeout)
			case 1:
				w.Header().Set("X-Replica-ID", "p1")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"items":[]}`))
			default:
				w.Header().Set("X-Replica-ID", "p2")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"items":[]}`))
			}
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer appSrv.Close()

	rawDir := t.TempDir()
	runner, err := NewRunner(Config{
		ControlBaseURL:  ctrlSrv.URL,
		TargetBaseURL:   appSrv.URL,
		RawLogDir:       rawDir,
		PollInterval:    40 * time.Millisecond,
		PollLossTimeout: 200 * time.Millisecond,
		SampleInterval:  120 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	ctrl.setCommand(&Command{
		RunID:            "r1",
		Workload:         "tickets.list",
		Rate:             40,
		Deadline:         time.Now().Add(5 * time.Second),
		RequestTimeoutMs: 500,
		MaxInFlight:      16,
	}, http.StatusOK)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()

	time.Sleep(350 * time.Millisecond)
	ctrl.setCommand(nil, http.StatusNoContent)

	var sum Summary
	select {
	case sum = <-ctrl.summaryCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for summary")
	}
	cancel()
	<-done

	rawRecords := readRawJSONL(t, filepath.Join(rawDir, "run-r1.jsonl"))
	if len(rawRecords) < 5 {
		t.Fatalf("expected at least 5 raw records, got %d", len(rawRecords))
	}

	recomputed := ComputeSummary(time.Duration(sum.ElapsedMs)*time.Millisecond, rawRecords, sum.Skipped)
	if sum.Success != recomputed.Success || sum.Errors != recomputed.Errors || sum.Timeouts != recomputed.Timeouts {
		t.Fatalf("summary counts %+v != raw recomputed %+v", sum, recomputed)
	}
	if sum.Timeouts != 0 {
		t.Fatalf("expected 0 timeouts (504 must count as error), got %d", sum.Timeouts)
	}
	if sum.Errors == 0 {
		t.Fatalf("expected at least one 504 error")
	}
	if *sum.P50Ms != *recomputed.P50Ms || *sum.P95Ms != *recomputed.P95Ms || *sum.P99Ms != *recomputed.P99Ms {
		t.Fatalf("summary percentiles %+v != raw recomputed %+v", sum, recomputed)
	}

	ctrl.mu.Lock()
	samples := append([]Sample(nil), ctrl.samples...)
	ctrl.mu.Unlock()
	if len(samples) == 0 {
		t.Fatal("expected at least one sample")
	}
	for i, s := range samples {
		if s.Seq != i+1 {
			t.Fatalf("sample %d has seq=%d, want %d", i, s.Seq, i+1)
		}
	}
}

func TestRunnerTrafficSpikeUpdatesRateInPlace(t *testing.T) {
	ctrl := newMockControl()
	ctrlSrv := httptest.NewServer(ctrl.handler())
	defer ctrlSrv.Close()

	appSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Replica-ID", "p1")
		w.WriteHeader(http.StatusOK)
	}))
	defer appSrv.Close()

	rawDir := t.TempDir()
	runner, err := NewRunner(Config{
		ControlBaseURL:  ctrlSrv.URL,
		TargetBaseURL:   appSrv.URL,
		FixedTargetPath: "/probe",
		RawLogDir:       rawDir,
		PollInterval:    30 * time.Millisecond,
		SampleInterval:  100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	ctrl.setCommand(&Command{
		RunID:            "r-spike",
		Workload:         "probe",
		Rate:             10,
		Deadline:         deadline,
		RequestTimeoutMs: 500,
		MaxInFlight:      32,
	}, http.StatusOK)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()

	time.Sleep(150 * time.Millisecond)
	ctrl.setCommand(&Command{
		RunID:            "r-spike",
		Workload:         "probe",
		Rate:             80,
		Deadline:         deadline,
		RequestTimeoutMs: 500,
		MaxInFlight:      32,
	}, http.StatusOK)

	time.Sleep(200 * time.Millisecond)
	ctrl.setCommand(nil, http.StatusNoContent)

	select {
	case <-ctrl.summaryCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for spike run summary")
	}
	cancel()
	<-done

	ctrl.mu.Lock()
	numSummaries := len(ctrl.summaries)
	samples := append([]Sample(nil), ctrl.samples...)
	ctrl.mu.Unlock()

	if numSummaries != 1 {
		t.Fatalf("expected exactly 1 summary for spiked run, got %d", numSummaries)
	}
	for i, s := range samples {
		if s.Seq != i+1 {
			t.Fatalf("sample seq broken across spike: got %d want %d", s.Seq, i+1)
		}
	}
}

func TestRunnerMaxInFlightAndRequestTimeout(t *testing.T) {
	ctrl := newMockControl()
	ctrlSrv := httptest.NewServer(ctrl.handler())
	defer ctrlSrv.Close()

	var currentInFlight atomic.Int64
	var peakInFlight atomic.Int64
	appSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cur := currentInFlight.Add(1)
		for {
			peak := peakInFlight.Load()
			if cur <= peak || peakInFlight.CompareAndSwap(peak, cur) {
				break
			}
		}
		defer currentInFlight.Add(-1)
		select {
		case <-time.After(150 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	defer appSrv.Close()

	runner, err := NewRunner(Config{
		ControlBaseURL:  ctrlSrv.URL,
		TargetBaseURL:   appSrv.URL,
		FixedTargetPath: "/slow",
		RawLogDir:       t.TempDir(),
		PollInterval:    30 * time.Millisecond,
		SampleInterval:  100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	ctrl.setCommand(&Command{
		RunID:            "r-limit",
		Workload:         "probe",
		Rate:             100,
		Deadline:         time.Now().Add(250 * time.Millisecond),
		RequestTimeoutMs: 60,
		MaxInFlight:      2,
	}, http.StatusOK)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()

	var sum Summary
	select {
	case sum = <-ctrl.summaryCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for deadline summary")
	}
	cancel()
	<-done

	if peak := peakInFlight.Load(); peak > 2 {
		t.Fatalf("peak in-flight %d exceeded maxInFlight=2", peak)
	}
	if sum.Timeouts == 0 {
		t.Fatalf("expected client timeouts > 0, got %+v", sum)
	}
	if sum.Skipped == 0 {
		t.Fatalf("expected skipped arrivals > 0 at maxInFlight=2, got %+v", sum)
	}
}

func TestRunnerStopsOnLostAuth(t *testing.T) {
	ctrl := newMockControl()
	ctrlSrv := httptest.NewServer(ctrl.handler())
	defer ctrlSrv.Close()

	appSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer appSrv.Close()

	runner, err := NewRunner(Config{
		ControlBaseURL:  ctrlSrv.URL,
		TargetBaseURL:   appSrv.URL,
		FixedTargetPath: "/probe",
		RawLogDir:       t.TempDir(),
		PollInterval:    30 * time.Millisecond,
		SampleInterval:  100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}

	ctrl.setCommand(&Command{
		RunID:            "r-auth",
		Workload:         "probe",
		Rate:             20,
		Deadline:         time.Now().Add(5 * time.Second),
		RequestTimeoutMs: 500,
		MaxInFlight:      8,
	}, http.StatusOK)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()

	time.Sleep(120 * time.Millisecond)
	ctrl.setCommand(nil, http.StatusUnauthorized)

	select {
	case <-ctrl.summaryCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected run to stop locally after 401")
	}
	cancel()
	<-done
}

// A controller that was unreachable for a while still wants the same run.
// Starting it again must not erase what was recorded before.
func TestResumedRunKeepsItsRawLog(t *testing.T) {
	ctrl := newMockControl()
	ctrlSrv := httptest.NewServer(ctrl.handler())
	defer ctrlSrv.Close()
	appSrv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer appSrv.Close()
	dir := t.TempDir()
	runner, err := NewRunner(Config{ControlBaseURL: ctrlSrv.URL, TargetBaseURL: appSrv.URL, FixedTargetPath: "/probe", RawLogDir: dir,
		PollInterval: 20 * time.Millisecond, SampleInterval: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	cmd := &Command{RunID: "again", Workload: "probe", Rate: 50, Deadline: time.Now().Add(5 * time.Second), RequestTimeoutMs: 500, MaxInFlight: 8}
	ctrl.setCommand(cmd, http.StatusOK)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	time.Sleep(200 * time.Millisecond)
	ctrl.setCommand(nil, http.StatusUnauthorized)
	first := <-ctrl.summaryCh
	ctrl.setCommand(cmd, http.StatusOK)
	time.Sleep(100 * time.Millisecond)
	cancel()
	<-done
	if got := len(readRawJSONL(t, filepath.Join(dir, "run-again.jsonl"))); first.Success == 0 || got != first.Success {
		t.Fatalf("%d records left of %d", got, first.Success)
	}
}

// The proxy has sent the status when the replica dies in the middle of the body.
func TestTruncatedAnswerIsAFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100")
		_, _ = w.Write([]byte("half"))
	}))
	defer srv.Close()
	c, err := newWorkloadClient(srv.URL, "/", "", "", TLSConfig{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if rec := c.executeAttempt(context.Background(), "r", "probe", time.Second); rec.Outcome != OutcomeError {
		t.Fatal(rec.Outcome)
	}
}

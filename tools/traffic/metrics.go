package traffic

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

// NearestRankPercentile computes the nearest-rank p-th percentile over durations.
// Returns nil when durations is empty.
func NearestRankPercentile(durations []int64, p float64) *int64 {
	n := len(durations)
	if n == 0 {
		return nil
	}
	sorted := slices.Clone(durations)
	slices.Sort(sorted)

	rank := int(math.Ceil((p / 100.0) * float64(n)))
	if rank < 1 {
		rank = 1
	}
	if rank > n {
		rank = n
	}
	val := sorted[rank-1]
	return &val
}

// ComputeSample builds a window Sample strictly from raw attempt records.
func ComputeSample(seq int, elapsed time.Duration, attempts []AttemptRecord, skipped int) Sample {
	elapsedMs := elapsed.Milliseconds()
	if elapsedMs <= 0 {
		elapsedMs = 1
	}

	var (
		success   int
		errors    int
		timeouts  int
		firstSucc *time.Time
		lastSucc  *time.Time
		durations = make([]int64, 0, len(attempts))
		byReplica = make(map[string]int)
	)

	for _, a := range attempts {
		durations = append(durations, a.DurationMs)

		replica := UnknownReplicaID
		if a.ReplicaID != nil && *a.ReplicaID != "" {
			replica = *a.ReplicaID
		}
		byReplica[replica]++

		switch a.Outcome {
		case OutcomeSuccess:
			success++
			ts := a.CompletedAt.UTC()
			if firstSucc == nil || ts.Before(*firstSucc) {
				t := ts
				firstSucc = &t
			}
			if lastSucc == nil || ts.After(*lastSucc) {
				t := ts
				lastSucc = &t
			}
		case OutcomeTimeout:
			timeouts++
		default:
			errors++
		}
	}

	var firstStr, lastStr *string
	if firstSucc != nil {
		s := firstSucc.Format(time.RFC3339Nano)
		firstStr = &s
	}
	if lastSucc != nil {
		s := lastSucc.Format(time.RFC3339Nano)
		lastStr = &s
	}

	completions := len(attempts)
	throughput := round2(float64(completions) / (float64(elapsedMs) / 1000.0))

	return Sample{
		Seq:            seq,
		ElapsedMs:      elapsedMs,
		Success:        success,
		Errors:         errors,
		Timeouts:       timeouts,
		Throughput:     throughput,
		P50Ms:          NearestRankPercentile(durations, 50),
		P95Ms:          NearestRankPercentile(durations, 95),
		P99Ms:          NearestRankPercentile(durations, 99),
		Skipped:        skipped,
		ByReplica:      byReplica,
		FirstSuccessAt: firstStr,
		LastSuccessAt:  lastStr,
	}
}

// ComputeSummary builds the final run Summary directly from all raw attempt records.
func ComputeSummary(elapsed time.Duration, attempts []AttemptRecord, totalSkipped int) Summary {
	elapsedMs := elapsed.Milliseconds()
	if elapsedMs <= 0 {
		elapsedMs = 1
	}

	var (
		success   int
		errors    int
		timeouts  int
		durations = make([]int64, 0, len(attempts))
	)

	for _, a := range attempts {
		durations = append(durations, a.DurationMs)
		switch a.Outcome {
		case OutcomeSuccess:
			success++
		case OutcomeTimeout:
			timeouts++
		default:
			errors++
		}
	}

	completions := len(attempts)
	throughput := round2(float64(completions) / (float64(elapsedMs) / 1000.0))

	return Summary{
		ElapsedMs:  elapsedMs,
		Success:    success,
		Errors:     errors,
		Timeouts:   timeouts,
		Throughput: throughput,
		P50Ms:      NearestRankPercentile(durations, 50),
		P95Ms:      NearestRankPercentile(durations, 95),
		P99Ms:      NearestRankPercentile(durations, 99),
		Skipped:    totalSkipped,
	}
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

// RawLogWriter appends raw AttemptRecords as JSONL to a file.
type RawLogWriter struct {
	mu   sync.Mutex
	file *os.File
	buf  *bufio.Writer
	path string
}

func NewRawLogWriter(dir, runID string) (*RawLogWriter, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create raw log dir: %w", err)
	}
	safeID := sanitizeFilename(runID)
	path := filepath.Join(dir, fmt.Sprintf("run-%s.jsonl", safeID))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o644) // never erase an earlier part of a run
	if err != nil {
		return nil, fmt.Errorf("open raw log file: %w", err)
	}
	return &RawLogWriter{
		file: f,
		buf:  bufio.NewWriterSize(f, 32*1024),
		path: path,
	}, nil
}

func (w *RawLogWriter) Path() string {
	return w.path
}

func (w *RawLogWriter) Write(rec AttemptRecord) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.buf.Write(data); err != nil {
		return err
	}
	return w.buf.WriteByte('\n')
}

func (w *RawLogWriter) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	flushErr := w.buf.Flush()
	closeErr := w.file.Close()
	w.file = nil
	if flushErr != nil {
		return flushErr
	}
	return closeErr
}

func sanitizeFilename(s string) string {
	out := make([]byte, 0, len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			out = append(out, c)
		} else {
			out = append(out, '_')
		}
	}
	if len(out) == 0 {
		return "unknown"
	}
	return string(out)
}

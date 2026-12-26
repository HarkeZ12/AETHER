package traffic

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNearestRankPercentile(t *testing.T) {
	if got := NearestRankPercentile(nil, 50); got != nil {
		t.Fatalf("expected nil for empty input, got %v", *got)
	}

	single := []int64{42}
	for _, p := range []float64{50, 95, 99} {
		got := NearestRankPercentile(single, p)
		if got == nil || *got != 42 {
			t.Fatalf("p%.0f of [42] = %v, want 42", p, got)
		}
	}

	// Unsorted 1..10: ceil(0.5*10)=5 -> 5, ceil(0.95*10)=10 -> 10, ceil(0.99*10)=10 -> 10
	vals := []int64{9, 2, 7, 1, 10, 4, 8, 3, 6, 5}
	if got := *NearestRankPercentile(vals, 50); got != 5 {
		t.Fatalf("p50 = %d, want 5", got)
	}
	if got := *NearestRankPercentile(vals, 95); got != 10 {
		t.Fatalf("p95 = %d, want 10", got)
	}
	if got := *NearestRankPercentile(vals, 99); got != 10 {
		t.Fatalf("p99 = %d, want 10", got)
	}

	// 100 values: 1..100 -> p50=50, p95=95, p99=99
	hundred := make([]int64, 100)
	for i := range hundred {
		hundred[i] = int64(100 - i)
	}
	if got := *NearestRankPercentile(hundred, 50); got != 50 {
		t.Fatalf("p50 = %d, want 50", got)
	}
	if got := *NearestRankPercentile(hundred, 95); got != 95 {
		t.Fatalf("p95 = %d, want 95", got)
	}
	if got := *NearestRankPercentile(hundred, 99); got != 99 {
		t.Fatalf("p99 = %d, want 99", got)
	}
}

func TestComputeSampleAndSummaryMatchRawRecords(t *testing.T) {
	p1 := "p1"
	p2 := "p2"
	ok200 := 200
	err504 := 504
	base := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

	attempts := []AttemptRecord{
		{RunID: "r1", RequestID: "q1", ReplicaID: &p1, Status: &ok200, DurationMs: 10, Outcome: OutcomeSuccess, CompletedAt: base.Add(10 * time.Millisecond)},
		{RunID: "r1", RequestID: "q2", ReplicaID: &p2, Status: &ok200, DurationMs: 20, Outcome: OutcomeSuccess, CompletedAt: base.Add(50 * time.Millisecond)},
		{RunID: "r1", RequestID: "q3", ReplicaID: nil, Status: &err504, DurationMs: 500, Outcome: OutcomeError, CompletedAt: base.Add(600 * time.Millisecond)},
		{RunID: "r1", RequestID: "q4", ReplicaID: nil, Status: nil, DurationMs: 2000, Outcome: OutcomeTimeout, CompletedAt: base.Add(900 * time.Millisecond)},
	}

	sample := ComputeSample(1, time.Second, attempts, 3)
	if sample.Seq != 1 || sample.Success != 2 || sample.Errors != 1 || sample.Timeouts != 1 || sample.Skipped != 3 {
		t.Fatalf("unexpected sample counts: %+v", sample)
	}
	if sample.ByReplica["p1"] != 1 || sample.ByReplica["p2"] != 1 || sample.ByReplica[UnknownReplicaID] != 2 {
		t.Fatalf("unexpected byReplica: %+v", sample.ByReplica)
	}
	// Durations sorted: [10, 20, 500, 2000] -> p50=20, p95=2000, p99=2000
	if *sample.P50Ms != 20 || *sample.P95Ms != 2000 || *sample.P99Ms != 2000 {
		t.Fatalf("unexpected percentiles: p50=%v p95=%v p99=%v", sample.P50Ms, sample.P95Ms, sample.P99Ms)
	}
	if sample.FirstSuccessAt == nil || sample.LastSuccessAt == nil {
		t.Fatalf("expected non-nil success timestamps")
	}
	if *sample.FirstSuccessAt != base.Add(10*time.Millisecond).Format(time.RFC3339Nano) {
		t.Fatalf("unexpected firstSuccessAt: %s", *sample.FirstSuccessAt)
	}
	if *sample.LastSuccessAt != base.Add(50*time.Millisecond).Format(time.RFC3339Nano) {
		t.Fatalf("unexpected lastSuccessAt: %s", *sample.LastSuccessAt)
	}

	summary := ComputeSummary(time.Second, attempts, 3)
	if summary.Success != 2 || summary.Errors != 1 || summary.Timeouts != 1 || summary.Skipped != 3 {
		t.Fatalf("unexpected summary counts: %+v", summary)
	}
	if *summary.P50Ms != 20 || *summary.P95Ms != 2000 || *summary.P99Ms != 2000 {
		t.Fatalf("unexpected summary percentiles: p50=%v p95=%v p99=%v", summary.P50Ms, summary.P95Ms, summary.P99Ms)
	}

	emptySample := ComputeSample(2, time.Second, nil, 0)
	if emptySample.P50Ms != nil || emptySample.P95Ms != nil || emptySample.P99Ms != nil || emptySample.FirstSuccessAt != nil || emptySample.LastSuccessAt != nil {
		t.Fatalf("expected nil percentiles and timestamps for empty window: %+v", emptySample)
	}
}

func TestTrafficFixtureCompatibility(t *testing.T) {
	fixturePath := filepath.Join("..", "..", "docs", "fixtures", "traffic.json")
	raw, err := os.ReadFile(fixturePath)
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}

	var fixture struct {
		Command      Command `json:"command"`
		Sample       Sample  `json:"sample"`
		Summary      Summary `json:"summary"`
		SpikeCommand Command `json:"spikeCommand"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatalf("unmarshal traffic.json: %v", err)
	}
	if fixture.Command.RunID != "r1" || fixture.Command.Rate != 10 || fixture.Command.RequestTimeoutMs != 2000 || fixture.Command.MaxInFlight != 32 {
		t.Fatalf("unexpected command: %+v", fixture.Command)
	}
	if fixture.SpikeCommand.RunID != "r1" || fixture.SpikeCommand.Rate != 50 {
		t.Fatalf("unexpected spikeCommand: %+v", fixture.SpikeCommand)
	}
	if fixture.Sample.ByReplica["p1"] != 5 || fixture.Sample.ByReplica["p2"] != 5 || fixture.Sample.FirstSuccessAt == nil {
		t.Fatalf("unexpected sample: %+v", fixture.Sample)
	}
	if fixture.Summary.Success != 1795 || fixture.Summary.Errors != 4 || fixture.Summary.Timeouts != 1 {
		t.Fatalf("unexpected summary: %+v", fixture.Summary)
	}
}

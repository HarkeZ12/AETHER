package traffic

import "time"

const (
	DefaultRequestTimeoutMs = 2000
	DefaultMaxInFlight      = 32
	DefaultPollInterval     = time.Second
	DefaultPollLossTimeout  = 3 * time.Second
	DefaultSampleInterval   = time.Second
	UnknownReplicaID        = "unknown"
)

type Outcome string

const (
	OutcomeSuccess Outcome = "success"
	OutcomeError   Outcome = "error"
	OutcomeTimeout Outcome = "timeout"
)

type Command struct {
	RunID            string    `json:"runId"`
	Workload         string    `json:"workload"`
	Rate             int       `json:"rate"`
	Deadline         time.Time `json:"deadline"`
	RequestTimeoutMs int       `json:"requestTimeoutMs"`
	MaxInFlight      int       `json:"maxInFlight"`
}

func (c Command) EffectiveTimeout() time.Duration {
	if c.RequestTimeoutMs <= 0 {
		return time.Duration(DefaultRequestTimeoutMs) * time.Millisecond
	}
	return time.Duration(c.RequestTimeoutMs) * time.Millisecond
}

func (c Command) EffectiveMaxInFlight() int {
	if c.MaxInFlight <= 0 {
		return DefaultMaxInFlight
	}
	return c.MaxInFlight
}

type Sample struct {
	Seq            int            `json:"seq"`
	ElapsedMs      int64          `json:"elapsedMs"`
	Success        int            `json:"success"`
	Errors         int            `json:"errors"`
	Timeouts       int            `json:"timeouts"`
	Throughput     float64        `json:"throughput"`
	P50Ms          *int64         `json:"p50Ms"`
	P95Ms          *int64         `json:"p95Ms"`
	P99Ms          *int64         `json:"p99Ms"`
	Skipped        int            `json:"skipped"`
	ByReplica      map[string]int `json:"byReplica"`
	FirstSuccessAt *string        `json:"firstSuccessAt"`
	LastSuccessAt  *string        `json:"lastSuccessAt"`
}

type Summary struct {
	ElapsedMs  int64   `json:"elapsedMs"`
	Success    int     `json:"success"`
	Errors     int     `json:"errors"`
	Timeouts   int     `json:"timeouts"`
	Throughput float64 `json:"throughput"`
	P50Ms      *int64  `json:"p50Ms"`
	P95Ms      *int64  `json:"p95Ms"`
	P99Ms      *int64  `json:"p99Ms"`
	Skipped    int     `json:"skipped"`
}

type AttemptRecord struct {
	RunID       string    `json:"runId"`
	RequestID   string    `json:"requestId"`
	ReplicaID   *string   `json:"replicaId"`
	Status      *int      `json:"status"`
	DurationMs  int64     `json:"durationMs"`
	Outcome     Outcome   `json:"outcome"`
	CompletedAt time.Time `json:"completedAt"`
}

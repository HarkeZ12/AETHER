// Package lab implements the supervisor policy independently of VM drivers.
// Only the supervisor owns a journal. No command strings are accepted.
package lab

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

type Baseline struct {
	Healthy     bool
	Leader      int
	Links       map[string]bool
	RunID       string
	Rate        int
	RunDeadline time.Time
}

type Experiment struct {
	ID       string    `json:"experimentId"`
	Action   string    `json:"action"`
	Target   any       `json:"target"`
	State    string    `json:"state"`
	Deadline time.Time `json:"deadline"`
	Limit    int       `json:"limit,omitempty"`
}

var ErrInvalid = errors.New("invalid lab experiment")

// Resolve takes a trusted baseline from the supervisor. User input can
// identify only fixed lab resources, never hosts, paths or executables.
func Resolve(raw []byte, b Baseline, now time.Time) (Experiment, error) {
	var input struct {
		Action   string `json:"action"`
		Target   any    `json:"target"`
		Duration int    `json:"durationSeconds"`
		Percent  *int   `json:"percent"`
		Rate     *int   `json:"rate"`
		Delay    *int   `json:"delayMs"`
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	d.DisallowUnknownFields()
	if err := d.Decode(&input); err != nil {
		return Experiment{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if d.Decode(new(any)) != io.EOF || input.Duration < 1 || input.Duration > 60 {
		return Experiment{}, ErrInvalid
	}
	op := Experiment{State: "pending", Action: input.Action, Target: input.Target, Deadline: now.UTC().Add(time.Duration(input.Duration) * time.Second)}
	name, _ := input.Target.(string)
	worker := name == "w1" || name == "w2" || name == "w3"
	var limit *int
	var maximum int
	switch input.Action {
	case "stopWorker":
		if !worker {
			return Experiment{}, ErrInvalid
		}
	case "stopLeader":
		if name != "current" || b.Leader < 1 || b.Leader > 3 {
			return Experiment{}, ErrInvalid
		}
		op.Target = b.Leader
	case "isolateVoter":
		id, ok := input.Target.(json.Number)
		if !ok || (id != "1" && id != "2" && id != "3") {
			return Experiment{}, ErrInvalid
		}
		op.Target = int(id[0] - '0')
	case "delayLink":
		if name == "" || !b.Links[name] {
			return Experiment{}, ErrInvalid
		}
		limit, maximum = input.Delay, 500
	case "cpuPressure", "memoryPressure":
		if !worker {
			return Experiment{}, ErrInvalid
		}
		limit, maximum = input.Percent, 80
		if input.Action == "memoryPressure" {
			maximum = 70
		}
	case "trafficSpike":
		if name == "" || name != b.RunID || input.Rate == nil || *input.Rate <= b.Rate || !now.Before(b.RunDeadline) {
			return Experiment{}, ErrInvalid
		}
		limit, maximum = input.Rate, 100
		if b.RunDeadline.Before(op.Deadline) {
			op.Deadline = b.RunDeadline.UTC()
		}
	default:
		return Experiment{}, ErrInvalid
	}
	for _, field := range []*int{input.Percent, input.Delay, input.Rate} {
		if field != nil && field != limit {
			return Experiment{}, ErrInvalid
		}
	}
	if maximum > 0 {
		if limit == nil || *limit < 1 || *limit > maximum {
			return Experiment{}, ErrInvalid
		}
		op.Limit = *limit
	}
	return op, nil
}

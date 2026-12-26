package agent

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/HarkeZ12/AETHER/internal/runtime"
)

// The types in this file follow the worker exchange in docs/API.md.

// Service is what to run.
type Service struct {
	ID            string `json:"id"`
	Revision      int    `json:"revision"`
	Image         string `json:"image"`
	Replicas      int    `json:"replicas"`
	Port          int    `json:"port"`
	CPUMilli      int    `json:"cpuMilli"`
	MemoryMiB     int    `json:"memoryMiB"`
	ReadinessPath string `json:"readinessPath"`
}

// Assignment places one replica of a service on this worker. What a replica ID
// stands for never changes.
type Assignment struct {
	Slot      string  `json:"slot"`
	ReplicaID string  `json:"replicaId"`
	Service   Service `json:"service"`
}

// State is a replica's state as reported to the controller.
type State string

const (
	Starting State = "starting"
	Running  State = "running"
	Backoff  State = "backoff"
)

// Exit says how a replica last ended. ExitCode is null if no process ran or if
// nobody saw its end.
type Exit struct {
	Reason   runtime.Reason `json:"reason"`
	ExitCode *int           `json:"exitCode"`
	At       time.Time      `json:"at"`
}

// Status is one replica in a report. InstanceID is the running instance or the
// one that ended last, and null if the last attempt started no process.
type Status struct {
	ReplicaID  string  `json:"replicaId"`
	InstanceID *string `json:"instanceId"`
	State      State   `json:"state"`
	Ready      bool    `json:"ready"`
	HostPort   *int    `json:"hostPort"`
	Restarts   int     `json:"restarts"`
	LastExit   *Exit   `json:"lastExit"`
}

// IDs become file names and environment values. The controller has the same rule.
var idPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$`)

func validate(assignments []Assignment) error {
	seen := map[string]bool{}
	for _, a := range assignments {
		s := a.Service
		switch {
		case !idPattern.MatchString(a.ReplicaID):
			return fmt.Errorf("invalid replica ID %q", a.ReplicaID)
		case seen[a.ReplicaID]:
			return fmt.Errorf("replica %s is assigned twice", a.ReplicaID)
		case !idPattern.MatchString(s.ID):
			return fmt.Errorf("invalid service ID %q", s.ID)
		case s.Port < 1 || s.Port > 65535:
			return fmt.Errorf("service %s: invalid port %d", s.ID, s.Port)
		case s.CPUMilli <= 0 || s.MemoryMiB <= 0:
			return fmt.Errorf("service %s: CPU and memory limits are required", s.ID)
		case !strings.HasPrefix(s.ReadinessPath, "/"):
			return errors.New("the readiness path must start with /")
		}
		seen[a.ReplicaID] = true
	}
	return nil
}

// Desired is the controller's answer to a report: everything this worker should
// run.
type Desired struct {
	ClusterID   string       `json:"clusterId"`
	Generation  uint64       `json:"generation"`
	Assignments []Assignment `json:"assignments"`
}

// Conflict names an answer that contradicts what this worker accepted before.
type Conflict struct {
	ClusterID  string `json:"clusterId"`
	Generation uint64 `json:"generation"`
}

// Capacity is what applications may use on this worker.
type Capacity struct {
	CPUMilli  int `json:"cpuMilli"`
	MemoryMiB int `json:"memoryMiB"`
}

// Report tells the controller what this worker observes.
type Report struct {
	ClusterID          *string   `json:"clusterId"`
	BootID             string    `json:"bootId"`   // this agent process
	VMBootID           string    `json:"vmBootId"` // this start of the machine
	Seq                uint64    `json:"seq"`
	Capacity           Capacity  `json:"capacity"`
	AcceptedGeneration uint64    `json:"acceptedGeneration"`
	Replicas           []Status  `json:"replicas"`
	Conflict           *Conflict `json:"conflict"`
}

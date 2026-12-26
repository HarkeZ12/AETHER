// Package control reconciles authenticated worker observations with a local catalog.
package control

import (
	"encoding/json"
	"fmt"
	"io"
	"net/netip"
	"regexp"
	"strings"
	"time"
)

type Service struct {
	ID            string `json:"id"`
	Revision      uint64 `json:"revision"`
	Image         string `json:"image"`
	Replicas      int    `json:"replicas"`
	Port          uint16 `json:"port"`
	CPUMilli      int    `json:"cpuMilli"`
	MemoryMiB     int    `json:"memoryMiB"`
	ReadinessPath string `json:"readinessPath"`
}

type Placement struct {
	Slot      string `json:"slot"`
	ServiceID string `json:"serviceId"`
	WorkerID  string `json:"workerId"`
	ReplicaID string `json:"replicaId"`
}

type Catalog struct {
	ClusterID  string      `json:"clusterId"`
	Generation uint64      `json:"generation"`
	Services   []Service   `json:"services"`
	Placements []Placement `json:"placements"`
}

type Config struct {
	RaftAPI map[int]netip.AddrPort `json:"raftApi,omitempty"`
	Voters  map[string]int         `json:"voters,omitempty"`
	Workers map[string]netip.Addr  `json:"workers"`
	Catalog Catalog                `json:"catalog"`
}

type Assignment struct {
	Slot      string  `json:"slot"`
	ReplicaID string  `json:"replicaId"`
	Service   Service `json:"service"`
}

type Desired struct {
	ClusterID   string       `json:"clusterId"`
	Generation  uint64       `json:"generation"`
	Assignments []Assignment `json:"assignments"`
}

type Conflict struct {
	ClusterID  string `json:"clusterId"`
	Generation uint64 `json:"generation"`
}

type Exit struct {
	Reason string    `json:"reason"`
	Code   *int      `json:"exitCode"`
	At     time.Time `json:"at"`
}

type Replica struct {
	ID         string  `json:"replicaId"`
	InstanceID *string `json:"instanceId"`
	State      string  `json:"state"`
	Ready      bool    `json:"ready"`
	HostPort   *uint16 `json:"hostPort"`
	Restarts   uint64  `json:"restarts"`
	LastExit   *Exit   `json:"lastExit"`
}

type Capacity struct {
	CPUMilli  int `json:"cpuMilli"`
	MemoryMiB int `json:"memoryMiB"`
}

type Report struct {
	ClusterID *string   `json:"clusterId"`
	BootID    string    `json:"bootId"`
	VMBootID  string    `json:"vmBootId"`
	Seq       uint64    `json:"seq"`
	Capacity  Capacity  `json:"capacity"`
	Accepted  uint64    `json:"acceptedGeneration"`
	Replicas  []Replica `json:"replicas"`
	Conflict  *Conflict `json:"conflict"`
}

func decode(r io.Reader, v any) error {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return fmt.Errorf("expected one JSON document")
	}
	return nil
}

func ReadConfig(r io.Reader) (Config, error) {
	var cfg Config
	err := decode(r, &cfg)
	return cfg, err
}

var identifier = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$")

func (c Catalog) validate(workers map[string]netip.Addr) error {
	if !identifier.MatchString(c.ClusterID) || c.Generation == 0 || len(c.Services) != 1 || c.Placements == nil {
		return fmt.Errorf("expected a versioned single-service catalog with placements")
	}
	s := c.Services[0]
	if !identifier.MatchString(s.ID) || !identifier.MatchString(s.Image) || s.Revision == 0 || s.Port == 0 || s.CPUMilli <= 0 || s.MemoryMiB <= 0 || s.Replicas > 10000 || s.Replicas < len(c.Placements) || !strings.HasPrefix(s.ReadinessPath, "/") {
		return fmt.Errorf("invalid service %q", s.ID)
	}
	ids, slots := map[string]bool{}, map[string]bool{}
	for _, p := range c.Placements {
		if !workers[p.WorkerID].IsValid() || s.ID != p.ServiceID || !identifier.MatchString(p.ReplicaID) || !identifier.MatchString(p.Slot) || ids[p.ReplicaID] || slots[p.Slot] {
			return fmt.Errorf("invalid placement for slot %q", p.Slot)
		}
		ids[p.ReplicaID], slots[p.Slot] = true, true
	}
	return nil
}

func (r Report) valid(index map[string]int) bool {
	if !identifier.MatchString(r.BootID) || !identifier.MatchString(r.VMBootID) || r.Seq == 0 || r.Capacity.CPUMilli <= 0 || r.Capacity.MemoryMiB <= 0 || r.Replicas == nil {
		return false
	}
	if r.ClusterID == nil && (r.Accepted != 0 || len(r.Replicas) > 0) {
		return false
	}
	if r.Conflict != nil && (r.Conflict.Generation == 0 || r.Conflict.ClusterID == "") {
		return false
	}
	var ports [100]bool
	for i, p := range r.Replicas {
		if _, seen := index[p.ID]; seen || !identifier.MatchString(p.ID) {
			return false
		}
		index[p.ID] = i
		switch p.State {
		case "starting", "running", "backoff", "stopped":
		default:
			return false
		}
		if p.State == "running" && (p.InstanceID == nil || *p.InstanceID == "") {
			return false
		}
		if p.Ready && (p.State != "running" || p.HostPort == nil) {
			return false
		}
		if p.HostPort != nil {
			port := *p.HostPort
			if port < 22000 || port > 22099 || ports[port-22000] {
				return false
			}
			ports[port-22000] = true
		}
		if e := p.LastExit; e != nil {
			if e.At.IsZero() {
				return false
			}
			switch e.Reason {
			case "exited", "oomKilled", "imageMissing", "startFailed":
			default:
				return false
			}
		}
	}
	return true
}

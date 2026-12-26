package control

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/netip"
	"time"
)

const stateKey = "aether-state-v1"

var ErrNoQuorum = errors.New("no confirmed Raft leader")

type RaftStore struct {
	endpoints map[int]netip.AddrPort
	client    *http.Client
}

func NewRaftStore(addresses map[int]netip.AddrPort) (*RaftStore, error) {
	if len(addresses) != 3 {
		return nil, errors.New("expected three voter API addresses")
	}
	used := map[netip.AddrPort]bool{}
	for id, addr := range addresses {
		if id < 1 || addr.Port() == 0 || (!addr.Addr().IsLoopback() && !addr.Addr().IsPrivate()) || used[addr] {
			return nil, fmt.Errorf("invalid voter endpoint for %d", id)
		}
		used[addr] = true
	}
	return &RaftStore{maps.Clone(addresses), &http.Client{
		Transport:     &http.Transport{IdleConnTimeout: 10 * time.Second},
		Timeout:       4 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

type voterStatus struct {
	ID     int
	Term   uint64
	State  string
	Leader int
}

// Observe is for discovery and display. Only a committed operation proves
// the leader can reach a majority. Do not append a GET for each heartbeat.
func (s *RaftStore) Observe(ctx context.Context) (int, uint64) {
	ctx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	results := make(chan voterStatus, len(s.endpoints))
	for id, addr := range s.endpoints {
		go func() {
			var st voterStatus
			req, err := http.NewRequestWithContext(ctx, "GET", "http://"+addr.String()+"/status", nil)
			if err == nil {
				res, e := s.client.Do(req)
				if e == nil {
					defer res.Body.Close()
					if res.StatusCode != 200 || json.NewDecoder(io.LimitReader(res.Body, 4096)).Decode(&st) != nil || st.ID != id {
						st = voterStatus{}
					}
				}
			}
			results <- st
		}()
	}
	var term uint64
	statuses := map[int]voterStatus{}
	for range s.endpoints {
		st := <-results
		if st.ID > 0 {
			statuses[st.ID] = st
			term = max(term, st.Term)
		}
	}
	for id, v := range statuses {
		// Two voters in one term elected this leader. A higher term elsewhere is
		// only a voter that nobody answers: a newer leader needs one of these two.
		if v.State != "LEADER" || v.Leader != id {
			continue
		}
		count := 0
		for _, w := range statuses {
			if w.Term == v.Term && w.Leader == id {
				count++
			}
		}
		if count >= 2 {
			return id, v.Term
		}
	}
	return 0, term
}

type kvReply struct {
	Key   string
	Value string
	Found bool
	Index int
}

func (s *RaftStore) request(ctx context.Context, leader int, method string, data []byte) (kvReply, error) {
	var result kvReply
	addr, ok := s.endpoints[leader]
	if !ok {
		return result, ErrNoQuorum
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://"+addr.String()+"/kv/"+stateKey, bytes.NewReader(data))
	if err != nil {
		return result, err
	}
	res, err := s.client.Do(req)
	if err != nil {
		return result, err
	}
	defer res.Body.Close()
	if res.StatusCode != 200 && !(method == "GET" && res.StatusCode == 404) {
		return result, fmt.Errorf("voter %d returned %s", leader, res.Status)
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 8<<20)).Decode(&result); err != nil {
		return result, err
	}
	if result.Index <= 0 || result.Key != stateKey || result.Found != (res.StatusCode == 200) {
		return result, errors.New("invalid Raft-KV acknowledgement")
	}
	return result, nil
}

func (s *RaftStore) Load(ctx context.Context, leader int) (Catalog, bool, error) {
	r, err := s.request(ctx, leader, "GET", nil)
	if err != nil || !r.Found {
		return Catalog{}, false, err
	}
	var cat Catalog
	err = decode(bytes.NewBufferString(r.Value), &cat)
	return cat, true, err
}

func (s *RaftStore) Save(ctx context.Context, leader int, cat Catalog) error {
	raw, err := json.Marshal(cat)
	if err != nil {
		return err
	}
	if len(raw) > 1<<20 {
		return errors.New("catalog exceeds the Raft-KV 1 MiB limit")
	}
	r, err := s.request(ctx, leader, "PUT", raw)
	if err != nil {
		return err
	}
	if r.Value != string(raw) {
		return errors.New("unexpected committed value")
	}
	return nil
}

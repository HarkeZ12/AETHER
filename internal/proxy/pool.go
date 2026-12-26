// Package proxy routes requests to ready replicas of a single service.
package proxy

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"sync"
	"time"
)

// Target comes from a placement matched to a current worker report.
// FreshUntil uses the controller's clock, never the worker's.
type Target struct {
	WorkerID, ReplicaID, InstanceID string
	Port                            uint16
	ReadinessPath                   string
	Ready                           bool
	FreshUntil                      time.Time
}

type route struct {
	target  Target
	addr    string
	healthy bool
	epoch   uint64
}

type Pool struct {
	inventory map[string]netip.Addr
	transport *http.Transport
	mu        sync.Mutex
	routes    []*route
	next      int
	wake      chan struct{}
}

func New(inventory map[string]netip.Addr) *Pool {
	p := &Pool{wake: make(chan struct{}, 1), inventory: make(map[string]netip.Addr), transport: &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 250 * time.Millisecond}).DialContext,
		ResponseHeaderTimeout: 5 * time.Second,
		// A reused connection may cause the transport to replay a keyed write.
		DisableKeepAlives: true,
	}}
	for id, ip := range inventory {
		p.inventory[id] = ip
	}
	return p
}

// Replace publishes the complete set in routing order. Only a continuously
// ready incarnation can retain its probe result across reports.
func (p *Pool) Replace(targets []Target) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	if p.refresh(targets, now) {
		return nil
	}
	added := false
	old := make(map[string]*route)
	for _, r := range p.routes {
		old[r.target.ReplicaID] = r
	}
	seen := make(map[string]bool)
	next := make([]*route, 0, len(targets))
	for _, t := range targets {
		ip, ok := p.inventory[t.WorkerID]
		if !ok || !ip.IsValid() || t.Port < 22000 || t.Port > 22099 || t.ReplicaID == "" || seen[t.ReplicaID] {
			return fmt.Errorf("invalid endpoint for replica %q", t.ReplicaID)
		}
		seen[t.ReplicaID] = true
		if !t.Ready || !now.Before(t.FreshUntil) {
			continue
		}
		if t.InstanceID == "" || len(t.ReadinessPath) == 0 || t.ReadinessPath[0] != '/' {
			return fmt.Errorf("invalid ready replica %q", t.ReplicaID)
		}
		r := old[t.ReplicaID]
		addr := netip.AddrPortFrom(ip, t.Port).String()
		if r == nil || !now.Before(r.target.FreshUntil) || r.target.WorkerID != t.WorkerID || r.target.InstanceID != t.InstanceID || r.addr != addr || r.target.ReadinessPath != t.ReadinessPath {
			added = true
			r = &route{target: t, addr: addr}
		}
		next = append(next, r)
	}
	for _, t := range targets {
		if r := old[t.ReplicaID]; r != nil {
			r.target.FreshUntil = t.FreshUntil
		}
	}
	p.routes = next
	if added {
		select {
		case p.wake <- struct{}{}:
		default:
		}
	}
	return nil
}

// refresh handles a heartbeat that only changes expiry times. Validate
// the entire batch before extending any route. Never revive expired health.
func (p *Pool) refresh(targets []Target, now time.Time) bool {
	if len(p.routes) != len(targets) {
		return false
	}
	for i, t := range targets {
		old := p.routes[i].target
		if !now.Before(old.FreshUntil) || !now.Before(t.FreshUntil) {
			return false
		}
		old.FreshUntil = t.FreshUntil
		if old != t {
			return false
		}
	}
	for i, t := range targets {
		p.routes[i].target.FreshUntil = t.FreshUntil
	}
	return true
}

func (p *Pool) pick() *route {
	p.mu.Lock()
	defer p.mu.Unlock()
	for range p.routes {
		i := p.next % len(p.routes)
		p.next = i + 1
		r := p.routes[i]
		if r.healthy && time.Now().Before(r.target.FreshUntil) {
			return r
		}
	}
	return nil
}

func (p *Pool) withdraw(r *route) {
	p.mu.Lock()
	defer p.mu.Unlock()
	r.healthy = false
	r.epoch++
}

// Run probes immediately and then every two seconds until canceled.
func (p *Pool) Run(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		p.Probe(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-p.wake:
		}
	}
}

// Probe checks all candidates concurrently. A failure during a probe
// invalidates the in-flight result, even if that probe later succeeds.
func (p *Pool) Probe(ctx context.Context) {
	var wg sync.WaitGroup
	p.mu.Lock()
	for _, r := range p.routes {
		if !time.Now().Before(r.target.FreshUntil) {
			continue
		}
		r.epoch++
		epoch := r.epoch
		wg.Go(func() {
			ok := p.check(ctx, r)
			p.mu.Lock()
			defer p.mu.Unlock()
			if r.epoch == epoch && ctx.Err() == nil {
				r.healthy = ok
			}
		})
	}
	p.mu.Unlock()
	wg.Wait()
}

func (p *Pool) check(ctx context.Context, r *route) bool {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	u := url.URL{Scheme: "http", Host: r.addr, Path: r.target.ReadinessPath}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return false
	}
	res, err := p.transport.RoundTrip(req)
	if err != nil {
		return false
	}
	res.Body.Close()
	return res.StatusCode == http.StatusOK
}

// ReadyIDs takes a routing snapshot without advancing the round-robin cursor.
func (p *Pool) ReadyIDs() map[string]bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	ready := make(map[string]bool)
	for _, r := range p.routes {
		if r.healthy && now.Before(r.target.FreshUntil) {
			ready[r.target.ReplicaID] = true
		}
	}
	return ready
}

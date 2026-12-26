package agent

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/HarkeZ12/AETHER/internal/runtime"
)

const (
	checkTimeout = time.Second
	checkEvery   = time.Second
	// While an application starts, ask more often so that it can serve sooner.
	checkStartingEvery = 100 * time.Millisecond
)

// HTTPCheck is the usual Config.Check: ready means status 200.
func HTTPCheck(ctx context.Context, url string) bool {
	ctx, cancel := context.WithTimeout(ctx, checkTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	resp, err := checkClient.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return resp.StatusCode == http.StatusOK
}

var checkClient = &http.Client{
	// A new connection each time also proves that the application accepts them.
	Transport: &http.Transport{DisableKeepAlives: true},
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

// probe runs one checking goroutine per running instance. Failing the check only
// makes a replica not ready. Restarting it would not help if, for example, the
// database is down, and would then restart every replica at once.
func (a *Agent) probe(ctx context.Context, desired map[string]Assignment, alive map[string]runtime.Instance) {
	current := map[string]bool{}
	for replica, i := range alive {
		current[i.ID] = true
		if a.probes[i.ID] != nil {
			continue
		}
		s := desired[replica].Service
		url := fmt.Sprintf("http://%s:%d%s", i.Port.Address(), s.Port, s.ReadinessPath)
		probeCtx, cancel := context.WithCancel(ctx)
		a.probes[i.ID] = cancel
		a.probing.Go(func() { a.watch(probeCtx, replica, i.ID, url) })
	}
	for id, cancel := range a.probes {
		if !current[id] {
			cancel()
			delete(a.probes, id)
		}
	}
}

func (a *Agent) watch(ctx context.Context, replica, instance, url string) {
	defer func() {
		a.mu.Lock()
		defer a.mu.Unlock()
		delete(a.ready, instance)
	}()
	for {
		ready := a.Check(ctx, url)
		if ctx.Err() != nil {
			return
		}
		a.mu.Lock()
		changed := a.ready[instance] != ready
		a.ready[instance] = ready
		a.mu.Unlock()
		if changed {
			a.notify()
		}
		if changed && ready {
			a.Log.Info("ready", "replica", replica, "instance", instance)
		} else if changed {
			a.Log.Warn("not ready", "replica", replica, "instance", instance)
		}
		wait := checkStartingEvery
		if ready {
			wait = checkEvery
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

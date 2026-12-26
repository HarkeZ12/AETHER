package control

import (
	"crypto/rand"
	"encoding/json"
	"net/http"
)

// The private listener verifies the chain. Only exact DNS identities issued
// by the lab CA represent workers. Forwarded identity headers are ignored.
func identity(r *http.Request) string {
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 {
		return ""
	}
	names := r.TLS.VerifiedChains[0][0].DNSNames
	if len(names) != 1 {
		return ""
	}
	return names[0]
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (c *Controller) Handler() http.Handler {
	mux := http.NewServeMux()
	c.generator(mux)
	mux.HandleFunc("POST /internal/v1/workers/{workerId}/report", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Request-ID", rand.Text())
		id := r.PathValue("workerId")
		name := identity(r)
		if name == "" {
			reply(w, 401, problem{"UNAUTHENTICATED", "Worker certificate required", false})
			return
		}
		if name != id+".worker.aether" {
			reply(w, 403, problem{"FORBIDDEN", "Wrong worker identity", false})
			return
		}
		if _, ok := c.inventory[id]; !ok {
			reply(w, 404, problem{"UNKNOWN_WORKER", "Unknown worker", false})
			return
		}
		var report Report
		if err := decode(http.MaxBytesReader(w, r.Body, 1<<20), &report); err != nil {
			reply(w, 400, invalid)
			return
		}
		status, out := c.accept(id, report)
		reply(w, status, out)
	})
	mux.HandleFunc("/demo/", func(w http.ResponseWriter, r *http.Request) {
		if identity(r) != "generator.aether" {
			w.Header().Set("X-Request-ID", rand.Text())
			reply(w, 403, problem{"FORBIDDEN", "Generator certificate required", false})
			return
		}
		c.pool.ServeHTTP(w, r)
	})
	return mux
}

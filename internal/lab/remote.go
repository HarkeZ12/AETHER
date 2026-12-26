package lab

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"
)

// The supervisor listens on a Unix socket that only the lab's own user can open.
// The controller is its only client.

type startRequest struct {
	Key      string
	Body     []byte
	Baseline Baseline
}

// Handler serves the supervisor to a Client.
func (s *Supervisor) Handler(logf func(string, ...any)) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /start", func(w http.ResponseWriter, r *http.Request) {
		var in startRequest
		if json.NewDecoder(io.LimitReader(r.Body, 64<<10)).Decode(&in) != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// A controller that crashes now must not leave a half applied fault, so
		// the request's own context is used: its end cancels and restores.
		op, err := s.Start(r.Context(), in.Key, in.Body, in.Baseline)
		switch {
		case errors.Is(err, ErrInvalid):
			w.WriteHeader(http.StatusBadRequest)
		case errors.Is(err, ErrKeyReused):
			w.WriteHeader(http.StatusUnprocessableEntity)
		case errors.Is(err, ErrUnavailable):
			w.WriteHeader(http.StatusConflict)
		case err != nil:
			logf("start experiment: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
		default:
			json.NewEncoder(w).Encode(op)
		}
	})
	mux.HandleFunc("GET /experiment", func(w http.ResponseWriter, r *http.Request) {
		op, ok := s.Find(r.URL.Query().Get("id"))
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		json.NewEncoder(w).Encode(op)
	})
	mux.HandleFunc("POST /renew", func(w http.ResponseWriter, _ *http.Request) { s.Renew() })
	mux.HandleFunc("POST /reset", func(w http.ResponseWriter, _ *http.Request) {
		if err := s.Reset(); err != nil {
			logf("reset: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
		}
	})
	return mux
}

// ErrNotFound means the supervisor knows no such experiment.
var ErrNotFound = errors.New("unknown experiment")

// Client talks to a supervisor in another process.
type Client struct{ http http.Client }

func NewClient(socket string) *Client {
	return &Client{http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", socket)
		},
	}}}
}

func (c *Client) call(ctx context.Context, timeout time.Duration, method, path string, in, out any) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	body, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://supervisor"+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case http.StatusOK:
	case http.StatusBadRequest:
		return ErrInvalid
	case http.StatusUnprocessableEntity:
		return ErrKeyReused
	case http.StatusConflict:
		return ErrUnavailable
	case http.StatusNotFound:
		return ErrNotFound
	default:
		return fmt.Errorf("the supervisor answered %s", res.Status)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(res.Body).Decode(out)
}

// Start applies an experiment and returns once it is active.
func (c *Client) Start(ctx context.Context, key string, body []byte, b Baseline) (op Experiment, err error) {
	return op, c.call(ctx, 30*time.Second, http.MethodPost, "/start", startRequest{key, body, b}, &op)
}

// Find returns an experiment, or the latest one for an empty ID.
func (c *Client) Find(ctx context.Context, id string) (op Experiment, err error) {
	return op, c.call(ctx, time.Second, http.MethodGet, "/experiment?id="+id, nil, &op)
}

// Renew extends the session's lease on a running experiment.
func (c *Client) Renew(ctx context.Context) error {
	return c.call(ctx, 5*time.Second, http.MethodPost, "/renew", nil, nil)
}

// Reset restores the whole lab and waits until it is healthy.
func (c *Client) Reset(ctx context.Context) error {
	return c.call(ctx, 2*restoreTimeout, http.MethodPost, "/reset", nil, nil)
}

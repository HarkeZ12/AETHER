package traffic

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"os"
	"strings"
	"sync"
	"time"
)

type TLSConfig struct {
	CertFile string
	KeyFile  string
	CAFile   string
}

func BuildHTTPClient(tlsCfg TLSConfig, jar http.CookieJar) (*http.Client, error) {
	transport := &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 128,
		IdleConnTimeout:     60 * time.Second,
	}

	if tlsCfg.CertFile != "" || tlsCfg.KeyFile != "" || tlsCfg.CAFile != "" {
		cfg := &tls.Config{MinVersion: tls.VersionTLS12}
		if tlsCfg.CertFile != "" || tlsCfg.KeyFile != "" {
			cert, err := tls.LoadX509KeyPair(tlsCfg.CertFile, tlsCfg.KeyFile)
			if err != nil {
				return nil, fmt.Errorf("load client cert/key: %w", err)
			}
			cfg.Certificates = []tls.Certificate{cert}
		}
		if tlsCfg.CAFile != "" {
			pemBytes, err := os.ReadFile(tlsCfg.CAFile)
			if err != nil {
				return nil, fmt.Errorf("read CA file: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pemBytes) {
				return nil, errors.New("parse CA certificate failed")
			}
			cfg.RootCAs = pool
		}
		transport.TLSClientConfig = cfg
	}

	return &http.Client{
		Transport: transport,
		Jar:       jar,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, nil
}

type workloadClient struct {
	baseURL    string
	fixedPath  string
	username   string
	password   string
	httpClient *http.Client
	authMu     sync.Mutex
	loggedIn   bool
}

func newWorkloadClient(baseURL, fixedPath, username, password string, tlsCfg TLSConfig, customClient *http.Client) (*workloadClient, error) {
	jar, err := cookiejar.New(nil)
	if err != nil {
		return nil, err
	}
	client := customClient
	if client == nil {
		client, err = BuildHTTPClient(tlsCfg, jar)
		if err != nil {
			return nil, err
		}
	} else if client.Jar == nil {
		clone := *client
		clone.Jar = jar
		client = &clone
	}

	return &workloadClient{
		baseURL:    strings.TrimRight(baseURL, "/"),
		fixedPath:  fixedPath,
		username:   username,
		password:   password,
		httpClient: client,
	}, nil
}

func (w *workloadClient) ensureLogin(ctx context.Context) error {
	w.authMu.Lock()
	defer w.authMu.Unlock()
	if w.loggedIn {
		return nil
	}
	return w.loginLocked(ctx)
}

func (w *workloadClient) loginLocked(ctx context.Context) error {
	body, err := json.Marshal(map[string]string{
		"username": w.username,
		"password": w.password,
	})
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.baseURL+"/demo/api/login", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-ID", newRequestID())

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		return fmt.Errorf("app login failed with status %d", resp.StatusCode)
	}
	w.loggedIn = true
	return nil
}

func (w *workloadClient) executeAttempt(ctx context.Context, runID, workload string, timeout time.Duration) AttemptRecord {
	reqID := newRequestID()
	targetPath := "/demo/api/tickets"
	needsAuth := true
	if workload != "tickets.list" && w.fixedPath != "" {
		targetPath = w.fixedPath
		needsAuth = false
	}

	start := time.Now()
	attemptCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if needsAuth {
		if err := w.ensureLogin(attemptCtx); err != nil {
			completed := time.Now().UTC()
			durMs := time.Since(start).Milliseconds()
			outcome := OutcomeError
			if isTimeoutError(err) || errors.Is(attemptCtx.Err(), context.DeadlineExceeded) {
				outcome = OutcomeTimeout
			}
			return AttemptRecord{
				RunID:       runID,
				RequestID:   reqID,
				ReplicaID:   nil,
				Status:      nil,
				DurationMs:  durMs,
				Outcome:     outcome,
				CompletedAt: completed,
			}
		}
	}

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodGet, w.baseURL+targetPath, nil)
	if err != nil {
		return AttemptRecord{
			RunID:       runID,
			RequestID:   reqID,
			DurationMs:  time.Since(start).Milliseconds(),
			Outcome:     OutcomeError,
			CompletedAt: time.Now().UTC(),
		}
	}
	req.Header.Set("X-Request-ID", reqID)

	resp, err := w.httpClient.Do(req)
	if err == nil {
		// The status alone is not an answer: the replica can die while sending the rest.
		_, err = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	durMs := time.Since(start).Milliseconds()
	completed := time.Now().UTC()

	if err != nil {
		outcome := OutcomeError
		if isTimeoutError(err) || errors.Is(attemptCtx.Err(), context.DeadlineExceeded) {
			outcome = OutcomeTimeout
		}
		return AttemptRecord{
			RunID:       runID,
			RequestID:   reqID,
			ReplicaID:   nil,
			Status:      nil,
			DurationMs:  durMs,
			Outcome:     outcome,
			CompletedAt: completed,
		}
	}
	if echoed := strings.TrimSpace(resp.Header.Get("X-Request-ID")); echoed != "" {
		reqID = echoed
	}

	var replicaPtr *string
	if rid := strings.TrimSpace(resp.Header.Get("X-Replica-ID")); rid != "" {
		replicaPtr = &rid
	}

	status := resp.StatusCode
	if status == http.StatusUnauthorized && needsAuth {
		w.authMu.Lock()
		w.loggedIn = false
		w.authMu.Unlock()
	}

	outcome := OutcomeError
	if status >= 200 && status < 300 {
		outcome = OutcomeSuccess
	}

	return AttemptRecord{
		RunID:       runID,
		RequestID:   reqID,
		ReplicaID:   replicaPtr,
		Status:      &status,
		DurationMs:  durMs,
		Outcome:     outcome,
		CompletedAt: completed,
	}
}

func isTimeoutError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func newRequestID() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("req-%d", time.Now().UnixNano())
	}
	return "req-" + hex.EncodeToString(b[:])
}

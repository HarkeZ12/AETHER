package agent

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	workerDomain = ".worker.aether"
	maxAnswer    = 2 << 20
)

// Client sends reports over mutual TLS: each side proves who it is with a
// certificate from the cluster's own authority.
type Client struct {
	url  string
	http *http.Client
}

// NewClient prepares a client. The worker's name comes from its certificate, so
// the two cannot disagree.
func NewClient(controller, certFile, keyFile, caFile string) (*Client, error) {
	base, err := url.Parse(controller)
	if err != nil || base.Scheme != "https" || base.Host == "" {
		return nil, fmt.Errorf("the controller must be an https URL, not %q", controller)
	}
	ca, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("no certificates in %s", caFile)
	}
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	names := pair.Leaf.DNSNames
	if len(names) != 1 || !strings.HasSuffix(names[0], workerDomain) {
		return nil, fmt.Errorf("%s is not a worker certificate", certFile)
	}
	worker := strings.TrimSuffix(names[0], workerDomain)
	return &Client{
		url: base.JoinPath("internal/v1/workers", worker, "report").String(),
		http: &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					MinVersion: tls.VersionTLS13,
					RootCAs:    roots,
					// Read again for each connection, so that a renewed
					// certificate needs no restart.
					GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
						pair, err := tls.LoadX509KeyPair(certFile, keyFile)
						return &pair, err
					},
				},
				IdleConnTimeout: 30 * time.Second,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// Send implements LinkConfig.Send.
func (c *Client) Send(ctx context.Context, r Report) (Desired, error) {
	body, err := json.Marshal(r)
	if err != nil {
		return Desired{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(body))
	if err != nil {
		return Desired{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return Desired{}, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
	if err != nil {
		return Desired{}, err
	}
	if resp.StatusCode == http.StatusOK {
		var d Desired
		if err := json.Unmarshal(data, &d); err != nil {
			return Desired{}, errors.New("unreadable answer from the controller")
		}
		return d, nil
	}
	var refusal struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal(data, &refusal) // the status is enough
	switch {
	case resp.StatusCode == http.StatusConflict && refusal.Code == "STALE_REPORT":
		return Desired{}, ErrStale
	case resp.StatusCode == http.StatusConflict && refusal.Code == "ASSIGNMENT_CONFLICT":
		return Desired{}, ErrQuarantine
	}
	return Desired{}, fmt.Errorf("the controller answered %d %q", resp.StatusCode, refusal.Code)
}

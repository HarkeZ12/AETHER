package agent

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// authority issues certificates into a directory.
type authority struct {
	t    *testing.T
	dir  string
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
}

func newAuthority(t *testing.T) *authority {
	a := &authority{t: t, dir: t.TempDir()}
	a.cert, a.key = a.issue("ca", &x509.Certificate{IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign})
	return a
}

func (a *authority) file(name string) string { return filepath.Join(a.dir, name) }

func (a *authority) issue(name string, c *x509.Certificate) (*x509.Certificate, *ecdsa.PrivateKey) {
	a.t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		a.t.Fatal(err)
	}
	c.SerialNumber = big.NewInt(time.Now().UnixNano())
	c.NotBefore, c.NotAfter = time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
	parent, signer := a.cert, a.key
	if parent == nil {
		parent, signer = c, key
	}
	der, err := x509.CreateCertificate(rand.Reader, c, parent, &key.PublicKey, signer)
	if err != nil {
		a.t.Fatal(err)
	}
	pkcs8, _ := x509.MarshalPKCS8PrivateKey(key)
	os.WriteFile(a.file(name+".pem"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600)
	os.WriteFile(a.file(name+".key"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8}), 0o600)
	cert, _ := x509.ParseCertificate(der)
	return cert, key
}

func (a *authority) worker(id string) {
	a.issue(id, &x509.Certificate{DNSNames: []string{id + workerDomain}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
}

// serve starts a server with a certificate from a, trusting clients of a.
func (a *authority) serve(h http.HandlerFunc) string {
	a.issue("server", &x509.Certificate{IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}})
	pair, err := tls.LoadX509KeyPair(a.file("server.pem"), a.file("server.key"))
	if err != nil {
		a.t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(a.cert)
	s := httptest.NewUnstartedServer(h)
	s.Config.ErrorLog = log.New(io.Discard, "", 0)
	s.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13}
	s.StartTLS()
	a.t.Cleanup(s.Close)
	return s.URL
}

func (a *authority) client(url, name, ca string) *Client {
	a.t.Helper()
	c, err := NewClient(url, a.file(name+".pem"), a.file(name+".key"), ca)
	if err != nil {
		a.t.Fatal(err)
	}
	return c
}

func TestClientAnswers(t *testing.T) {
	ca := newAuthority(t)
	ca.worker("w1")
	var status atomic.Int32
	var body atomic.Value
	url := ca.serve(func(w http.ResponseWriter, r *http.Request) {
		var report Report
		if json.NewDecoder(r.Body).Decode(&report) != nil || report.Seq != 5 || r.Method != "POST" ||
			r.URL.Path != "/internal/v1/workers/w1/report" || r.TLS.VerifiedChains[0][0].DNSNames[0] != "w1.worker.aether" {
			t.Errorf("request %s %s with %+v", r.Method, r.URL, report)
		}
		w.Header().Set("Location", "/elsewhere")
		w.WriteHeader(int(status.Load()))
		io.WriteString(w, body.Load().(string))
	})
	c := ca.client(url, "w1", ca.file("ca.pem"))
	other := errors.New("any other error")
	for _, tt := range []struct {
		status int
		body   string
		want   error
	}{
		{200, `{"clusterId":"lab","generation":7,"assignments":[]}`, nil},
		{200, `<html>`, other},
		{302, ``, other},
		{400, `{"code":"INVALID_REPORT"}`, other},
		{409, `{"code":"STALE_REPORT"}`, ErrStale},
		{409, `{"code":"ASSIGNMENT_CONFLICT"}`, ErrQuarantine},
		{503, `{"code":"ROUTING_UNAVAILABLE"}`, other},
	} {
		status.Store(int32(tt.status))
		body.Store(tt.body)
		d, err := c.Send(t.Context(), Report{Seq: 5})
		known := errors.Is(err, ErrStale) || errors.Is(err, ErrQuarantine)
		switch {
		case tt.want == nil && (err != nil || d.Generation != 7 || d.Assignments == nil):
			t.Errorf("%d %s: %+v, %v", tt.status, tt.body, d, err)
		case tt.want == other && (err == nil || known), tt.want != nil && tt.want != other && !errors.Is(err, tt.want):
			t.Errorf("%d %s: %v", tt.status, tt.body, err)
		}
	}
}

func TestClientChecksIdentities(t *testing.T) {
	ours, theirs := newAuthority(t), newAuthority(t)
	ours.worker("w1")
	theirs.worker("w1")
	var served atomic.Int32
	url := ours.serve(func(w http.ResponseWriter, r *http.Request) {
		served.Add(1)
		io.WriteString(w, `{"clusterId":"lab","generation":7,"assignments":[]}`)
	})
	if _, err := ours.client(url, "w1", theirs.file("ca.pem")).Send(t.Context(), Report{}); err == nil || served.Load() != 0 {
		t.Errorf("reported to a server of another authority: %v", err)
	}
	if _, err := theirs.client(url, "w1", ours.file("ca.pem")).Send(t.Context(), Report{}); err == nil || served.Load() != 0 {
		t.Errorf("a worker of another authority was served: %v", err)
	}
	if _, err := NewClient(url, ours.file("server.pem"), ours.file("server.key"), ours.file("ca.pem")); err == nil {
		t.Error("accepted a certificate that names no worker")
	}
	if _, err := NewClient("http://127.0.0.1", ours.file("w1.pem"), ours.file("w1.key"), ours.file("ca.pem")); err == nil {
		t.Error("accepted a controller without TLS")
	}
}

func TestClientGivesUp(t *testing.T) {
	ca := newAuthority(t)
	ca.worker("w1")
	release := make(chan struct{})
	url := ca.serve(func(http.ResponseWriter, *http.Request) { <-release })
	defer close(release)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := ca.client(url, "w1", ca.file("ca.pem")).Send(ctx, Report{}); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("got %v", err)
	}
}

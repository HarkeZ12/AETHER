package proxy

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"strings"
)

func failure(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{"code": code, "message": http.StatusText(status), "retryable": true})
}

// ServeHTTP runs behind the authenticating gateway.
func (p *Pool) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	id := rand.Text()
	w.Header().Set("X-Request-ID", id)
	if !strings.HasPrefix(req.URL.EscapedPath(), "/demo/") {
		http.NotFound(w, req)
		return
	}
	r := p.pick()
	if r == nil {
		failure(w, 503, "NO_READY_REPLICA")
		return
	}
	w.Header().Set("X-Replica-ID", r.target.ReplicaID)
	proxy := httputil.ReverseProxy{
		Transport: p.transport,
		Rewrite: func(pr *httputil.ProxyRequest) {
			out := pr.Out
			out.URL.Scheme = "http"
			out.URL.Host = r.addr
			out.Host = r.addr
			out.URL.Path = strings.TrimPrefix(out.URL.Path, "/demo")
			out.URL.RawPath = strings.TrimPrefix(out.URL.RawPath, "/demo")
			for key := range out.Header {
				if strings.HasPrefix(strings.ToLower(key), "x-forwarded-") {
					out.Header.Del(key)
				}
			}
			out.Header.Del("X-Real-IP")
			out.Header.Del("X-Replica-ID")
			out.Header.Set("X-Forwarded-Prefix", "/demo")
			out.Header.Set("X-Request-ID", id)
			out.Header.Del("Cookie")
			if c, err := pr.In.Cookie("tickets_auth"); err == nil {
				out.AddCookie(c)
			}
		},
		ModifyResponse: func(res *http.Response) error {
			cookies := res.Cookies()
			res.Header.Del("Set-Cookie")
			res.Header.Del("X-Replica-ID")
			res.Header.Del("X-Request-ID")
			for _, c := range cookies {
				if c.Name != "tickets_auth" {
					continue
				}
				c.Path = "/demo/"
				c.Domain = ""
				c.Secure = true
				c.HttpOnly = true
				c.SameSite = http.SameSiteStrictMode
				res.Header.Add("Set-Cookie", c.String())
			}
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, req *http.Request, err error) {
			if req.Context().Err() != nil {
				return
			}
			var op *net.OpError
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || (errors.As(err, &op) && (op.Op == "dial" || op.Op == "read" || op.Op == "write")) {
				p.withdraw(r)
			}
			var timeout net.Error
			if errors.As(err, &timeout) && timeout.Timeout() {
				failure(w, 504, "UPSTREAM_TIMEOUT")
				return
			}
			failure(w, 502, "UPSTREAM_CONNECTION_FAILED")
		},
	}
	proxy.ServeHTTP(w, req)
}

package main

import (
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestIdentity(t *testing.T) {
	cert, root, err := identity()
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(root) || len(leaf.AuthorityKeyId) == 0 {
		t.Fatal("missing CA or authority key ID")
	}
	opts := x509.VerifyOptions{Roots: roots, DNSName: "127.0.0.1"}
	if _, err = leaf.Verify(opts); err != nil {
		t.Fatal(err)
	}
	opts.DNSName = "localhost"
	if _, err = leaf.Verify(opts); err == nil {
		t.Fatal("unexpected alias accepted")
	}
}

func TestProxy(t *testing.T) {
	const host = "127.0.0.1:3443"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for name, want := range map[string]string{
			"X-Forwarded-Host": host, "X-Forwarded-Proto": "https", "X-Forwarded-For": "127.0.0.1", "Forwarded": "", "Authorization": "Bearer synthetic",
		} {
			if got := strings.Join(r.Header.Values(name), ","); got != want {
				t.Errorf("%s = %q, want %q", name, got, want)
			}
		}
		if r.RequestURI != "/api/mcp" || r.Method != "POST" {
			t.Error("request changed")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	proxy := handler(host, strings.TrimPrefix(upstream.URL, "http://"))
	for authority, status := range map[string]int{host: 204, "localhost:3443": 421} {
		r := httptest.NewRequestWithContext(t.Context(), "POST", "https://"+authority+"/api/mcp", nil)
		r.RemoteAddr = "127.0.0.1:45555"
		for _, name := range []string{"Forwarded", "X-Forwarded-Host", "X-Forwarded-For", "X-Forwarded-Proto"} {
			r.Header.Set(name, "untrusted")
		}
		r.Header.Set("Authorization", "Bearer synthetic")
		w := httptest.NewRecorder()
		proxy.ServeHTTP(w, r)
		if w.Code != status {
			t.Errorf("%s: got %d, want %d", authority, w.Code, status)
		}
	}
}

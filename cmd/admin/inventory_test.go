package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInventoryCLI(t *testing.T) {
	t.Setenv("CONFIG_PATH", t.TempDir()+"/missing.toml")
	t.Setenv("BRAIDPLANE_PAT", "xto_pat_synthetic")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer xto_pat_synthetic" {
			t.Error("inventory request did not use authenticated GET")
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/admin/inventory/users":
			if q := r.URL.Query(); q.Get("email") != "fixture+tag@example.test" || q.Get("limit") != "3" || q.Get("cursor") != "fixture-a" {
				t.Errorf("unexpected inventory query %v", q)
			}
			_, _ = w.Write([]byte(`{"items":[{"slug":"fixture-b","name":"Fixture B","verified":true,"role":"user","created_at":"2026-01-01T00:00:00Z"}],"next_cursor":"fixture-b"}`))
		case "/api/admin/inventory/organizations":
			w.Header().Set("Location", "/redirected")
			w.WriteHeader(http.StatusFound)
		default:
			t.Errorf("unexpected inventory path %s", r.URL.Path)
		}
	}))
	defer server.Close()
	t.Setenv("BRAIDPLANE_SERVER_URL", server.URL+"/api")

	var stdout, stderr bytes.Buffer
	require.NoError(t, runAdminCLI([]string{"inventory", "users", "--email", "fixture+tag@example.test", "--limit", "3", "--cursor", "fixture-a"}, &stdout, &stderr))
	require.JSONEq(t, `{"items":[{"slug":"fixture-b","name":"Fixture B","verified":true,"role":"user","created_at":"2026-01-01T00:00:00Z"}],"next_cursor":"fixture-b"}`, stdout.String())
	require.Empty(t, stderr.String())

	stdout.Reset()
	err := runAdminCLI([]string{"inventory", "organizations"}, &stdout, &stderr)
	require.ErrorContains(t, err, "HTTP 302")
	require.Empty(t, stdout.String())

	t.Setenv("BRAIDPLANE_PAT", "")
	err = runAdminCLI([]string{"inventory", "organizations"}, &stdout, &stderr)
	require.ErrorContains(t, err, "BRAIDPLANE_PAT")
}

package crm

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCompanyArchiveRejectsUnconfirmedPages(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"pending", 202, `{"results":[]}`},
		{"partial", 206, `{"results":[]}`},
		{"throttled", 429, `{"results":[]}`},
		{"missing", 200, `{}`},
		{"null", 200, `{"results":null}`},
		{"active", 200, `{"results":[{"id":"22","archived":false}]}`},
		{"unknown", 200, `{"results":[{"id":"22"}]}`},
		{"missing ID", 200, `{"results":[{"archived":true}]}`},
		{"duplicate", 200, `{"results":[{"id":"22","archived":true},{"id":"22","archived":true}]}`},
		{"stalled", 200, `{"results":[],"paging":{"next":{"after":"42"}}}`},
		{"incomplete", 200, `{"results":[],"paging":{"next":{}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			c := newTestClient(t, server.URL, "synthetic")
			defer func() { require.NoError(t, c.Close()) }()
			page, err := c.List(t.Context(), ListRequest{ObjectType: "companies", Archived: true, After: "42"})
			require.Error(t, err)
			require.Nil(t, page)
		})
	}
}

package http

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func failureFixture(t *testing.T, handler http.HandlerFunc) (*Connector, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		handler(w, r)
	}))
	t.Cleanup(server.Close)
	c, err := New(transportsecurity.WithPlaintext(t.Context()), Config{BaseURL: server.URL, AllowPrivateHosts: true}, Credentials{})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, c.Close()) })
	return c, &calls
}

func TestExecuteRejectsInvalidRequestBeforeDispatch(t *testing.T) {
	c, calls := failureFixture(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected request") })
	badInteger := map[string]types.TypedParam{"id": {DataType: "integer", Value: 1.5}}
	for _, tc := range []struct {
		name, operation, detail string
		params                  map[string]types.TypedParam
	}{
		{"integer", `{"method":"GET","path":"/{{id}}"}`, "invalid integer", badInteger},
		{"path", `{"method":"GET","path":"/{{id}}"}`, "path parameter", nil},
		{"query", `{"method":"GET","path":"/","query_params":{"id":"{{id}}"}}`, "missing required parameter", nil},
		{"header", `{"method":"GET","path":"/","headers":{"X-ID":"{{id}}"}}`, "missing required parameter", nil},
		{"body", `{"method":"POST","path":"/","body":{"id":"{{id}}"}}`, "missing required parameter", nil},
		{"form", `{"method":"POST","path":"/","headers":{"Content-Type":"application/x-www-form-urlencoded"},"body":{"tag":["a",{}]}}`, "must be scalar", nil},
		{"multipart", `{"method":"POST","path":"/","headers":{"Content-Type":"multipart/form-data"},"body":{"tag":["a",{}]}}`, "must be scalar", nil},
		{"method", `{"method":"BAD METHOD","path":"/"}`, "invalid method", nil},
		{"paged integer", paginatedOperation, "invalid integer", badInteger},
		{"paged query", strings.Replace(paginatedOperation, `"pagination"`, `"query_params":{"id":"{{id}}"},"pagination"`, 1), "missing required parameter", nil},
		{"mixed modes", strings.Replace(paginatedOperation, `"cursor_param"`, `"next_link_path":"link","cursor_param"`, 1), "cannot be combined", nil},
		{"missing cursor", strings.Replace(paginatedOperation, "after", "", 1), "requires cursor_param", nil},
		{"empty segment", strings.Replace(paginatedOperation, "data.items", "data..items", 1), "nonempty", nil},
		{"overlap", strings.Replace(paginatedOperation, "paging.next", "data.items.next", 1), "must not overlap", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := c.Execute(transportsecurity.WithPlaintext(t.Context()), []byte(tc.operation), tc.params)
			require.NoError(t, err)
			require.ErrorContains(t, result.Error(), tc.detail)
			response, _ := result.HTTP()
			require.Nil(t, response)
			require.Zero(t, calls.Load())
		})
	}
}

func TestExecuteCanceledBeforeDispatch(t *testing.T) {
	c, calls := failureFixture(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected request") })
	ctx, cancel := context.WithCancel(transportsecurity.WithPlaintext(t.Context()))
	cancel()
	result, err := c.Execute(ctx, []byte(`{"method":"GET","path":"/items"}`), nil)
	require.NoError(t, err)
	require.ErrorIs(t, result.Error(), xerror.Timeout(xerror.DataSource))
	response, _ := result.HTTP()
	require.Nil(t, response)
	require.Zero(t, calls.Load())
}

func TestPaginationDiscardsRecordsOnFailure(t *testing.T) {
	const first = `{"data":{"items":[1]},"paging":{"next":"more"}}`
	for _, tc := range []struct {
		name        string
		limit       int64
		status      int
		media, body string
		cancel      bool
		calls       int32
		want        error
		detail      string
	}{
		{"budget spent", int64(len(first)), 200, "application/json", `{}`, false, 1, xerror.ExecutionResponseSizeExceeded(), ""},
		{"remaining budget", int64(len(first) + 1), 200, "application/json", `{}`, false, 2, xerror.ExecutionResponseSizeExceeded(), ""},
		{"status", 0, 403, "application/json", `{}`, false, 2, xerror.InvalidInput(xerror.Query), "status 403"},
		{"array", 0, 200, "application/json", `[]`, false, 2, xerror.InvalidInput(xerror.Query), "object envelope"},
		{"file", 0, 200, "application/octet-stream", "binary", false, 2, xerror.InvalidInput(xerror.Query), "JSON object response"},
		{"canceled", 0, 200, "application/json", "", true, 2, xerror.Timeout(xerror.DataSource), "no partial result"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(transportsecurity.WithPlaintext(t.Context()))
			defer cancel()
			c, calls := failureFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("after") == "" {
					w.Header().Set("Content-Type", "application/json")
					_, _ = io.WriteString(w, first)
					return
				}
				assert.Equal(t, "more", r.URL.Query().Get("after"))
				if tc.cancel {
					cancel()
					return
				}
				w.Header().Set("Content-Type", tc.media)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			})
			result, err := c.Execute(ctx, []byte(paginatedOperation), nil, types.ExecutionLimits{MaxResponseBytes: tc.limit})
			require.NoError(t, err)
			require.ErrorIs(t, result.Error(), tc.want)
			require.Contains(t, xerror.PublicDetail(result.Error()), tc.detail)
			response, _ := result.HTTP()
			require.Nil(t, response)
			require.Equal(t, tc.calls, calls.Load())
		})
	}
}

func TestPaginationLimitsReencodedEnvelope(t *testing.T) {
	// JSON encoding escapes the HTML characters, growing an otherwise exact fit.
	const body = `{"data":{"items":["<>&"]}}`
	c, calls := failureFixture(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, body)
	})
	result, err := c.Execute(transportsecurity.WithPlaintext(t.Context()), []byte(paginatedOperation), nil, types.ExecutionLimits{HTTPMaxResponseBytes: int64(len(body))})
	require.NoError(t, err)
	require.ErrorIs(t, result.Error(), xerror.ExecutionResponseSizeExceeded())
	response, _ := result.HTTP()
	require.Nil(t, response)
	require.Equal(t, int32(1), calls.Load())
}

func TestIncompleteWriteResponseIsUncertain(t *testing.T) {
	c, calls := failureFixture(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", "100")
		// Even a valid success marker cannot confirm a truncated response.
		_, _ = io.WriteString(w, `{"status":{"code":"OK"}}`)
	})
	operation := `{"method":"POST","path":"/records","acknowledgement":` + acknowledgementFixture + `}`
	result, err := c.Execute(transportsecurity.WithPlaintext(t.Context()), []byte(operation), nil, types.ExecutionLimits{HTTPRetryAttempts: 3})
	require.NoError(t, err)
	require.ErrorIs(t, result.Error(), xerror.HTTPAcknowledgementUncertain())
	response, _ := result.HTTP()
	require.Nil(t, response)
	require.Equal(t, int32(1), calls.Load())
}

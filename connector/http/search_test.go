package http

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const searchOperation = `{"method":"POST","path":"/search","body":{"id":9007199254740993},"pagination":{"search_cursor_field":"after","records_path":"items","next_cursor_path":"paging.next","max_pages":3,"timeout_seconds":1}}`

func TestSearchPages(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "POST", r.Method)
		assert.Equal(t, "/search", r.RequestURI)
		assert.Equal(t, "Bearer test", r.Header.Get("Authorization"))
		assert.Equal(t, "application/json", r.Header.Get("Content-Type"))
		payload, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.Contains(t, string(payload), "9007199254740993")
		w.Header().Set("Content-Type", "application/json")
		switch calls.Add(1) {
		case 1:
			assert.JSONEq(t, `{"id":9007199254740993}`, string(payload))
			_, _ = fmt.Fprint(w, `{"items":[1],"paging":{"next":"{{opaque}}"}}`)
		case 2:
			assert.JSONEq(t, `{"id":9007199254740993,"after":"{{opaque}}"}`, string(payload))
			_, _ = fmt.Fprint(w, `{"items":[2],"paging":{"next":"https://example.invalid"}}`)
		case 3:
			assert.JSONEq(t, `{"id":9007199254740993,"after":"https://example.invalid"}`, string(payload))
			_, _ = fmt.Fprint(w, `{"items":[]}`)
		default:
			t.Error("unexpected page")
		}
	}))
	defer server.Close()
	ctx := transportsecurity.WithPlaintext(t.Context())
	c, err := New(ctx, Config{BaseURL: server.URL, AllowPrivateHosts: true}, Credentials{BearerToken: "test"})
	require.NoError(t, err)
	result, err := c.Execute(ctx, []byte(searchOperation), nil)
	require.NoError(t, err)
	require.NoError(t, result.Error())
	response, ok := result.HTTP()
	require.True(t, ok)
	require.JSONEq(t, `{"items":[1,2]}`, string(response.Body))
	require.Equal(t, int32(3), calls.Load())
}

func TestSearchRefusesOtherModes(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	defer server.Close()
	ctx := transportsecurity.WithPlaintext(t.Context())
	c, err := New(ctx, Config{BaseURL: server.URL, AllowPrivateHosts: true}, Credentials{})
	require.NoError(t, err)
	reject := func(ctx context.Context, s string, limits types.ExecutionLimits) {
		t.Helper()
		require.True(t, json.Valid([]byte(s)))
		result, err := c.Execute(ctx, []byte(s), nil, limits)
		require.NoError(t, err)
		require.Error(t, result.Error())
		require.Zero(t, calls.Load())
	}
	sink := sinkbinding.WithSinkExecution(ctx)
	reject(sink, searchOperation, types.ExecutionLimits{})
	reject(sinkbinding.WithHTTPRecordUpdate(sink, "a", map[string]string{"value": "b"}, false, sinkbinding.RecordReadback{IdentityField: "id"}), searchOperation, types.ExecutionLimits{})
	reject(ctx, searchOperation, types.ExecutionLimits{ReadOnly: true})
	reject(providercall.WithCheck(ctx, func(context.Context) error { return nil }), searchOperation, types.ExecutionLimits{})
	for _, tc := range [][2]string{{"POST", "GET"}, {"POST", "PUT"}, {"/search", "/{{endpoint}}"}, {"after", "nested.after"}, {`"id":`, `"after":`}, {`"body":`, `"write_retry":{},"body":`}, {`"body":`, `"acknowledgement":{},"body":`}, {`"body":`, `"headers":{"Idempotency-Key":"x"},"body":`}, {`"body":`, `"headers":{"Content-Type":"multipart/form-data"},"body":`}, {`"records_path":`, `"cursor_param":"after","records_path":`}} {
		reject(ctx, strings.Replace(searchOperation, tc[0], tc[1], 1), types.ExecutionLimits{})
	}
}

func TestSearchNoPartialResults(t *testing.T) {
	for _, tc := range []struct {
		name   string
		page   string
		calls  int32
		limits types.ExecutionLimits
	}{
		{"repeated", `{"items":[2],"paging":{"next":"b"}}`, 2, types.ExecutionLimits{}},
		{"nonstring", `{"items":[2],"paging":{"next":42}}`, 2, types.ExecutionLimits{}},
		{"bad parent", `{"items":[2],"paging":null}`, 2, types.ExecutionLimits{}},
		{"blank", `{"items":[2],"paging":{"next":" "}}`, 2, types.ExecutionLimits{}},
		{"oversized", `{"items":[2],"paging":{"next":"` + strings.Repeat("x", 4097) + `"}}`, 2, types.ExecutionLimits{}},
		{"empty continuing", `{"items":[],"paging":{"next":"c"}}`, 2, types.ExecutionLimits{}},
		{"rows", `{"items":[2]}`, 2, types.ExecutionLimits{MaxResultRows: 1}},
		{"bytes", `{"items":[2]}`, 2, types.ExecutionLimits{HTTPMaxResponseBytes: 44}},
		{"request", "", 1, types.ExecutionLimits{HTTPMaxRequestBytes: 25}},
		{"page limit", "", 1, types.ExecutionLimits{}},
		{"redirect", "", 2, types.ExecutionLimits{}},
		{"unavailable", "", 2, types.ExecutionLimits{}},
		{"accepted", "", 2, types.ExecutionLimits{}},
		{"partial", "", 2, types.ExecutionLimits{}},
		{"rate limited", "", 2, types.ExecutionLimits{}},
		{"transport", "", 2, types.ExecutionLimits{}},
		{"deadline", "", 2, types.ExecutionLimits{}},
		{"cancel", "", 2, types.ExecutionLimits{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			ctx, cancel := context.WithCancel(transportsecurity.WithPlaintext(t.Context()))
			defer cancel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Content-Type", "application/json")
				if calls.Add(1) == 1 {
					_, _ = fmt.Fprint(w, `{"items":[1],"paging":{"next":"b"}}`)
					return
				}
				switch tc.name {
				case "redirect":
					http.Redirect(w, r, "/other", http.StatusFound)
				case "rate limited":
					w.WriteHeader(http.StatusTooManyRequests)
				case "unavailable":
					w.WriteHeader(http.StatusServiceUnavailable)
				case "accepted":
					w.WriteHeader(http.StatusAccepted)
					_, _ = fmt.Fprint(w, `{"items":[],"status":"pending"}`)
				case "partial":
					w.WriteHeader(http.StatusPartialContent)
					_, _ = fmt.Fprint(w, `{"items":[2]}`)
				case "transport":
					panic(http.ErrAbortHandler)
				case "deadline":
					<-r.Context().Done()
				case "cancel":
					cancel()
					<-r.Context().Done()
				default:
					_, _ = fmt.Fprint(w, tc.page)
				}
			}))
			defer server.Close()
			c, err := New(ctx, Config{BaseURL: server.URL, AllowPrivateHosts: true}, Credentials{})
			require.NoError(t, err)
			operation := searchOperation
			if tc.name == "page limit" {
				operation = strings.Replace(operation, `"max_pages":3`, `"max_pages":1`, 1)
			}
			limits := tc.limits
			limits.HTTPRetryAttempts = 3
			result, err := c.Execute(ctx, []byte(operation), nil, limits)
			require.NoError(t, err)
			require.Error(t, result.Error())
			response, _ := result.HTTP()
			require.Nil(t, response)
			require.Equal(t, tc.calls, calls.Load())
		})
	}
}

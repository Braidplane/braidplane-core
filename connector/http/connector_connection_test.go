package http

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"sync/atomic"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestTestConnectionClassifiesHealthStatusesWithoutProviderDetail(t *testing.T) {
	t.Parallel()

	tests := []struct {
		status int
		want   error
		detail string
	}{
		{status: http.StatusUnauthorized, want: xerror.InvalidCredentials(), detail: "Authentication failed (HTTP status 401). Check credentials and try again."},
		{status: http.StatusForbidden, want: xerror.Forbidden(xerror.DataSource), detail: "Permission denied (HTTP status 403). Check the connection permissions."},
		{status: http.StatusNotFound, want: xerror.NotFound(xerror.DataSource), detail: "Endpoint not found (HTTP status 404). Check the health endpoint."},
		{status: http.StatusRequestTimeout, want: xerror.Timeout(xerror.DataSource), detail: "Connection timed out (HTTP status 408). Try again."},
		{status: http.StatusTooManyRequests, want: xerror.Unavailable(xerror.DataSource), detail: "Rate limited (HTTP status 429). Wait and try again."},
		{status: http.StatusGatewayTimeout, want: xerror.Timeout(xerror.DataSource), detail: "Connection timed out (HTTP status 504). Try again."},
		{status: http.StatusInternalServerError, want: xerror.Unavailable(xerror.DataSource), detail: "Server error (HTTP status 500). Try again later."},
		{status: http.StatusTeapot, want: xerror.ConnectionFailed(xerror.DataSource), detail: "Health endpoint returned HTTP status 418."},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("status %d", tt.status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte("provider diagnostic"))
			}))
			defer server.Close()

			connector, err := New(transportsecurity.WithPlaintext(context.Background()), Config{BaseURL: server.URL, AllowPrivateHosts: true}, Credentials{})
			require.NoError(t, err)
			err = connector.TestConnection(transportsecurity.WithPlaintext(context.Background()))

			require.True(t, xerror.Is(err, tt.want))
			require.Equal(t, tt.detail, xerror.PublicDetail(err))
			require.NotContains(t, err.Error(), "provider diagnostic")
			require.NotContains(t, xerror.PublicDetail(err), "provider diagnostic")
		})
	}
}

func TestOrdinaryHTTPSinkWriteWithoutConfirmedReply(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, method string
		sink, closed bool
		status       int
		want         error
	}{
		{"lost write reply", http.MethodPut, true, false, 0, writegate.ErrAcknowledgementUncertain},
		{"truncated write reply", http.MethodPost, true, false, http.StatusOK, writegate.ErrAcknowledgementUncertain},
		{"explicit write rejection", http.MethodPut, true, false, http.StatusForbidden, nil},
		{"connection refused", http.MethodPut, true, true, 0, xerror.ConnectionFailed(xerror.DataSource)},
		{"lost read reply", http.MethodGet, false, false, 0, xerror.ConnectionFailed(xerror.DataSource)},
		{"standalone write", http.MethodPut, false, false, 0, xerror.ConnectionFailed(xerror.DataSource)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				attempts.Add(1)
				if tc.status != 0 {
					if tc.status == http.StatusOK {
						w.Header().Set("Content-Length", "16")
					}
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte("{}"))
					return
				}
				conn, _, err := http.NewResponseController(w).Hijack()
				if err != nil {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				_ = conn.Close()
			}))
			t.Cleanup(server.Close)
			if tc.closed {
				server.Close()
			}
			ctx := transportsecurity.WithPlaintext(t.Context())
			if tc.sink {
				ctx = sinkbinding.WithSinkExecution(ctx)
			}
			connector, err := New(ctx, Config{BaseURL: server.URL, AllowPrivateHosts: true}, Credentials{})
			require.NoError(t, err)
			output, err := connector.Execute(ctx, fmt.Appendf(nil, `{"method":%q,"path":"/records"}`, tc.method), nil)
			require.NoError(t, err)
			if tc.closed {
				require.Zero(t, attempts.Load())
			} else {
				require.EqualValues(t, 1, attempts.Load())
			}
			if tc.want != nil {
				require.ErrorIs(t, output.Error(), tc.want)
				return
			}
			require.NoError(t, output.Error())
			payload, ok := output.HTTP()
			require.True(t, ok)
			require.Equal(t, tc.status, payload.StatusCode)
		})
	}
}

func TestOrdinaryHTTPSinkWriteCanceledAfterHTTP2Connection(t *testing.T) {
	t.Parallel()
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)

	ctx := sinkbinding.WithSinkExecution(t.Context())
	connector, err := New(ctx, Config{BaseURL: server.URL, AllowPrivateHosts: true}, Credentials{})
	require.NoError(t, err)
	connector.client.Transport = transportsecurity.HTTPTransport(server.Client().Transport, false)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) {
		cancel()
	}})
	output, err := connector.Execute(ctx, []byte(`{"method":"POST","path":"/records"}`), nil)
	require.NoError(t, err)
	require.ErrorIs(t, context.Cause(ctx), context.Canceled)
	require.ErrorIs(t, output.Error(), writegate.ErrAcknowledgementUncertain)
}

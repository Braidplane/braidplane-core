package oauth

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestGuardedHubSpotRenewalDoesNotUseAnOverride(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("an overridden host received a guarded refresh token")
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)
	client, err := New(Config{
		BaseURL: server.URL, ClientID: "synthetic-client", ClientSecret: "synthetic-secret",
		RedirectURI: "https://example.test/return", AllowPlaintext: true,
	})
	require.NoError(t, err)
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	result, err := client.Refresh(ctx, "synthetic-refresh")
	require.ErrorIs(t, err, xerror.Forbidden(xerror.DataSource))
	require.Empty(t, result)
}

// TestClientMapsOAuthErrorsByProviderErrorCode distinguishes rejected grants from other provider failures.
func TestClientMapsOAuthErrorsByProviderErrorCode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		path        string
		status      int
		body        string
		want        error
		wantInvalid bool
		wantDetail  string
	}{
		{
			name:        "ExchangeInvalidGrant",
			path:        "/oauth/2026-03/token",
			status:      http.StatusBadRequest,
			body:        `{"error":"invalid_grant"}`,
			want:        ErrInvalidGrant,
			wantInvalid: true,
		},
		{
			name:        "RefreshLegacyBadToken",
			path:        "/oauth/2026-03/token",
			status:      http.StatusBadRequest,
			body:        `{"status":"BAD_REFRESH_TOKEN"}`,
			want:        ErrInvalidGrant,
			wantInvalid: true,
		},
		{
			name:        "RefreshBadTokenWithGenericOAuthError",
			path:        "/oauth/2026-03/token",
			status:      http.StatusBadRequest,
			body:        `{"error":"invalid_request","status":"BAD_REFRESH_TOKEN"}`,
			want:        ErrInvalidGrant,
			wantInvalid: true,
		},
		{
			name:       "RefreshConflictingClientError",
			path:       "/oauth/2026-03/token",
			status:     http.StatusBadRequest,
			body:       `{"error":"invalid_client","status":"BAD_REFRESH_TOKEN","message":"synthetic private value"}`,
			want:       xerror.InvalidInput(xerror.DataSource),
			wantDetail: "HubSpot OAuth returned HTTP 400 (invalid_client).",
		},
		{
			name:       "RefreshUnavailable",
			path:       "/oauth/2026-03/token",
			status:     http.StatusServiceUnavailable,
			body:       `{"status":"BAD_REFRESH_TOKEN"}`,
			want:       xerror.Unavailable(xerror.DataSource),
			wantDetail: "HubSpot OAuth returned HTTP 503.",
		},
		{
			name:   "ExchangeMalformedRequest",
			path:   "/oauth/2026-03/token",
			status: http.StatusBadRequest,
			body:   `{"error":"invalid_request"}`,
			want:   xerror.InvalidInput(xerror.DataSource),
		},
		{
			name:   "ExchangeInvalidClient",
			path:   "/oauth/2026-03/token",
			status: http.StatusUnauthorized,
			body:   `{"error":"invalid_client"}`,
			want:   xerror.InvalidCredentials(),
		},
		{
			name:   "ExchangeForbiddenClient",
			path:   "/oauth/2026-03/token",
			status: http.StatusForbidden,
			body:   `{"error":"access_denied"}`,
			want:   xerror.Forbidden(xerror.DataSource),
		},
		{
			name:        "RevokeInvalidGrant",
			path:        "/oauth/2026-03/token/revoke",
			status:      http.StatusBadRequest,
			body:        `{"error":"invalid_grant"}`,
			want:        ErrInvalidGrant,
			wantInvalid: true,
		},
		{
			name:   "RevokeInvalidClient",
			path:   "/oauth/2026-03/token/revoke",
			status: http.StatusUnauthorized,
			body:   `{"error":"invalid_client"}`,
			want:   xerror.InvalidCredentials(),
		},
		{
			name:   "RevokeEndpointNotFound",
			path:   "/oauth/2026-03/token/revoke",
			status: http.StatusNotFound,
			want:   xerror.Unavailable(xerror.DataSource),
		},
		{
			name:   "RevokeUnexpectedRedirect",
			path:   "/oauth/2026-03/token/revoke",
			status: http.StatusFound,
			want:   xerror.Unavailable(xerror.DataSource),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, tt.path, r.URL.Path)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(tt.body))
			}))
			t.Cleanup(server.Close)

			client := newTestClient(t, server.URL)
			var err error
			if tt.path == "/oauth/2026-03/token" {
				_, err = client.Refresh(t.Context(), "refresh-token")
			} else {
				err = client.Revoke(t.Context(), "refresh-token")
			}
			require.Error(t, err)
			assert.True(t, xerror.Is(err, tt.want))
			assert.Equal(t, tt.wantInvalid, xerror.Is(err, ErrInvalidGrant))
			if tt.wantDetail != "" {
				assert.Equal(t, tt.wantDetail, xerror.PublicDetail(err))
			}
		})
	}
}

// newTestClient constructs a client against a local mock OAuth endpoint.
func newTestClient(t *testing.T, baseURL string) *Client {
	t.Helper()

	client, err := New(Config{
		AllowPlaintext: true,
		ClientID:       "client-id",
		ClientSecret:   "client-secret",
		RedirectURI:    "http://localhost:3000/provider-connectors/hubspot/callback",
		BaseURL:        baseURL,
	})
	require.NoError(t, err)
	return client
}

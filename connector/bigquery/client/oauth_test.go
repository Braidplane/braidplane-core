package client

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type metadataTransport func(*http.Request) (*http.Response, error)

func (f metadataTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDelegatedReadCredentialMatchesAdmittedAuthentication(t *testing.T) {
	access := []byte(`{"access_token":"fixture"}`)
	serviceAccount := []byte(`{"service_account_json":"{\"client_email\":\"fixture@example.test\",\"private_key\":\"fixture\"}"}`)
	require.NoError(t, ValidateDelegatedReadCredential(access, true))
	require.NoError(t, ValidateDelegatedReadCredential(serviceAccount, false))
	require.ErrorIs(t, ValidateDelegatedReadCredential(access, false), xerror.InvalidCredentials())
	require.ErrorIs(t, ValidateDelegatedReadCredential(serviceAccount, true), xerror.InvalidCredentials())
}

func TestGuardedClientRejectsCustomProviderEndpoints(t *testing.T) {
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	creds := Credentials{AccessToken: "fixture-access"}
	for _, config := range []Config{
		{BaseURL: "https://elsewhere.example.test"},
		{TokenURL: "https://elsewhere.example.test/token"},
		{AllowPrivateHosts: true},
	} {
		_, err := New(ctx, config, creds)
		require.ErrorIs(t, err, xerror.Forbidden(xerror.DataSource))
	}
	_, err := New(ctx, Config{}, Credentials{
		ServiceAccountJSON: `{"client_email":"fixture@example.test","private_key":"fixture","token_uri":"https://elsewhere.example.test/token"}`,
	})
	require.ErrorIs(t, err, xerror.Forbidden(xerror.DataSource))
}

func TestGuardedServiceAccountChecksTokenAndAPIDispatch(t *testing.T) {
	for _, tc := range []struct {
		name       string
		tokenCalls int32
	}{
		{name: "before_token"},
		{name: "after_token", tokenCalls: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tokens, requests atomic.Int32
			serveToken := tokenHandler(t, "guarded-fixture-token")
			server := newTestServer(t, func(w http.ResponseWriter, request *http.Request) {
				if request.URL.Path == "/token" {
					tokens.Add(1)
					serveToken(w, request)
					return
				}
				requests.Add(1)
				_, _ = io.WriteString(w, `{}`)
			})
			client := newTestClient(t, server.URL, server.URL+"/token")
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			revoked := xerror.New(xerror.KindForbidden, "SYNTHETIC_GUARD_DENIED", "Synthetic authority revoked")
			ctx := providercall.WithCheck(transportsecurity.WithPlaintext(t.Context()), func(context.Context) error {
				if tokens.Load() >= tc.tokenCalls {
					return revoked
				}
				return nil
			})
			err := client.TestConnection(ctx, TestConnectionRequest{ProjectID: "fixture"})
			var denied providercall.DispatchDeniedError
			require.ErrorAs(t, err, &denied)
			require.ErrorIs(t, err, revoked)
			require.Equal(t, tc.tokenCalls, tokens.Load())
			require.Zero(t, requests.Load())
		})
	}
}

func TestOAuthMetadataUsesOnlyExactReadWithResolvedToken(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusOK, http.StatusUnauthorized, http.StatusForbidden} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			calls := 0
			transport := &http.Client{Transport: metadataTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				require.Equal(t, http.MethodGet, r.Method)
				require.Equal(t, "https://bigquery.googleapis.com/bigquery/v2/projects/fixture/datasets/crm/tables/contacts", r.URL.String())
				require.Equal(t, "Bearer fixture-access", r.Header.Get("Authorization"))
				body := `{"tableReference":{"projectId":"fixture","datasetId":"crm","tableId":"contacts"},"type":"TABLE","schema":{"fields":[{"name":"id","type":"STRING"}]}}`
				return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}
			got, err := ReadTableMetadata(transportsecurity.WithPlaintext(t.Context()), transport, Credentials{AccessToken: "fixture-access"}, GetTableRequest{ProjectID: "fixture", DatasetID: "crm", TableID: "contacts"})
			if status == http.StatusOK {
				require.NoError(t, err)
				require.Equal(t, "contacts", got.TableID)
			} else {
				require.Error(t, err)
				require.Nil(t, got)
			}
			require.Equal(t, 1, calls, "OAuth metadata must not exchange or refresh tokens")
		})
	}
}

func TestOAuthConnectionUsesResolvedToken(t *testing.T) {
	t.Parallel()
	server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/bigquery/v2/projects/fixture/datasets/crm", r.URL.Path)
		assert.Equal(t, "Bearer fixture-access", r.Header.Get("Authorization"))
		_, _ = io.WriteString(w, `{"datasets":[]}`)
	})
	c, err := New(transportsecurity.WithPlaintext(t.Context()), Config{BaseURL: server.URL, TokenURL: server.URL + "/token", AllowPrivateHosts: true}, Credentials{AccessToken: "fixture-access"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	require.NoError(t, c.TestConnection(transportsecurity.WithPlaintext(t.Context()), TestConnectionRequest{ProjectID: "fixture", DatasetID: "crm"}))
}

func TestOAuthRejectsAmbiguousOrEmptyCredentials(t *testing.T) {
	t.Parallel()
	for _, creds := range []Credentials{{}, {AccessToken: " "}, {AccessToken: "fixture", ServiceAccountJSON: "{}"}} {
		_, err := New(transportsecurity.WithPlaintext(t.Context()), Config{}, creds)
		require.ErrorIs(t, err, xerror.InvalidCredentials())
	}
}

func TestResolvedTokenRequestsNeverFollowRedirectsOrRetry(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			calls := 0
			server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				assert.NotEqual(t, "/destination", r.URL.Path)
				assert.NotEqual(t, "/token", r.URL.Path)
				assert.Equal(t, "Bearer fixture-access", r.Header.Get("Authorization"))
				w.Header().Set("Location", "/destination")
				w.Header().Set("Retry-After", "0")
				w.WriteHeader(status)
			})
			c, err := New(transportsecurity.WithPlaintext(t.Context()), Config{BaseURL: server.URL, TokenURL: server.URL + "/token", AllowPrivateHosts: true}, Credentials{AccessToken: "fixture-access"})
			require.NoError(t, err)
			t.Cleanup(func() { _ = c.Close() })
			require.ErrorIs(t, c.TestConnection(transportsecurity.WithPlaintext(t.Context()), TestConnectionRequest{ProjectID: "fixture"}), xerror.Unavailable(xerror.DataSource))
			_, err = c.InsertRows(transportsecurity.WithPlaintext(t.Context()), InsertRowsRequest{ProjectID: "fixture", DatasetID: "crm", TableID: "contacts", Rows: []map[string]any{{"id": "1"}}})
			require.ErrorIs(t, err, xerror.Unavailable(xerror.DataSource))
			require.Equal(t, 2, calls, "each read/write operation must dispatch once")
		})
	}
}

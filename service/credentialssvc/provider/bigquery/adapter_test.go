package bigquery

import (
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/googleoauth"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

func TestAuthorizationRequestsOnlyTheSelectedModeAndOfflineAccess(t *testing.T) {
	adapter, err := New(Config{ClientID: "id", ClientSecret: "secret", RedirectURI: "https://app.test/callback"})
	require.NoError(t, err)
	for _, tc := range []struct {
		write bool
		scope string
	}{
		{false, "https://www.googleapis.com/auth/bigquery.readonly"},
		{true, "https://www.googleapis.com/auth/bigquery"},
	} {
		plan := adapter.OAuthScopePlanForInstall(credentialssvc.OAuthScopePlanParams{IncludeWriteScopes: tc.write})
		require.Empty(t, plan.Optional)
		raw, err := adapter.AuthorizationURL(t.Context(), credentialssvc.AuthorizationURLParams{
			State: "state", Scopes: plan.Required, OptionalScopes: plan.Optional,
		})
		require.NoError(t, err)
		authURL, err := url.Parse(raw)
		require.NoError(t, err)
		query := authURL.Query()
		require.Equal(t, "offline", query.Get("access_type"))
		require.Equal(t, "consent", query.Get("prompt"))
		require.False(t, query.Has("include_granted_scopes"))
		require.ElementsMatch(t, []string{"openid", "email", tc.scope}, strings.Fields(query.Get("scope")))
	}
}

func TestInvalidBigQueryConsentNeverReachesGoogle(t *testing.T) {
	adapter := &Adapter{}
	for _, scopes := range [][]string{
		nil,
		{"openid", "email"},
		{"email", bq.ReadOnlyScope},
		{"openid", bq.FullScope},
		{"openid", "email", bq.ReadOnlyScope, bq.FullScope},
		{"openid", "email", bq.FullScope, "https://www.googleapis.com/auth/cloud-platform"},
	} {
		_, err := adapter.AuthorizationURL(t.Context(), credentialssvc.AuthorizationURLParams{Scopes: scopes})
		require.ErrorIs(t, err, credentialssvc.ErrInvalidInput)
		_, err = adapter.ExchangeCode(t.Context(), credentialssvc.ExchangeCodeParams{RequestedScopes: scopes})
		require.ErrorIs(t, err, credentialssvc.ErrInvalidInput)
		_, err = adapter.Refresh(t.Context(), credentialssvc.RefreshParams{Scopes: scopes})
		require.ErrorIs(t, err, googleoauth.ErrScopeMismatch)
	}
	_, err := adapter.AuthorizationURL(t.Context(), credentialssvc.AuthorizationURLParams{
		Scopes: []string{"openid", "email", bq.ReadOnlyScope}, OptionalScopes: []string{bq.FullScope},
	})
	require.ErrorIs(t, err, credentialssvc.ErrInvalidInput)
}

func TestBigQueryTokenMustMatchConsentOrStoredGrant(t *testing.T) {
	for _, scope := range []string{bq.ReadOnlyScope, bq.FullScope} {
		want := []string{scope, "openid", "email"}
		set := googleoauth.TokenSet{AccessToken: "fixture", Subject: "subject", Scopes: []string{"openid", "https://www.googleapis.com/auth/userinfo.email", scope}}
		got, err := tokenSet(set, nil, want)
		require.NoError(t, err)
		require.Equal(t, set.Scopes, got.Scopes)
		require.Equal(t, set.Subject, got.Account.ID)
		for _, bad := range [][]string{
			{"openid", "email", bq.FullScope, bq.ReadOnlyScope},
			{"openid", "email", scope, "https://www.googleapis.com/auth/drive.file"},
			{"openid", "email"},
		} {
			set.Scopes = bad
			got, err = tokenSet(set, nil, want)
			require.ErrorIs(t, err, googleoauth.ErrScopeMismatch)
			require.Empty(t, got.AccessToken)
		}
	}
	_, err := tokenSet(googleoauth.TokenSet{}, googleoauth.ErrInvalidGrant, nil)
	require.ErrorIs(t, err, credentialssvc.ErrProviderInvalidGrant)
}

// Package bigquery implements the provider-owned Google OAuth2 boundary for BigQuery.
package bigquery

import (
	"context"
	"strings"

	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/googleoauth"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

type (
	Config  = googleoauth.Config
	Adapter struct{ client *googleoauth.Client }
)

func New(config Config) (*Adapter, error) {
	client, err := googleoauth.New(config)
	if err != nil {
		return nil, err
	}
	return &Adapter{client: client}, nil
}

func (*Adapter) OAuthScopePlanForInstall(params credentialssvc.OAuthScopePlanParams) credentialssvc.OAuthScopePlan {
	if params.AccessMode != "" {
		return credentialssvc.OAuthScopePlan{}
	}
	scope := bq.ReadOnlyScope
	if params.IncludeWriteScopes {
		scope = bq.FullScope
	}
	return credentialssvc.OAuthScopePlan{Required: []string{scope, "openid", "email"}}
}

func (a *Adapter) AuthorizationURL(ctx context.Context, params credentialssvc.AuthorizationURLParams) (string, error) {
	if len(params.OptionalScopes) != 0 || bq.GrantScope(params.Scopes) == "" {
		return "", credentialssvc.ErrInvalidInput.Detail("BigQuery requires a single access mode and Google identity scopes")
	}
	return a.client.AuthorizationURL(ctx, googleoauth.AuthorizationURLParams{State: params.State, Scopes: params.Scopes})
}

func (a *Adapter) ExchangeCode(ctx context.Context, params credentialssvc.ExchangeCodeParams) (credentialssvc.OAuthTokenSet, error) {
	if bq.GrantScope(params.RequestedScopes) == "" {
		return credentialssvc.OAuthTokenSet{}, credentialssvc.ErrInvalidInput.Detail("BigQuery install has no supported consent plan")
	}
	set, err := a.client.ExchangeCode(ctx, params.Code, params.RequestedScopes)
	return tokenSet(set, err, params.RequestedScopes)
}

func (a *Adapter) Refresh(ctx context.Context, params credentialssvc.RefreshParams) (credentialssvc.OAuthTokenSet, error) {
	if bq.GrantScope(params.Scopes) == "" {
		return credentialssvc.OAuthTokenSet{}, credentialssvc.ErrGoogleGrantReconnectRequired.With(googleoauth.ErrScopeMismatch)
	}
	set, err := a.client.Refresh(ctx, params.RefreshToken, params.Scopes, params.Scopes)
	return tokenSet(set, err, params.Scopes)
}

// SupportsGuardedRefresh reports whether the fixed Google OAuth transport is configured.
func (a *Adapter) SupportsGuardedRefresh() bool { return a != nil && a.client != nil }

func (a *Adapter) Revoke(ctx context.Context, params credentialssvc.RevokeProviderGrantParams) error {
	token := params.RefreshToken
	if strings.TrimSpace(token) == "" {
		token = params.AccessToken
	}
	err := a.client.Revoke(ctx, token)
	if xerror.Is(err, googleoauth.ErrInvalidGrant) {
		return credentialssvc.ErrProviderInvalidGrant
	}
	return err
}

func tokenSet(set googleoauth.TokenSet, err error, expected []string) (credentialssvc.OAuthTokenSet, error) {
	if xerror.Is(err, googleoauth.ErrInvalidGrant) {
		return credentialssvc.OAuthTokenSet{}, credentialssvc.ErrProviderInvalidGrant
	}
	if err != nil {
		return credentialssvc.OAuthTokenSet{}, err
	}
	// Google may return additional permissions even when all required scopes are present.
	if !googleoauth.SameScopes(expected, set.Scopes) {
		return credentialssvc.OAuthTokenSet{}, credentialssvc.ErrGoogleGrantReconnectRequired.With(googleoauth.ErrScopeMismatch)
	}
	return credentialssvc.OAuthTokenSet{AccessToken: set.AccessToken, RefreshToken: set.RefreshToken, ExpiresAt: set.ExpiresAt, Scopes: append([]string(nil), set.Scopes...), Account: credentialssvc.ProviderAccount{ID: set.Subject, Email: set.Email, Name: set.Name}}, nil
}

var (
	_ credentialssvc.ProviderAdapter                 = (*Adapter)(nil)
	_ credentialssvc.ContextualScopePlanningProvider = (*Adapter)(nil)
)

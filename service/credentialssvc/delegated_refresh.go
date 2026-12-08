package credentialssvc

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	gitlaboauth "github.com/Braidplane/braidplane-core/pkg/gitlab/oauth"
	"github.com/Braidplane/braidplane-core/pkg/googleoauth"
	"github.com/Braidplane/braidplane-core/pkg/httpoauth"
	hubspotoauth "github.com/Braidplane/braidplane-core/pkg/hubspot/oauth"
	"github.com/Braidplane/braidplane-core/pkg/stripeoauth"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

// DelegatedHubSpotGrantRefreshAvailable reports whether the configured adapter renews on the official issuer.
func (s *service) DelegatedHubSpotGrantRefreshAvailable() bool {
	return s.providerSupportsGuardedRefresh(model.DataSourceTypeHubSpot.String())
}

// DelegatedGoogleGrantRefreshAvailable reports whether the selected Google adapter can renew under a live dispatch check.
func (s *service) DelegatedGoogleGrantRefreshAvailable(kind model.DataSourceType) bool {
	return (kind == model.DataSourceTypeBigQuery || kind == model.DataSourceTypeGoogleWorkspace) && s.providerSupportsGuardedRefresh(kind.String())
}

// DelegatedStripeGrantRefreshAvailable reports whether the mode-specific App can renew under a live dispatch check.
func (s *service) DelegatedStripeGrantRefreshAvailable(provider string) bool {
	mode := stripeOAuthMode(provider)
	adapter, ok := s.providers[provider].(interface{ SupportsGuardedStripeRefresh(string) bool })
	return mode != "" && ok && adapter.SupportsGuardedStripeRefresh(mode)
}

func (s *service) providerSupportsGuardedRefresh(provider string) bool {
	adapter, ok := s.providers[provider].(interface{ SupportsGuardedRefresh() bool })
	return ok && adapter.SupportsGuardedRefresh()
}

type (
	verifiedGoogleRefreshKey struct{}
	verifiedHTTPRefreshKey   struct{}
	verifiedStripeRefreshKey struct{}
)

func (s *service) refreshDelegatedGrant(ctx context.Context, grant CredentialGrant, params RefreshGrantParams) (CredentialMetadata, error) {
	owner := grant.Owner
	if owner != params.Owner {
		return CredentialMetadata{}, authorization.ErrQueuedDelegationDenied
	}
	input := authorization.Input{Action: model.Update, OrgSlug: &owner.OrgSlug}
	var expectedRevision int64
	switch owner.Kind {
	case CredentialOwnerKindDataSource:
		if params.ExpectedSourceRevision == nil {
			return CredentialMetadata{}, authorization.ErrQueuedDelegationDenied
		}
		expectedRevision = *params.ExpectedSourceRevision
		input.Operation, input.Resource = "refreshDataSourceProviderGrant", model.ResourceDataSources
		input.Target = model.AuthorizationTarget{Kind: "datasources", Slug: owner.DataSourceSlug}
	case CredentialOwnerKindOrganizationGitLab:
		input.Operation, input.Resource = "refreshOrganizationGitLabConnection", model.ResourceOrganizations
	default:
		return CredentialMetadata{}, authorization.ErrQueuedDelegationDenied
	}
	input = authorization.QueuedActorInput(input, authorization.DelegatedActor(ctx))
	if grant.Status == CredentialStatusRevoked {
		return CredentialMetadata{}, ErrProviderGrantRevoked
	}
	if grant.Status != CredentialStatusActive {
		return CredentialMetadata{}, ErrCredentialNotFound
	}
	tokens, err := s.decryptTokenSet(grant)
	if err != nil {
		return CredentialMetadata{}, err
	}
	stripeMode := stripeOAuthMode(grant.Provider)
	switch grant.Provider {
	case model.DataSourceTypeGitlab.String():
		if tokens.GitLabBaseURL == "" || grant.Account.ID == "" || tokens.Account.ID != grant.Account.ID {
			if owner.Kind == CredentialOwnerKindDataSource {
				return CredentialMetadata{}, ErrInvalidInput.WithPublicDetail("Reconnect this data source in Core to confirm the GitLab instance and account.")
			}
			return CredentialMetadata{}, ErrGitLabRepositoryGrantUnverified
		}
		ctx = gitlaboauth.WithExpectedBaseURL(ctx, tokens.GitLabBaseURL)
		ctx = gitlaboauth.WithExpectedRefreshAccount(ctx, grant.Account.ID)
		ctx = gitlaboauth.WithVerifiedRefresh(ctx)
	case model.DataSourceTypeHubSpot.String():
		if owner.Kind != CredentialOwnerKindDataSource || !s.DelegatedHubSpotGrantRefreshAvailable() {
			return CredentialMetadata{}, authorization.ErrQueuedDelegationDenied
		}
		if tokens.HubSpotBaseURL != hubspotoauth.OfficialAPIBaseURL || !hubspotoauth.ValidAccountID(grant.Account.ID) ||
			tokens.Account.ID != grant.Account.ID || !sameHubSpotGrantScopes(grant.Scopes, tokens.Scopes) {
			return CredentialMetadata{}, ErrHubSpotGrantReconnectRequired
		}
		ctx = hubspotoauth.WithVerifiedRefresh(ctx)
	case model.DataSourceTypeBigQuery.String(), model.DataSourceTypeGoogleWorkspace.String():
		if owner.Kind != CredentialOwnerKindDataSource || !s.providerSupportsGuardedRefresh(grant.Provider) {
			return CredentialMetadata{}, authorization.ErrQueuedDelegationDenied
		}
		if grant.Account.ID == "" || tokens.Account.ID != grant.Account.ID || !googleoauth.SameScopes(grant.Scopes, tokens.Scopes) {
			return CredentialMetadata{}, ErrGoogleGrantReconnectRequired
		}
		ctx = context.WithValue(ctx, verifiedGoogleRefreshKey{}, struct{}{})
	case model.DataSourceTypeHTTP.String():
		if owner.Kind != CredentialOwnerKindDataSource {
			return CredentialMetadata{}, authorization.ErrQueuedDelegationDenied
		}
		if tokens.HTTPApp == nil || !httpoauth.SameScopes(grant.Scopes, tokens.Scopes) {
			return CredentialMetadata{}, ErrHTTPGrantReconnectRequired
		}
		if _, err := s.newHTTPOAuthProvider(*tokens.HTTPApp); err != nil {
			return CredentialMetadata{}, ErrHTTPGrantReconnectRequired
		}
		ctx = context.WithValue(ctx, verifiedHTTPRefreshKey{}, struct{}{})
	case "stripe_test", "stripe_live":
		if owner.Kind != CredentialOwnerKindDataSource || !s.DelegatedStripeGrantRefreshAvailable(grant.Provider) {
			return CredentialMetadata{}, authorization.ErrQueuedDelegationDenied
		}
		if !stripeoauth.ValidAccountID(grant.Account.ID) || tokens.Account.ID != grant.Account.ID ||
			!slices.Equal(grant.Scopes, []string{stripeoauth.Scope}) || !slices.Equal(tokens.Scopes, grant.Scopes) {
			return CredentialMetadata{}, ErrStripeGrantReconnectRequired
		}
		ctx = context.WithValue(ctx, verifiedStripeRefreshKey{}, struct{}{})
	default:
		return CredentialMetadata{}, authorization.ErrQueuedDelegationDenied
	}

	var admitted mcpauth.QueuedAuthorization
	expected := grant
	sources := repods.New()
	check := func(ctx context.Context) error {
		return s.txm.RunRead(postgres.WithoutTransaction(ctx), func(ctx context.Context, db postgres.DBTX) error {
			binding, err := authorization.DelegatedProviderBinding(ctx, db, input)
			if err != nil {
				return err
			}
			if owner.Kind == CredentialOwnerKindDataSource {
				source, err := sources.FindBySlug(ctx, db, owner.OrgSlug, owner.DataSourceSlug)
				if err != nil {
					return err
				}
				if source.ConnectionTestRevision != expectedRevision {
					return authorization.ErrQueuedAuthorityLost
				}
				if stripeMode != "" {
					var config struct {
						Mode string `json:"mode"`
					}
					if source.Type != model.DataSourceTypeStripe || json.Unmarshal(source.Config, &config) != nil || config.Mode != stripeMode {
						return authorization.ErrQueuedAuthorityLost
					}
				} else if source.Type.String() != grant.Provider {
					return authorization.ErrQueuedAuthorityLost
				}
				if grant.Provider == model.DataSourceTypeHTTP.String() {
					var config struct {
						BaseURL           string `json:"base_url"`
						AllowPrivateHosts bool   `json:"allow_private_hosts"`
					}
					if json.Unmarshal(source.Config, &config) != nil || config.BaseURL != tokens.HTTPApp.Destination || config.AllowPrivateHosts != tokens.HTTPApp.AllowPrivateHosts {
						return ErrHTTPGrantReconnectRequired
					}
				}
			}
			record, err := s.repo.FindOAuthGrant(ctx, db, toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: owner}))
			if err != nil {
				return err
			}
			current := fromRepoCredentialGrant(record)
			if current.Owner != owner || current.Provider != expected.Provider || current.Status != CredentialStatusActive ||
				current.RevokedAt != nil || current.Slug != expected.Slug || !current.CreatedAt.Equal(expected.CreatedAt) ||
				!current.UpdatedAt.Equal(expected.UpdatedAt) || !current.GrantUpdatedAt.Equal(expected.GrantUpdatedAt) ||
				current.Account != expected.Account || (admitted.OrganizationID != "" && binding != admitted) {
				return authorization.ErrQueuedAuthorityLost
			}
			admitted = binding
			return nil
		})
	}
	ctx = providercall.WithCheck(postgres.WithoutTransaction(ctx), check)
	if err := check(ctx); err != nil {
		return CredentialMetadata{}, err
	}
	refreshed, err := s.refreshGrant(ctx, grant, s.now(), params.Actor)
	if err != nil {
		return CredentialMetadata{}, err
	}
	expected = refreshed
	expectedRevision++
	if err := check(ctx); err != nil {
		return CredentialMetadata{}, err
	}
	return metadataFromGrant(refreshed), nil
}

func sameHubSpotGrantScopes(expected, received []string) bool {
	want := slices.Compact(slices.Sorted(slices.Values(expected)))
	got := slices.Compact(slices.Sorted(slices.Values(received)))
	return len(want) != 0 && slices.Equal(want, got)
}

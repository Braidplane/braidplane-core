package credentialssvc

import (
	"context"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/stretchr/testify/require"
)

type discoveryListAdapter struct {
	fakeProviderAdapter
	list func(string) ([]ProviderRepository, error)
}

func (p *discoveryListAdapter) ListRepositories(_ context.Context, token string) ([]ProviderRepository, error) {
	return p.list(token)
}

func (*discoveryListAdapter) ResolveRepository(context.Context, string, string) (ProviderRepository, error) {
	panic("unexpected repository selection")
}

func TestGitLabDiscoveryDiscardsResultsWhenAuthorityChanges(t *testing.T) {
	for _, tc := range []struct {
		name  string
		want  error
		calls int
	}{
		{"revoked during listing", ErrRuntimeCredentialChanged, 1},
		{"caller denied", authorization.ErrQueuedAuthorityLost, 0},
		{"expired delegated token", ErrGitLabRepositoryGrantExpired, 0},
		{"pending grant", ErrCredentialNotFound, 0},
		{"removed grant", ErrCredentialNotFound, 0},
		{"corrupt token set", nil, 0},
		{"provider outage", ErrProviderUnavailable, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := newCredentialRepo()
			calls := 0
			adapter := &discoveryListAdapter{list: func(token string) ([]ProviderRepository, error) {
				calls++
				require.Equal(t, "synthetic", token)
				if tc.name == "provider outage" {
					return nil, ErrProviderUnavailable
				}
				repo.grant.Status = "revoked"
				return []ProviderRepository{{ID: "42"}}, nil
			}}
			svc := newTestService(t, repo, ProviderRegistry{"gitlab": adapter}).(*service)
			owner := CredentialOwner{Kind: CredentialOwnerKindOrganizationGitLab, OrgSlug: "acme"}
			grant, err := svc.grantFromTokenSet(owner, "gitlab", OAuthTokenSet{AccessToken: "synthetic", Account: ProviderAccount{ID: "7"}, Scopes: []string{"api"}, GitLabBaseURL: "https://gitlab.example", ExpiresAt: svc.now().Add(time.Hour)}, svc.now(), "gitlab-grant")
			require.NoError(t, err)
			repo.grant = toRepoCredentialGrant(grant)
			ctx := t.Context()
			switch tc.name {
			case "caller denied":
				ctx = providercall.WithCheck(ctx, func(context.Context) error { return authorization.ErrQueuedAuthorityLost })
			case "expired delegated token":
				ctx = authorization.WithDelegatedPrincipal(ctx, authorization.DelegatedPrincipal{Organization: "acme", User: "alice"}, nil, func(context.Context, postgres.DBTX) error { return nil })
				repo.grant.AccessTokenExpires = svc.now().Add(-time.Minute)
			case "pending grant":
				repo.grant.Status = "pending"
			case "removed grant":
				repo.grant.Slug = ""
			case "corrupt token set":
				repo.grant.EncryptedTokenSet = []byte("{")
			}
			got, err := svc.ListOrganizationGitLabRepositories(ctx, owner.OrgSlug)
			require.Error(t, err)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			}
			require.Nil(t, got)
			require.Equal(t, tc.calls, calls)
		})
	}
}

func TestGitLabSelectionRequiresBoundTargetAndCanonicalID(t *testing.T) {
	svc := newTestService(t, newCredentialRepo(), ProviderRegistry{"gitlab": &discoveryListAdapter{}}).(*service)
	for _, tc := range []struct {
		name, version, id string
		attach            bool
		want              error
	}{
		{"missing version", "", "42", false, authorization.ErrQueuedDelegationDenied},
		{"mixed targets", "v1", "42", true, authorization.ErrQueuedDelegationDenied},
		{"leading zero", "v1", "042", false, ErrInvalidInput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := ResolveProviderRepositoryParams{Provider: "gitlab", Owner: testOwner(), ExpectedVersion: tc.version, RepositoryID: tc.id}
			if tc.attach {
				p.AttachSource = "other"
			}
			got, err := svc.resolveDelegatedGitLabRepository(t.Context(), p)
			require.True(t, xerror.Is(err, tc.want), "got %v", err)
			require.Zero(t, got)
		})
	}
}

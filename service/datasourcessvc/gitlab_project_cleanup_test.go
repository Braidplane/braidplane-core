package datasourcessvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	gitlaboauth "github.com/Braidplane/braidplane-core/pkg/gitlab/oauth"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

func TestManagedGitLabProjectCleanupVerifiesCredentialAndSavedDestination(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		missingScope  bool
		changedSource bool
		changedActor  bool
		refuseRenewal bool
		cloneChanged  bool
		revoke        bool
		wantLookups   int
		allowed       bool
	}{
		{name: "returns renewed guarded Git credential", wantLookups: 1, allowed: true},
		{name: "refuses missing write scope", missingScope: true},
		{name: "refuses changed saved source", changedSource: true},
		{name: "refuses a different provider account after renewal", changedActor: true},
		{name: "refuses unapproved renewal", refuseRenewal: true},
		{name: "refuses a different clone URL", cloneChanged: true, wantLookups: 1},
		{name: "refuses lost authority after lookup", revoke: true, wantLookups: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const repoURL = "https://gitlab.example.test/team/pipelines"
			const instance = "https://gitlab.example.test"
			const credential = "fixture-organization-gitlab"
			cfg := []byte(`{"repository":{"id":"73","name":"pipelines","full_name":"team/pipelines","web_url":"` + repoURL + `"}}`)
			before, after := time.Unix(1, 0), time.Unix(2, 0)
			expiry := time.Now().Add(time.Hour)
			scopes := []string{"api", "write_repository"}
			source := repods.DataSource{
				Slug: "pipelines", Type: model.DataSourceTypeGitlab, Config: cfg, IsActive: true, OrganizationGitLabConnection: true,
				Credential: &repods.CredentialMetadata{
					Slug: credential, Kind: "oauth2_grant", Provider: "gitlab", Status: "active",
					Account: repods.ProviderAccount{ID: "17"}, Scopes: scopes, UpdatedAt: before, AccessTokenExpiresAt: &expiry,
				},
			}
			binding := model.GitProviderBinding{
				Provider: "gitlab", ConfigDigest: model.GitConfigurationHash(cfg), CredentialVersion: credentialssvc.RuntimeCredentialVersion(credential, before),
				ProviderRepositoryID: "73", GitLabAccountID: "17",
			}
			current := source
			currentCredential := *source.Credential
			currentCredential.UpdatedAt = after
			current.Credential = &currentCredential
			renewedVersion := credentialssvc.RuntimeCredentialVersion(credential, after)
			var renewed, accepted bool
			var lookups int
			repo := testutil.NewFakeDataSourceRepo()
			repo.FindBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repods.DataSource, error) {
				if renewed {
					return &current, nil
				}
				return &source, nil
			}
			credentials := newFakeCredentialService()
			credentials.resolveRuntimeFn = func(ctx context.Context, params credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
				require.True(t, providercall.HasCheck(ctx))
				require.True(t, gitlaboauth.RequiresVerifiedRefresh(ctx))
				require.Equal(t, instance, params.ExpectedGitLabInstance)
				require.Equal(t, binding.CredentialVersion, params.ExpectedVersion)
				require.Equal(t, source.Slug, params.Owner.DataSourceSlug)
				renewed = true
				if tc.changedSource {
					current.Config = []byte(`{"repository":{"id":"999"}}`)
				}
				if tc.changedActor {
					currentCredential.Account.ID = "18"
				}
				payload := []byte(`{"access_token":"fixture-token","granted_scopes":["api","write_repository"]}`)
				if tc.missingScope {
					currentCredential.Scopes = []string{"api", "read_repository"}
					payload = []byte(`{"access_token":"fixture-token","granted_scopes":["api","read_repository"]}`)
				}
				return credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindOAuth2Grant, Version: renewedVersion, PlaintextJSON: payload}, nil
			}
			credentials.resolveRepositoryWithTokenFn = func(ctx context.Context, params credentialssvc.ResolveProviderRepositoryWithTokenParams) (credentialssvc.ProviderRepository, error) {
				require.True(t, accepted)
				require.NoError(t, providercall.Check(ctx))
				require.Equal(t, "gitlab", params.Provider)
				require.Equal(t, binding.ProviderRepositoryID, params.RepositoryID)
				require.Equal(t, "fixture-token", params.AccessToken)
				lookups++
				clone := repoURL + ".git"
				if tc.cloneChanged {
					clone = instance + "/team/other.git"
				}
				return credentialssvc.ProviderRepository{ID: "73", FullName: "team/pipelines", WebURL: repoURL, CloneURL: clone}, nil
			}
			svc := &service{txm: testutil.FakeTransactionManager{}, repo: repo, credentials: credentials}
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error {
				if tc.revoke && lookups > 0 {
					return authorization.ErrQueuedAuthorityLost
				}
				return nil
			})
			ctx = WithProjectGitCleanupCredential(ctx, binding)
			ctx = WithGitExecutionCredentialCheck(ctx, binding.CredentialVersion, func(_ context.Context, version string) error {
				require.Equal(t, renewedVersion, version)
				if tc.refuseRenewal {
					return authorization.ErrQueuedAuthorityLost
				}
				accepted = true
				return nil
			})
			auth, err := svc.ResolveGitExecutionAuth(ctx, "fixture-org", source.Slug)
			require.Equal(t, tc.wantLookups, lookups)
			if !tc.allowed {
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
				require.Nil(t, auth)
				return
			}
			require.NoError(t, err)
			require.Equal(t, renewedVersion, auth.CredentialReference)
			require.Equal(t, model.DataSourceTypeGitlab, auth.DataSourceType)
			require.Equal(t, binding.ConfigDigest, auth.GitConfigurationHash)
			require.True(t, auth.GitWritable)
			require.Equal(t, source.Slug.String(), auth.GitDataSourceSlug)
			require.Equal(t, source.Credential.Slug.String(), auth.GitCredentialSlug)
			require.Equal(t, after.UTC().Format(time.RFC3339Nano), auth.GitCredentialRevision)
			require.Equal(t, &GitProviderAPIAccess{RepositoryPath: "73", APIBaseURL: instance + "/api/v4", OAuth: true, ExpiresAt: expiry}, auth.ProviderAPI)
			require.JSONEq(t, `{"auth_type":"https","username":"oauth2","token":"fixture-token"}`, string(auth.CredentialsJSON))
		})
	}
}

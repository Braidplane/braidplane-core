package datasourcessvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
)

func TestManagedGitHubProjectCleanupResolvesOnlyExactWriteToken(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		change    func(*repods.DataSource, *model.GitProviderBinding, *githubappsvc.InstallationToken)
		noGuard   bool
		revoked   bool
		wantMints int
		allowed   bool
	}{
		{name: "returns exact write token", wantMints: 1, allowed: true},
		{name: "requires worker authority", noGuard: true},
		{name: "rejects a different saved repository", change: func(_ *repods.DataSource, binding *model.GitProviderBinding, _ *githubappsvc.InstallationToken) {
			binding.ProviderRepositoryID = "43"
		}},
		{name: "never uses ordinary GitHub credentials for managed source", change: func(_ *repods.DataSource, binding *model.GitProviderBinding, _ *githubappsvc.InstallationToken) {
			binding.GitHubInstallationID = 0
		}},
		{name: "rejects a read-only source", change: func(source *repods.DataSource, _ *model.GitProviderBinding, _ *githubappsvc.InstallationToken) {
			source.ReadOnly = true
		}},
		{name: "rejects broader provider permission", wantMints: 1, change: func(_ *repods.DataSource, _ *model.GitProviderBinding, token *githubappsvc.InstallationToken) {
			token.PullRequestsPermission = "read"
		}},
		{name: "rejects lost authority after mint", wantMints: 1, revoked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const org, name = "fixture-org", "fixture-source"
			config := []byte(`{"repository":{"id":"42","name":"pipelines","full_name":"fixture-org/pipelines","web_url":"https://github.com/fixture-org/pipelines"}}`)
			source := &repods.DataSource{
				Slug: name, Type: model.DataSourceTypeGithub, Config: config, IsActive: true,
				Credential: &repods.CredentialMetadata{
					Slug: "fixture-credential", Kind: "static_secret", Status: "active", UpdatedAt: time.Unix(1, 0).UTC(),
				},
			}
			binding := model.GitProviderBinding{
				Provider: "github", ConfigDigest: model.GitConfigurationHash(config),
				CredentialVersion:    credentialssvc.RuntimeCredentialVersion(source.Credential.Slug, source.Credential.UpdatedAt),
				ProviderRepositoryID: "42", GitHubInstallationID: 9, GitHubAccountID: 2, GitHubRepositoryName: "fixture-org/pipelines",
			}
			token := githubappsvc.InstallationToken{
				Token: "fixture-cleanup-token", InstallationID: 9, AccountID: 2, AppID: 5, RepositoryID: 42,
				RepositoryName: "fixture-org/pipelines", ContentsPermission: "write", ExpiresAt: time.Now().Add(time.Hour),
			}
			if tc.change != nil {
				tc.change(source, &binding, &token)
			}
			mints := 0
			manager := &cleanupGitHubAppManager{mint: func(ctx context.Context, selected slug.Slug, scope githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error) {
				require.Equal(t, slug.Slug(org), selected)
				require.EqualValues(t, 9, scope.InstallationID)
				require.EqualValues(t, 2, scope.AccountID)
				require.EqualValues(t, 42, scope.RepositoryID)
				require.Equal(t, "fixture-org/pipelines", scope.RepositoryName)
				require.NoError(t, scope.Authorize(ctx))
				mints++
				return token, nil
			}}
			repo := testutil.NewFakeDataSourceRepo()
			repo.FindBySlugFn = func(_ context.Context, _ postgres.DBTX, organization, sourceSlug slug.Slug) (*repods.DataSource, error) {
				require.Equal(t, slug.Slug(org), organization)
				require.Equal(t, slug.Slug(name), sourceSlug)
				return source, nil
			}
			svc, err := New(testutil.FakeTransactionManager{}, repo, testutil.NewFakeSchemaMetadataRepo(), nil,
				newFakeCredentialService(), manager, NewNoopGitLabWebhookManager(), testAdmissionService(), nil,
				eventtest.NewProducer(&fakeDataSourceEventRecorder{}), &fakeDataSourceSchemaImportProducer{}, ServiceConfig{},
			)
			require.NoError(t, err)
			ctx := WithProjectGitCleanupCredential(t.Context(), binding)
			if !tc.noGuard {
				ctx = providercall.WithCheck(ctx, func(context.Context) error {
					if tc.revoked && mints != 0 {
						return authorization.ErrQueuedAuthorityLost
					}
					return nil
				})
			}
			auth, err := svc.ResolveGitExecutionAuth(ctx, org, name)
			require.Equal(t, tc.wantMints, mints)
			if !tc.allowed {
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
				require.Nil(t, auth)
				return
			}
			require.NoError(t, err)
			require.Equal(t, config, auth.ConfigJSON)
			require.Equal(t, token.ExpiresAt, *auth.GitHubCleanupExpiresAt)
			require.JSONEq(t, `{"auth_type":"https","username":"x-access-token","token":"fixture-cleanup-token"}`, string(auth.CredentialsJSON))
			runtime, err := GitHubProjectCleanupConfig(auth.ConfigJSON, binding)
			require.NoError(t, err)
			require.JSONEq(t, `{"repo_url":"https://github.com/fixture-org/pipelines.git"}`, string(runtime))
		})
	}
}

type cleanupGitHubAppManager struct {
	fakeGitHubAppManager
	mint func(context.Context, slug.Slug, githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error)
}

func (m *cleanupGitHubAppManager) TokenForProjectCleanup(ctx context.Context, org slug.Slug, scope githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error) {
	return m.mint(ctx, org, scope)
}

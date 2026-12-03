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
)

func TestGitLabProposalCredentialUsesAuthorizedRevisionAndExactDestination(t *testing.T) {
	const org, source, credential = "team", "gitlab-repo", "gitlab-credential"
	const webURL = "https://gitlab.example.test/installed/team/subgroup/project"
	verified := credentialssvc.ProviderRepository{ID: "42", FullName: "team/subgroup/project", WebURL: webURL, CloneURL: webURL + ".git"}
	savedConfig := []byte(`{"repository":{"id":"42","full_name":"team/subgroup/project","web_url":"` + webURL + `"}}`)
	oldRevision := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
	newRevision := oldRevision.Add(time.Minute)
	expired, expires := time.Now().Add(-time.Minute), time.Now().Add(time.Hour)
	oldVersion := credentialssvc.RuntimeCredentialVersion(credential, oldRevision)
	newVersion := credentialssvc.RuntimeCredentialVersion(credential, newRevision)
	authority := model.PipelineProposalAuthorityPayload{
		ID: 7, PublicationMode: model.PipelineProposalModeOrganizationService, AuthoritySource: model.PipelineProposalAuthoritySourceGitLabOAuth,
		ProviderAccountID: "100", ExecutingPrincipalID: "100", ProviderRepositoryID: "42", ProviderHost: "gitlab.example.test", GitRepository: webURL,
		GitDataSourceSlug: source, GitCredentialSlug: credential, GitCredentialRevision: oldRevision.Format(time.RFC3339Nano), GitConfigurationHash: model.GitConfigurationHash(savedConfig),
	}
	for _, tc := range []struct {
		name                           string
		wantCredentialCalls, wantReads int
	}{
		{"authorized-renewal", 1, 1},
		{"revoked-before-renewal", 0, 0},
		{"lost-api-scope-before-renewal", 0, 0},
		{"wrong-credential-issued", 1, 0},
		{"changed-configuration-after-renewal", 1, 0},
		{"scope-reduced-after-renewal", 1, 0},
		{"revoked-after-renewal", 1, 0},
		{"provider-project-moved", 1, 1},
		{"provider-clone-destination-changed", 1, 1},
		{"revoked-during-provider-lookup", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := repods.DataSource{
				OrganizationGitLabConnection: true, Slug: source, Type: model.DataSourceTypeGitlab, IsActive: true, Config: savedConfig,
				Credential: &repods.CredentialMetadata{
					Slug: credential, Kind: "oauth2_grant", Provider: "gitlab", Status: "active",
					UpdatedAt: oldRevision, AccessTokenExpiresAt: &expired, Account: repods.ProviderAccount{ID: "100"}, Scopes: []string{"api", "write_repository"},
				},
			}
			if tc.name == "lost-api-scope-before-renewal" {
				current.Credential.Scopes = []string{"write_repository"}
			}
			repo := testutil.NewFakeDataSourceRepo()
			repo.FindBySlugFn = func(_ context.Context, _ postgres.DBTX, gotOrg, gotSource slug.Slug) (*repods.DataSource, error) {
				require.Equal(t, slug.Slug(org), gotOrg)
				require.Equal(t, slug.Slug(source), gotSource)
				result := current
				copied := *current.Credential
				result.Credential = &copied
				return &result, nil
			}
			credentials := newFakeCredentialService()
			credentialCalls, reads := 0, 0
			credentials.resolveRuntimeFn = func(ctx context.Context, request credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
				credentialCalls++
				require.Equal(t, oldVersion, request.ExpectedVersion)
				require.Equal(t, credentialssvc.CredentialOwner{OrgSlug: org, DataSourceSlug: source}, request.Owner)
				require.NoError(t, providercall.Check(ctx), "the refresh must still use the original revision")
				current.Credential.UpdatedAt, current.Credential.AccessTokenExpiresAt = newRevision, &expires
				version := newVersion
				switch tc.name {
				case "wrong-credential-issued":
					version = credentialssvc.RuntimeCredentialVersion("different-credential", newRevision)
				case "changed-configuration-after-renewal":
					current.Config = []byte(`{"repository":{"id":"41"}}`)
				case "scope-reduced-after-renewal":
					current.Credential.Scopes = []string{"api"}
				}
				return credentialssvc.RuntimeCredential{Kind: credentialssvc.CredentialKindOAuth2Grant, Version: version, PlaintextJSON: []byte(`{"access_token":"synthetic-renewed-access"}`)}, nil
			}
			credentials.resolveRepositoryWithTokenFn = func(ctx context.Context, request credentialssvc.ResolveProviderRepositoryWithTokenParams) (credentialssvc.ProviderRepository, error) {
				require.NoError(t, providercall.Check(ctx), "the provider lookup must use the authorized fresh revision")
				reads++
				require.Equal(t, credentialssvc.ResolveProviderRepositoryWithTokenParams{Provider: "gitlab", RepositoryID: "42", AccessToken: "synthetic-renewed-access"}, request)
				repo := verified
				switch tc.name {
				case "provider-project-moved":
					repo.WebURL = "https://other.example.test/installed/team/subgroup/project"
				case "provider-clone-destination-changed":
					repo.CloneURL = "https://other.example.test/installed/team/subgroup/project.git"
				}
				return repo, nil
			}
			svc, err := New(testutil.FakeTransactionManager{}, repo, testutil.NewFakeSchemaMetadataRepo(), nil, credentials,
				NewNoopGitHubAppManager(), NewNoopGitLabWebhookManager(), testAdmissionService(), nil,
				eventtest.NewProducer(&fakeDataSourceEventRecorder{}), &fakeDataSourceSchemaImportProducer{}, ServiceConfig{})
			require.NoError(t, err)
			ctx, _ := WithGitBranchProposalCredential(t.Context(), authority, func(_ context.Context, version string) error {
				if tc.name == "revoked-before-renewal" || (tc.name == "revoked-after-renewal" && version == newVersion) ||
					(tc.name == "revoked-during-provider-lookup" && reads > 0) {
					return authorization.ErrQueuedAuthorityLost
				}
				require.Equal(t, credentialssvc.RuntimeCredentialVersion(credential, current.Credential.UpdatedAt), version)
				return nil
			})
			auth, err := svc.ResolveGitExecutionAuth(ctx, org, source)
			require.Equal(t, tc.wantCredentialCalls, credentialCalls)
			require.Equal(t, tc.wantReads, reads)
			if tc.name != "authorized-renewal" {
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
				require.Nil(t, auth)
				return
			}
			require.NoError(t, err)
			require.Equal(t, newVersion, auth.CredentialReference)
			require.Equal(t, savedConfig, auth.ConfigJSON)
			require.JSONEq(t, `{"auth_type":"https","username":"oauth2","token":"synthetic-renewed-access"}`, string(auth.CredentialsJSON))
			clear(auth.CredentialsJSON)
			require.Equal(t, &GitProviderAPIAccess{RepositoryPath: "42", APIBaseURL: "https://gitlab.example.test/installed/api/v4", OAuth: true, ExpiresAt: expires}, auth.ProviderAPI)
		})
	}
}

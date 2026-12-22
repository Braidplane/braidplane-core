package credentialssvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
)

type lifecycleAttachmentRepo struct {
	*credentialRepo
	attachments int
}

func (r *lifecycleAttachmentRepo) AttachOrganizationGitLabConnection(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, string) error {
	r.attachments++
	return nil
}

func TestLifecycleGitLabAttachmentRequiresReviewedGrant(t *testing.T) {
	t.Parallel()
	repo := &lifecycleAttachmentRepo{credentialRepo: newCredentialRepo()}
	svc, events := lifecycleService(t, repo, ProviderRegistry{"gitlab": &fakeProviderAdapter{}, "fakecrm": &fakeProviderAdapter{}})
	ctx := t.Context()
	_, err := svc.GetOrganizationGitLabConnection(ctx, "")
	require.ErrorIs(t, err, ErrInvalidInput)
	for provider, want := range map[string]error{"": ErrInvalidInput, "unknown": ErrProviderNotConfigured, "fakecrm": ErrInvalidInput} {
		got, err := svc.CreateOrganizationGitLabConnection(ctx, CreateOrganizationGitLabConnectionParams{OrganizationSlug: "acme", Provider: provider})
		require.ErrorIs(t, err, want)
		require.Empty(t, got)
	}
	require.Empty(t, repo.pendingOAuthCredentials)
	require.Empty(t, *events)
	create := CreateOrganizationGitLabConnectionParams{OrganizationSlug: "acme", Provider: "gitlab"}
	connection, err := svc.CreateOrganizationGitLabConnection(ctx, create)
	require.NoError(t, err)
	require.Len(t, repo.pendingOAuthCredentials, 1)
	repo.pendingOAuthCredentials[0].Status = "active"
	_, err = svc.GetOrganizationGitLabConnection(ctx, "acme")
	require.ErrorIs(t, err, ErrCredentialNotFound)
	failure := xerror.New(xerror.KindUnavailable, "SYNTHETIC_LIFECYCLE_FAILURE", "grant lookup unavailable")
	failing, failedEvents := lifecycleService(t, lifecycleLookupFailure{repo.credentialRepo, failure}, svc.providers)
	got, err := failing.CreateOrganizationGitLabConnection(ctx, create)
	require.ErrorIs(t, err, failure)
	require.Empty(t, got)
	require.Empty(t, *failedEvents)
	require.Len(t, repo.pendingOAuthCredentials, 1)
	require.Len(t, *events, 1)
	require.Equal(t, model.EventActionCreate, (*events)[0].Action)
	require.Equal(t, slug.Slug("acme"), (*events)[0].EntitySlug)
	attach := AttachOrganizationGitLabConnectionParams{OrganizationSlug: "acme", DataSourceSlug: "warehouse", ExpectedCredentialSlug: connection.Credential.Slug, ExpectedCredentialVersion: "stale"}
	require.ErrorIs(t, svc.AttachOrganizationGitLabConnection(ctx, attach), ErrInvalidInput)
	attach.ExpectedRepositoryID = "repository"
	repo.oauthGrantIntentState = repocredentials.OAuthGrantIntentState{CredentialSlug: connection.Credential.Slug, Status: "active"}
	require.ErrorIs(t, svc.AttachOrganizationGitLabConnection(ctx, attach), ErrCredentialNotFound)
	repo.grant = activeRepoGrant(t, time.Time{})
	repo.grant.Slug = connection.Credential.Slug
	repo.grant.OwnerKind = repocredentials.OwnerKindOrganizationGitLab
	repo.grant.DataSourceSlug = ""
	repo.grant.Provider = "gitlab"
	require.ErrorIs(t, svc.AttachOrganizationGitLabConnection(ctx, attach), ErrRuntimeCredentialChanged)
	require.Zero(t, repo.attachments)
	attach.ExpectedCredentialVersion = RuntimeCredentialVersion(repo.grant.Slug, repo.grant.UpdatedAt)
	require.NoError(t, svc.AttachOrganizationGitLabConnection(ctx, attach))
	require.Equal(t, 1, repo.attachments)
}

func TestLifecycleConsentRequiresCompatibleOwnerAndSource(t *testing.T) {
	t.Parallel()
	actor := model.UserEventActor("operator")
	source := testOwner()
	shared := CredentialOwner{Kind: CredentialOwnerKindOrganizationGitLab, OrgSlug: "acme"}
	for name, params := range map[string]StartOAuthInstallParams{
		"environment secret":          {Owner: testEnvironmentSecretOwner(), Provider: "fakecrm"},
		"slack source":                {Owner: source, Provider: "slack"},
		"stripe writes":               {Owner: source, Provider: "stripe_test", IncludeWriteScopes: true},
		"stripe mode mismatch":        {Owner: source, Provider: "stripe_live"},
		"file mode outside workspace": {Owner: source, Provider: "fakecrm", AccessMode: "selected_files"},
		"shared BigQuery":             {Owner: shared, Provider: "bigquery", Actor: actor},
	} {
		t.Run(name, func(t *testing.T) {
			repo := newCredentialRepo()
			repo.oauthGrantIntentState.SourceType = "stripe"
			repo.oauthGrantIntentState.SourceMode = "test"
			svc, events := lifecycleService(t, repo, ProviderRegistry{params.Provider: &fakeProviderAdapter{}})
			got, err := svc.StartOAuthInstall(t.Context(), params)
			require.ErrorIs(t, err, ErrInvalidInput)
			require.Empty(t, got)
			require.Empty(t, repo.installs)
			require.Empty(t, *events)
		})
	}
}

type lifecycleConsentFailure struct {
	*credentialRepo
	failure error
}

func (r lifecycleConsentFailure) LockMemberConsentStart(context.Context, postgres.DBTX, slug.Slug) error {
	return r.failure
}

func (r lifecycleConsentFailure) LockMemberInstallOrganization(context.Context, postgres.DBTX, string, string) error {
	return r.failure
}

func TestLifecycleConsentLockFailureStopsInstallAndCallback(t *testing.T) {
	t.Parallel()
	repo := lifecycleConsentFailure{newCredentialRepo(), xerror.New(xerror.KindUnavailable, "SYNTHETIC_LIFECYCLE_FAILURE", "consent unavailable")}
	repo.oauthGrantIntentErr = repo.failure
	svc, events := lifecycleService(t, repo, nil)
	ctx := t.Context()
	for _, provider := range []string{"google_workspace", "stripe_test"} {
		got, err := svc.StartOAuthInstall(ctx, StartOAuthInstallParams{Owner: testOwner(), Provider: provider, Actor: model.UserEventActor("operator")})
		require.ErrorIs(t, err, repo.failure)
		require.Empty(t, got)
	}
	found, err := svc.FindOAuthInstall(ctx, FindOAuthInstallParams{Provider: "google_workspace", State: "synthetic"})
	require.ErrorIs(t, err, repo.failure)
	require.Empty(t, found.Slug)
	require.Empty(t, repo.installs)
	require.Empty(t, *events)
}

func TestLifecycleIncompleteCallbackCannotConsumeState(t *testing.T) {
	t.Parallel()
	repo := newCredentialRepo()
	provider := &fakeProviderAdapter{}
	svc, events := lifecycleService(t, repo, ProviderRegistry{"fakecrm": provider})
	ctx := t.Context()
	actor := model.UserEventActor("operator")
	install, err := svc.StartOAuthInstall(ctx, StartOAuthInstallParams{Owner: testOwner(), Actor: actor, Provider: "fakecrm"})
	require.NoError(t, err)
	_, err = svc.FindOAuthInstall(ctx, FindOAuthInstallParams{Provider: "fakecrm"})
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = svc.ConsumeOAuthInstall(ctx, ConsumeOAuthInstallParams{Provider: "fakecrm", Actor: actor})
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = svc.CompleteOAuthCallback(ctx, CompleteOAuthCallbackParams{Provider: "fakecrm", Actor: actor})
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = svc.ConsumeOAuthInstall(ctx, ConsumeOAuthInstallParams{Provider: "fakecrm", State: install.State, Actor: model.UserEventActor("other")})
	require.ErrorIs(t, err, ErrOAuthStateInvalid)
	require.Len(t, repo.installs, 1)
	require.Nil(t, repo.installs[0].ConsumedAt)
	require.Zero(t, provider.exchangeCalls)
	require.Len(t, *events, 1)
	require.Equal(t, "authorization_pending", (*events)[0].Metadata["outcome"])
}

func TestLifecycleMissingGrantPreventsReviewedRemovalAndGitLabRelease(t *testing.T) {
	t.Parallel()
	repo := newCredentialRepo()
	svc, events := lifecycleService(t, repo, nil)
	ctx := t.Context()
	etag := "reviewed"
	for _, expected := range []*string{nil, &etag} {
		want := ErrCredentialNotFound
		if expected != nil {
			want = ErrOAuthGrantConflict
		}
		got, err := svc.Revoke(ctx, RevokeParams{Owner: testOwner(), ExpectedETag: expected})
		require.ErrorIs(t, err, want)
		require.Empty(t, got)
	}
	require.Empty(t, *events)
	runtime, err := svc.ResolveRuntimeCredential(ctx, ResolveRuntimeCredentialParams{Owner: testOwner(), ExpectedGitLabInstance: "https://git.example.invalid"})
	require.ErrorIs(t, err, ErrGitLabRepositoryGrantUnverified)
	require.Empty(t, runtime)
	require.Len(t, *events, 1)
	require.Equal(t, "denied", (*events)[0].Metadata["outcome"])
}

func TestLifecycleUnusableGrantDeniesReleaseAndRefresh(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		change           func(*repocredentials.CredentialGrant)
		release, refresh error
	}{
		{"pending", func(g *repocredentials.CredentialGrant) { g.Status = "pending" }, ErrCredentialNotFound, ErrCredentialNotFound},
		{"revoked", func(g *repocredentials.CredentialGrant) { g.Status = "revoked" }, ErrProviderGrantRevoked, ErrProviderGrantRevoked},
		{"malformed", func(g *repocredentials.CredentialGrant) { g.EncryptedTokenSet = []byte("encrypted:{synthetic-value") }, xerror.Unexpected(), xerror.Unexpected()},
		{"different account", func(g *repocredentials.CredentialGrant) {
			g.Provider = "google_workspace"
			g.Account = []byte(`{"ID":"other"}`)
		}, ErrOAuthIntentConflict, ErrGoogleGrantReconnectRequired},
		{"missing BigQuery scopes", func(g *repocredentials.CredentialGrant) { g.Provider = "bigquery" }, ErrGoogleGrantReconnectRequired, ErrGoogleGrantReconnectRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := newCredentialRepo()
			original := activeRepoGrant(t, time.Time{})
			tc.change(&original)
			repo.grant = original
			provider := &fakeProviderAdapter{}
			svc, events := lifecycleService(t, repo, ProviderRegistry{original.Provider: provider})
			runtime, err := svc.ResolveRuntimeCredential(t.Context(), ResolveRuntimeCredentialParams{Owner: testOwner()})
			require.ErrorIs(t, err, tc.release)
			require.Empty(t, runtime)
			refreshed, err := svc.Refresh(t.Context(), RefreshGrantParams{Owner: testOwner()})
			require.ErrorIs(t, err, tc.refresh)
			require.Empty(t, refreshed)
			require.Zero(t, provider.refreshCalls)
			require.Equal(t, original, repo.grant)
			require.Len(t, *events, 1)
			require.Equal(t, "denied", (*events)[0].Metadata["outcome"])
		})
	}
}

type lifecycleRepositoryProvider struct {
	*fakeProviderAdapter
	calls int
}

func (p *lifecycleRepositoryProvider) ListRepositories(context.Context, string) ([]ProviderRepository, error) {
	p.calls++
	return nil, nil
}

func (p *lifecycleRepositoryProvider) ResolveRepository(_ context.Context, token, id string) (ProviderRepository, error) {
	p.calls++
	if token != "synthetic-token" {
		return ProviderRepository{}, ErrProviderInvalidGrant
	}
	return ProviderRepository{ID: id}, nil
}

func TestLifecycleRepositorySelectionRequiresAuthorizedCredential(t *testing.T) {
	t.Parallel()
	provider := &lifecycleRepositoryProvider{fakeProviderAdapter: &fakeProviderAdapter{}}
	svc, events := lifecycleService(t, newCredentialRepo(), ProviderRegistry{"gitlab": provider, "fakecrm": &fakeProviderAdapter{}})
	ctx := t.Context()
	for _, tc := range []struct {
		owner    CredentialOwner
		provider string
		want     error
	}{
		{testEnvironmentSecretOwner(), "gitlab", ErrInvalidInput},
		{testOwner(), "unknown", ErrProviderNotConfigured},
		{testOwner(), "fakecrm", ErrInvalidInput},
		{testOwner(), "gitlab", ErrCredentialNotFound},
	} {
		repos, err := svc.ListProviderRepositories(ctx, ListProviderRepositoriesParams{Owner: tc.owner, Provider: tc.provider})
		require.ErrorIs(t, err, tc.want)
		require.Empty(t, repos)
	}
	params := ResolveProviderRepositoryParams{Owner: testOwner(), Provider: "gitlab", RepositoryID: " "}
	_, err := svc.ResolveProviderRepository(ctx, params)
	require.ErrorIs(t, err, ErrInvalidInput)
	params.RepositoryID = "project"
	_, err = svc.ResolveProviderRepository(ctx, params)
	require.ErrorIs(t, err, ErrCredentialNotFound)
	require.Len(t, *events, 2)
	for _, event := range *events {
		require.Equal(t, "denied", event.Metadata["outcome"])
	}
	direct := ResolveProviderRepositoryWithTokenParams{Provider: "gitlab", RepositoryID: "project"}
	_, err = svc.ResolveProviderRepositoryWithToken(ctx, direct)
	require.ErrorIs(t, err, ErrInvalidInput)
	direct.AccessToken = "synthetic-token"
	for key, want := range map[string]error{" ": ErrProviderNotConfigured, "unknown": ErrProviderNotConfigured, "fakecrm": ErrInvalidInput} {
		direct.Provider = key
		_, err = svc.ResolveProviderRepositoryWithToken(ctx, direct)
		require.ErrorIs(t, err, want)
		require.NotContains(t, err.Error(), direct.AccessToken)
	}
	require.Zero(t, provider.calls)
	direct.Provider = "gitlab"
	got, err := svc.ResolveProviderRepositoryWithToken(ctx, direct)
	require.NoError(t, err)
	require.Equal(t, direct.RepositoryID, got.ID)
	require.Equal(t, 1, provider.calls)
}

func TestLifecycleInvalidRepositoryTokenClearsRuntimeBuffer(t *testing.T) {
	t.Parallel()
	for _, kind := range []CredentialKind{CredentialKindOAuth2Grant, CredentialKindStaticSecret} {
		payload := []byte(`{"access_token":" ","private":"synthetic-value"}`)
		token, err := repositoryAccessToken(RuntimeCredential{Kind: kind, PlaintextJSON: payload})
		if kind == CredentialKindOAuth2Grant {
			require.ErrorIs(t, err, xerror.Unexpected())
		} else {
			require.ErrorIs(t, err, ErrInvalidInput)
		}
		require.Empty(t, token)
		require.NotContains(t, err.Error(), "synthetic-value")
		require.Equal(t, make([]byte, len(payload)), payload)
	}
}

func TestLifecycleRuntimeRejectsChangedVersionOrInstance(t *testing.T) {
	t.Parallel()
	repo := newCredentialRepo()
	svc, events := lifecycleService(t, repo, nil)
	ctx := t.Context()
	_, err := svc.CreateStaticSecret(ctx, CreateStaticSecretParams{Owner: testOwner(), PlaintextJSON: []byte("synthetic-value")})
	require.NoError(t, err)
	runtime, err := svc.ResolveRuntimeCredential(ctx, ResolveRuntimeCredentialParams{Owner: testOwner(), ExpectedVersion: "stale"})
	require.ErrorIs(t, err, ErrRuntimeCredentialChanged)
	require.Empty(t, runtime)
	repo.grant = activeRepoGrant(t, time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	repo.grant.Provider = "gitlab"
	runtime, err = svc.ResolveRuntimeCredential(ctx, ResolveRuntimeCredentialParams{Owner: testOwner(), ExpectedGitLabInstance: "https://other.invalid"})
	require.ErrorIs(t, err, ErrGitLabRepositoryGrantUnverified)
	require.Empty(t, runtime)
	runtime, err = svc.ResolveRuntimeCredential(ctx, ResolveRuntimeCredentialParams{Owner: testOwner(), RequireUnexpired: true})
	require.ErrorIs(t, err, ErrGitLabRepositoryGrantExpired)
	require.Empty(t, runtime)
	require.Len(t, *events, 4)
	for _, event := range (*events)[1:] {
		require.Equal(t, "denied", event.Metadata["outcome"])
	}
}

func TestLifecycleRejectedGrantNeverProducesEncryptedRecord(t *testing.T) {
	t.Parallel()
	svc, events := lifecycleService(t, newCredentialRepo(), nil)
	for _, tc := range []struct {
		owner    CredentialOwner
		provider string
		tokens   OAuthTokenSet
		want     error
	}{
		{testEnvironmentSecretOwner(), "fakecrm", OAuthTokenSet{}, ErrInvalidInput},
		{testOwner(), "stripe_test", OAuthTokenSet{AccessToken: "synthetic-value"}, ErrInvalidInput},
		{testOwner(), "google_workspace", OAuthTokenSet{AccessToken: "synthetic-value"}, ErrGoogleGrantReconnectRequired},
		{testOwner(), "fakecrm", OAuthTokenSet{ExpiresAt: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)}, xerror.Unexpected()},
	} {
		grant, err := svc.grantFromTokenSet(tc.owner, tc.provider, tc.tokens, svc.now(), "")
		require.ErrorIs(t, err, tc.want)
		require.Empty(t, grant)
		require.NotContains(t, err.Error(), "synthetic-value")
	}
	require.Empty(t, *events)
}

func TestLifecycleFailedRefreshWriteDoesNotReleaseReplacement(t *testing.T) {
	t.Parallel()
	repo := lifecycleWriteFailure{newCredentialRepo(), xerror.New(xerror.KindUnavailable, "SYNTHETIC_LIFECYCLE_FAILURE", "refresh write failed")}
	original := activeRepoGrant(t, time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	repo.grant = original
	provider := &fakeProviderAdapter{refresh: OAuthTokenSet{AccessToken: "replacement-value"}}
	svc, events := lifecycleService(t, repo, ProviderRegistry{"fakecrm": provider})
	runtime, err := svc.ResolveRuntimeCredential(t.Context(), ResolveRuntimeCredentialParams{Owner: testOwner()})
	require.ErrorIs(t, err, repo.failure)
	require.Empty(t, runtime)
	require.NotContains(t, err.Error(), "replacement-value")
	require.Equal(t, 1, provider.refreshCalls)
	require.Equal(t, original, repo.grant)
	require.Len(t, *events, 1)
	require.Equal(t, "denied", (*events)[0].Metadata["outcome"])
}

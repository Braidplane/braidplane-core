package credentialssvc

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/Braidplane/braidplane-core/service/eventrecorder"
)

func lifecycleService(t *testing.T, repo repocredentials.Repository, providers ProviderRegistry) (*service, *[]eventrecorder.Record) {
	t.Helper()
	svc := newTestService(t, repo, providers).(*service)
	var events []eventrecorder.Record
	svc.audit = credentialAuditStub(func(_ context.Context, org slug.Slug, _ model.EventActor, event eventrecorder.Event) (*model.Event, error) {
		record, err := event.EventRecord()
		require.NoError(t, err)
		require.Equal(t, slug.Slug("acme"), org)
		events = append(events, record)
		return &model.Event{}, nil
	})
	return svc, &events
}

func TestLifecycleRejectsMissingOrMixedOwners(t *testing.T) {
	t.Parallel()
	for name, owner := range map[string]CredentialOwner{
		"missing organization":          {DataSourceSlug: "warehouse"},
		"missing source":                {OrgSlug: "acme"},
		"source with environment":       {OrgSlug: "acme", DataSourceSlug: "warehouse", EnvironmentSlug: "prod"},
		"missing environment":           {Kind: CredentialOwnerKindEnvironmentSecret, OrgSlug: "acme", EnvironmentSecretKey: "KEY"},
		"blank key":                     {Kind: CredentialOwnerKindEnvironmentSecret, OrgSlug: "acme", EnvironmentSlug: "prod", EnvironmentSecretKey: " "},
		"environment with source":       {Kind: CredentialOwnerKindEnvironmentSecret, OrgSlug: "acme", EnvironmentSlug: "prod", EnvironmentSecretKey: "KEY", DataSourceSlug: "warehouse"},
		"shared connection with source": {Kind: CredentialOwnerKindOrganizationGitLab, OrgSlug: "acme", DataSourceSlug: "warehouse"},
		"unknown kind":                  {OrgSlug: "acme", Kind: CredentialOwnerKind(99)},
	} {
		t.Run(name, func(t *testing.T) {
			repo := newCredentialRepo()
			svc, events := lifecycleService(t, repo, ProviderRegistry{"fakecrm": &fakeProviderAdapter{}})
			ctx := t.Context()
			static, err := svc.CreateStaticSecret(ctx, CreateStaticSecretParams{Owner: owner, PlaintextJSON: []byte("synthetic-value")})
			require.ErrorIs(t, err, ErrInvalidInput)
			require.Empty(t, static)
			pending, err := svc.CreatePendingOAuthCredential(ctx, CreatePendingOAuthCredentialParams{Owner: owner, Provider: "fakecrm"})
			require.ErrorIs(t, err, ErrInvalidInput)
			require.Empty(t, pending)
			install, err := svc.StartOAuthInstall(ctx, StartOAuthInstallParams{Owner: owner, Provider: "fakecrm"})
			require.ErrorIs(t, err, ErrInvalidInput)
			require.Empty(t, install)
			rotation, err := svc.Rotate(ctx, RotateParams{Owner: owner})
			require.ErrorIs(t, err, ErrInvalidInput)
			require.Empty(t, rotation)
			refreshed, err := svc.Refresh(ctx, RefreshGrantParams{Owner: owner})
			require.ErrorIs(t, err, ErrInvalidInput)
			require.Empty(t, refreshed)
			revoked, err := svc.Revoke(ctx, RevokeParams{Owner: owner})
			require.ErrorIs(t, err, ErrInvalidInput)
			require.Empty(t, revoked)
			runtime, err := svc.ResolveRuntimeCredential(ctx, ResolveRuntimeCredentialParams{Owner: owner})
			require.ErrorIs(t, err, ErrInvalidInput)
			require.Empty(t, runtime)
			require.Empty(t, repo.staticSecrets)
			require.Empty(t, repo.pendingOAuthCredentials)
			require.Empty(t, repo.installs)
			require.Empty(t, *events)
		})
	}
}

type lifecycleWriteFailure struct {
	*credentialRepo
	failure error
}

func (r lifecycleWriteFailure) CreateStaticSecret(context.Context, postgres.DBTX, repocredentials.CredentialRecord) (repocredentials.CredentialRecord, error) {
	return repocredentials.CredentialRecord{}, r.failure
}

func (r lifecycleWriteFailure) CreatePendingOAuthCredential(context.Context, postgres.DBTX, repocredentials.CredentialRecord) (repocredentials.CredentialRecord, error) {
	return repocredentials.CredentialRecord{}, r.failure
}

func (r lifecycleWriteFailure) CreateOrganizationGitLabConnection(context.Context, postgres.DBTX, repocredentials.CredentialRecord) (repocredentials.CredentialRecord, error) {
	return repocredentials.CredentialRecord{}, r.failure
}

func (r lifecycleWriteFailure) CreateOAuthInstall(context.Context, postgres.DBTX, repocredentials.CredentialInstall) (repocredentials.CredentialInstall, error) {
	return repocredentials.CredentialInstall{}, r.failure
}

func (r lifecycleWriteFailure) UpsertOAuthGrant(context.Context, postgres.DBTX, repocredentials.CredentialGrant) (repocredentials.CredentialGrant, error) {
	return repocredentials.CredentialGrant{}, r.failure
}

func TestLifecycleFailedWritesRetainActiveCredentials(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	repo := lifecycleWriteFailure{newCredentialRepo(), xerror.New(xerror.KindUnavailable, "SYNTHETIC_LIFECYCLE_FAILURE", "synthetic write failure")}
	original := activeRepoGrant(t, time.Time{})
	repo.grant = original
	repo.markOAuthGrantRevokedErr = repo.failure
	provider := &fakeProviderAdapter{authURL: "https://example.invalid/authorize"}
	svc, events := lifecycleService(t, repo, ProviderRegistry{"fakecrm": provider, "gitlab": provider})
	old := repocredentials.CredentialRecord{Slug: "original", OrgSlug: "acme", EnvironmentSlug: "prod", EnvironmentSecretKey: "API_TOKEN", Status: "active", EncryptedPayload: []byte("sealed")}
	repo.staticSecrets = []repocredentials.CredentialRecord{old}
	params := CreateStaticSecretParams{Owner: testEnvironmentSecretOwner(), PlaintextJSON: []byte("synthetic-value"), Replace: true}
	static, err := svc.CreateStaticSecret(ctx, params)
	require.ErrorIs(t, err, repo.failure)
	require.NotContains(t, err.Error(), "synthetic-value")
	require.Empty(t, static)
	pending, err := svc.CreatePendingOAuthCredential(ctx, CreatePendingOAuthCredentialParams{Owner: testOwner(), Provider: "fakecrm", Replace: true})
	require.ErrorIs(t, err, repo.failure)
	require.Empty(t, pending)
	connection, err := svc.CreateOrganizationGitLabConnection(ctx, CreateOrganizationGitLabConnectionParams{OrganizationSlug: "acme", Provider: "gitlab"})
	require.ErrorIs(t, err, repo.failure)
	require.Empty(t, connection)
	install, err := svc.Rotate(ctx, RotateParams{Owner: testOwner()})
	require.ErrorIs(t, err, repo.failure)
	require.Empty(t, install)
	revoked, err := svc.Revoke(ctx, RevokeParams{Owner: testOwner()})
	require.ErrorIs(t, err, repo.failure)
	require.Empty(t, revoked)
	require.Zero(t, provider.revokeCalls)
	require.Equal(t, original, repo.grant)
	require.Empty(t, repo.installs)
	require.Empty(t, repo.pendingOAuthCredentials)
	require.Equal(t, []repocredentials.CredentialRecord{old}, repo.staticSecrets)
	require.Empty(t, *events)
}

func TestLifecycleEnvironmentReplacementAndScopedRemoval(t *testing.T) {
	t.Parallel()
	repo := newCredentialRepo()
	svc, events := lifecycleService(t, repo, nil)
	ctx := t.Context()
	owner := testEnvironmentSecretOwner()
	params := CreateStaticSecretParams{Owner: owner, PlaintextJSON: []byte("synthetic-value")}
	first, err := svc.CreateStaticSecret(ctx, params)
	require.NoError(t, err)
	params.PlaintextJSON = []byte("replacement-value")
	second, err := svc.CreateStaticSecret(ctx, params)
	require.NoError(t, err)
	require.NotEqual(t, first.Slug, second.Slug)
	require.Len(t, repo.staticSecrets, 2)
	require.Equal(t, "rotated", repo.staticSecrets[0].Status)
	require.Empty(t, repo.staticSecrets[0].EncryptedPayload)
	other := owner
	other.OrgSlug = "other"
	missing, err := svc.Revoke(ctx, RevokeParams{Owner: other})
	require.ErrorIs(t, err, ErrCredentialNotFound)
	require.Empty(t, missing)
	require.Equal(t, "active", repo.staticSecrets[1].Status)
	require.NotEmpty(t, repo.staticSecrets[1].EncryptedPayload)
	revoked, err := svc.Revoke(ctx, RevokeParams{Owner: owner})
	require.NoError(t, err)
	require.Equal(t, second.Slug, revoked.Slug)
	require.Equal(t, CredentialStatusRevoked, revoked.Status)
	require.Empty(t, repo.staticSecrets[1].EncryptedPayload)
	require.Len(t, *events, 3)
	for i, action := range []model.EventAction{model.EventActionCreate, model.EventActionRotate, model.EventActionRevoke} {
		record := (*events)[i]
		require.Equal(t, action, record.Action)
		require.Equal(t, owner.EnvironmentSlug, record.EntitySlug)
		require.NotContains(t, fmt.Sprint(record.Metadata), "-value")
	}
	require.Equal(t, "revoked_locally", (*events)[2].Metadata["outcome"])
}

func TestLifecycleCipherFailureWithholdsStaticAndWebhookValues(t *testing.T) {
	t.Parallel()
	repo := newCredentialRepo()
	svc, events := lifecycleService(t, repo, nil)
	cipher := testutil.NewFakeEncryptor()
	failure := xerror.New(xerror.KindUnavailable, "SYNTHETIC_LIFECYCLE_FAILURE", "synthetic seal failure")
	cipher.EncryptFn = func([]byte) ([]byte, error) { return nil, failure }
	svc.enc = cipher
	webhook := PipelineWebhookSecretParams{OrgSlug: "acme", EnvironmentSlug: "prod", ProjectSlug: "ops", TriggerSlug: "incoming"}
	issued, err := svc.IssuePipelineWebhookSecret(t.Context(), webhook)
	require.ErrorIs(t, err, failure)
	require.Empty(t, issued)
	static, err := svc.CreateStaticSecret(t.Context(), CreateStaticSecretParams{Owner: testOwner(), PlaintextJSON: []byte("synthetic-value")})
	require.ErrorIs(t, err, failure)
	require.Empty(t, static)
	webhook.TriggerSlug = ""
	issued, err = svc.IssuePipelineWebhookSecret(t.Context(), webhook)
	require.ErrorIs(t, err, ErrInvalidInput)
	require.Empty(t, issued)
	require.ErrorIs(t, svc.RevokePipelineWebhookSecrets(t.Context(), webhook), ErrInvalidInput)
	require.Empty(t, repo.webhookCalls)
	require.Empty(t, repo.staticSecrets)
	require.Empty(t, *events)
}

func TestLifecycleRequiresStorageCipherAndClock(t *testing.T) {
	t.Parallel()
	tx := testutil.FakeTransactionManager{}
	repo := newCredentialRepo()
	cipher := testutil.NewFakeEncryptor()
	clock := testutil.FakeClock{}
	check := func(svc FullService, err error) {
		t.Helper()
		require.Nil(t, svc)
		require.ErrorIs(t, err, xerror.Unexpected())
	}
	check(New(nil, repo, cipher, nil, clock, false))
	check(New(tx, nil, cipher, nil, clock, false))
	check(New(tx, repo, nil, nil, clock, false))
	check(New(tx, repo, cipher, nil, nil, false))
}

func TestLifecycleInvalidEnvironmentKeyCannotReplaceSecret(t *testing.T) {
	t.Parallel()
	repo := newCredentialRepo()
	svc, events := lifecycleService(t, repo, nil)
	owner := testEnvironmentSecretOwner()
	owner.EnvironmentSecretKey = "___"
	got, err := svc.CreateStaticSecret(t.Context(), CreateStaticSecretParams{Owner: owner, Replace: true, PlaintextJSON: []byte("synthetic-value")})
	require.ErrorIs(t, err, ErrInvalidInput)
	require.Empty(t, got)
	require.Empty(t, repo.staticSecrets)
	require.Empty(t, *events)
}

type lifecycleLookupFailure struct {
	*credentialRepo
	failure error
}

func (r lifecycleLookupFailure) FindOAuthGrant(context.Context, postgres.DBTX, repocredentials.ResolveRuntimeCredentialParams) (repocredentials.CredentialGrant, error) {
	return repocredentials.CredentialGrant{}, r.failure
}

func TestLifecycleGrantLookupErrorPreventsStaticFallback(t *testing.T) {
	t.Parallel()
	repo := lifecycleLookupFailure{newCredentialRepo(), xerror.New(xerror.KindUnavailable, "SYNTHETIC_LIFECYCLE_FAILURE", "lookup unavailable")}
	svc, events := lifecycleService(t, repo, nil)
	_, err := svc.CreateStaticSecret(t.Context(), CreateStaticSecretParams{Owner: testOwner(), PlaintextJSON: []byte("synthetic-value")})
	require.NoError(t, err)
	runtime, err := svc.ResolveRuntimeCredential(t.Context(), ResolveRuntimeCredentialParams{Owner: testOwner()})
	require.ErrorIs(t, err, repo.failure)
	require.Empty(t, runtime)
	require.Len(t, *events, 2)
	require.Equal(t, "denied", (*events)[1].Metadata["outcome"])
}

func TestLifecycleRevokeRetainsUnusableGrants(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*repocredentials.CredentialGrant)
		want   error
	}{
		{"pending", func(g *repocredentials.CredentialGrant) { g.Status = "pending" }, ErrCredentialNotFound},
		{"malformed", func(g *repocredentials.CredentialGrant) { g.EncryptedTokenSet = []byte("encrypted:{") }, xerror.Unexpected()},
		{"unsupported notification provider", func(g *repocredentials.CredentialGrant) {
			g.OwnerKind = CredentialOwnerKindNotificationConnection.String()
			g.DataSourceSlug = ""
			g.NotificationConnectionSlug = "alerts"
		}, ErrInvalidInput},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := newCredentialRepo()
			original := activeRepoGrant(t, time.Time{})
			tc.change(&original)
			repo.grant = original
			provider := &fakeProviderAdapter{}
			svc, events := lifecycleService(t, repo, ProviderRegistry{"fakecrm": provider})
			got, err := svc.Revoke(t.Context(), RevokeParams{Owner: fromRepoCredentialGrant(original).Owner})
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, got)
			require.Equal(t, original, repo.grant)
			require.Zero(t, provider.revokeCalls)
			require.Empty(t, *events)
		})
	}
}

func TestLifecycleAuditFailureWithholdsAuthorizationURL(t *testing.T) {
	t.Parallel()
	provider := &fakeProviderAdapter{authURL: "https://example.invalid/authorize?state=synthetic-state"}
	svc := newTestService(t, newCredentialRepo(), ProviderRegistry{"fakecrm": provider}).(*service)
	failure := xerror.New(xerror.KindUnavailable, "SYNTHETIC_LIFECYCLE_FAILURE", "audit unavailable")
	svc.audit = credentialAuditStub(func(_ context.Context, _ slug.Slug, _ model.EventActor, event eventrecorder.Event) (*model.Event, error) {
		record, err := event.EventRecord()
		require.NoError(t, err)
		require.Equal(t, model.EventActionCreate, record.Action)
		require.Equal(t, "authorization_pending", record.Metadata["outcome"])
		require.NotContains(t, fmt.Sprint(record.Metadata), "synthetic-state")
		return nil, failure
	})
	got, err := svc.StartOAuthInstall(t.Context(), StartOAuthInstallParams{Owner: testOwner(), Provider: "fakecrm"})
	require.ErrorIs(t, err, failure)
	require.Empty(t, got)
	require.NotContains(t, err.Error(), "synthetic-state")
}

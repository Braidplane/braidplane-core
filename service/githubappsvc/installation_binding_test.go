package githubappsvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	githubprovider "github.com/Braidplane/braidplane-core/pkg/gitprovider/github"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
	"github.com/Braidplane/braidplane-core/service/eventrecorder"
)

type bindingStore struct {
	*fakeRepository
	locked                                                  githubapps.Intent
	lockErr, saveErr, pruneErr, consumeErr, listErr, addErr error
	added                                                   []githubapps.RepositoryBinding
}

func (s *bindingStore) LockIntent(context.Context, postgres.DBTX, string) (githubapps.Intent, error) {
	return s.locked, s.lockErr
}

func (s *bindingStore) UpsertRepository(context.Context, postgres.DBTX, int32, int64, githubapps.RepositoryBinding) error {
	return s.saveErr
}

func (s *bindingStore) RemoveMissingRepositories(context.Context, postgres.DBTX, int32, int64, []int64) error {
	return s.pruneErr
}

func (s *bindingStore) ConsumeIntent(ctx context.Context, tx postgres.DBTX, id int) error {
	if s.consumeErr != nil {
		return s.consumeErr
	}
	return s.fakeRepository.ConsumeIntent(ctx, tx, id)
}

func (s *bindingStore) ListRepositories(context.Context, postgres.DBTX, slug.Slug) ([]githubapps.RepositoryBinding, error) {
	return s.repositories, s.listErr
}

func (s *bindingStore) AddRepository(_ context.Context, _ postgres.DBTX, _ int64, b githubapps.RepositoryBinding) error {
	s.added = append(s.added, b)
	return s.addErr
}

func TestInstallationBindingRechecksLockedIntent(t *testing.T) {
	t.Parallel()
	actor := model.UserEventActor("alice")
	for _, tc := range []struct {
		name   string
		change func(*bindingStore)
		want   error
	}{
		{"missing", func(s *bindingStore) { s.lockErr = githubapps.ErrNotFound }, ErrInvalidInstall},
		{"lock failed", func(s *bindingStore) { s.lockErr = assert.AnError }, assert.AnError},
		{"organization changed", func(s *bindingStore) { s.locked.Organization = "other" }, ErrInvalidInstall},
		{"already consumed", func(s *bindingStore) { s.locked.Consumed = true }, ErrInvalidInstall},
		{"save failed", func(s *bindingStore) { s.saveErr = assert.AnError }, assert.AnError},
		{"prune failed", func(s *bindingStore) { s.pruneErr = assert.AnError }, assert.AnError},
		{"consume failed", func(s *bindingStore) { s.consumeErr = assert.AnError }, assert.AnError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			intent := githubapps.Intent{Organization: "acme", Actor: "alice", ExpiresAt: time.Now().Add(time.Hour)}
			store := &bindingStore{fakeRepository: &fakeRepository{intent: intent}, locked: intent}
			tc.change(store)
			provider := &fakeProvider{verified: githubapps.VerifiedInstallation{InstallationID: 9, AccountID: 8, AccountLogin: "acme", AccountType: "Organization", RepositorySelection: "selected", Repositories: []githubapps.RepositoryBinding{{ID: 42, FullName: "acme/a", OwnerLogin: "acme", Name: "a"}}}}
			events := &fakeEvents{}
			svc, err := New(testutil.FakeTransactionManager{}, store, provider, events, "")
			require.NoError(t, err)
			result, err := svc.Complete(t.Context(), actor, "state", "code", 9)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, result)
			require.Equal(t, 1, provider.calls)
			require.False(t, store.intent.Consumed)
			require.Zero(t, events.required)
			if xerror.Is(tc.want, ErrInvalidInstall) || store.lockErr != nil {
				require.Nil(t, store.installation)
			}
		})
	}
}

func TestInstallationStateLookupFailures(t *testing.T) {
	t.Parallel()
	actor := model.UserEventActor("alice")
	store := &fakeRepository{}
	provider := &fakeProvider{}
	svc, err := New(testutil.FakeTransactionManager{}, store, provider, &fakeEvents{}, "")
	require.NoError(t, err)
	_, err = svc.StartRepositorySetup(t.Context(), "acme", actor, "", false)
	require.ErrorIs(t, err, ErrInvalidInstall)
	_, err = svc.Start(t.Context(), "acme", actor, false)
	require.ErrorIs(t, err, xerror.Unavailable(xerror.Organization))
	for _, tc := range []struct {
		state       string
		cause, want error
	}{
		{"", nil, ErrInvalidInstall},
		{"missing", githubapps.ErrNotFound, ErrInvalidInstall},
		{"offline", assert.AnError, assert.AnError},
	} {
		store.intentErr = tc.cause
		org, err := svc.OrganizationForState(t.Context(), actor, tc.state)
		require.ErrorIs(t, err, tc.want)
		require.Empty(t, org)
		_, err = svc.Complete(t.Context(), actor, tc.state, "code", 9)
		require.ErrorIs(t, err, tc.want)
		err = svc.ConsumeRejectedInstall(t.Context(), "acme", "", actor, tc.state)
		require.ErrorIs(t, err, tc.want)
	}
	require.False(t, store.intent.Consumed)
	require.Zero(t, provider.calls)
}

func TestRepositoryLifecycleAuditsOnlyStoredChanges(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*bindingStore)
		want   error
		audit  bool
	}{
		{"added", func(*bindingStore) {}, nil, true},
		{"duplicate", func(s *bindingStore) { s.addErr = githubapps.ErrNotFound }, nil, false},
		{"lookup failed", func(s *bindingStore) { s.organizationErr = assert.AnError }, assert.AnError, false},
		{"add failed", func(s *bindingStore) { s.addErr = assert.AnError }, assert.AnError, false},
		{"connection gone", func(s *bindingStore) { s.installation = nil }, xerror.Unexpected(), false},
		{"revision unavailable", func(s *bindingStore) { s.listErr = assert.AnError }, xerror.Unexpected(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &bindingStore{fakeRepository: &fakeRepository{organization: "acme", installation: &githubapps.Installation{InstallationID: 9}}}
			tc.change(store)
			events := &fakeEvents{}
			svc, err := New(testutil.FakeTransactionManager{}, store, &fakeProvider{}, events, "")
			require.NoError(t, err)
			err = svc.ApplyLifecycle(t.Context(), githubprovider.InstallationLifecycleEvent{InstallationID: 9, Action: "added", Added: []githubprovider.InstallationRepository{{ID: 42, FullName: "acme/a", Name: "a", OwnerLogin: "acme"}}})
			require.ErrorIs(t, err, tc.want)
			if !tc.audit {
				require.Zero(t, events.required)
				return
			}
			require.Equal(t, []githubapps.RepositoryBinding{{ID: 42, FullName: "acme/a", Name: "a", OwnerLogin: "acme"}}, store.added)
			require.Equal(t, 1, events.required)
			require.Equal(t, slug.Slug("acme"), events.organization)
			require.Equal(t, model.SystemEventActor(), events.actor)
			require.Equal(t, "repositories_changed", events.record.Metadata["change"])
		})
	}
}

func TestRepositoryTokenDenialAudit(t *testing.T) {
	t.Parallel()
	store := &fakeRepository{}
	provider := &fakeProvider{}
	svc, err := New(testutil.FakeTransactionManager{}, store, provider, &fakeEvents{}, "")
	require.NoError(t, err)
	var outcomes []any
	svc.audit = githubAuditRecorder(func(_ context.Context, org slug.Slug, _ model.EventActor, event eventrecorder.Event) (*model.Event, error) {
		require.Equal(t, slug.Slug("acme"), org)
		record, err := event.EventRecord()
		require.NoError(t, err)
		outcomes = append(outcomes, record.Metadata["outcome"])
		return &model.Event{}, nil
	})
	token, err := svc.Token(t.Context(), "acme", []int64{42})
	require.ErrorIs(t, err, ErrInvalidInstall)
	require.Zero(t, token)
	require.Empty(t, outcomes)
	store.installation = &githubapps.Installation{InstallationID: 9}
	token, err = svc.Token(t.Context(), "acme", nil)
	require.ErrorIs(t, err, ErrInvalidInstall)
	require.Zero(t, token)
	require.Equal(t, []any{"denied"}, outcomes)
	require.Zero(t, provider.tokenCalls)
}

func TestRepositoryTokenRechecksGrantBeforeRelease(t *testing.T) {
	t.Parallel()
	store := &fakeRepository{installation: &githubapps.Installation{InstallationID: 9, AccountID: 8}, repositories: []githubapps.RepositoryBinding{{ID: 42, FullName: "acme/a"}}}
	provider := &fakeProvider{}
	svc, err := New(testutil.FakeTransactionManager{}, store, provider, &fakeEvents{}, "")
	require.NoError(t, err)
	scope := ProposalTokenScope{InstallationID: 9, AccountID: 8, RepositoryID: 42, RepositoryName: "acme/a"}
	_, err = svc.TokenForRepositoryRead(t.Context(), "acme", scope)
	require.ErrorIs(t, err, ErrInvalidInstall)
	scope.Authorize = func(context.Context) error { return nil }
	before := providercall.WithCheck(t.Context(), func(context.Context) error { return assert.AnError })
	_, err = svc.TokenForRepositoryRead(before, "acme", scope)
	require.ErrorIs(t, err, assert.AnError)
	require.Zero(t, provider.tokenCalls)
	scope.Authorize = func(context.Context) error {
		if provider.tokenCalls > 0 {
			return assert.AnError
		}
		return nil
	}
	token, err := svc.TokenForRepositoryRead(t.Context(), "acme", scope)
	require.ErrorIs(t, err, assert.AnError)
	require.Zero(t, token)
	require.Equal(t, 1, provider.tokenCalls)
}

func TestInstallationUnavailableLeavesIntentAndAuditUntouched(t *testing.T) {
	t.Parallel()
	actor := model.UserEventActor("alice")
	store := &fakeRepository{}
	events := &fakeEvents{}
	svc, err := New(testutil.FakeTransactionManager{}, store, &GitHubProvider{}, events, "https://github.com/apps/braidplane/installations/new")
	require.NoError(t, err)
	_, err = svc.Start(t.Context(), "acme", model.SystemEventActor(), false)
	require.ErrorIs(t, err, ErrInvalidInstall)
	_, err = svc.StartExistingAuthorization(t.Context(), "acme", actor, "acme", false)
	require.ErrorIs(t, err, xerror.Unavailable(xerror.Organization))
	require.Zero(t, store.intent)

	store.intent = githubapps.Intent{Actor: "alice", Organization: "acme", ExpiresAt: time.Now().Add(time.Hour)}
	conn, err := svc.Complete(t.Context(), actor, "state", "code", 9)
	require.ErrorIs(t, err, ErrInvalidInstall)
	require.Nil(t, conn)
	store.intent.RepositorySetupSlug = "setup"
	request := repositoryBootstrapRequest()
	request.Marker = "setup"
	result, err := svc.CompleteRepositorySetup(t.Context(), "acme", "setup", actor, "state", "code", 9, request)
	require.ErrorIs(t, err, xerror.Unavailable(xerror.Organization))
	require.Nil(t, result)
	store.installationErr = assert.AnError
	result, err = svc.CompleteRepositorySetup(t.Context(), "acme", "setup", actor, "state", "code", 9, request)
	require.ErrorIs(t, err, assert.AnError)
	require.Nil(t, result)
	require.False(t, store.intent.Consumed)
	require.Nil(t, store.installation)
	require.Zero(t, events.required)
}

func TestRepositoryRemovalAuditsOnlySuccessfulMutation(t *testing.T) {
	t.Parallel()
	store := &fakeRepository{installation: &githubapps.Installation{InstallationID: 9}, organization: "acme", removeErr: assert.AnError, updateErr: assert.AnError}
	events := &fakeEvents{}
	svc, err := New(testutil.FakeTransactionManager{}, store, &fakeProvider{}, events, "")
	require.NoError(t, err)
	removal := githubprovider.InstallationLifecycleEvent{InstallationID: 9, Action: "removed", Removed: []int64{42}}
	require.ErrorIs(t, svc.ApplyLifecycle(t.Context(), removal), assert.AnError)
	require.ErrorIs(t, svc.ApplyLifecycle(t.Context(), githubprovider.InstallationLifecycleEvent{InstallationID: 9, Action: "deleted"}), assert.AnError)
	require.Zero(t, events.required)
	store.removeErr = nil
	require.NoError(t, svc.ApplyLifecycle(t.Context(), removal))
	require.Equal(t, 1, events.required)
	require.Equal(t, slug.Slug("acme"), events.organization)
	require.Equal(t, "repositories_changed", events.record.Metadata["change"])
}

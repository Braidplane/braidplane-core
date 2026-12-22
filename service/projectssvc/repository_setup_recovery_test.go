package projectssvc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/repositorysetups"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

type recoveryProjects struct {
	*fakeSetupProjects
	readErr, attachErr error
}

func (p recoveryProjects) GetProject(context.Context, slug.Slug, slug.Slug) (*model.Project, error) {
	if p.readErr != nil {
		return nil, p.readErr
	}
	return p.project, nil
}

func (p recoveryProjects) SetProjectPipelineBackend(context.Context, slug.Slug, slug.Slug, model.SetProjectPipelineBackend) (*model.Project, error) {
	return nil, p.attachErr
}

type recoveryStore struct {
	*fakeSetupRepo
	createErr, updateErr, abandonErr, releaseErr error
	failStatus                                   string
}

func (r recoveryStore) Create(ctx context.Context, tx postgres.DBTX, org, project, id slug.Slug, request json.RawMessage) (bool, error) {
	if r.createErr != nil {
		return false, r.createErr
	}
	return r.fakeSetupRepo.Create(ctx, tx, org, project, id, request)
}

func (r recoveryStore) Update(ctx context.Context, tx postgres.DBTX, org, project slug.Slug, owner string, row *repositorysetups.Row) error {
	if r.updateErr != nil && (r.failStatus == "" || row.Status == r.failStatus) {
		return r.updateErr
	}
	return r.fakeSetupRepo.Update(ctx, tx, org, project, owner, row)
}

func (r recoveryStore) Abandon(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, string) (*repositorysetups.Row, error) {
	return nil, r.abandonErr
}

func (r *recoveryStore) Release(ctx context.Context, tx postgres.DBTX, org, project slug.Slug, owner string) error {
	if r.releaseErr != nil {
		err := r.releaseErr
		r.releaseErr = nil
		return err
	}
	return r.fakeSetupRepo.Release(ctx, tx, org, project, owner)
}

type recoverySources struct {
	*fakeSetupSources
	lookupErr, createErr error
	concurrent           bool
}

func (s recoverySources) FindBySlug(ctx context.Context, org, id slug.Slug) (*datasourcessvc.DataSource, error) {
	if s.lookupErr != nil {
		return nil, s.lookupErr
	}
	return s.fakeSetupSources.FindBySlug(ctx, org, id)
}

func (s recoverySources) Create(ctx context.Context, org slug.Slug, actor model.EventActor, p *datasourcessvc.CreateParams) (*datasourcessvc.DataSource, error) {
	if s.concurrent {
		if _, err := s.fakeSetupSources.Create(ctx, org, actor, p); err != nil {
			return nil, err
		}
	}
	return nil, s.createErr
}

func TestSetupRecoveryReusesProviderEffects(t *testing.T) {
	actor := model.UserEventActor("operator")
	fault := xerror.New(xerror.KindUnavailable, "FIXTURE_UNAVAILABLE", "write interrupted")
	for _, scenario := range []string{"lookup", "create", "collision missing", "collision visible", "save source", "attach"} {
		t.Run(scenario, func(t *testing.T) {
			f := newRepositorySetupFixture(t)
			f.bootstrap.results = []*gitprovider.RepositoryBootstrapResult{bootstrapResult("42", "head")}
			var wantErr error = fault
			wantStatus := model.ProjectRepositorySetupStatusRepositoryCreated
			wantCode := "source_create_failed"
			switch scenario {
			case "lookup":
				f.service.sources = recoverySources{fakeSetupSources: f.sources, lookupErr: fault}
			case "create":
				f.service.sources = recoverySources{fakeSetupSources: f.sources, createErr: fault}
			case "collision missing", "collision visible":
				f.service.sources = recoverySources{fakeSetupSources: f.sources, createErr: datasourcessvc.ErrSlugTaken, concurrent: scenario == "collision visible"}
				wantErr = datasourcessvc.ErrSlugTaken
				if scenario == "collision visible" {
					wantErr = nil
					wantStatus = model.ProjectRepositorySetupStatusAttached
					wantCode = ""
				}
			case "save source":
				f.service.repo = &recoveryStore{fakeSetupRepo: f.repo, updateErr: fault, failStatus: model.ProjectRepositorySetupStatusSourceCreated.String()}
				wantCode = ""
			case "attach":
				f.service.projects = recoveryProjects{fakeSetupProjects: f.projects, attachErr: fault}
				wantStatus = model.ProjectRepositorySetupStatusSourceCreated
				wantCode = "backend_attach_failed"
			}
			_, err := f.service.Create(t.Context(), "acme", "project", setupRequest(), actor)
			require.ErrorIs(t, err, wantErr)
			require.Empty(t, f.repo.leaseOwner)
			saved, err := f.service.GetAttempt(t.Context(), "acme", "project", f.repo.row.Slug)
			require.NoError(t, err)
			require.Equal(t, wantStatus, saved.Status)
			require.Equal(t, wantCode, saved.FailureCode)
			require.Equal(t, "42", saved.RepositoryID)
			require.Equal(t, "head", saved.FirstCommitSHA)
			if wantErr != nil {
				require.Nil(t, f.projects.project.PipelineBackend)
			}
			f.service.projects, f.service.repo, f.service.sources = f.projects, f.repo, f.sources
			req := setupRequest()
			req.ExpectedSetupSlug = saved.Slug
			attached, err := f.service.Create(t.Context(), "acme", "project", req, actor)
			require.NoError(t, err)
			require.Equal(t, model.ProjectRepositorySetupStatusAttached, attached.Status)
			require.Empty(t, f.repo.row.FailureCode)
			require.Equal(t, saved.Slug, f.projects.project.PipelineBackend.DataSourceSlug)
			require.Equal(t, 1, f.bootstrap.calls)
			require.Equal(t, 1, f.sources.creates)
			require.Equal(t, 1, f.projects.sets)
		})
	}
}

func TestSetupRecoveryRechecksBackendBeforeRepair(t *testing.T) {
	f := newRepositorySetupFixture(t)
	f.bootstrap.results = []*gitprovider.RepositoryBootstrapResult{bootstrapResult("42", "head")}
	actor := model.UserEventActor("operator")
	retry := func() error {
		_, err := f.service.Create(t.Context(), "acme", "project", setupRequest(), actor)
		require.Empty(t, f.repo.leaseOwner)
		return err
	}
	f.repo.failAttached = true
	require.ErrorIs(t, retry(), xerror.Unexpected())
	f.sources.ds.IsActive = false
	require.ErrorIs(t, retry(), ErrRepositorySetupSourceTestRequired)
	f.sources.ds.IsActive = true
	require.ErrorIs(t, retry(), xerror.Unexpected())
	require.Equal(t, model.ProjectRepositorySetupStatusSourceCreated.String(), f.repo.row.Status)
	f.repo.failAttached = false
	require.NoError(t, retry())
	fault := xerror.New(xerror.KindUnavailable, "FIXTURE_UNAVAILABLE", "project unavailable")
	f.service.projects = recoveryProjects{fakeSetupProjects: f.projects, readErr: fault}
	require.ErrorIs(t, retry(), fault)
	f.service.projects = f.projects
	f.projects.project.PipelineBackend.TrackedBranch = "changed"
	require.ErrorIs(t, retry(), xerror.Unexpected())
	require.Equal(t, "changed", f.projects.project.PipelineBackend.TrackedBranch)
	require.Equal(t, 1, f.bootstrap.calls)
	require.Equal(t, 1, f.sources.creates)
	require.Equal(t, 1, f.projects.sets)
}

func TestSetupRecoveryGuardsSavedTarget(t *testing.T) {
	f := newRepositorySetupFixture(t)
	actor := model.UserEventActor("operator")
	req := setupRequest()
	prepare := func() error { _, err := f.service.Prepare(t.Context(), "acme", "project", req, actor); return err }
	fault := xerror.New(xerror.KindUnavailable, "FIXTURE_UNAVAILABLE", "setup unavailable")
	f.policy.checkError = fault
	require.ErrorIs(t, prepare(), fault)
	f.policy.checkError = nil
	for _, target := range []struct {
		provider model.DataSourceType
		owner    string
	}{
		{model.DataSourceTypeGitlab, " "}, {model.DataSourceTypeGitlab, "acme//group"}, {model.DataSourceTypeGithub, "acme/group"},
	} {
		req.Provider, req.Owner = target.provider, target.owner
		require.ErrorIs(t, prepare(), xerror.ValidationFailed())
	}
	req = setupRequest()
	f.service.repo = &recoveryStore{fakeSetupRepo: f.repo, createErr: fault}
	require.ErrorIs(t, prepare(), fault)
	require.Nil(t, f.repo.row)
	f.service.repo = f.repo
	require.NoError(t, prepare())
	id := f.repo.row.Slug
	req.ExpectedSetupSlug = id
	require.ErrorIs(t, prepare(), xerror.ValidationFailed())
	f.service.projects = recoveryProjects{fakeSetupProjects: f.projects, readErr: fault}
	_, err := f.service.Create(t.Context(), "acme", "project", req, actor)
	require.ErrorIs(t, err, fault)
	_, err = f.service.Abandon(t.Context(), "acme", "project", id, true, actor)
	require.ErrorIs(t, err, fault)
	req.ExpectedSetupSlug = ""
	_, err = f.service.Create(t.Context(), "acme", "project", req, actor)
	require.ErrorIs(t, err, fault)
	f.service.projects = f.projects
	_, err = f.service.GetAttempt(t.Context(), "acme", "project", "missing")
	require.ErrorIs(t, err, repositorysetups.ErrNotFound)
	f.service.repo = &recoveryStore{fakeSetupRepo: f.repo, abandonErr: fault}
	_, err = f.service.Abandon(t.Context(), "acme", "project", id, true, actor)
	require.ErrorIs(t, err, fault)
	require.Equal(t, id, f.repo.row.Slug)
	require.Zero(t, f.bootstrap.calls)
}

func TestSetupRecoveryRequiresAuditBeforeSuccess(t *testing.T) {
	for _, op := range []string{"prepare", "abandon", "provider receipt"} {
		t.Run(op, func(t *testing.T) {
			f := newRepositorySetupFixture(t)
			actor := model.UserEventActor("operator")
			events := &recoveryEvents{err: xerror.New(xerror.KindUnavailable, "FIXTURE_UNAVAILABLE", "audit unavailable")}
			var err error
			if op == "prepare" {
				f.service.events = events
				_, err = f.service.Create(t.Context(), "acme", "project", setupRequest(), actor)
			} else {
				saved, prepErr := f.service.Prepare(t.Context(), "acme", "project", setupRequest(), actor)
				require.NoError(t, prepErr)
				f.service.events = events
				if op == "abandon" {
					_, err = f.service.Abandon(t.Context(), "acme", "project", saved.Slug, true, actor)
				} else {
					f.bootstrap.results = []*gitprovider.RepositoryBootstrapResult{bootstrapResult("42", "head")}
					claimed, lease, claimErr := f.service.claimSetup(t.Context(), "acme", "project", saved.Slug)
					require.NoError(t, claimErr)
					err = f.service.bootstrapRepositorySetup(t.Context(), "acme", "project", claimed, lease, actor, nil, true)
					require.NoError(t, f.service.releaseSetupLease(t.Context(), "acme", "project", lease))
				}
			}
			require.ErrorIs(t, err, events.err)
			require.Equal(t, []model.EventAction{model.EventActionUpdate}, events.actions)
			require.Zero(t, f.sources.creates)
			require.Zero(t, f.projects.sets)
		})
	}
}

type recoveryCredentials struct {
	*fakeSetupCredentials
	findErr, createErr error
}

func (c recoveryCredentials) FindOAuthInstall(context.Context, credentialssvc.FindOAuthInstallParams) (credentialssvc.CredentialInstall, error) {
	return credentialssvc.CredentialInstall{}, c.findErr
}

func (c recoveryCredentials) CreateOrganizationGitLabConnection(context.Context, credentialssvc.CreateOrganizationGitLabConnectionParams) (credentialssvc.OrganizationGitLabConnection, error) {
	return credentialssvc.OrganizationGitLabConnection{}, c.createErr
}

func TestSetupRecoveryGitLabConsentFailures(t *testing.T) {
	actor := model.UserEventActor("operator")
	fault := xerror.New(xerror.KindUnavailable, "FIXTURE_UNAVAILABLE", "consent unavailable")
	for _, scenario := range []string{"read", "create", "start", "find", "busy", "invalid receipt", "attached", "instance changed", "release"} {
		t.Run(scenario, func(t *testing.T) {
			f := newRepositorySetupFixture(t)
			f.credentials.getErr = credentialssvc.ErrCredentialNotFound
			switch scenario {
			case "read":
				f.credentials.getErr = fault
			case "create":
				f.service.credentials = recoveryCredentials{fakeSetupCredentials: f.credentials, createErr: fault}
			case "start":
				f.credentials.startErr = fault
			}
			pending, err := f.service.Create(t.Context(), "acme", "project", setupRequest(), actor)
			wantCalls := 0
			switch scenario {
			case "read", "create", "start":
				require.ErrorIs(t, err, fault)
			default:
				require.NoError(t, err)
				var wantErr error = fault
				switch scenario {
				case "find":
					f.service.credentials = recoveryCredentials{fakeSetupCredentials: f.credentials, findErr: fault}
					_, rejectErr := f.service.RejectGitLabAuthorization(t.Context(), "acme", "project", pending.Slug, actor, "state", "access_denied")
					require.ErrorIs(t, rejectErr, fault)
				case "busy":
					f.repo.busy = true
					wantErr = repositorysetups.ErrBusy
				case "invalid receipt":
					f.repo.row.Result = json.RawMessage("{")
					wantErr = xerror.Unexpected()
				case "attached":
					f.repo.row.Status = model.ProjectRepositorySetupStatusAttached.String()
					wantErr = credentialssvc.ErrOAuthStateInvalid
				case "instance changed":
					f.repo.row.Result = json.RawMessage(`{"repository_id":"42","repository_instance":"https://other.example.test"}`)
					wantErr = credentialssvc.ErrGitLabRepositoryGrantUnverified
				case "release":
					f.service.repo = &recoveryStore{fakeSetupRepo: f.repo, releaseErr: fault}
					wantCalls = 1
				}
				_, err = f.service.CompleteGitLab(t.Context(), "acme", "project", pending.Slug, actor, model.GitLabRepositoryAuthorization{State: "state", Code: "code"})
				require.ErrorIs(t, err, wantErr)
			}
			require.Equal(t, wantCalls, f.credentials.completeCalls)
			require.Zero(t, f.credentials.consumeCalls)
			require.Zero(t, f.bootstrap.calls)
			require.Empty(t, f.repo.leaseOwner)
			require.Nil(t, f.projects.project.PipelineBackend)
		})
	}
}

func TestSetupRecoveryGitHubCallbacksRequireLiveAttempt(t *testing.T) {
	actor := model.UserEventActor("operator")
	fault := xerror.New(xerror.KindUnavailable, "FIXTURE_UNAVAILABLE", "authorization unavailable")
	for _, scenario := range []string{"start", "intent", "other org", "missing", "project", "wrong provider", "corrupt", "persist rejection"} {
		t.Run(scenario, func(t *testing.T) {
			f := newRepositorySetupFixture(t)
			req := githubSetupRequest()
			if scenario == "wrong provider" {
				req = setupRequest()
			}
			pending, err := f.service.Prepare(t.Context(), "acme", "project", req, actor)
			require.NoError(t, err)
			f.github.intentSetup = pending.Slug
			var want error = fault
			switch scenario {
			case "start":
				f.github.startErr = fault
				_, err = f.service.Create(t.Context(), "acme", "project", req, actor)
				require.ErrorIs(t, err, fault)
				require.Empty(t, f.repo.leaseOwner)
				require.Equal(t, model.ProjectRepositorySetupStatusPending.String(), f.repo.row.Status)
				return
			case "intent":
				f.github.intentErr = fault
			case "other org":
				f.github.intentOrg = "other"
				want = xerror.ValidationFailed()
			case "missing":
				f.github.intentSetup = "removed"
				want = repositorysetups.ErrNotFound
			case "project":
				f.service.projects = recoveryProjects{fakeSetupProjects: f.projects, readErr: fault}
			case "wrong provider":
				want = xerror.ValidationFailed()
			case "corrupt":
				f.repo.row.Status = "invalid"
				want = xerror.Unexpected()
			case "persist rejection":
				f.service.repo = &recoveryStore{fakeSetupRepo: f.repo, updateErr: fault}
			}
			if scenario != "persist rejection" {
				_, err = f.service.CompleteGitHub(t.Context(), "acme", f.github.intentSetup, actor, model.GitHubRepositoryAuthorization{State: "state"})
				require.ErrorIs(t, err, want)
			}
			if scenario != "project" {
				_, err = f.service.RejectGitHubAuthorization(t.Context(), "acme", f.github.intentSetup, actor, "state", "access_denied")
				require.ErrorIs(t, err, want)
			}
			if scenario == "persist rejection" {
				require.Equal(t, 1, f.github.consumeCalls)
			} else {
				require.Zero(t, f.github.consumeCalls)
			}
			require.Empty(t, f.repo.leaseOwner)
			require.Empty(t, f.repo.row.FailureCode)
			require.Zero(t, f.github.completeCalls)
			require.Zero(t, f.sources.creates)
		})
	}
}

func TestSetupRecoveryInvalidReceiptReleasesClaim(t *testing.T) {
	f := newRepositorySetupFixture(t)
	actor := model.UserEventActor("operator")
	saved, err := f.service.Prepare(t.Context(), "acme", "project", setupRequest(), actor)
	require.NoError(t, err)
	f.repo.row.Status = "invalid"
	_, err = f.service.Prepare(t.Context(), "acme", "project", setupRequest(), actor)
	require.ErrorIs(t, err, xerror.Unexpected())
	_, _, err = f.service.claimSetup(t.Context(), "acme", "project", saved.Slug)
	require.ErrorIs(t, err, xerror.Unexpected())
	require.Empty(t, f.repo.leaseOwner)
	f.repo.row.Status = model.ProjectRepositorySetupStatusPending.String()
	f.service.repo = &recoveryStore{fakeSetupRepo: f.repo, updateErr: repositorysetups.ErrLeaseLost}
	f.bootstrap.results = []*gitprovider.RepositoryBootstrapResult{bootstrapResult("42", "head")}
	_, err = f.service.Create(t.Context(), "acme", "project", setupRequest(), actor)
	require.ErrorIs(t, err, repositorysetups.ErrLeaseLost)
	require.Empty(t, f.repo.row.Result)
	require.Empty(t, f.repo.leaseOwner)
	require.Zero(t, f.sources.creates)
}

type repositoryAdmissionTransactions struct {
	reads, writes int
}

func (tx *repositoryAdmissionTransactions) RunRead(ctx context.Context, fn func(context.Context, postgres.DBTX) error) error {
	tx.reads++
	return fn(ctx, nil)
}

func (tx *repositoryAdmissionTransactions) RunInTx(ctx context.Context, fn func(context.Context, postgres.DBTX) error) error {
	tx.writes++
	return fn(ctx, nil)
}

func TestSetupRecoveryGitLabStagesRequireDelegation(t *testing.T) {
	f := newRepositorySetupFixture(t)
	actor := model.UserEventActor("operator")
	org := slug.Slug("acme")
	ctx := authorization.WithDelegatedPrincipal(t.Context(), authorization.DelegatedPrincipal{Organization: org, User: "operator"}, nil, func(context.Context, postgres.DBTX) error { return nil })
	for project, wantReads := range map[slug.Slug]int{"other": 0, "project": 1} {
		tx := &repositoryAdmissionTransactions{}
		f.service.txm = tx
		input := authorization.Input{OrgSlug: &org, Resource: model.ResourceProjects, Action: model.Update, Target: model.AuthorizationTarget{Kind: "project_repository_setups", ProjectSlug: project, Slug: "saved"}}
		input.Operation = authorization.OperationProvisionProjectGitLabRepositorySetup
		_, err := f.service.ProvisionGitLab(ctx, org, "project", "saved", actor, input)
		require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
		require.Equal(t, wantReads, tx.reads, project)
		input.Operation = authorization.OperationBindProjectGitLabRepositorySetupSource
		_, err = f.service.BindGitLabSource(ctx, org, "project", "saved", actor, input, nil)
		require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
		require.Equal(t, 2*wantReads, tx.reads, project)
		require.Zero(t, tx.writes)
	}
	require.Zero(t, f.bootstrap.calls)
	require.Zero(t, f.sources.creates)
}

func TestSetupRecoveryBoundSourceRequiresCurrentGrant(t *testing.T) {
	f := newRepositorySetupFixture(t)
	f.bootstrap.results = []*gitprovider.RepositoryBootstrapResult{bootstrapResult("42", "head")}
	saved, err := f.service.Create(t.Context(), "acme", "project", setupRequest(), model.UserEventActor("operator"))
	require.NoError(t, err)
	verify := func() error { return f.service.verifyBoundGitLabSetupSource(t.Context(), "acme", saved) }
	ds := f.sources.ds
	f.sources.ds = nil
	require.ErrorIs(t, verify(), datasourcessvc.ErrDataSourceNotFound)
	f.sources.ds = ds
	saved.RepositoryURL = "https://other.example.test/acme/platform/pipelines"
	require.ErrorIs(t, verify(), xerror.AlreadyExists(xerror.DataSource))
	saved.RepositoryURL = bootstrapResult("42", "head").RemoteURL
	f.credentials.getErr = credentialssvc.ErrCredentialNotFound
	require.ErrorIs(t, verify(), credentialssvc.ErrCredentialNotFound)
	f.credentials.getErr = nil
	require.ErrorIs(t, verify(), authorization.ErrQueuedAuthorityLost)
	current := &f.credentials.connection.Credential
	current.Slug = "grant"
	current.Kind = credentialssvc.CredentialKindOAuth2Grant
	current.OAuth.Provider = "gitlab"
	ds.OrganizationGitLabConnection = true
	copyGrant := *current
	ds.Credential = &copyGrant
	require.ErrorIs(t, verify(), credentialssvc.ErrGitLabRepositoryGrantExpired)
	current.OAuth.AccessTokenExpiresAt = time.Now().Add(time.Hour)
	require.ErrorIs(t, verify(), credentialssvc.ErrCredentialNotFound)
	f.service.credentials = recoveryRuntime{f.credentials}
	require.ErrorIs(t, verify(), authorization.ErrQueuedAuthorityLost)
	f.service.credentials = f.credentials
	copyGrant.UpdatedAt = current.UpdatedAt.Add(time.Second)
	require.ErrorIs(t, verify(), authorization.ErrQueuedAuthorityLost)
}

type recoveryInstance struct {
	*fakeSetupBootstrap
	err error
}

func (b recoveryInstance) GitLabRepositoryInstance() (string, error) { return "", b.err }

type recoveryRuntime struct{ *fakeSetupCredentials }

func (recoveryRuntime) ResolveRuntimeCredential(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
	return credentialssvc.RuntimeCredential{}, nil
}

func TestSetupRecoveryRejectsChangedBootstrapIdentity(t *testing.T) {
	actor := model.UserEventActor("operator")
	f := newRepositorySetupFixture(t)
	first := bootstrapResult("42", "")
	changed := bootstrapResult("42", "head")
	changed.VerifiedInstance = "https://other.example.test"
	f.bootstrap.results = []*gitprovider.RepositoryBootstrapResult{first, changed}
	retry := func() error {
		_, err := f.service.Create(t.Context(), "acme", "project", setupRequest(), actor)
		require.Empty(t, f.repo.leaseOwner)
		return err
	}
	require.ErrorIs(t, retry(), xerror.Unexpected())
	receipt := string(f.repo.row.Result)
	fault := xerror.New(xerror.KindUnavailable, "FIXTURE_UNAVAILABLE", "instance unavailable")
	f.service.bootstrapper = recoveryInstance{f.bootstrap, fault}
	require.ErrorIs(t, retry(), fault)
	require.Equal(t, 1, f.bootstrap.calls)
	f.service.bootstrapper = f.bootstrap
	require.ErrorIs(t, retry(), xerror.Unexpected())
	require.Equal(t, receipt, string(f.repo.row.Result))
	require.Equal(t, first.VerifiedInstance, f.bootstrap.requests[1].ExpectedInstance)
	require.Zero(t, f.sources.creates)
}

func TestSetupRecoveryGitHubResumeNeedsFreshAuthorization(t *testing.T) {
	f := newRepositorySetupFixture(t)
	actor := model.UserEventActor("operator")
	saved, err := f.service.Prepare(t.Context(), "acme", "project", githubSetupRequest(), actor)
	require.NoError(t, err)
	err = f.service.bootstrapRepositorySetup(t.Context(), "acme", "project", saved, "", actor, nil, false)
	require.ErrorIs(t, err, xerror.ValidationFailed())
	require.Zero(t, f.github.completeCalls)
	require.Empty(t, f.repo.row.Result)
}

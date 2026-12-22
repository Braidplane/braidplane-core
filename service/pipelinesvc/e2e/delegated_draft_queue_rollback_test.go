package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	driftimpactrepo "github.com/Braidplane/braidplane-core/postgres/driftimpact"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
	"github.com/Braidplane/braidplane-core/postgres/incrementalcheckpoints"
	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

// Both enqueue methods return a job without an ID, so delegation cannot be saved.
type unassignedDraftJobs struct {
	recordingPublishPipelineGitProducer
	refreshes []jobs.PipelineGitRefreshProposalArgs
}

func (p *unassignedDraftJobs) EnqueueRefreshProposal(_ context.Context, _ postgres.DBTX, args jobs.PipelineGitRefreshProposalArgs) (queue.QueuedJob, error) {
	p.refreshes = append(p.refreshes, args)
	return queue.QueuedJob{}, nil
}

func TestDelegatedDraftQueueRollback(t *testing.T) {
	t.Parallel()
	pool := e2edb.OpenIsolatedPostgresPool(t, "delegated draft rollback")
	ctx := t.Context()
	txm := postgres.NewTransactionManager(pool)
	store, err := pipelinesvc.NewPipelineStore(pool, txm, pipelinesrepo.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	const installationNumber = 721
	org, member := slug.Slug("draft-review"), slug.Slug("editor")
	seedE2EOrg(t, pool, org)
	seedE2EMember(t, pool, org, member)
	source := slug.Slug("github-pipelines")
	seedE2EDataSource(t, pool, org, source)
	config := []byte(`{"repository":{"id":"42","name":"pipelines","full_name":"acme/pipelines","web_url":"https://github.com/acme/pipelines"}}`)
	_, err = pool.Exec(ctx, `UPDATE data_sources ds SET type='github', config=$2 FROM organizations o WHERE ds.organization_id=o.id AND o.slug=$1 AND ds.slug='github-pipelines'`, org, config)
	require.NoError(t, err)
	var orgID int32
	require.NoError(t, pool.QueryRow(ctx, `SELECT id FROM organizations WHERE slug=$1`, org).Scan(&orgID))
	t.Cleanup(func() {
		_, cleanupErr := pool.Exec(context.Background(), `DELETE FROM github_app_repositories WHERE organization_id=$1`, orgID)
		require.NoError(t, cleanupErr)
		_, cleanupErr = pool.Exec(context.Background(), `DELETE FROM github_app_installations WHERE organization_id=$1`, orgID)
		require.NoError(t, cleanupErr)
	})
	installationID, err := githubapps.New().UpsertInstallation(ctx, pool, githubapps.Intent{OrganizationID: orgID}, githubapps.VerifiedInstallation{
		InstallationID: installationNumber, AccountID: 2, AccountLogin: "acme", AccountType: "Organization", RepositorySelection: "selected",
	})
	require.NoError(t, err)
	require.NoError(t, githubapps.New().UpsertRepository(ctx, pool, orgID, installationID, githubapps.RepositoryBinding{ID: 42, FullName: "acme/pipelines", OwnerLogin: "acme", Name: "pipelines"}))
	authority := &datasourcessvc.GitHubProposalAuthority{CredentialSlug: "github-pipelines-credential", Authority: model.PipelineProposalAuthority{
		PublicationMode: "organization_service", ProviderHost: "github.com", ProviderAccountID: "2", ProviderRepositoryID: "42", ProviderCredentialID: fmt.Sprint(installationNumber),
		ExecutingPrincipalID: "77", ExecutingPrincipalDisplay: "braidplane[bot]", AuthoritySource: "github_app_installation",
	}}
	sourceService := &fakes.DataSourceService{
		FindBySlugFn: func(_ context.Context, gotOrg, gotSource slug.Slug) (*datasourcessvc.DataSource, error) {
			require.Equal(t, org, gotOrg)
			require.Equal(t, source, gotSource)
			return &datasourcessvc.DataSource{Slug: source, Type: model.DataSourceTypeGithub, IsActive: true, Config: config}, nil
		},
		ResolveGitExecutionAuthFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitExecutionAuth, error) {
			return &datasourcessvc.GitExecutionAuth{DataSourceType: model.DataSourceTypeGithub, ConfigJSON: []byte(`{"repo_url":"https://github.com/acme/pipelines.git"}`), GitHubProposalAuthority: authority}, nil
		},
	}
	pipelineJSON, err := json.Marshal(ownershipPipeline("order-sync"))
	require.NoError(t, err)
	snapshot := &githubBackendSnapshot{files: map[string][]byte{"pipelines/order-sync.pipeline.json": pipelineJSON}}
	projectsService := projectssvc.New(txm, projects.NewRepository(), nil, nil, sourceService, store, nil, githubBackendManager{}, nil,
		projectssvc.WithRemotePipelineBackendExecution(snapshot, 1024*1024))
	params := model.SetProjectPipelineBackend{DataSourceSlug: source, TrackedBranch: "main", PipelineDir: "pipelines", Mode: model.SetProjectPipelineBackendModeAdoptExisting}
	_, err = projectsService.SetProjectPipelineBackend(ctx, org, defaultProjectSlug, params)
	require.NoError(t, err)
	bound, err := store.ResolveProposalAuthority(ctx, org, defaultProjectSlug)
	require.NoError(t, err)
	producer := &unassignedDraftJobs{}
	svc, err := pipelinesvc.New(compiledplans.NewRepository(), deploymentresolutions.NewRepository(), store, pool, txm, pipelineruns.New(), incrementalcheckpoints.New(), pipelineruntime.NewRunStore(txm, pool, clock.New(), testutil.FakeRunSucceededNotifier{}, pipelineruns.New()), driftimpactrepo.New(),
		noopQueryExecutor{}, allowAuthorizationService{}, &fakes.AdmissionService{}, sourceService, projectsService, &ownershipGitSourceResolver{}, clock.New(),
		noopPipelineRunProducer{}, producer, eventtest.NewProducer(nil), noopPipelineRuntimeResolver{}, testSinkEffectLedger(t, txm), newTestProofLinks(), testutil.FakeRunSucceededNotifier{})
	require.NoError(t, err)
	canonical, err := svc.Get(ctx, org, defaultProjectSlug, "order-sync", member)
	require.NoError(t, err)
	var draft pipelinespec.Pipeline
	require.NoError(t, json.Unmarshal(pipelineJSON, &draft))
	draft.Metadata.Name = "Draft"
	_, err = svc.SaveDraft(ctx, org, defaultProjectSlug, "order-sync", member, model.UserEventActor(member), &draft, canonical.Summary.CurrentVersionSpecHash)
	require.NoError(t, err)
	delegated := authorization.WithDelegatedPrincipal(ctx, authorization.DelegatedPrincipal{Organization: org, User: member, PrincipalID: "member:1"}, authorization.DelegationScopeKeys(authorization.SourceDelegatedUser), func(context.Context, postgres.DBTX) error { return nil })
	readDraft := func() *pipelinesrepo.PipelineDraft {
		t.Helper()
		saved, err := store.FindDraft(ctx, org, defaultProjectSlug, "order-sync", member)
		require.NoError(t, err)
		return saved
	}
	before := readDraft()
	actor := model.UserEventActor(member)
	_, err = svc.PublishDraft(delegated, org, defaultProjectSlug, "order-sync", member, actor, canonical.Summary.CurrentVersionSpecHash, false)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	require.Equal(t, 1, producer.publishCalls)
	rejected := producer.publishArgs
	require.True(t, rejected.Delegated)
	require.NotNil(t, rejected.GitHubBinding)
	require.Equal(t, bound.GitHubBinding, rejected.GitHubBinding)
	require.Equal(t, before, readDraft())

	// A direct retry must publish a fresh attempt before refresh becomes possible.
	_, err = svc.PublishDraft(ctx, org, defaultProjectSlug, "order-sync", member, actor, canonical.Summary.CurrentVersionSpecHash, false)
	require.NoError(t, err)
	require.Equal(t, 2, producer.publishCalls)
	queued := producer.publishArgs
	require.NotEqual(t, rejected.PublishAttemptID, queued.PublishAttemptID)
	require.Equal(t, bound.Payload(), queued.Authority)
	require.NoError(t, svc.AuthorizeProposalPublish(ctx, queued))
	require.NoError(t, store.CompleteProposal(ctx, pipelinegit.ProposalCompletion{
		OrganizationSlug: org, ProjectSlug: defaultProjectSlug, PipelineSlug: "order-sync", MemberSlug: member,
		Provider: "github", ProposalID: "12", ProposalURL: "https://github.com/acme/pipelines/pull/12", ProposalState: "open",
		BranchName: queued.BranchName, BranchHeadSHA: "def456", DraftSpecHash: queued.DraftSpecHash, PublishAttemptID: queued.PublishAttemptID, Authority: queued.Authority,
	}))
	published := readDraft()
	refresh := func() error {
		return svc.QueueDraftProposalRefresh(delegated, org, defaultProjectSlug, "order-sync", member, actor)
	}
	require.ErrorIs(t, refresh(), authorization.ErrQueuedDelegationDenied)
	require.Len(t, producer.refreshes, 1)
	attempt := producer.refreshes[0]
	require.True(t, attempt.Delegated)
	require.Equal(t, "12", attempt.ProposalID)
	require.Equal(t, "42", attempt.ProviderRepositoryID)
	require.Equal(t, queued.BranchName, attempt.BranchName)
	require.NotEmpty(t, attempt.CredentialVersion)
	require.NotEmpty(t, attempt.RefreshAttemptID)
	require.Equal(t, published, readDraft())

	// A stale proposal cannot be refreshed against another repository.
	_, err = pool.Exec(ctx, "UPDATE pipeline_drafts SET provider_repository_id='99' WHERE organization_id=$1 AND pipeline_slug='order-sync'", orgID)
	require.NoError(t, err)
	stale := readDraft()
	require.Equal(t, "99", *stale.ProviderRepositoryID)
	require.ErrorIs(t, refresh(), authorization.ErrQueuedAuthorityLost)
	require.Len(t, producer.refreshes, 1)
	require.Equal(t, stale, readDraft())

	_, err = pool.Exec(ctx, "UPDATE pipeline_drafts SET provider_repository_id=$2 WHERE organization_id=$1 AND pipeline_slug='order-sync'", orgID, published.ProviderRepositoryID)
	require.NoError(t, err)
	restored := readDraft()
	require.Equal(t, published.ProviderRepositoryID, restored.ProviderRepositoryID)
	_, err = pool.Exec(ctx, "UPDATE data_sources SET is_active=false WHERE organization_id=$1 AND slug=$2", orgID, source)
	require.NoError(t, err)
	require.ErrorIs(t, refresh(), authorization.ErrQueuedAuthorityLost)
	require.Len(t, producer.refreshes, 1)
	require.Equal(t, 2, producer.publishCalls)
	require.Equal(t, restored, readDraft())
	current, err := store.FindSpec(ctx, org, defaultProjectSlug, "order-sync")
	require.NoError(t, err)
	require.Equal(t, canonical.Summary.CurrentVersionSpecHash, current.CurrentVersionSpecHash)
}

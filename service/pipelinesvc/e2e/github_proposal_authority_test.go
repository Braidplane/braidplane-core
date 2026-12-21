package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"

	"github.com/Braidplane/braidplane-core/postgres/incrementalcheckpoints"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/must"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	driftimpactrepo "github.com/Braidplane/braidplane-core/postgres/driftimpact"
	"github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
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
	"github.com/stretchr/testify/require"
)

func TestManagedGitHubBackendProvisionsProposalAuthority(t *testing.T) {
	t.Parallel()
	pool := e2edb.OpenIsolatedPostgresPool(t, "proposal authority")
	ctx := t.Context()
	txm := postgres.NewTransactionManager(pool)
	store, err := pipelinesvc.NewPipelineStore(pool, txm, pipelinesrepo.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	unique := time.Now().UnixNano()
	org, member := must.Slug(fmt.Sprintf("github-authority-%d", unique)), must.Slug(fmt.Sprintf("github-member-%d", unique))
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
		InstallationID: unique, AccountID: 2, AccountLogin: "acme", AccountType: "Organization", RepositorySelection: "selected",
	})
	require.NoError(t, err)
	require.NoError(t, githubapps.New().UpsertRepository(ctx, pool, orgID, installationID, githubapps.RepositoryBinding{ID: 42, FullName: "acme/pipelines", OwnerLogin: "acme", Name: "pipelines"}))
	authority := &datasourcessvc.GitHubProposalAuthority{CredentialSlug: "github-pipelines-credential", Authority: model.PipelineProposalAuthority{
		PublicationMode: "organization_service", ProviderHost: "github.com", ProviderAccountID: "2", ProviderRepositoryID: "42", ProviderCredentialID: fmt.Sprint(unique),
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
	pipelineJSON := []byte(`{"metadata":{"slug":"synthetic","name":"Synthetic"},"steps":[{"slug":"payload","kind":"input","input":{"output_contract":{"name":"synthetic-payload","representation":"json","root_shape":"object","fields":[{"name":"message","type":"string","required":true}]}}},{"slug":"copy","kind":"transform","transform":{"inputs":{"input":"payload"},"sql":"SELECT message FROM input","output_kind":"json","input_contract":{"name":"synthetic-payload","representation":"json","root_shape":"object","fields":[{"name":"message","type":"string","required":true}]},"output_contract":{"name":"copied-payload","representation":"json","root_shape":"array","fields":[{"name":"message","type":"string","required":true}]}}}]}`)
	snapshot := &githubBackendSnapshot{files: map[string][]byte{"pipelines/synthetic.pipeline.json": pipelineJSON}}
	projectsService := projectssvc.New(txm, projects.NewRepository(), nil, nil, sourceService, store, nil, githubBackendManager{}, nil,
		projectssvc.WithRemotePipelineBackendExecution(snapshot, 1024*1024))
	params := model.SetProjectPipelineBackend{DataSourceSlug: source, TrackedBranch: "main", PipelineDir: "pipelines", Mode: model.SetProjectPipelineBackendModeAdoptExisting}
	_, err = projectsService.SetProjectPipelineBackend(ctx, org, defaultProjectSlug, params)
	require.NoError(t, err)
	bound, err := store.ResolveProposalAuthority(ctx, org, defaultProjectSlug)
	require.NoError(t, err)
	require.Equal(t, authority.Authority.ProviderCredentialID, bound.ProviderCredentialID)
	require.Equal(t, "77", bound.ExecutingPrincipalID)
	require.Equal(t, "42", bound.ProviderRepositoryID)
	require.Equal(t, "braidplane[bot]", bound.ExecutingPrincipalDisplay)

	// Reattaching another publisher mode to an unchanged backend does not revoke its grant.
	for _, mode := range []string{"delegated_user", "organization_service"} {
		_, err = pool.Exec(ctx, `UPDATE pipeline_proposal_authorities SET publication_mode=$2,authority_source='other_provider_connection' WHERE organization_id=$1`, orgID, mode)
		require.NoError(t, err)
		require.NoError(t, projects.NewRepository().RevokeChangedProposalAuthority(ctx, pool, projects.BindProposalAuthorityParams{
			OrgSlug: org, ProjectSlug: defaultProjectSlug, DataSourceSlug: source,
		}))
		var active bool
		require.NoError(t, pool.QueryRow(ctx, `SELECT revoked_at IS NULL FROM pipeline_proposal_authorities WHERE id=$1`, bound.ID).Scan(&active))
		require.True(t, active)
	}
	_, err = pool.Exec(ctx, `UPDATE pipeline_proposal_authorities SET publication_mode='organization_service',authority_source='github_app_installation' WHERE organization_id=$1`, orgID)
	require.NoError(t, err)
	// An unchanged attachment must not invalidate queued attempts.
	_, err = projectsService.SetProjectPipelineBackend(ctx, org, defaultProjectSlug, params)
	require.NoError(t, err)
	same, err := store.ResolveProposalAuthority(ctx, org, defaultProjectSlug)
	require.NoError(t, err)
	require.Equal(t, bound.ID, same.ID)

	// A rejected import rolls back the authority replacement along with the backend and specs.
	authority.Authority.ExecutingPrincipalID = "88"
	snapshot.files["pipelines/synthetic.pipeline.json"] = []byte(`{"metadata":{}}`)
	_, err = projectsService.SetProjectPipelineBackend(ctx, org, defaultProjectSlug, params)
	require.ErrorIs(t, err, projectssvc.ErrPipelineBackendReconcileFailed)
	unchanged, err := store.ResolveProposalAuthority(ctx, org, defaultProjectSlug)
	require.NoError(t, err)
	require.Equal(t, bound, unchanged)

	// Backend replacement imports directly through the store. A retired
	// logical ref must roll back both the version and the authority change.
	current, err := store.FindSpec(ctx, org, defaultProjectSlug, "synthetic")
	require.NoError(t, err)
	var retiredID int64
	require.NoError(t, pool.QueryRow(ctx, `
		INSERT INTO data_source_refs (pipeline_spec_id,slug,name,data_source_type,required_capabilities)
		SELECT s.id,'acme-postgres','Retired','postgres','{}'
		FROM pipeline_specs s JOIN projects p ON p.id=s.project_id
		WHERE p.organization_id=$1 AND p.slug=$2 AND s.slug='synthetic' RETURNING id`,
		orgID, defaultProjectSlug).Scan(&retiredID))
	_, err = pool.Exec(ctx, "DELETE FROM data_source_refs WHERE id=$1", retiredID)
	require.NoError(t, err)
	for _, step := range []string{"query", "sink"} {
		candidate := softDeleteIntegrationPipeline("synthetic")
		if step == "query" {
			candidate.Steps[1].Sink.DataSourceSlug = "fresh-sink"
		} else {
			candidate.Steps[0].Query.DataSourceSlug = "fresh-query"
		}
		snapshot.files["pipelines/synthetic.pipeline.json"], err = json.Marshal(candidate)
		require.NoError(t, err)
		_, err = projectsService.SetProjectPipelineBackend(ctx, org, defaultProjectSlug, params)
		require.ErrorIs(t, err, xerror.AlreadyExists(xerror.DataSourceRef), step)
		after, err := store.FindSpec(ctx, org, defaultProjectSlug, "synthetic")
		require.NoError(t, err)
		require.Equal(t, current, after)
		unchanged, err = store.ResolveProposalAuthority(ctx, org, defaultProjectSlug)
		require.NoError(t, err)
		require.Equal(t, bound, unchanged)
	}
	authority.Authority.ExecutingPrincipalID = "77"
	snapshot.files["pipelines/synthetic.pipeline.json"] = pipelineJSON

	producer := &recordingPublishPipelineGitProducer{}
	svc, err := pipelinesvc.New(compiledplans.NewRepository(), deploymentresolutions.NewRepository(), store, pool, txm, pipelineruns.New(), incrementalcheckpoints.New(), pipelineruntime.NewRunStore(txm, pool, clock.New(), testutil.FakeRunSucceededNotifier{}, pipelineruns.New()), driftimpactrepo.New(),
		noopQueryExecutor{}, allowAuthorizationService{}, &fakes.AdmissionService{}, sourceService, projectsService, &ownershipGitSourceResolver{}, clock.New(),
		noopPipelineRunProducer{}, producer, eventtest.NewProducer(nil), noopPipelineRuntimeResolver{}, testSinkEffectLedger(t, txm), newTestProofLinks(), testutil.FakeRunSucceededNotifier{})
	require.NoError(t, err)
	canonical, err := svc.Get(ctx, org, defaultProjectSlug, "synthetic", member)
	require.NoError(t, err)
	var draft pipelinespec.Pipeline
	require.NoError(t, json.Unmarshal(pipelineJSON, &draft))
	draft.Metadata.Name = "Draft"
	_, err = svc.SaveDraft(ctx, org, defaultProjectSlug, "synthetic", member, model.UserEventActor(member), &draft, canonical.Summary.CurrentVersionSpecHash)
	require.NoError(t, err)
	_, err = svc.PublishDraft(ctx, org, defaultProjectSlug, "synthetic", member, model.APIKeyEventActor("machine"), canonical.Summary.CurrentVersionSpecHash, false)
	require.ErrorIs(t, err, pipelinesvc.ErrPipelineProposalAuthorityDenied)
	_, err = svc.PublishDraft(ctx, org, defaultProjectSlug, "synthetic", member, model.UserEventActor(member), canonical.Summary.CurrentVersionSpecHash, false)
	require.NoError(t, err)
	require.Equal(t, 1, producer.publishCalls)
	queued := producer.publishArgs
	require.Equal(t, bound.Payload(), queued.Authority)
	require.NoError(t, svc.AuthorizeProposalPublish(ctx, queued))

	t.Run("claimed executor checks the exact scoped grant before each mutation", func(t *testing.T) {
		repo := executionrequests.New()
		id := uuid.New()
		deadline := time.Now().Add(time.Minute)
		require.NoError(t, repo.Create(ctx, pool, executionrequests.Request{
			ID: id, OrganizationSlug: org.String(),
			Kind: "git_scoped_proposal", RequestCiphertext: []byte("synthetic"), DeadlineAt: deadline,
		}, deadline.Add(time.Minute)))
		t.Cleanup(func() {
			_, err := pool.Exec(ctx, `DELETE FROM execution_requests WHERE id=$1`, id)
			require.NoError(t, err)
		})
		require.NoError(t, repo.BindUser(ctx, pool, id, org.String(), member))
		bind, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = bind.Rollback(ctx) }()
		_, err = bind.Exec(ctx, "SET LOCAL TIME ZONE 'America/New_York'")
		require.NoError(t, err)
		ok, err := repo.BindProposal(ctx, bind, id, defaultProjectSlug, source, queued.PipelineSlug, queued.PublishAttemptID, queued.Authority, "")
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, bind.Commit(ctx))
		request, claimed, err := repo.Claim(ctx, pool, id)
		require.NoError(t, err)
		require.True(t, claimed)
		check := func(claim uuid.UUID, want bool) {
			t.Helper()
			read, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = read.Rollback(ctx) }()
			_, err = read.Exec(ctx, "SET LOCAL TIME ZONE 'Asia/Tokyo'")
			require.NoError(t, err)
			facts, err := repo.ClaimedProposalAuthorization(ctx, read, id, claim)
			require.NoError(t, err)
			allowed, err := authorization.CanWithResolvedFacts(ctx, model.Update, model.ResourcePipelines, facts)
			require.NoError(t, err)
			require.Equal(t, want, allowed)
		}
		_, err = pool.Exec(ctx, `UPDATE users SET verified_at=NOW() WHERE slug=$1`, member)
		require.NoError(t, err)
		check(request.ClaimToken, false)
		_, err = pool.Exec(ctx, `INSERT INTO permissions(resource,action) VALUES ('pipelines','update') ON CONFLICT DO NOTHING`)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, `WITH role AS (INSERT INTO roles(organization_id,slug,name) VALUES($1,'proposal-writer','Writer') RETURNING id)
			INSERT INTO role_permissions(role_id,permission_id) SELECT role.id,p.id FROM role CROSS JOIN permissions p WHERE p.resource='pipelines' AND p.action='update'`, orgID)
		require.NoError(t, err)
		_, err = pool.Exec(ctx, `INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id)
			SELECT p.organization_id,m.id,r.id,'resource','pipelines',s.id FROM projects p
			JOIN pipeline_specs s ON p.id=s.project_id JOIN organization_members m ON m.organization_id=p.organization_id
			JOIN users u ON u.id=m.user_id JOIN roles r ON r.organization_id=p.organization_id
			WHERE p.organization_id=$1 AND p.slug=$2 AND s.slug=$3 AND u.slug=$4 AND r.slug='proposal-writer'`, orgID, defaultProjectSlug, queued.PipelineSlug, member)
		require.NoError(t, err)
		check(uuid.New(), false)
		check(request.ClaimToken, true)
		for _, state := range []string{"editing", "publish_failed", "proposal_open", "proposal_closed", "publish_queued"} {
			tag, err := pool.Exec(ctx, `UPDATE pipeline_drafts SET draft_state=$1
                WHERE organization_id=$2 AND publish_attempt_id=$3`, state, orgID, queued.PublishAttemptID)
			require.NoError(t, err)
			require.EqualValues(t, 1, tag.RowsAffected())
			check(request.ClaimToken, state == "publish_queued")
		}
		_, err = pool.Exec(ctx, `UPDATE projects SET pipeline_backend_pipeline_dir='other-directory' WHERE organization_id=$1 AND slug=$2`, orgID, defaultProjectSlug)
		require.NoError(t, err)
		check(request.ClaimToken, false)
		_, err = pool.Exec(ctx, `UPDATE projects SET pipeline_backend_pipeline_dir=$3 WHERE organization_id=$1 AND slug=$2`, orgID, defaultProjectSlug, params.PipelineDir)
		require.NoError(t, err)
		check(request.ClaimToken, true)

		t.Run("resolved pipeline must match the bound ID", func(t *testing.T) {
			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback(ctx) }()
			// Model a later resolver snapshot returning a same-slug replacement.
			// The isolated transaction rolls back the synthetic resolver after this assertion.
			_, err = tx.Exec(ctx, `CREATE OR REPLACE FUNCTION authorization_facts(
                org_slug text, user_slug text, key_slug text, lookup_kind text, resource_slug text,
                project_slug text, environment_slug text, data_source_slug text, parent_locator text DEFAULT '',
                locked_grant_ids bigint[] DEFAULT NULL, locked_permission_ids integer[] DEFAULT NULL
            ) RETURNS jsonb LANGUAGE sql VOLATILE AS $$
                SELECT '{"valid":true,"target_id":"pipelines:0","organization_id":"1","bindings":[{"scope":"organization","scope_id":"1","permissions":["pipelines:update"]}]}'::jsonb
            $$`)
			require.NoError(t, err)
			facts, err := repo.ClaimedProposalAuthorization(ctx, tx, id, request.ClaimToken)
			require.NoError(t, err)
			require.False(t, facts.Valid)
			require.Empty(t, facts.Bindings)
		})
		_, err = pool.Exec(ctx, `UPDATE credentials SET updated_at=updated_at+interval '1 microsecond' WHERE organization_id=$1`, orgID)
		require.NoError(t, err)
		check(request.ClaimToken, false)
		_, err = pool.Exec(ctx, `UPDATE credentials SET updated_at=updated_at-interval '1 microsecond' WHERE organization_id=$1`, orgID)
		require.NoError(t, err)
		check(request.ClaimToken, true)
		_, err = pool.Exec(ctx, `UPDATE github_app_installations SET suspended_at=now() WHERE organization_id=$1`, orgID)
		require.NoError(t, err)
		_, err = store.ResolveProposalAuthority(ctx, org, defaultProjectSlug)
		require.ErrorIs(t, err, pipelinesvc.ErrPipelineProposalAuthorityDenied)
		pending := uuid.New()
		require.NoError(t, repo.Create(ctx, pool, executionrequests.Request{ID: pending, OrganizationSlug: org.String(), Kind: "git_scoped_proposal", RequestCiphertext: []byte("synthetic"), DeadlineAt: deadline}, deadline.Add(time.Minute)))
		t.Cleanup(func() {
			_, err := pool.Exec(ctx, `DELETE FROM execution_requests WHERE id=$1`, pending)
			require.NoError(t, err)
		})
		require.NoError(t, repo.BindUser(ctx, pool, pending, org.String(), member))
		rebound, err := repo.BindProposal(ctx, pool, pending, defaultProjectSlug, source, queued.PipelineSlug, queued.PublishAttemptID, queued.Authority, "")
		require.NoError(t, err)
		require.False(t, rebound)
		check(request.ClaimToken, false)
		_, err = pool.Exec(ctx, `UPDATE github_app_installations SET suspended_at=NULL WHERE organization_id=$1`, orgID)
		require.NoError(t, err)
		check(request.ClaimToken, true)
		_, err = pool.Exec(ctx, `DELETE FROM authorization_scoped_grants WHERE organization_id=$1`, orgID)
		require.NoError(t, err)
		check(request.ClaimToken, false)
	})

	// Resolution rejects lifecycle and source mutations even before an executor can mint a token.
	for _, tc := range []struct{ name, change, restore string }{
		{"ReadOnly", `UPDATE data_sources SET read_only=true WHERE organization_id=$1`, `UPDATE data_sources SET read_only=false WHERE organization_id=$1`},
		{"Inactive", `UPDATE data_sources SET is_active=false WHERE organization_id=$1`, `UPDATE data_sources SET is_active=true WHERE organization_id=$1`},
		{"Suspended", `UPDATE github_app_installations SET suspended_at=now() WHERE organization_id=$1`, `UPDATE github_app_installations SET suspended_at=NULL WHERE organization_id=$1`},
		{"Uninstalled", `UPDATE github_app_installations SET deleted_at=now() WHERE organization_id=$1`, `UPDATE github_app_installations SET deleted_at=NULL WHERE organization_id=$1`},
		{"Deselected", `UPDATE github_app_repositories SET removed_at=now() WHERE organization_id=$1`, `UPDATE github_app_repositories SET removed_at=NULL WHERE organization_id=$1`},
		{"RevokedCredential", `UPDATE credentials SET status='revoked' WHERE organization_id=$1`, `UPDATE credentials SET status='active' WHERE organization_id=$1`},
		{"ChangedInstallation", `UPDATE github_app_installations SET installation_id=installation_id+1 WHERE organization_id=$1`, `UPDATE github_app_installations SET installation_id=installation_id-1 WHERE organization_id=$1`},
		{"ChangedAccount", `UPDATE github_app_installations SET account_id=3 WHERE organization_id=$1`, `UPDATE github_app_installations SET account_id=2 WHERE organization_id=$1`},
		{"MissingRepositoryID", `UPDATE data_sources SET config=config #- '{repository,id}' WHERE organization_id=$1`, `UPDATE data_sources SET config=jsonb_set(config,'{repository,id}','"42"') WHERE organization_id=$1`},
		{"ChangedRepository", `UPDATE data_sources SET config=jsonb_set(config,'{repository,id}','"43"') WHERE organization_id=$1`, `UPDATE data_sources SET config=jsonb_set(config,'{repository,id}','"42"') WHERE organization_id=$1`},
		{"RevokedAuthority", `UPDATE pipeline_proposal_authorities SET revoked_at=now() WHERE organization_id=$1`, `UPDATE pipeline_proposal_authorities SET revoked_at=NULL WHERE organization_id=$1`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := pool.Exec(ctx, tc.change, orgID)
			require.NoError(t, err)
			_, err = store.ResolveProposalAuthority(ctx, org, defaultProjectSlug)
			require.ErrorIs(t, err, pipelinesvc.ErrPipelineProposalAuthorityDenied)
			require.ErrorIs(t, svc.AuthorizeProposalPublish(ctx, queued), pipelinesvc.ErrPipelineProposalAuthorityDenied)
			_, err = pool.Exec(ctx, tc.restore, orgID)
			require.NoError(t, err)
		})
	}
	require.NoError(t, svc.AuthorizeProposalPublish(ctx, queued))
	require.NoError(t, store.CompleteProposal(ctx, pipelinegit.ProposalCompletion{
		OrganizationSlug: org, ProjectSlug: defaultProjectSlug, PipelineSlug: "synthetic", MemberSlug: member,
		Provider: "github", ProposalID: "12", ProposalURL: "https://github.com/acme/pipelines/pull/12", ProposalState: "open",
		BranchName: queued.BranchName, BranchHeadSHA: "def456", DraftSpecHash: queued.DraftSpecHash, PublishAttemptID: queued.PublishAttemptID, Authority: queued.Authority,
	}))
	published, err := svc.Get(ctx, org, defaultProjectSlug, "synthetic", member)
	require.NoError(t, err)
	require.Equal(t, "12", *published.Draft.ProposalID)
	require.Equal(t, "braidplane[bot]", *published.Draft.ProviderActor)
	require.Equal(t, canonical.Summary.CurrentVersionSpecHash, published.Summary.CurrentVersionSpecHash)

	// Cross-tenant selectors cannot bind this project's source or installation.
	otherOrg := must.Slug(fmt.Sprintf("other-authority-%d", unique))
	seedE2EOrg(t, pool, otherOrg)
	seedE2EDataSource(t, pool, otherOrg, source)
	_, err = pool.Exec(ctx, `UPDATE data_sources ds SET type='github',config=$2 FROM organizations o WHERE ds.organization_id=o.id AND o.slug=$1 AND ds.slug='github-pipelines'`, otherOrg, config)
	require.NoError(t, err)
	require.NoError(t, projects.NewRepository().SetPipelineBackend(ctx, pool, &projects.SetPipelineBackendParams{
		OrgSlug: otherOrg, Slug: defaultProjectSlug, PipelineBackendDataSourceSlug: source,
		PipelineBackendRepo: "github.com/acme/pipelines", PipelineBackendTrackedBranch: "main", PipelineBackendPipelineDir: "pipelines",
	}))
	require.ErrorIs(t, projects.NewRepository().BindGitHubProposalAuthority(ctx, pool, projects.BindProposalAuthorityParams{
		OrgSlug: otherOrg, ProjectSlug: defaultProjectSlug, DataSourceSlug: source, CredentialSlug: authority.CredentialSlug, Authority: authority.Authority,
	}), projects.ErrPipelineBackendDataSourceUnavailable)

	_, err = svc.PublishDraft(ctx, org, defaultProjectSlug, "synthetic", member, model.UserEventActor(member), canonical.Summary.CurrentVersionSpecHash, false)
	require.NoError(t, err)
	queued = producer.publishArgs
	require.NoError(t, svc.AuthorizeProposalPublish(ctx, queued))

	// A credential replacement followed by attachment creates a new authority; old queued work stays denied after switching back.
	_, err = pool.Exec(ctx, `INSERT INTO credentials(organization_id,slug,kind,credential_type,status,encrypted_payload) VALUES($1,'replacement','static_secret','github','active',''::bytea)`, orgID)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE data_sources SET credential_id=(SELECT id FROM credentials WHERE organization_id=$1 AND slug='replacement') WHERE organization_id=$1`, orgID)
	require.NoError(t, err)
	require.ErrorIs(t, svc.AuthorizeProposalPublish(ctx, queued), pipelinesvc.ErrPipelineProposalAuthorityDenied)
	for _, credential := range []slug.Slug{"replacement", "github-pipelines-credential"} {
		_, err = pool.Exec(ctx, `UPDATE data_sources SET credential_id=(SELECT id FROM credentials WHERE organization_id=$1 AND slug=$2) WHERE organization_id=$1`, orgID, credential)
		require.NoError(t, err)
		authority.CredentialSlug = credential
		_, err = projectsService.SetProjectPipelineBackend(ctx, org, defaultProjectSlug, params)
		require.NoError(t, err)
		rebound, err := store.ResolveProposalAuthority(ctx, org, defaultProjectSlug)
		require.NoError(t, err)
		require.NotEqual(t, bound.ID, rebound.ID)
		require.ErrorIs(t, svc.AuthorizeProposalPublish(ctx, queued), pipelinesvc.ErrPipelineProposalAuthorityDenied)
		_, err = svc.PublishDraft(ctx, org, defaultProjectSlug, "synthetic", member, model.UserEventActor(member), canonical.Summary.CurrentVersionSpecHash, false)
		require.ErrorIs(t, err, pipelinesvc.ErrPipelineProposalAuthorityDenied)
	}
}

type githubBackendSnapshot struct{ files map[string][]byte }

func (s *githubBackendSnapshot) ExecuteGitSourceSnapshot(context.Context, pipelinegit.RemoteSourceRequest) (*pipelinegit.RemoteSourceSnapshot, error) {
	repo, commit := "https://github.com/acme/pipelines.git", "abc123"
	return &pipelinegit.RemoteSourceSnapshot{Files: s.files, SourceRepo: &repo, LastAppliedCommit: &commit}, nil
}

type githubBackendManager struct{}

func (githubBackendManager) ValidateRepository(context.Context, slug.Slug, slug.Slug, string) error {
	return nil
}

func (githubBackendManager) BootstrapRepository(context.Context, pipelinegit.RepositoryBootstrapOperation) (*pipelinegit.RepositoryBootstrapResult, error) {
	panic("unexpected bootstrap")
}

func (githubBackendManager) DeleteRepository(context.Context, pipelinegit.RepositoryBootstrapOperation) error {
	panic("unexpected delete")
}

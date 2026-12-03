package e2e

import (
	"context"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkDelegatedGitBranchCalls(t *testing.T, db *pgxpool.Pool, lifecycle *pipelinesvc.ProposalLifecycle,
	draft func(*testing.T) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]),
	create func(*testing.T, string) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]),
) {
	t.Helper()
	pinProposalFixtureDNS(t)
	base, fixtureGit, fixtureRepo := installProposalGitFixture(t, "https://github.com/synthetic/pipelines.git")
	stack := datasourcee2e.NewStack(t, db)
	ctx := t.Context()
	const sourceSlug = "proposal-plain-git"
	credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: sourceSlug},
		CredentialType: credentialssvc.StaticCredentialTypeGit,
		PlaintextJSON:  []byte(`{"auth_type":"https","username":"synthetic","token":"synthetic-plain-git-token"}`),
	})
	require.NoError(t, err)
	const config = `{"repo_url":"https://github.com/synthetic/pipelines.git","default_branch":"main"}`
	_, err = db.Exec(ctx, `INSERT INTO data_sources (id,organization_id,credential_id,name,slug,type,is_active,config)
		SELECT 949,10,c.id,'Synthetic Git',$1,'git',true,$2 FROM credentials c WHERE c.organization_id=10 AND c.slug=$3`,
		sourceSlug, config, credential.Slug)
	require.NoError(t, err)
	_, err = db.Exec(ctx, "UPDATE pipeline_specs SET last_applied_commit=$1 WHERE id=940", base)
	require.NoError(t, err)
	projectRepo := projects.NewRepository()
	require.NoError(t, projectRepo.SetPipelineBackend(ctx, db, &projects.SetPipelineBackendParams{
		OrgSlug: "first", Slug: "visible", PipelineBackendDataSourceSlug: sourceSlug,
		PipelineBackendRepo: "github.com/synthetic/pipelines", PipelineBackendTrackedBranch: "main", PipelineBackendPipelineDir: "pipelines",
	}))
	binding := projects.BindProposalAuthorityParams{OrgSlug: "first", ProjectSlug: "visible", DataSourceSlug: sourceSlug}
	require.NoError(t, projectRepo.RevokeChangedProposalAuthority(ctx, db, binding))
	require.NoError(t, projectRepo.BindGitBranchProposalAuthority(ctx, db, binding))

	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 15*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch, 15*time.Second,
		connector.NewConnector, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, isolated.Close()) })
	source := stack.ServiceWithConfig(t, datasourcee2e.ServiceConfig{})
	remote, err := pipelinegit.NewRemoteProposalExecutor(source, broker)
	require.NoError(t, err)
	files, err := pipelinegit.NewRemoteFileExecutor(source, broker)
	require.NoError(t, err)
	adapter, err := consumer.NewPipelineGitExecutor(files, remote)
	require.NoError(t, err)
	worker := consumer.NewPipelineGitPublishProposalWorker(adapter, lifecycle, lifecycle, logger)

	for _, tc := range []struct {
		name, trace string
		want        error
	}{
		{name: "revoked-before-preflight", want: pipelinegit.ErrProposalAuthorityInvalid},
		{name: "rotated-before-preflight", want: pipelinegit.ErrProposalAuthorityInvalid},
		{name: "revoked-before-fallback", trace: "ls-remote clone", want: pipelinegit.ErrProposalAuthorityInvalid},
		{name: "revoked-before-push", trace: "ls-remote clone clone", want: pipelinegit.ErrProposalAuthorityInvalid},
		{name: "unconfirmed-push", trace: "ls-remote clone clone push", want: gitprovider.ErrProposalWriteUncertain},
		{name: "creation", trace: "ls-remote clone clone push"},
		{name: "draft", trace: "ls-remote clone clone push"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var token string
			var job *river.Job[jobs.PipelineGitPublishProposalArgs]
			if tc.name == "draft" {
				token, job = draft(t)
			} else {
				token, job = create(t, "plain-"+tc.name)
			}
			require.True(t, job.Args.IsDelegatedGitBranchProposal())
			require.Equal(t, sourceSlug, job.Args.Authority.GitDataSourceSlug)
			require.Equal(t, credential.Slug.String(), job.Args.Authority.GitCredentialSlug)
			require.NotContains(t, string(job.EncodedArgs), "synthetic-plain-git-token")
			fixtureDir := t.TempDir()
			trace, gate := filepath.Join(fixtureDir, "calls"), filepath.Join(fixtureDir, "clone")
			t.Setenv("CORE_308_FIXTURE_GIT_TRACE", trace)
			if tc.name == "unconfirmed-push" {
				t.Setenv("CORE_308_FIXTURE_PUSH_UNCERTAIN", "1")
			}
			gateClone := tc.name == "revoked-before-fallback" || tc.name == "revoked-before-push"
			if gateClone {
				t.Setenv("CORE_308_FIXTURE_CLONE_GATE", gate)
				branch := job.Args.BranchName
				if tc.name == "revoked-before-push" {
					branch = "main"
				}
				t.Setenv("CORE_308_FIXTURE_CLONE_BRANCH", branch)
			}
			revoke := func() {
				_, err := db.Exec(ctx, `UPDATE mcp_oauth_grants SET revoked_at=clock_timestamp()
					WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`, oauthflow.HashState(token))
				require.NoError(t, err)
			}
			done := make(chan error, 1)
			go func() { done <- worker.Work(ctx, job) }()
			select {
			case err := <-done:
				t.Fatalf("worker finished without isolated dispatch: %v", err)
			case <-ctx.Done():
				t.Fatal("worker did not dispatch")
			case id := <-dispatch:
				require.Eventually(t, func() bool {
					var committed bool
					err := db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM execution_requests WHERE id=$1)", id).Scan(&committed)
					return err == nil && committed
				}, 5*time.Second, 10*time.Millisecond)
				switch tc.name {
				case "revoked-before-preflight":
					revoke()
				case "rotated-before-preflight":
					_, err := db.Exec(ctx, "UPDATE credentials SET updated_at=clock_timestamp() WHERE organization_id=10 AND slug=$1", credential.Slug)
					require.NoError(t, err)
				}
				processed := make(chan error, 1)
				go func() {
					_, err := isolated.Process(ctx, id)
					processed <- err
				}()
				if gateClone {
					require.Eventually(t, func() bool {
						_, err := os.Stat(gate)
						return err == nil
					}, 5*time.Second, 10*time.Millisecond)
					revoke()
					require.NoError(t, os.WriteFile(gate+".release", nil, 0o600))
				}
				require.NoError(t, <-processed)
			}
			err := <-done
			if tc.want == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.want)
				require.ErrorAs(t, err, new(*river.JobCancelError))
			}
			recorded, err := os.ReadFile(trace)
			if tc.trace == "" {
				require.ErrorIs(t, err, os.ErrNotExist)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.trace, strings.Join(strings.Fields(string(recorded)), " "))
			}
			var state, failure, proposal string
			if tc.name == "draft" {
				err = db.QueryRow(ctx, `SELECT draft_state,coalesce(failure_code,''),coalesce(proposal_id,'')
					FROM pipeline_drafts WHERE organization_id=10 AND pipeline_slug='queued-proposal'`).Scan(&state, &failure, &proposal)
			} else {
				err = db.QueryRow(ctx, `SELECT status,failure_code,coalesce(result->>'ProposalID','')
					FROM pipeline_creation_proposals WHERE organization_id=10 AND slug=$1`, job.Args.CreationSlug).Scan(&state, &failure, &proposal)
			}
			require.NoError(t, err)
			require.Empty(t, proposal)
			switch {
			case tc.want == nil:
				require.Equal(t, "branch_pushed", state)
				require.Empty(t, failure)
			case xerror.Is(tc.want, gitprovider.ErrProposalWriteUncertain):
				require.Equal(t, "publish_failed", state)
				require.Equal(t, pipelinegit.ProposalWriteUncertainCode, failure)
			default:
				require.Equal(t, "publish_failed", state)
				require.Equal(t, pipelinegit.ProposalAuthorityRevokedCode, failure)
			}
			show := exec.CommandContext(ctx, fixtureGit, "--git-dir", fixtureRepo, "show", "--end-of-options", "refs/heads/"+job.Args.BranchName+":"+job.Args.Path)
			show.Env = repostore.SanitizedGitEnv(os.Environ(), []string{"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"})
			content, err := show.Output()
			if strings.HasSuffix(tc.trace, "push") {
				require.NoError(t, err)
				require.Equal(t, job.Args.Content, content)
			} else {
				require.Error(t, err)
			}
			if tc.name == "rotated-before-preflight" {
				_, replacement := create(t, job.Args.PipelineSlug.String())
				require.NotEqual(t, job.ID, replacement.ID)
				require.NotEqual(t, job.Args.PublishAttemptID, replacement.Args.PublishAttemptID)
				require.NotEqual(t, job.Args.Authority.GitCredentialRevision, replacement.Args.Authority.GitCredentialRevision)
				require.Equal(t, job.Args.CreationSlug, replacement.Args.CreationSlug)
				require.Equal(t, job.Args.BranchName, replacement.Args.BranchName)
				require.Equal(t, job.Args.Path, replacement.Args.Path)
				require.ErrorIs(t, worker.Work(ctx, job), jobs.ErrPipelineProposalAuthorityDenied)
				require.NoError(t, db.QueryRow(ctx, `SELECT status,failure_code FROM pipeline_creation_proposals
					WHERE organization_id=10 AND slug=$1`, replacement.Args.CreationSlug).Scan(&state, &failure))
				require.Equal(t, "publish_queued", state)
				require.Empty(t, failure)
			}
		})
	}
	main := exec.CommandContext(ctx, fixtureGit, "--git-dir", fixtureRepo, "rev-parse", "refs/heads/main")
	main.Env = repostore.SanitizedGitEnv(os.Environ(), []string{"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"})
	head, err := main.Output()
	require.NoError(t, err)
	require.Equal(t, base, strings.TrimSpace(string(head)))
}

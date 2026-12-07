package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	gitlabcredential "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/gitlab"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkDelegatedGitLabPublication(t *testing.T, db *pgxpool.Pool, lifecycle *pipelinesvc.ProposalLifecycle,
	draft func(*testing.T, bool, bool) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]),
	create func(*testing.T, string) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]),
) {
	t.Helper()
	const repositoryURL = "https://gitlab.com/synthetic/pipelines"
	pinProposalFixtureDNS(t)
	base, git, repo := installProposalGitFixture(t, repositoryURL+".git")
	_, err := db.Exec(t.Context(), "UPDATE pipeline_specs SET last_applied_commit=$1 WHERE id=940", base)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.Exec(context.Background(), `
DELETE FROM pipeline_proposal_authorities WHERE organization_id=10 AND project_id=11 AND authority_source='gitlab_oauth_connection';
UPDATE pipeline_proposal_authorities SET revoked_at=NULL WHERE organization_id=10 AND project_id=11 AND data_source_id=946;
UPDATE projects SET pipeline_backend_data_source_id=946,pipeline_backend_repo='github.com/synthetic/pipelines' WHERE id=11;`)
		require.NoError(t, err)
	})
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	log := slog.New(slog.DiscardHandler)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(postgres.NewTransactionManager(db), cipher, dispatch, 15*time.Second, nil, log, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch, 15*time.Second, connector.NewConnector, log, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, isolated.Close()) })

	type publicationCase struct {
		name, trace       string
		draft, native     bool
		refresh, repoRead int32
		listed, writes    int32
		want              error
		failure           string
	}
	branchTrace := "ls-remote clone clone push"
	var uncertainDraft *river.Job[jobs.PipelineGitPublishProposalArgs]
	for _, tc := range []publicationCase{
		{name: "allowed-creation", refresh: 1, repoRead: 1, listed: 1, writes: 1, trace: branchTrace},
		{name: "allowed-draft", draft: true, refresh: 1, repoRead: 1, listed: 1, writes: 1, trace: branchTrace},
		{name: "allowed-native-draft", draft: true, native: true, refresh: 1, repoRead: 1, listed: 1, writes: 1, trace: branchTrace},
		{name: "revoked-before-renewal", want: pipelinegit.ErrProposalAuthorityInvalid, failure: pipelinegit.ProposalAuthorityRevokedCode},
		{name: "revoked-during-renewal", refresh: 1, want: pipelinegit.ErrProposalAuthorityInvalid, failure: pipelinegit.ProposalAuthorityRevokedCode},
		{name: "revoked-before-isolated-preflight", refresh: 1, repoRead: 1, want: pipelinegit.ErrProposalAuthorityInvalid, failure: pipelinegit.ProposalAuthorityRevokedCode},
		{name: "revoked-before-push", refresh: 1, repoRead: 1, trace: "ls-remote clone clone", want: pipelinegit.ErrProposalAuthorityInvalid, failure: pipelinegit.ProposalAuthorityRevokedCode},
		{name: "revoked-after-list", refresh: 1, repoRead: 1, listed: 1, trace: branchTrace, want: pipelinegit.ErrProposalAuthorityInvalid, failure: pipelinegit.ProposalAuthorityRevokedCode},
		{name: "compound-draft-loses-publish-consent-after-list", draft: true, refresh: 1, repoRead: 1, listed: 1, trace: branchTrace, want: pipelinegit.ErrProposalAuthorityInvalid, failure: pipelinegit.ProposalAuthorityRevokedCode},
		{name: "credential-changed-after-list", refresh: 1, repoRead: 1, listed: 1, trace: branchTrace, want: pipelinegit.ErrProposalAuthorityInvalid, failure: pipelinegit.ProposalAuthorityRevokedCode},
		{name: "write-rejected", refresh: 1, repoRead: 1, listed: 1, writes: 1, trace: branchTrace, want: pipelinegit.ErrProposalReviewIncomplete, failure: pipelinegit.ProposalReviewIncompleteCode},
		{name: "unconfirmed-write", draft: true, refresh: 1, repoRead: 1, listed: 1, writes: 1, trace: branchTrace, want: gitprovider.ErrProposalWriteUncertain, failure: pipelinegit.ProposalWriteUncertainCode},
		{name: "resume-exact-branch", draft: true, refresh: 1, repoRead: 1, listed: 1, writes: 1, trace: "ls-remote clone"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			if tc.name == "resume-exact-branch" {
				require.NotNil(t, uncertainDraft, "the uncertain draft fixture must run before its explicit retry")
			}
			var token string
			var job *river.Job[jobs.PipelineGitPublishProposalArgs]
			var refreshes, repoReads, lists, writes atomic.Int32
			revoke := func() {
				_, err := db.Exec(ctx, `UPDATE mcp_oauth_grants SET revoked_at=clock_timestamp()
					WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`, oauthflow.HashState(token))
				assert.NoError(t, err)
			}
			mr := func(w http.ResponseWriter) {
				assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
					"iid": 17, "source_project_id": 42, "target_project_id": 42, "source_branch": job.Args.BranchName,
					"target_branch": "main", "state": "opened", "web_url": repositoryURL + "/-/merge_requests/17",
				}))
			}
			serveProposalFixtureForHost(t, "gitlab.com", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/oauth/token":
					r.Body = http.MaxBytesReader(w, r.Body, 4096)
					assert.Equal(t, http.MethodPost, r.Method)
					assert.NoError(t, r.ParseForm())
					if r.Form.Get("grant_type") == "authorization_code" {
						_, _ = w.Write([]byte(`{"access_token":"initial-write-access","refresh_token":"initial-write-refresh","expires_in":3600,"scope":"read_user api write_repository"}`))
						return
					}
					assert.Equal(t, "refresh_token", r.Form.Get("grant_type"))
					refreshes.Add(1)
					if tc.name == "revoked-during-renewal" {
						revoke()
					}
					_, _ = w.Write([]byte(`{"access_token":"publication-access","refresh_token":"publication-refresh","expires_in":3600,"scope":"read_user api write_repository"}`))
				case "/api/v4/user":
					assert.Equal(t, "Bearer initial-write-access", r.Header.Get("Authorization"))
					_, _ = w.Write([]byte(`{"id":36,"name":"Synthetic Account","username":"synthetic"}`))
				case "/api/v4/projects/42":
					assert.Equal(t, "Bearer publication-access", r.Header.Get("Authorization"))
					repoReads.Add(1)
					_, _ = w.Write([]byte(`{"id":42,"name":"pipelines","path_with_namespace":"synthetic/pipelines","web_url":"https://gitlab.com/synthetic/pipelines","http_url_to_repo":"https://gitlab.com/synthetic/pipelines.git","default_branch":"main"}`))
				case "/api/v4/projects/42/merge_requests":
					assert.Equal(t, "Bearer publication-access", r.Header.Get("Authorization"))
					if r.Method == http.MethodGet {
						lists.Add(1)
						assert.Equal(t, job.Args.BranchName, r.URL.Query().Get("source_branch"))
						assert.Equal(t, "main", r.URL.Query().Get("target_branch"))
						switch tc.name {
						case "revoked-after-list":
							revoke()
						case "compound-draft-loses-publish-consent-after-list":
							assert.True(t, job.Args.PipelineUpdate)
							_, err := db.Exec(ctx, `UPDATE mcp_oauth_grants SET operation_scope_keys = array_remove(operation_scope_keys,$1)
WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$2)`, authorization.DelegationScopeKey(authorization.SourceDelegatedUser, "publishPipelineDraft"), oauthflow.HashState(token))
							assert.NoError(t, err)
						case "credential-changed-after-list":
							_, err := db.Exec(ctx, `UPDATE credentials SET updated_at=clock_timestamp()
								WHERE id=(SELECT credential_id FROM organization_gitlab_connections WHERE organization_id=10)`)
							assert.NoError(t, err)
						case "resume-exact-branch":
							_, _ = w.Write([]byte("["))
							mr(w)
							_, _ = w.Write([]byte("]"))
							return
						}
						_, _ = w.Write([]byte("[]"))
						return
					}
					assert.Equal(t, http.MethodPost, r.Method)
					var sent map[string]any
					assert.NoError(t, json.NewDecoder(r.Body).Decode(&sent))
					assert.Equal(t, job.Args.BranchName, sent["source_branch"])
					assert.Equal(t, "main", sent["target_branch"])
					writes.Add(1)
					switch tc.name {
					case "unconfirmed-write":
						w.WriteHeader(http.StatusBadGateway)
					case "write-rejected":
						w.WriteHeader(http.StatusForbidden)
					default:
						w.WriteHeader(http.StatusCreated)
						mr(w)
					}
				case "/api/v4/projects/42/merge_requests/17":
					assert.Equal(t, http.MethodPut, r.Method)
					assert.Equal(t, "Bearer publication-access", r.Header.Get("Authorization"))
					writes.Add(1)
					mr(w)
				default:
					t.Errorf("unexpected GitLab request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			provider, err := gitlabcredential.New(gitlabcredential.Config{
				ClientID: "synthetic-client", ClientSecret: "synthetic-client-secret", RedirectURI: "https://example.test/return", BaseURL: "https://gitlab.com",
			})
			require.NoError(t, err)
			stack := datasourcee2e.NewStack(t, db, credentialssvc.ProviderRegistry{"gitlab": provider})
			var attached bool
			require.NoError(t, db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM data_sources WHERE organization_id=10 AND slug='proposal-gitlab')").Scan(&attached))
			if !attached {
				seedGitLabProposalRepository(t, stack, true)
			}
			_, err = db.Exec(ctx, `UPDATE credential_oauth_grants
				SET scopes=ARRAY['read_user','api','write_repository'], access_token_expires_at=clock_timestamp()-interval '1 minute'
				WHERE credential_id=(SELECT credential_id FROM organization_gitlab_connections WHERE organization_id=10)`)
			require.NoError(t, err)
			projectRepo := projects.NewRepository()
			require.NoError(t, projectRepo.SetPipelineBackend(ctx, db, &projects.SetPipelineBackendParams{
				OrgSlug: "first", Slug: "visible", PipelineBackendDataSourceSlug: "proposal-gitlab",
				PipelineBackendRepo: "gitlab.com/synthetic/pipelines", PipelineBackendTrackedBranch: "main", PipelineBackendPipelineDir: "pipelines",
			}))
			bind := projects.BindProposalAuthorityParams{OrgSlug: "first", ProjectSlug: "visible", DataSourceSlug: "proposal-gitlab"}
			require.NoError(t, projectRepo.RevokeChangedProposalAuthority(ctx, db, bind))
			require.NoError(t, projectRepo.BindGitLabProposalAuthority(ctx, db, bind))

			if tc.draft {
				token, job = draft(t, tc.name != "resume-exact-branch", tc.native)
			} else {
				token, job = create(t, "gitlab-"+tc.name)
			}
			require.True(t, job.Args.IsGitLabOAuthProposal())
			require.NotContains(t, string(job.EncodedArgs), "publication-access")
			if tc.name == "unconfirmed-write" {
				uncertainDraft = job
			}
			if tc.name == "resume-exact-branch" {
				require.Equal(t, uncertainDraft.Args.BranchName, job.Args.BranchName)
				require.NotEqual(t, uncertainDraft.Args.PublishAttemptID, job.Args.PublishAttemptID)
			}
			trace := filepath.Join(t.TempDir(), "git-calls")
			t.Setenv("CORE_308_FIXTURE_GIT_TRACE", trace)
			var cloneGate string
			if tc.name == "revoked-before-push" {
				cloneGate = filepath.Join(t.TempDir(), "base-clone")
				t.Setenv("CORE_308_FIXTURE_CLONE_GATE", cloneGate)
				t.Setenv("CORE_308_FIXTURE_CLONE_BRANCH", "main")
			}
			source := stack.ServiceWithConfig(t, datasourcee2e.ServiceConfig{})
			remote, err := pipelinegit.NewRemoteProposalExecutor(source, broker)
			require.NoError(t, err)
			files, err := pipelinegit.NewRemoteFileExecutor(source, broker)
			require.NoError(t, err)
			adapter, err := consumer.NewPipelineGitExecutor(files, remote)
			require.NoError(t, err)
			worker := consumer.NewPipelineGitPublishProposalWorker(beforeProposalFixture{adapter, func() {
				if tc.name == "revoked-before-renewal" {
					revoke()
				}
			}}, lifecycle, lifecycle, log)
			done := make(chan error, 1)
			go func() { done <- worker.Work(ctx, job) }()
			var workErr error
			select {
			case id := <-dispatch:
				require.Eventually(t, func() bool {
					var committed bool
					err := db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM execution_requests WHERE id=$1)", id).Scan(&committed)
					return err == nil && committed
				}, 5*time.Second, 10*time.Millisecond)
				var kind string
				var boundJob *int64
				require.NoError(t, db.QueryRow(ctx, `SELECT req.kind, target.delegated_job_id FROM execution_requests req
					JOIN execution_proposal_targets target ON req.id=target.request_id WHERE req.id=$1`, id).Scan(&kind, &boundJob))
				if !tc.native {
					require.NotNil(t, boundJob)
					require.Equal(t, job.ID, *boundJob)
				}
				switch {
				case tc.native:
					require.Nil(t, boundJob)
					require.Equal(t, "git_scoped_gitlab_draft", kind)
				case tc.draft:
					require.Equal(t, "git_scoped_delegated_gitlab_draft", kind)
				default:
					require.Equal(t, "git_scoped_delegated_gitlab_creation", kind)
				}
				if tc.name == "revoked-before-isolated-preflight" {
					revoke()
				}
				finished := make(chan error, 1)
				go func() {
					_, err := isolated.Process(ctx, id)
					finished <- err
				}()
				if cloneGate != "" {
					require.Eventually(t, func() bool {
						_, err := os.Stat(cloneGate)
						return err == nil
					}, 5*time.Second, 10*time.Millisecond)
					revoke()
					require.NoError(t, os.WriteFile(cloneGate+".release", nil, 0o600))
				}
				require.NoError(t, <-finished)
				workErr = <-done
			case workErr = <-done:
				require.Zero(t, tc.repoRead, "worker finished before isolated dispatch: %v", workErr)
			case <-ctx.Done():
				t.Fatal("GitLab worker did not submit or finish")
			}
			if tc.want == nil {
				require.NoError(t, workErr)
			} else {
				require.ErrorIs(t, workErr, tc.want)
				require.ErrorAs(t, workErr, new(*river.JobCancelError))
			}
			require.Equal(t, tc.refresh, refreshes.Load())
			require.Equal(t, tc.repoRead, repoReads.Load())
			require.Equal(t, tc.listed, lists.Load())
			require.Equal(t, tc.writes, writes.Load())
			if tc.trace == "" {
				require.NoFileExists(t, trace)
			} else {
				raw, err := os.ReadFile(trace)
				require.NoError(t, err)
				require.Equal(t, tc.trace, strings.Join(strings.Fields(string(raw)), " "))
			}
			var status, failure, proposal string
			if tc.draft {
				require.NoError(t, db.QueryRow(ctx, `SELECT draft_state,coalesce(failure_code,''),coalesce(proposal_id,'')
					FROM pipeline_drafts WHERE organization_id=10 AND pipeline_slug='queued-proposal'`).Scan(&status, &failure, &proposal))
			} else {
				require.NoError(t, db.QueryRow(ctx, `SELECT status,failure_code,coalesce(result->>'ProposalID','')
					FROM pipeline_creation_proposals WHERE organization_id=10 AND slug=$1`, job.Args.CreationSlug).Scan(&status, &failure, &proposal))
			}
			if tc.want == nil {
				require.Equal(t, "proposal_open", status)
				require.Equal(t, "17", proposal)
			} else {
				require.Equal(t, "publish_failed", status)
				require.Empty(t, proposal)
			}
			require.Equal(t, tc.failure, failure)
			main, err := exec.CommandContext(ctx, git, "--git-dir", repo, "rev-parse", "refs/heads/main").Output()
			require.NoError(t, err)
			require.Equal(t, base, strings.TrimSpace(string(main)))
			branch, err := exec.CommandContext(ctx, git, "--git-dir", repo, "rev-parse", "--verify", "refs/heads/"+job.Args.BranchName).Output()
			if strings.Contains(tc.trace, "push") || tc.name == "resume-exact-branch" {
				require.NoError(t, err)
				require.NotEqual(t, base, strings.TrimSpace(string(branch)))
			} else {
				require.Error(t, err, "the proposal branch must not exist")
			}
		})
	}
}

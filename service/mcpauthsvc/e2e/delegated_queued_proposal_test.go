package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

type draftProposalExecutor struct {
	consumer.PipelineGitExecutor
	publish func(jobs.PipelineGitPublishProposalArgs) (*pipelinegit.ProposalResult, error)
	refresh func(jobs.PipelineGitRefreshProposalArgs) (*pipelinegit.ProposalResult, error)
}

func (e draftProposalExecutor) PublishProposal(_ context.Context, args jobs.PipelineGitPublishProposalArgs) (*pipelinegit.ProposalResult, error) {
	return e.publish(args)
}

func (e draftProposalExecutor) RefreshProposal(_ context.Context, args jobs.PipelineGitRefreshProposalArgs) (*pipelinegit.ProposalResult, error) {
	return e.refresh(args)
}

func checkQueuedDraftProposal(t *testing.T, db *pgxpool.Pool, lifecycle *pipelinesvc.ProposalLifecycle,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair, machineToken string,
	rotate func(*testing.T, string) string,
	publishNative func(*testing.T),
	server *transport.Server, tokens *mcpauthsvc.TokenService,
) {
	t.Helper()
	const path = "/organizations/first/projects/visible/pipelines/queued-proposal/draft:publish"
	const publishArgs = `{"path":{"project_slug":"visible","pipeline_slug":"queued-proposal"},"body":{}}`
	const updateTool = "propose_pipeline_update"
	const updateBody = `{"spec":{"metadata":{"name":"Synthetic compound edit"},"steps":[{"kind":"query","slug":"read","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-orders"}}]}}`
	const updateArgs = `{"path":{"project_slug":"visible","pipeline_slug":"queued-proposal"},"body":` + updateBody + `}`
	const refreshArgs = `{"path":{"project_slug":"visible","pipeline_slug":"queued-proposal"}}`
	const receipt = `{"project_slug":"visible","pipeline_slug":"queued-proposal","status":"queued"}`
	const roleID = 941
	exec := func(t *testing.T, query string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), query, args...)
		require.NoError(t, err)
	}
	exec(t, `
INSERT INTO credentials (id,organization_id,slug,kind,status,credential_type)
VALUES (945,10,'proposal-installation','static_secret','active','github');
INSERT INTO data_sources (id,organization_id,credential_id,name,slug,type,is_active,config)
VALUES (946,10,945,'Synthetic GitHub','proposal-github','github',true,'{"repository":{"id":"942"}}');
UPDATE projects SET pipeline_backend_data_source_id=946, pipeline_backend_repo='github.com/synthetic/pipelines',
    pipeline_backend_tracked_branch='main', pipeline_backend_pipeline_dir='pipelines' WHERE id=11;
INSERT INTO github_app_installations (id,organization_id,installation_id,account_id,account_login,account_type,repository_selection)
VALUES (947,10,943,944,'synthetic','Organization','selected');
INSERT INTO github_app_repositories (organization_id,installation_id,repository_id,full_name,owner_login,name)
VALUES (10,947,942,'synthetic/pipelines','synthetic','pipelines');
INSERT INTO pipeline_proposal_authorities (organization_id,project_id,data_source_id,credential_id,publication_mode,
    provider_host,provider_account_id,provider_repository_id,provider_credential_id,executing_principal_id,executing_principal_display,authority_source)
VALUES (10,11,946,945,'organization_service','github.com','944','942','943','939','synthetic[bot]','github_app_installation');
INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit)
VALUES (940,11,'queued-proposal','Synthetic proposal',
    '{"metadata":{"slug":"queued-proposal","name":"Synthetic proposal"},"steps":[{"kind":"query","slug":"read","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-orders"}}]}',
    'pipelines/queued-proposal.json','refs/heads/main',repeat('a',40));
INSERT INTO pipeline_references (id,project_id,slug,name)
VALUES (940,11,'queued-proposal','Synthetic proposal');
INSERT INTO roles (id,organization_id,name,slug) VALUES (941,10,'Proposal writer','proposal-writer');
INSERT INTO permissions (resource,action) VALUES ('pipelines','read'),('pipelines','update') ON CONFLICT DO NOTHING;
`)
	grantPermission := func(t *testing.T) {
		exec(t, `INSERT INTO role_permissions (role_id,permission_id) SELECT $1,id FROM permissions
            WHERE resource='pipelines' AND action IN ('read','update') ON CONFLICT DO NOTHING`, roleID)
	}
	grantPermission(t)
	exec(t, `INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
        VALUES (10,19,941,'resource','pipelines',940)`)
	seedDraft := func(t *testing.T) {
		exec(t, `DELETE FROM pipeline_drafts WHERE pipeline_slug='queued-proposal' AND organization_id=10;
            INSERT INTO pipeline_drafts (organization_id,project_id,pipeline_slug,member_id,spec_jsonb,draft_state)
            SELECT 10,11,slug,19,jsonb_set(spec_jsonb,'{metadata,name}','"Synthetic edit"'),'editing' FROM pipeline_specs WHERE id=940`)
	}
	writer := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
	reader := issueToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
	request(t, http.MethodPost, path, reader, "{}", http.StatusForbidden)
	request(t, http.MethodPost, path, machineToken, "{}", http.StatusForbidden)
	request(t, http.MethodPost, strings.Replace(path, "/first/", "/second/", 1), writer, "{}", http.StatusUnauthorized)
	call := newMCPFixtureCall(t, server, tokens)
	for _, token := range []string{reader, machineToken} {
		requireMCPErrorCode(t, call(token, "publish_pipeline_draft", publishArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, call(token, "refresh_pipeline_draft_proposal", refreshArgs, http.StatusOK), "AUTH_FORBIDDEN")
	}
	readDraftJob := func(t *testing.T, token, wantQueue string, submit func()) *river.Job[jobs.PipelineGitPublishProposalArgs] {
		t.Helper()
		switch {
		case token == "":
			publishNative(t)
		case submit != nil:
			submit()
		default:
			require.Contains(t, request(t, http.MethodPost, path, token, "{}", http.StatusOK), "publish_queued")
		}
		job := &river.Job[jobs.PipelineGitPublishProposalArgs]{JobRow: &rivertype.JobRow{Attempt: 1, MaxAttempts: 3}}
		require.NoError(t, db.QueryRow(t.Context(), `
            SELECT j.id,j.args,j.queue FROM river_job j JOIN pipeline_drafts d ON j.args->>'publish_attempt_id'=d.publish_attempt_id
            WHERE j.kind='pipeline_git_publish_proposal' AND d.organization_id=10 AND d.pipeline_slug='queued-proposal'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
		require.Equal(t, wantQueue, job.Queue)
		require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
		if token == "" {
			require.False(t, job.Args.Delegated)
			return job
		}
		require.True(t, job.Args.Delegated)
		require.NotContains(t, string(job.EncodedArgs), token)
		require.NotContains(t, string(job.EncodedArgs), oauthflow.HashState(token))
		operation := "publishPipelineDraft"
		if job.Args.PipelineUpdate {
			operation = authorization.OperationUpdatePipeline
		}
		var valid bool
		require.NoError(t, db.QueryRow(t.Context(), `
            SELECT q.grant_id=c.grant_id AND q.credential_hash=$2 AND q.organization_id='10' AND q.target_id='pipelines:940'
                AND q.principal_id='member:19' AND q.operation_scope_key=$3
            FROM queued_delegated_authorizations q JOIN mcp_oauth_credentials c ON c.credential_hash=$2 WHERE q.job_id=$1`,
			job.ID, oauthflow.HashState(token), authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation)).Scan(&valid))
		require.True(t, valid)
		return job
	}
	updateDraft := func(t *testing.T, token, queueName string, call mcpFixtureCall) *river.Job[jobs.PipelineGitPublishProposalArgs] {
		t.Helper()
		job := readDraftJob(t, token, queueName, func() {
			require.JSONEq(t, receipt, mcpStructuredResult(t, call(token, updateTool, updateArgs, http.StatusOK)))
		})
		require.True(t, job.Args.PipelineUpdate)
		require.Contains(t, string(job.Args.Content), "Synthetic compound edit")
		return job
	}
	t.Run("compound update binds draft and publication consent", func(t *testing.T) {
		const updatePath = "/organizations/first/projects/visible/pipelines/queued-proposal"
		dropScope := func(token, operation string) {
			exec(t, `UPDATE mcp_oauth_grants SET operation_scope_keys = array_remove(operation_scope_keys,$1)
WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$2)`,
				authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation), oauthflow.HashState(token))
		}
		readDraftName := func() string {
			var name string
			require.NoError(t, db.QueryRow(t.Context(), `SELECT spec_jsonb->'metadata'->>'name' FROM pipeline_drafts
WHERE organization_id=10 AND pipeline_slug='queued-proposal' AND member_id=19`).Scan(&name))
			return name
		}
		seedDraft(t)
		for _, token := range []string{reader, machineToken} {
			requireMCPErrorCode(t, call(token, updateTool, updateArgs, http.StatusOK), "AUTH_FORBIDDEN")
			request(t, http.MethodPut, updatePath, token, updateBody, http.StatusForbidden)
		}
		for _, stage := range []string{"savePipelineDraft", "publishPipelineDraft"} {
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			dropScope(token, stage)
			requireMCPErrorCode(t, call(token, updateTool, updateArgs, http.StatusOK), "AUTH_FORBIDDEN")
			request(t, http.MethodPut, updatePath, token, updateBody, http.StatusForbidden)
		}
		require.Equal(t, "Synthetic edit", readDraftName())
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		for _, transport := range []string{"modern MCP", "legacy MCP", "REST"} {
			seedDraft(t)
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			var job *river.Job[jobs.PipelineGitPublishProposalArgs]
			switch transport {
			case "modern MCP":
				job = updateDraft(t, token, jobs.DelegatedPipelineGitQueue, call)
			case "legacy MCP":
				job = updateDraft(t, token, jobs.DelegatedPipelineGitQueue, legacy)
			default:
				job = readDraftJob(t, token, jobs.DelegatedPipelineGitQueue, func() {
					require.Contains(t, request(t, http.MethodPut, updatePath, token, updateBody, http.StatusOK), "publish_queued")
				})
				require.True(t, job.Args.PipelineUpdate)
			}
			require.Equal(t, "Synthetic compound edit", readDraftName())
			require.NoError(t, lifecycle.RunQueuedProposal(t.Context(), job.ID, job.Args, func(context.Context) error { return nil }))
			dropScope(token, "publishPipelineDraft")
			require.ErrorIs(t, lifecycle.RunQueuedProposal(t.Context(), job.ID, job.Args, func(context.Context) error {
				t.Fatal("publication reached the provider after the grant lost its publish scope")
				return nil
			}), authorization.ErrQueuedAuthorityLost)
		}
		var canonicalName string
		require.NoError(t, db.QueryRow(t.Context(), `SELECT name FROM pipeline_specs WHERE id=940`).Scan(&canonicalName))
		require.Equal(t, "Synthetic proposal", canonicalName)
	})
	enqueueDraft := func(t *testing.T, token string) *river.Job[jobs.PipelineGitPublishProposalArgs] {
		t.Helper()
		return readDraftJob(t, token, jobs.DelegatedPipelineGitQueue, nil)
	}

	for _, tc := range []struct {
		name     string
		boundary string
		change   func(*testing.T, string, *river.Job[jobs.PipelineGitPublishProposalArgs])
	}{
		{name: "authorized", boundary: "allowed"},
		{name: "authorized retry", boundary: "allowed retry"},
		{name: "revoked grant at claim", boundary: "claim", change: func(t *testing.T, token string, _ *river.Job[jobs.PipelineGitPublishProposalArgs]) {
			exec(t, `UPDATE mcp_oauth_grants SET revoked_at=clock_timestamp()
                WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`, oauthflow.HashState(token))
		}},
		{name: "expired original credential after refresh", boundary: "claim", change: func(t *testing.T, token string, _ *river.Job[jobs.PipelineGitPublishProposalArgs]) {
			exec(t, `UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1`, oauthflow.HashState(token))
		}},
		{name: "permission removed before retry", boundary: "retry", change: func(t *testing.T, _ string, _ *river.Job[jobs.PipelineGitPublishProposalArgs]) {
			exec(t, `DELETE FROM role_permissions WHERE role_id=$1`, roleID)
			t.Cleanup(func() {
				_, err := db.Exec(context.Background(), `INSERT INTO role_permissions (role_id,permission_id) SELECT $1,id FROM permissions
                    WHERE resource='pipelines' AND action IN ('read','update') ON CONFLICT DO NOTHING`, roleID)
				require.NoError(t, err)
			})
		}},
		{name: "revoked grant during execution", boundary: "publication", change: func(t *testing.T, token string, _ *river.Job[jobs.PipelineGitPublishProposalArgs]) {
			exec(t, `UPDATE mcp_oauth_grants SET revoked_at=clock_timestamp()
                WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`, oauthflow.HashState(token))
		}},
		{name: "changed request", boundary: "claim", change: func(_ *testing.T, _ string, job *river.Job[jobs.PipelineGitPublishProposalArgs]) {
			job.Args.ProposalBody = "Changed saved request"
		}},
		{name: "edited saved draft", boundary: "claim", change: func(t *testing.T, _ string, _ *river.Job[jobs.PipelineGitPublishProposalArgs]) {
			exec(t, `UPDATE pipeline_drafts SET spec_jsonb=jsonb_set(spec_jsonb,'{metadata,name}','"Changed after queueing"')
                WHERE organization_id=10 AND pipeline_slug='queued-proposal'`)
		}},
		{name: "missing job binding", boundary: "claim", change: func(t *testing.T, _ string, job *river.Job[jobs.PipelineGitPublishProposalArgs]) {
			exec(t, `DELETE FROM queued_delegated_authorizations WHERE job_id=$1`, job.ID)
		}},
		{name: "cleared delegated marker", boundary: "claim", change: func(_ *testing.T, _ string, job *river.Job[jobs.PipelineGitPublishProposalArgs]) {
			job.Args.Delegated = false
		}},
		{name: "changed tenant", boundary: "claim", change: func(_ *testing.T, _ string, job *river.Job[jobs.PipelineGitPublishProposalArgs]) {
			job.Args.OrganizationSlug = "second"
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seedDraft(t)
			pair := issueToken(t, "first", mcpauthsvc.ConsentReadWrite)
			token := pair.AccessToken
			var submit func()
			if tc.name == "authorized" {
				submit = func() {
					call := newMCPFixtureCall(t, server, tokens)
					require.JSONEq(t, receipt, mcpStructuredResult(t, call(token, "publish_pipeline_draft", publishArgs, http.StatusOK)))
				}
			}
			job := readDraftJob(t, token, jobs.DelegatedPipelineGitQueue, submit)
			if tc.boundary == "allowed" {
				require.Equal(t, job.ID, enqueueDraft(t, token).ID)
				request(t, http.MethodPost, path, writer, "{}", http.StatusForbidden)
			}
			if tc.boundary == "claim" {
				tc.change(t, token, job)
			}
			if tc.name == "expired original credential after refresh" {
				replacement := rotate(t, pair.RefreshToken)
				require.NotEqual(t, token, replacement)
				request(t, http.MethodGet, strings.TrimSuffix(path, ":publish"), replacement, "", http.StatusOK)
				request(t, http.MethodPost, path, replacement, "{}", http.StatusForbidden)
			}
			calls := 0
			transient := xerror.Unexpected().Detail("synthetic executor unavailable")
			executor := draftProposalExecutor{publish: func(args jobs.PipelineGitPublishProposalArgs) (*pipelinegit.ProposalResult, error) {
				calls++
				if args.Authority.AuthoritySource != "github_app_installation" || args.Authority.ProviderRepositoryID != "942" {
					return nil, xerror.Unexpected().Detail("synthetic proposal received the wrong GitHub authority")
				}
				if (tc.boundary == "retry" || tc.boundary == "allowed retry") && calls == 1 {
					return nil, transient
				}
				if tc.boundary == "publication" {
					tc.change(t, token, job)
				}
				return &pipelinegit.ProposalResult{
					Provider: "github", ProposalID: "123", ProposalURL: "https://github.com/synthetic/pipelines/pull/123",
					ProposalState: "open", BranchName: args.BranchName, BranchHeadSHA: strings.Repeat("b", 40),
				}, nil
			}}
			worker := consumer.NewPipelineGitPublishProposalWorker(executor, lifecycle, lifecycle, slog.New(slog.DiscardHandler))
			var err error
			if tc.boundary == "allowed" {
				workers := river.NewWorkers()
				river.AddWorker(workers, worker)
				client, err := queue.New(db, &queue.Config{
					Logger: slog.New(slog.DiscardHandler), Workers: workers,
					Queues: map[string]river.QueueConfig{jobs.DelegatedPipelineGitQueue: {MaxWorkers: 1}},
				})
				require.NoError(t, err)
				require.NoError(t, client.Start(t.Context()))
				defer func() {
					stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					require.NoError(t, client.Stop(stop))
				}()
				require.Eventually(t, func() bool {
					var state string
					return db.QueryRow(t.Context(), `SELECT state::text FROM river_job WHERE id=$1`, job.ID).Scan(&state) == nil && state == "completed"
				}, 5*time.Second, 25*time.Millisecond)
				require.NoError(t, client.Stop(t.Context()))
			} else {
				err = worker.Work(t.Context(), job)
			}
			if tc.boundary == "retry" || tc.boundary == "allowed retry" {
				require.ErrorIs(t, err, transient)
				if tc.change != nil {
					tc.change(t, token, job)
				}
				job.Attempt++
				err = worker.Work(t.Context(), job)
			}
			if tc.boundary == "allowed" || tc.boundary == "allowed retry" {
				require.NoError(t, err)
			} else {
				switch tc.name {
				case "changed request", "missing job binding", "cleared delegated marker", "changed tenant":
					require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
				case "edited saved draft":
					require.ErrorIs(t, err, jobs.ErrPipelineProposalAuthorityDenied)
				default:
					require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
				}
				require.ErrorAs(t, err, new(*river.JobCancelError))
			}
			switch tc.boundary {
			case "claim":
				require.Zero(t, calls)
			case "allowed retry":
				require.Equal(t, 2, calls)
			default:
				require.Equal(t, 1, calls)
			}
			var proposal *string
			require.NoError(t, db.QueryRow(t.Context(), `SELECT proposal_id FROM pipeline_drafts WHERE organization_id=10 AND pipeline_slug='queued-proposal'`).Scan(&proposal))
			if tc.boundary == "allowed" || tc.boundary == "allowed retry" {
				require.NotNil(t, proposal)
				require.Equal(t, "123", *proposal)
			} else {
				require.Nil(t, proposal)
			}
		})
	}

	t.Run("delegated GitHub provider calls", func(t *testing.T) {
		checkDelegatedGitHubProviderCalls(t, db, lifecycle, seedDraft, func(t *testing.T, _ string) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]) {
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			return token, updateDraft(t, token, jobs.DelegatedPipelineGitQueue, newMCPFixtureCall(t, server, tokens))
		})
	})

	t.Run("refresh an existing proposal", func(t *testing.T) {
		seedDraft(t)
		exec(t, `UPDATE pipeline_drafts SET proposal_id='123', proposal_provider='github', proposal_state='open',
            draft_state='proposal_open' WHERE organization_id=10 AND pipeline_slug='queued-proposal'`)
		for _, change := range []string{"", "expired", "repository changed at claim", "repository changed before publication"} {
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			if change == "" {
				legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
				require.JSONEq(t, receipt, mcpStructuredResult(t, legacy(token, "refresh_pipeline_draft_proposal", refreshArgs, http.StatusOK)))
			} else {
				request(t, http.MethodPost, strings.Replace(path, "draft:publish", "draft:refresh-proposal", 1), token, "", http.StatusOK)
			}
			job := &river.Job[jobs.PipelineGitRefreshProposalArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(t.Context(), `
				SELECT j.id,j.args,j.queue FROM river_job j JOIN pipeline_drafts d ON j.args->>'refresh_attempt_id'=d.refresh_attempt_id
				WHERE j.kind='pipeline_git_refresh_proposal' AND d.organization_id=10 AND d.pipeline_slug='queued-proposal'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			require.NotEmpty(t, job.Args.RepositoryBinding)
			changeRepository := func() {
				exec(t, `UPDATE projects SET pipeline_backend_repo='https://github.com/synthetic/replacement' WHERE id=11`)
			}
			if change == "repository changed at claim" {
				changeRepository()
			}
			calls := 0
			executor := draftProposalExecutor{refresh: func(args jobs.PipelineGitRefreshProposalArgs) (*pipelinegit.ProposalResult, error) {
				calls++
				state := "closed"
				if change == "expired" {
					exec(t, `UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1`, oauthflow.HashState(token))
					state = "merged"
				}
				if change == "repository changed before publication" {
					changeRepository()
					state = "merged"
				}
				return &pipelinegit.ProposalResult{Provider: "github", ProposalID: args.ProposalID, ProposalState: state}, nil
			}}
			worker := consumer.NewPipelineGitRefreshProposalWorker(executor, lifecycle, lifecycle, slog.New(slog.DiscardHandler))
			err := worker.Work(t.Context(), job)
			if strings.HasPrefix(change, "repository changed") {
				exec(t, `UPDATE projects SET pipeline_backend_repo='github.com/synthetic/pipelines' WHERE id=11`)
			}
			if change != "" {
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			} else {
				require.NoError(t, err)
			}
			if change == "repository changed at claim" {
				require.Zero(t, calls)
			} else {
				require.Equal(t, 1, calls)
			}
			var state string
			require.NoError(t, db.QueryRow(t.Context(), `SELECT proposal_state FROM pipeline_drafts WHERE organization_id=10 AND pipeline_slug='queued-proposal'`).Scan(&state))
			require.Equal(t, "closed", state)
		}
		t.Run("isolated GitHub request", func(t *testing.T) {
			checkDelegatedGitHubProposalRefresh(t, db, lifecycle, func(t *testing.T) (string, *river.Job[jobs.PipelineGitRefreshProposalArgs]) {
				t.Helper()
				seedDraft(t)
				exec(t, `UPDATE pipeline_drafts SET proposal_id='123', proposal_provider='github', proposal_state='open',
                    draft_state='proposal_open', branch_name='bp/refresh', provider_repository_id='942'
                    WHERE organization_id=10 AND pipeline_slug='queued-proposal'`)
				token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
				request(t, http.MethodPost, strings.Replace(path, "draft:publish", "draft:refresh-proposal", 1), token, "", http.StatusOK)
				job := &river.Job[jobs.PipelineGitRefreshProposalArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, db.QueryRow(t.Context(), `SELECT j.id,j.args,j.queue FROM river_job j
                    JOIN pipeline_drafts d ON j.args->>'refresh_attempt_id'=d.refresh_attempt_id
                    WHERE j.kind='pipeline_git_refresh_proposal' AND d.organization_id=10 AND d.pipeline_slug='queued-proposal'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				return token, job
			})
		})
		t.Run("isolated GitLab OAuth renewal and request", func(t *testing.T) {
			checkDelegatedGitLabProposalRefresh(t, db, lifecycle, func(t *testing.T) (string, *river.Job[jobs.PipelineGitRefreshProposalArgs]) {
				t.Helper()
				seedDraft(t)
				exec(t, `UPDATE pipeline_drafts SET proposal_id='7', proposal_provider='gitlab', proposal_state='open',
                    draft_state='proposal_open', branch_name='bp/refresh', provider_repository_id='42'
                    WHERE organization_id=10 AND pipeline_slug='queued-proposal'`)
				token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
				request(t, http.MethodPost, strings.Replace(path, "draft:publish", "draft:refresh-proposal", 1), token, "", http.StatusOK)
				job := &river.Job[jobs.PipelineGitRefreshProposalArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, db.QueryRow(t.Context(), `SELECT j.id,j.args,j.queue FROM river_job j
                    JOIN pipeline_drafts d ON j.args->>'refresh_attempt_id'=d.refresh_attempt_id
                    WHERE j.kind='pipeline_git_refresh_proposal' AND d.organization_id=10 AND d.pipeline_slug='queued-proposal'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				return token, job
			})
		})
	})
	t.Run("create a pipeline proposal", func(t *testing.T) {
		exec(t, `
INSERT INTO permissions (resource,action) VALUES ('pipelines','create') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 941,id FROM permissions WHERE resource='pipelines' AND action='create';
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES (10,19,941,'resource','projects',11);
`)
		const creationPath = "/organizations/first/projects/visible/pipeline-creations"
		readCreationJob := func(t *testing.T, name, wantQueue string) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]) {
			t.Helper()
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			body := `{"metadata":{"slug":"` + name + `","name":"Synthetic proposal"},"steps":[{"kind":"query","slug":"read","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-orders"}}]}`
			switch name {
			case "creation-allowed", "creation-denied":
				version := "2026-07-28"
				if name == "creation-denied" {
					version = "2025-11-25"
				}
				call := newMCPFixtureCallForVersion(t, server, tokens, version)
				args := `{"path":{"project_slug":"visible"},"body":` + body + `}`
				const tool = "create_pipeline_proposal"
				reader := issueToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
				require.Contains(t, call(reader, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
				require.Contains(t, call(machineToken, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
				result := mcpStructuredResult(t, call(token, tool, args, http.StatusOK))
				var receipt struct {
					Creation string `json:"creation_slug"`
				}
				require.NoError(t, json.Unmarshal([]byte(result), &receipt))
				require.NotEmpty(t, receipt.Creation)
				require.JSONEq(t, fmt.Sprintf(`{"creation_slug":%q,"project_slug":"visible","pipeline_slug":%q,"status":"publish_queued"}`, receipt.Creation, name), result)
				getArgs := fmt.Sprintf(`{"path":{"project_slug":"visible","creation_slug":%q}}`, receipt.Creation)
				require.Contains(t, call(token, "get_pipeline_creation_proposal", getArgs, http.StatusOK), "AUTH_FORBIDDEN")
				exec(t, `
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
SELECT 10,19,941,'resource','pipeline_creations',authorization_id
FROM pipeline_creation_proposals WHERE organization_id=10 AND project_id=11 AND slug=$1`, receipt.Creation)
				found := mcpStructuredResult(t, call(token, "get_pipeline_creation_proposal", getArgs, http.StatusOK))
				require.Contains(t, found, "publish_queued")
			default:
				require.Contains(t, request(t, http.MethodPost, creationPath, token, body, http.StatusOK), "publish_queued")
			}
			job := &river.Job[jobs.PipelineGitPublishProposalArgs]{JobRow: &rivertype.JobRow{Attempt: 1, MaxAttempts: 3}}
			require.NoError(t, db.QueryRow(t.Context(), `SELECT j.id,j.args,j.queue FROM river_job j
				JOIN pipeline_creation_proposals p ON j.args->>'publish_attempt_id'=p.publish_attempt_id
				WHERE j.kind='pipeline_git_publish_proposal' AND p.organization_id=10 AND p.pipeline_slug=$1`, name).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.Equal(t, wantQueue, job.Queue)
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			return token, job
		}
		enqueue := func(t *testing.T, name string) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]) {
			t.Helper()
			return readCreationJob(t, name, jobs.DelegatedGitHubCreationQueue)
		}
		t.Run("GitLab requires a delegated publication binding", func(t *testing.T) {
			exec(t, `
INSERT INTO credentials (id,organization_id,slug,kind,status,credential_type)
VALUES (967,10,'gitlab-old-publication','static_secret','active','git');
INSERT INTO data_sources (id,organization_id,credential_id,name,slug,type,is_active,config)
VALUES (968,10,967,'Retained GitLab','gitlab-old-publication','gitlab',true,
    '{"repository":{"id":"42","name":"pipelines","full_name":"synthetic/pipelines","web_url":"https://gitlab.com/synthetic/pipelines"}}');
UPDATE projects SET pipeline_backend_data_source_id=968,pipeline_backend_repo='gitlab.com/synthetic/pipelines' WHERE id=11;
`)
			t.Cleanup(func() {
				_, err := db.Exec(context.Background(), `
DELETE FROM pipeline_proposal_authorities WHERE organization_id=10 AND project_id=11 AND data_source_id=968;
UPDATE pipeline_proposal_authorities SET revoked_at=NULL WHERE organization_id=10 AND project_id=11 AND data_source_id=946;
UPDATE projects SET pipeline_backend_data_source_id=946,pipeline_backend_repo='github.com/synthetic/pipelines' WHERE id=11;`)
				require.NoError(t, err)
			})
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			seedDraft(t)
			body := `{"metadata":{"slug":"creation-gitlab-unbound","name":"Synthetic proposal"},"steps":[{"kind":"query","slug":"read","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-orders"}}]}`
			for _, retained := range []bool{false, true} {
				if retained {
					exec(t, `
UPDATE pipeline_proposal_authorities SET revoked_at=clock_timestamp() WHERE organization_id=10 AND project_id=11 AND data_source_id=946;
INSERT INTO pipeline_proposal_authorities (organization_id,project_id,data_source_id,credential_id,publication_mode,
    provider_host,provider_account_id,provider_repository_id,provider_credential_id,executing_principal_id,executing_principal_display,authority_source)
VALUES (10,11,968,967,'organization_service','gitlab.com','36','42','967','36','Synthetic GitLab','gitlab_oauth');`)
					var visible bool
					require.NoError(t, db.QueryRow(t.Context(), `SELECT EXISTS(SELECT 1 FROM active_pipeline_proposal_authorities
						WHERE organization_id=10 AND project_id=11 AND provider_host='gitlab.com')`).Scan(&visible))
					require.True(t, visible, "retained authority must reach the delegated admission check")
				}
				require.Contains(t, request(t, http.MethodPost, path, token, "{}", http.StatusUnauthorized), "PIPELINE_PROPOSAL_AUTHORITY_DENIED")
				require.Contains(t, request(t, http.MethodPut, strings.TrimSuffix(path, "/draft:publish"), token, updateBody, http.StatusUnauthorized), "PIPELINE_PROPOSAL_AUTHORITY_DENIED")
				require.Contains(t, request(t, http.MethodPost, creationPath, token, body, http.StatusUnauthorized), "PIPELINE_PROPOSAL_AUTHORITY_DENIED")
			}
			var draftState, draftName string
			require.NoError(t, db.QueryRow(t.Context(), `SELECT draft_state,spec_jsonb->'metadata'->>'name' FROM pipeline_drafts
				WHERE organization_id=10 AND pipeline_slug='queued-proposal'`).Scan(&draftState, &draftName))
			require.Equal(t, "editing", draftState)
			require.Equal(t, "Synthetic edit", draftName)
			var jobsQueued int
			require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM river_job
				WHERE kind='pipeline_git_publish_proposal' AND args->>'data_source_slug'='gitlab-old-publication'`).Scan(&jobsQueued))
			require.Zero(t, jobsQueued)
			var creationSaved bool
			require.NoError(t, db.QueryRow(t.Context(), `SELECT EXISTS(SELECT 1 FROM pipeline_creation_proposals
				WHERE organization_id=10 AND project_id=11 AND pipeline_slug='creation-gitlab-unbound')`).Scan(&creationSaved))
			require.False(t, creationSaved)
		})
		for _, expire := range []bool{false, true} {
			name := "creation-allowed"
			if expire {
				name = "creation-denied"
			}
			token, job := enqueue(t, name)
			calls := 0
			executor := draftProposalExecutor{publish: func(args jobs.PipelineGitPublishProposalArgs) (*pipelinegit.ProposalResult, error) {
				calls++
				return &pipelinegit.ProposalResult{
					Provider: "github", ProposalID: "123", ProposalURL: "https://github.com/synthetic/pipelines/pull/123", ProposalState: "open",
					BranchName: args.BranchName, BranchHeadSHA: strings.Repeat("b", 40),
				}, nil
			}}
			if expire {
				exec(t, `UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1`, oauthflow.HashState(token))
			}
			worker := consumer.NewPipelineGitPublishProposalWorker(executor, lifecycle, lifecycle, slog.New(slog.DiscardHandler))
			err := worker.Work(t.Context(), job)
			var state string
			require.NoError(t, db.QueryRow(t.Context(), `SELECT status FROM pipeline_creation_proposals WHERE organization_id=10 AND pipeline_slug=$1`, name).Scan(&state))
			if expire {
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
				require.Zero(t, calls)
				require.Equal(t, "publish_failed", state)
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, calls)
				require.Equal(t, "proposal_open", state)
			}
		}
		t.Run("GitHub provider calls", func(t *testing.T) {
			index := 0
			checkDelegatedGitHubProviderCalls(t, db, lifecycle, nil, func(t *testing.T, change string) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]) {
				if change == "file-exists" {
					return enqueue(t, "creation-existing")
				}
				index++
				return enqueue(t, "creation-provider-"+strconv.Itoa(index))
			})
		})
		t.Run("explicit retry pins the new credential and retires the old attempt", func(t *testing.T) {
			const name = "creation-retry-binding"
			_, original := enqueue(t, name)
			exec(t, `UPDATE credentials SET updated_at=clock_timestamp() WHERE id=945`)
			calls := 0
			executor := draftProposalExecutor{publish: func(args jobs.PipelineGitPublishProposalArgs) (*pipelinegit.ProposalResult, error) {
				calls++
				return &pipelinegit.ProposalResult{Provider: "github", ProposalID: "123", ProposalState: "open", BranchName: args.BranchName}, nil
			}}
			worker := consumer.NewPipelineGitPublishProposalWorker(executor, lifecycle, lifecycle, slog.New(slog.DiscardHandler))
			require.ErrorIs(t, worker.Work(t.Context(), original), jobs.ErrPipelineProposalAuthorityDenied)
			_, replacement := enqueue(t, name)
			require.NotEqual(t, original.ID, replacement.ID)
			require.NotEqual(t, original.Args.PublishAttemptID, replacement.Args.PublishAttemptID)
			require.Equal(t, original.Args.CreationSlug, replacement.Args.CreationSlug)
			require.Equal(t, original.Args.BranchName, replacement.Args.BranchName)
			require.Equal(t, original.Args.Path, replacement.Args.Path)
			require.NotEqual(t, original.Args.GitHubBinding.CredentialRevision, replacement.Args.GitHubBinding.CredentialRevision)
			require.ErrorIs(t, worker.Work(t.Context(), original), jobs.ErrPipelineProposalAuthorityDenied)
			require.Zero(t, calls)
			require.NoError(t, worker.Work(t.Context(), replacement))
			require.Equal(t, 1, calls)
		})
		t.Run("retire a creation on the pre-upgrade queue", func(t *testing.T) {
			const name = "creation-legacy-queue"
			_, job := enqueue(t, name)
			job.Queue = jobs.DelegatedPipelineGitQueue
			executor := draftProposalExecutor{publish: func(jobs.PipelineGitPublishProposalArgs) (*pipelinegit.ProposalResult, error) {
				t.Error("legacy creation queue reached the executor")
				return nil, pipelinegit.ErrProposalAuthorityInvalid
			}}
			worker := consumer.NewPipelineGitPublishProposalWorker(executor, lifecycle, lifecycle, slog.New(slog.DiscardHandler))
			require.ErrorIs(t, worker.Work(t.Context(), job), pipelinegit.ErrProposalAuthorityInvalid)
			var failure string
			require.NoError(t, db.QueryRow(t.Context(), `SELECT failure_code FROM pipeline_creation_proposals WHERE organization_id=10 AND pipeline_slug=$1`, name).Scan(&failure))
			require.Equal(t, pipelinegit.ProposalAuthorityRevokedCode, failure)
		})
		t.Run("isolated GitLab publication", func(t *testing.T) {
			checkDelegatedGitLabPublication(t, db, lifecycle,
				func(t *testing.T, reseed, native bool) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]) {
					if reseed {
						seedDraft(t)
					}
					var token string
					if !native {
						token = issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
					}
					if native || !reseed {
						return token, readDraftJob(t, token, jobs.GitLabProposalQueue, nil)
					}
					return token, updateDraft(t, token, jobs.GitLabProposalQueue, newMCPFixtureCall(t, server, tokens))
				},
				func(t *testing.T, name string) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]) {
					return readCreationJob(t, name, jobs.GitLabProposalQueue)
				})
		})
		t.Run("plain Git draft and creation provider calls", func(t *testing.T) {
			checkDelegatedGitBranchCalls(t, db, lifecycle,
				func(t *testing.T) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]) {
					seedDraft(t)
					token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
					return token, updateDraft(t, token, jobs.DelegatedGitBranchProposalQueue, newMCPFixtureCall(t, server, tokens))
				},
				func(t *testing.T, name string) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]) {
					return readCreationJob(t, name, jobs.DelegatedGitBranchProposalQueue)
				})
		})
	})
}

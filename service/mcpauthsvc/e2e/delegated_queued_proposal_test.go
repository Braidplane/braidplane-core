package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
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
) {
	t.Helper()
	const path = "/organizations/first/projects/visible/pipelines/queued-proposal/draft:publish"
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
	enqueueDraft := func(t *testing.T, token string) *river.Job[jobs.PipelineGitPublishProposalArgs] {
		t.Helper()
		require.Contains(t, request(t, http.MethodPost, path, token, "{}", http.StatusOK), "publish_queued")
		job := &river.Job[jobs.PipelineGitPublishProposalArgs]{JobRow: &rivertype.JobRow{Attempt: 1, MaxAttempts: 3}}
		require.NoError(t, db.QueryRow(t.Context(), `
            SELECT j.id,j.args,j.queue FROM river_job j JOIN pipeline_drafts d ON j.args->>'publish_attempt_id'=d.publish_attempt_id
            WHERE j.kind='pipeline_git_publish_proposal' AND d.organization_id=10 AND d.pipeline_slug='queued-proposal'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
		require.Equal(t, jobs.DelegatedPipelineGitQueue, job.Queue)
		require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
		require.True(t, job.Args.Delegated)
		require.NotContains(t, string(job.EncodedArgs), token)
		require.NotContains(t, string(job.EncodedArgs), oauthflow.HashState(token))
		var valid bool
		require.NoError(t, db.QueryRow(t.Context(), `
            SELECT q.grant_id=c.grant_id AND q.credential_hash=$2 AND q.organization_id='10' AND q.target_id='pipelines:940'
                AND q.principal_id='member:19' AND q.operation_scope_key LIKE 'publishPipelineDraft:%'
            FROM queued_delegated_authorizations q JOIN mcp_oauth_credentials c ON c.credential_hash=$2 WHERE q.job_id=$1`,
			job.ID, oauthflow.HashState(token)).Scan(&valid))
		require.True(t, valid)
		return job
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
			job := enqueueDraft(t, token)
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
		checkDelegatedGitHubProviderCalls(t, db, lifecycle, seedDraft, func(t *testing.T) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]) {
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			return token, enqueueDraft(t, token)
		})
	})

	t.Run("refresh an existing proposal", func(t *testing.T) {
		seedDraft(t)
		exec(t, `UPDATE pipeline_drafts SET proposal_id='123', proposal_provider='github', proposal_state='open',
            draft_state='proposal_open' WHERE organization_id=10 AND pipeline_slug='queued-proposal'`)
		for _, change := range []string{"", "expired", "repository changed at claim", "repository changed before publication"} {
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			request(t, http.MethodPost, strings.Replace(path, "draft:publish", "draft:refresh-proposal", 1), token, "", http.StatusOK)
			job := &river.Job[jobs.PipelineGitRefreshProposalArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(t.Context(), `
                SELECT j.id,j.args FROM river_job j JOIN pipeline_drafts d ON j.args->>'refresh_attempt_id'=d.refresh_attempt_id
                WHERE j.kind='pipeline_git_refresh_proposal' AND d.organization_id=10 AND d.pipeline_slug='queued-proposal'`).Scan(&job.ID, &job.EncodedArgs))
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
	})
	t.Run("create a pipeline proposal", func(t *testing.T) {
		exec(t, `
INSERT INTO permissions (resource,action) VALUES ('pipelines','create') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 941,id FROM permissions WHERE resource='pipelines' AND action='create';
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES (10,19,941,'resource','projects',11);
`)
		const creationPath = "/organizations/first/projects/visible/pipeline-creations"
		for _, expire := range []bool{false, true} {
			name := "creation-allowed"
			if expire {
				name = "creation-denied"
			}
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			body := `{"metadata":{"slug":"` + name + `","name":"Synthetic proposal"},"steps":[{"kind":"query","slug":"read","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-orders"}}]}`
			require.Contains(t, request(t, http.MethodPost, creationPath, token, body, http.StatusOK), "publish_queued")
			job := &river.Job[jobs.PipelineGitPublishProposalArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(t.Context(), `
                SELECT j.id,j.args FROM river_job j JOIN pipeline_creation_proposals p ON j.args->>'publish_attempt_id'=p.publish_attempt_id
                WHERE j.kind='pipeline_git_publish_proposal' AND p.organization_id=10 AND p.pipeline_slug=$1`, name).Scan(&job.ID, &job.EncodedArgs))
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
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
	})
}

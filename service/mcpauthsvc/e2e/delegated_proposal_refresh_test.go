package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkDelegatedGitHubProposalRefresh(t *testing.T, db *pgxpool.Pool, lifecycle *pipelinesvc.ProposalLifecycle,
	enqueue func(*testing.T) (string, *river.Job[jobs.PipelineGitRefreshProposalArgs]),
) {
	t.Helper()
	pinProposalFixtureDNS(t)
	executorDB := proposalExecutorPool(t, db)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	dispatch := make(proposalDispatchFixture, 1)
	txm := postgres.NewTransactionManager(db)
	broker, err := executionbroker.New(txm, cipher, dispatch, 15*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(executorDB), cipher, dispatch, 15*time.Second, connector.NewConnector, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, isolated.Close()) })

	for _, tc := range []struct {
		change      string
		mints, gets int32
		want        error
	}{
		{change: "allowed", mints: 1, gets: 1},
		{change: "legacy queue", want: authorization.ErrQueuedAuthorityLost},
		{change: "credential rotated before mint", want: authorization.ErrQueuedAuthorityLost},
		{change: "revoked during mint", mints: 1, want: authorization.ErrQueuedAuthorityLost},
		{change: "revoked before isolated dispatch", mints: 1, want: authorization.ErrQueuedAuthorityLost},
		{change: "revoked during lookup", mints: 1, gets: 1, want: authorization.ErrQueuedAuthorityLost},
		{change: "provider returned another repository", mints: 1, gets: 1, want: authorization.ErrQueuedAuthorityLost},
		{change: "partial response", mints: 1, gets: 1, want: xerror.ExecutionUnavailable()},
	} {
		t.Run(tc.change, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			token, job := enqueue(t)
			require.Equal(t, jobs.DelegatedPipelineGitRefreshQueue, job.Queue)
			require.NotEmpty(t, job.Args.CredentialVersion)
			require.Equal(t, "942", job.Args.ProviderRepositoryID)
			revoke := func() {
				_, err := db.Exec(ctx, `UPDATE mcp_oauth_grants SET revoked_at=clock_timestamp()
                    WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`, oauthflow.HashState(token))
				assert.NoError(t, err)
			}
			switch tc.change {
			case "legacy queue":
				job.Queue = jobs.DelegatedPipelineGitQueue
			case "credential rotated before mint":
				_, err := db.Exec(ctx, "UPDATE credentials SET updated_at=clock_timestamp() WHERE id=945")
				require.NoError(t, err)
			}
			var mints, gets atomic.Int32
			provider := githubTokenFixture{readOnly: true, mint: func(installation int64, repositories []int64) {
				mints.Add(1)
				assert.Equal(t, int64(943), installation)
				assert.Equal(t, []int64{942}, repositories)
				if tc.change == "revoked during mint" {
					revoke()
				}
			}}
			apps, err := githubappsvc.New(txm, githubapps.New(), provider, eventtest.NewProducer(nil), "")
			require.NoError(t, err)
			source := datasourcee2e.NewStack(t, db).ServiceWithConfig(t, datasourcee2e.ServiceConfig{GitHubApps: apps})
			remote, err := pipelinegit.NewRemoteProposalExecutor(source, broker)
			require.NoError(t, err)
			files, err := pipelinegit.NewRemoteFileExecutor(source, broker)
			require.NoError(t, err)
			adapter, err := consumer.NewPipelineGitExecutor(files, remote)
			require.NoError(t, err)
			worker := consumer.NewPipelineGitRefreshProposalWorker(adapter, lifecycle, lifecycle, logger)

			serveProposalFixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gets.Add(1)
				assert.Equal(t, "api.github.com", r.Host)
				assert.Equal(t, "/repos/synthetic/pipelines/pulls/123", r.URL.Path)
				assert.Equal(t, http.MethodGet, r.Method)
				assert.Equal(t, "Bearer "+proposalFixtureToken, r.Header.Get("Authorization"))
				w.Header().Set("Content-Type", "application/json")
				if tc.change == "partial response" {
					w.Header().Set("Content-Length", "500")
				}
				repositoryID := 942
				if tc.change == "provider returned another repository" {
					repositoryID++
				}
				if tc.change == "revoked during lookup" {
					revoke()
				}
				assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
					"number": 123, "state": "closed", "merged": true, "html_url": "https://github.com/synthetic/pipelines/pull/123",
					"base": map[string]any{"repo": map[string]any{"id": repositoryID}},
					"head": map[string]any{"ref": "bp/refresh", "sha": "test-head"},
				}))
			}))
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
				if tc.change == "revoked before isolated dispatch" {
					revoke()
				}
				_, err := isolated.Process(ctx, id)
				require.NoError(t, err)
				workErr = <-done
			case workErr = <-done:
			case <-ctx.Done():
				t.Fatal("proposal refresh did not submit or finish")
			}
			state := "open"
			if tc.want == nil {
				require.NoError(t, workErr)
				state = "merged"
			} else {
				require.ErrorIs(t, workErr, tc.want)
			}
			require.Equal(t, tc.mints, mints.Load())
			require.Equal(t, tc.gets, gets.Load())
			var got, attempt string
			require.NoError(t, db.QueryRow(ctx, `SELECT proposal_state,coalesce(refresh_attempt_id,'') FROM pipeline_drafts
                WHERE organization_id=10 AND pipeline_slug='queued-proposal'`).Scan(&got, &attempt))
			require.Equal(t, state, got)
			require.Empty(t, attempt)
		})
	}
}

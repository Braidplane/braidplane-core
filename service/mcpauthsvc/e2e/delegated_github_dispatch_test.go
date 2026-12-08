package e2e

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/dns/dnsmessage"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

const proposalFixtureToken = "synthetic-github-installation-token"

type githubTokenFixture struct {
	githubappsvc.Provider
	mint     func(int64, []int64)
	readOnly bool
}

func (f githubTokenFixture) InstallationToken(_ context.Context, installation int64, repositories []int64) (githubappsvc.InstallationToken, error) {
	f.mint(installation, repositories)
	if f.readOnly {
		return githubappsvc.InstallationToken{Token: proposalFixtureToken, ExpiresAt: time.Now().Add(time.Hour), PullRequestsPermission: "read"}, nil
	}
	return githubappsvc.InstallationToken{
		Token: proposalFixtureToken, ExpiresAt: time.Now().Add(time.Hour), ContentsPermission: "write",
		PullRequestsPermission: "write", PrincipalID: 939, PrincipalLogin: "synthetic[bot]",
	}, nil
}

type proposalDispatchFixture chan uuid.UUID

func (f proposalDispatchFixture) Dispatch(_ context.Context, _ postgres.DBTX, id uuid.UUID) error {
	f <- id
	return nil
}

type beforeProposalFixture struct {
	consumer.PipelineGitExecutor
	before func()
}

func (f beforeProposalFixture) PublishProposal(ctx context.Context, args jobs.PipelineGitPublishProposalArgs) (*pipelinegit.ProposalResult, error) {
	f.before()
	return f.PipelineGitExecutor.PublishProposal(ctx, args)
}

func checkDelegatedGitHubProviderCalls(t *testing.T, db *pgxpool.Pool, lifecycle *pipelinesvc.ProposalLifecycle,
	seed func(*testing.T), enqueue func(*testing.T, string) (string, *river.Job[jobs.PipelineGitPublishProposalArgs]),
) {
	t.Helper()
	pinProposalFixtureDNS(t)
	base, fixtureGit, fixtureRepo := installProposalGitFixture(t, "https://github.com/synthetic/pipelines.git")
	_, err := db.Exec(t.Context(), "UPDATE pipeline_specs SET last_applied_commit=$1 WHERE id=940", base)
	require.NoError(t, err)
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

	type providerCase struct {
		name, change      string
		mint, read, posts int32
		want              error
	}
	cases := []providerCase{
		{name: "allows the exact saved write", mint: 1, read: 1, posts: 1},
		{name: "revoked after claim before token mint", change: "before-mint", want: pipelinegit.ErrProposalAuthorityInvalid},
		{name: "installation replaced after claim", change: "installation-before-mint", want: pipelinegit.ErrProposalAuthorityInvalid},
		{name: "credential replaced after claim", change: "credential-before-mint", want: pipelinegit.ErrProposalAuthorityInvalid},
		{name: "revoked during mint before token release", change: "during-mint", mint: 1, want: pipelinegit.ErrProposalAuthorityInvalid},
		{name: "revoked after GitHub lookup before proposal POST", change: "after-read", mint: 1, read: 1, want: pipelinegit.ErrProposalAuthorityInvalid},
		{name: "credential changed after GitHub lookup", change: "credential-after-read", mint: 1, read: 1, want: pipelinegit.ErrProposalAuthorityInvalid},
		{name: "saved request changed after GitHub lookup", change: "request-after-read", mint: 1, read: 1, want: pipelinegit.ErrProposalAuthorityInvalid},
		{name: "proposal POST has an uncertain outcome", change: "uncertain", mint: 1, read: 1, posts: 1, want: gitprovider.ErrProposalWriteUncertain},
	}
	if seed == nil {
		cases = append(cases, providerCase{name: "existing file stays on the base branch", change: "file-exists", mint: 1, want: pipelinegit.ErrCreationTargetExists})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			if seed != nil {
				seed(t)
			}
			token, job := enqueue(t, tc.change)
			require.NotNil(t, job.Args.GitHubBinding)
			var releasedBefore int
			const releasedSQL = `SELECT count(*) FROM events WHERE organization_id=10
				AND metadata->>'operation'='github_app' AND metadata->>'outcome'='released'`
			require.NoError(t, db.QueryRow(ctx, releasedSQL).Scan(&releasedBefore))
			revoke := func() {
				_, err := db.Exec(ctx, `UPDATE mcp_oauth_grants SET revoked_at=clock_timestamp()
					WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`, oauthflow.HashState(token))
				assert.NoError(t, err)
			}
			changeCredential := func() {
				_, err := db.Exec(ctx, "UPDATE credentials SET updated_at=clock_timestamp() WHERE id=945")
				assert.NoError(t, err)
			}

			var mints, reads, posts atomic.Int32
			provider := githubTokenFixture{mint: func(installation int64, repositories []int64) {
				mints.Add(1)
				assert.Equal(t, int64(943), installation)
				assert.Equal(t, []int64{942}, repositories)
				if tc.change == "during-mint" {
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
			worker := consumer.NewPipelineGitPublishProposalWorker(beforeProposalFixture{adapter, func() {
				switch tc.change {
				case "before-mint":
					revoke()
				case "installation-before-mint":
					if _, err := db.Exec(ctx, "UPDATE github_app_installations SET installation_id=948 WHERE id=947"); err != nil {
						t.Errorf("change synthetic installation: %v", err)
					}
				case "credential-before-mint":
					changeCredential()
				}
			}}, lifecycle, lifecycle, logger)

			serveProposalFixture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "api.github.com", r.Host)
				assert.Equal(t, "/repos/synthetic/pipelines/pulls", r.URL.Path)
				assert.Equal(t, "Bearer "+proposalFixtureToken, r.Header.Get("Authorization"))
				w.Header().Set("Content-Type", "application/json")
				switch r.Method {
				case http.MethodGet:
					reads.Add(1)
					assert.Equal(t, "synthetic:"+job.Args.BranchName, r.URL.Query().Get("head"))
					assert.Equal(t, "main", r.URL.Query().Get("base"))
					switch tc.change {
					case "after-read":
						revoke()
					case "credential-after-read":
						changeCredential()
					case "request-after-read":
						var err error
						if job.Args.CreationSlug == "" {
							_, err = db.Exec(ctx, `UPDATE river_job SET args=jsonb_set(args, '{proposal_body}', '"changed"') WHERE id=$1`, job.ID)
						} else {
							_, err = db.Exec(ctx, `UPDATE pipeline_creation_proposals SET request=jsonb_set(request, '{proposal_body}', '"changed"') WHERE organization_id=10 AND slug=$1`, job.Args.CreationSlug)
						}
						assert.NoError(t, err)
					}
					_, _ = w.Write([]byte("[]"))
				case http.MethodPost:
					posts.Add(1)
					var sent map[string]string
					assert.NoError(t, json.NewDecoder(r.Body).Decode(&sent))
					assert.Equal(t, map[string]string{"head": job.Args.BranchName, "base": "main", "title": job.Args.ProposalTitle, "body": job.Args.ProposalBody}, sent)
					if tc.change == "uncertain" {
						w.WriteHeader(http.StatusBadGateway)
						_, _ = w.Write([]byte(`{"message":"synthetic private response "}`))
						return
					}
					w.WriteHeader(http.StatusCreated)
					assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
						"number": 123, "html_url": "https://github.com/synthetic/pipelines/pull/123", "state": "open",
						"head": map[string]any{"ref": job.Args.BranchName},
						"base": map[string]any{"ref": "main", "repo": map[string]int{"id": 942}},
					}))
				default:
					t.Errorf("unexpected GitHub HTTP method %q", r.Method)
					w.WriteHeader(http.StatusMethodNotAllowed)
				}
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
				_, err := isolated.Process(ctx, id)
				require.NoError(t, err)
				workErr = <-done
			case workErr = <-done:
			case <-ctx.Done():
				t.Fatal("proposal worker did not submit or finish")
			}
			if tc.want == nil {
				require.NoError(t, workErr)
			} else {
				require.ErrorIs(t, workErr, tc.want)
				require.ErrorAs(t, workErr, new(*river.JobCancelError))
			}
			require.Equal(t, tc.mint, mints.Load())
			require.Equal(t, tc.read, reads.Load())
			require.Equal(t, tc.posts, posts.Load())
			var releasedAfter int
			require.NoError(t, db.QueryRow(ctx, releasedSQL).Scan(&releasedAfter))
			releases := tc.read
			if tc.change == "file-exists" {
				releases = 1
			}
			require.EqualValues(t, releases, releasedAfter-releasedBefore)
			if tc.change == "installation-before-mint" {
				_, err := db.Exec(ctx, "UPDATE github_app_installations SET installation_id=943 WHERE id=947")
				require.NoError(t, err)
			}
			var proposal, failure, message string
			if job.Args.CreationSlug == "" {
				require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(proposal_id,''),coalesce(failure_code,''),coalesce(failure_message,'')
					FROM pipeline_drafts WHERE organization_id=10 AND pipeline_slug='queued-proposal'`).Scan(&proposal, &failure, &message))
			} else {
				var status string
				require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(result->>'ProposalID',''),failure_code,status
					FROM pipeline_creation_proposals WHERE organization_id=10 AND slug=$1`, job.Args.CreationSlug).Scan(&proposal, &failure, &status))
				if tc.want == nil {
					require.Equal(t, "proposal_open", status)
				} else {
					require.Equal(t, "publish_failed", status)
				}
				show := exec.CommandContext(ctx, fixtureGit, "--git-dir", fixtureRepo,
					"show", "--end-of-options", "refs/heads/"+job.Args.BranchName+":"+job.Args.Path)
				show.Env = repostore.SanitizedGitEnv(os.Environ(), []string{"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"})
				content, err := show.Output()
				if tc.read == 0 {
					require.Error(t, err, "denied authority must leave no proposal branch")
				} else {
					require.NoError(t, err, "keep the pushed branch available for recovery")
					require.Equal(t, job.Args.Content, content)
				}
			}
			switch {
			case tc.want == nil:
				require.Equal(t, "123", proposal)
				require.Empty(t, failure)
			case xerror.Is(tc.want, gitprovider.ErrProposalWriteUncertain):
				require.Empty(t, proposal)
				require.Equal(t, pipelinegit.ProposalWriteUncertainCode, failure)
				require.NotContains(t, message, "synthetic private response")
				require.NotContains(t, message, proposalFixtureToken)
			case xerror.Is(tc.want, pipelinegit.ErrCreationTargetExists):
				require.Empty(t, proposal)
				require.Equal(t, "target_file_exists", failure)
			default:
				require.Empty(t, proposal)
				require.Equal(t, pipelinegit.ProposalAuthorityRevokedCode, failure)
			}
		})
	}
}

func proposalExecutorPool(t *testing.T, db *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	return proposalExecutorPoolWithContext(t, t.Context(), db)
}

func proposalExecutorPoolWithContext(t *testing.T, ctx context.Context, db *pgxpool.Pool) *pgxpool.Pool {
	t.Helper()
	_, err := db.Exec(ctx, `
	CREATE ROLE core_308_fixture_executor NOLOGIN;
	GRANT USAGE ON SCHEMA public TO core_308_fixture_executor;
	GRANT EXECUTE ON FUNCTION public.claim_execution_request(uuid,boolean), public.heartbeat_execution_request(uuid,uuid),
		public.complete_execution_request(uuid,uuid,bytea,boolean), public.claimed_proposal_authorization(uuid,uuid),
		public.claimed_proposal_refresh_authorization(uuid,uuid,text),
		public.claimed_git_branch_authorization(uuid,uuid,text,text),
		public.claimed_git_branch_authorization(uuid,uuid,text,text,text),
		public.claimed_odcs_source_authorization(uuid,uuid,text,text),
		public.claimed_project_git_cleanup_authorization(uuid,uuid,bigint,integer,timestamptz,jsonb,text,text),
		public.claimed_project_git_source_authorization(uuid,uuid,text,text,text,text),
		public.claimed_schema_authorization(uuid,uuid,text,text), public.claimed_saved_query_authorization(uuid,uuid,text,text),
		public.claimed_standing_schema_authorization(uuid,uuid,text,text,text,text,text,text),
		public.claimed_pipeline_connector_authorization(uuid,uuid,bigint,text,text,text,text,timestamptz,boolean,text,text),
		public.begin_retained_file(uuid,uuid,text,bigint,timestamptz),
		public.append_retained_file_chunk(uuid,uuid,text,integer,integer,bytea),
		public.seal_retained_file(uuid,uuid,text,bigint,text), public.discard_retained_file(uuid,uuid,text),
		public.read_retained_file(uuid,uuid,text,uuid), public.read_retained_file_chunk(uuid,uuid,text,uuid,integer)
		TO core_308_fixture_executor;`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), "DROP OWNED BY core_308_fixture_executor; DROP ROLE core_308_fixture_executor")
		require.NoError(t, err)
	})
	config := db.Config().Copy()
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE core_308_fixture_executor")
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	var canReadGrants bool
	require.NoError(t, pool.QueryRow(ctx, "SELECT has_table_privilege(current_user, 'mcp_oauth_grants', 'SELECT')").Scan(&canReadGrants))
	require.False(t, canReadGrants)
	return pool
}

func serveProposalFixture(t *testing.T, handler http.Handler) {
	t.Helper()
	serveProposalFixtureForHost(t, "api.github.com", handler)
}

func serveProposalFixtureForHost(t *testing.T, host string, handler http.Handler) {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	original := http.DefaultTransport
	transport := original.(*http.Transport).Clone()
	transport.Proxy = nil
	dialer := tls.Dialer{Config: server.Client().Transport.(*http.Transport).TLSClientConfig}
	transport.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != host+":443" {
			return nil, xerror.Unexpected().Detail("unexpected proposal fixture HTTP destination")
		}
		return dialer.DialContext(ctx, network, server.Listener.Addr().String())
	}
	http.DefaultTransport = transport
	t.Cleanup(func() { http.DefaultTransport = original })
}

func pinProposalFixtureDNS(t *testing.T) {
	t.Helper()
	listener, err := (&net.ListenConfig{}).ListenPacket(t.Context(), "udp4", "127.0.0.1:0")
	require.NoError(t, err)
	previous := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "udp4", listener.LocalAddr().String())
	}}
	t.Cleanup(func() {
		net.DefaultResolver = previous
		_ = listener.Close()
	})
	go func() {
		var buffer [512]byte
		for {
			n, peer, err := listener.ReadFrom(buffer[:])
			if err != nil {
				return
			}
			var req dnsmessage.Message
			if req.Unpack(buffer[:n]) != nil || len(req.Questions) != 1 {
				continue
			}
			q := req.Questions[0]
			reply := dnsmessage.Message{Header: dnsmessage.Header{ID: req.ID, Response: true}, Questions: req.Questions}
			switch q.Name.String() {
			case "github.com.", "api.github.com.", "gitlab.com.", "api.hubapi.com.", "bigquery.googleapis.com.", "oauth2.googleapis.com.":
				if q.Type == dnsmessage.TypeA {
					reply.Answers = []dnsmessage.Resource{{
						Header: dnsmessage.ResourceHeader{Name: q.Name, Class: q.Class, Type: dnsmessage.TypeA},
						Body:   &dnsmessage.AResource{A: [4]byte{93, 184, 216, 34}},
					}}
				}
			default:
				reply.RCode = dnsmessage.RCodeNameError
			}
			out, err := reply.Pack()
			if err == nil {
				_, _ = listener.WriteTo(out, peer)
			}
		}
	}()
}

func installProposalGitFixture(t *testing.T, remoteURL string) (string, string, string) {
	t.Helper()
	git, err := exec.LookPath("git")
	require.NoError(t, err)
	dir := t.TempDir()
	run := func(args ...string) string {
		cmd := exec.CommandContext(t.Context(), git, args...)
		cmd.Dir = dir
		cmd.Env = repostore.SanitizedGitEnv(os.Environ(), []string{"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"})
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
		return strings.TrimSpace(string(output))
	}
	run("init", "--initial-branch=main")
	require.NoError(t, os.Mkdir(filepath.Join(dir, "pipelines"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pipelines", "queued-proposal.json"), []byte("{}"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "pipelines", "creation-existing.pipeline.yaml"), []byte("# existing pipeline fixture\n"), 0o600))
	run("add", "pipelines")
	run("-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "-c", "commit.gpgsign=false", "commit", "-m", "synthetic base")
	base := run("rev-parse", "HEAD")
	remote := filepath.Join(t.TempDir(), "synthetic.git")
	run("clone", "--bare", ".", remote)
	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "git"), []byte(`#!/bin/bash
args=()
for arg in "$@"; do
  case "$arg" in
    "$CORE_308_FIXTURE_REMOTE") arg="$CORE_308_FIXTURE_REPO" ;;
    https://braidplane-git-capability.invalid:*) exec "$CORE_308_FIXTURE_GIT" "$@" ;;
    https://*) exit 42 ;;
  esac
  args+=("$arg")
done
case "$1" in
  ls-remote|clone|push)
    if [ -n "$CORE_308_FIXTURE_GIT_TRACE" ]; then
      echo "$1" >> "$CORE_308_FIXTURE_GIT_TRACE"
    fi
    ;;
esac
if [ "$1" = clone ] && [ -n "$CORE_308_FIXTURE_CLONE_GATE" ] &&
   [[ " $* " == *" --branch $CORE_308_FIXTURE_CLONE_BRANCH "* ]]; then
  touch "$CORE_308_FIXTURE_CLONE_GATE"
  for ((i=0; i<500; i++)); do
    if [ -f "$CORE_308_FIXTURE_CLONE_GATE.release" ]; then break; fi
    sleep 0.01
  done
fi
if [ "$1" = push ] && [ "$CORE_308_FIXTURE_PUSH_UNCERTAIN" = 1 ]; then
  "$CORE_308_FIXTURE_GIT" "${args[@]}" || exit $?
  exit 1
fi
exec "$CORE_308_FIXTURE_GIT" "${args[@]}"
`), 0o700))
	t.Setenv("CORE_308_FIXTURE_GIT", git)
	t.Setenv("CORE_308_FIXTURE_REPO", remote)
	t.Setenv("CORE_308_FIXTURE_REMOTE", remoteURL)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	return base, git, remote
}

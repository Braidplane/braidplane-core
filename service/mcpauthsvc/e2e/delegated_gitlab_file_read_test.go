package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/cgi" //nolint:gosec // Synthetic Git HTTP backend on the pinned Go toolchain.
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	gitlabcredential "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/gitlab"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func checkDelegatedGitLabFileReads(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer, queries queriessvc.Service, queryExecutor *queriessvc.ConnectorExecutor,
	pipelines pipelinesvc.Service, queuedExecutor *queriessvc.ConnectorExecutor,
	branchExecutor *datasourcessvc.GitBranchExecutor, modern, compatibility mcpFixtureCall,
	projectService *projectBackendAdoptionFixture, pipelineStore pipelinesvc.PipelineStore,
	webhooks *pipelinewebhooksvc.Service, webhookCipher crypto.CredentialCipher,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const path = "/organizations/first/data-sources/gitlab-schema-fixture"
	const scopes = "read_user read_api read_repository"
	const repoPath = "/gitlab/nested/fixture.git"
	const initialAccess, renewedAccess = "synthetic-gitlab-access", "synthetic-gitlab-renewed-access"
	const initialRefresh, renewedRefresh = "synthetic-gitlab-refresh", "synthetic-gitlab-renewed-refresh"
	const mainRow, branchRow = "gitlab-main-row", "gitlab-query-branch-row"
	ctx := t.Context()
	root := t.TempDir()
	repoDir := filepath.Join(root, repoPath)
	require.NoError(t, os.MkdirAll(repoDir, 0o700))
	gitPath, err := exec.LookPath("git")
	require.NoError(t, err)
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, gitPath, args...)
		cmd.Dir, cmd.Env = repoDir, repostore.SanitizedGitEnv(os.Environ(), nil)
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	}
	runGit("init", "--initial-branch=saved-main")
	runGit("config", "user.name", "Fixture")
	runGit("config", "user.email", "fixture@example.test")
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "sample.csv"), []byte("qualified_gitlab\n"+mainRow+"\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "sample-1.csv"), []byte("qualified_gitlab\n"+mainRow+"\n"), 0o600))
	runGit("add", "sample.csv", "sample-1.csv")
	runGit("commit", "--no-gpg-sign", "-m", "seed fixture")
	runGit("checkout", "-b", "query-main")
	require.NoError(t, os.WriteFile(filepath.Join(repoDir, "sample.csv"), []byte("qualified_gitlab\n"+branchRow+"\n"), 0o600))
	runGit("commit", "--no-gpg-sign", "-am", "seed alternate branch")
	runGit("checkout", "saved-main")
	backend := &cgi.Handler{
		Path: gitPath, Args: []string{"http-backend"},
		Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture"},
	}
	var providerHandler atomic.Pointer[http.HandlerFunc]
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler := providerHandler.Load()
		if handler == nil {
			t.Errorf("unexpected GitLab request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		(*handler)(w, r)
	}))
	t.Cleanup(server.Close)
	previousTransport := http.DefaultTransport
	http.DefaultTransport = server.Client().Transport
	t.Cleanup(func() { http.DefaultTransport = previousTransport })
	makeProvider := func(t *testing.T, baseURL string) *gitlabcredential.Adapter {
		t.Helper()
		adapter, err := gitlabcredential.New(gitlabcredential.Config{
			ClientID: "synthetic-client", ClientSecret: "synthetic-secret", RedirectURI: "https://example.test/return", BaseURL: baseURL,
		})
		require.NoError(t, err)
		return adapter
	}
	gitLab := makeProvider(t, server.URL+"/gitlab")
	previousProvider, hadProvider := providers["gitlab"]
	providers["gitlab"] = gitLab
	t.Cleanup(func() {
		if hadProvider {
			providers["gitlab"] = previousProvider
		} else {
			delete(providers, "gitlab")
		}
	})
	initial := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/gitlab/oauth/token":
			assert.Equal(t, http.MethodPost, r.Method)
			r.Body = http.MaxBytesReader(w, r.Body, 4096)
			assert.NoError(t, r.ParseForm())
			assert.Equal(t, "authorization_code", r.Form.Get("grant_type"))
			_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":%q,"expires_in":3600,"scope":%q}`, initialAccess, initialRefresh, scopes)
		case "/gitlab/api/v4/user":
			assert.Equal(t, "Bearer "+initialAccess, r.Header.Get("Authorization"))
			_, _ = w.Write([]byte(`{"id":36,"name":"Fixture Account","username":"fixture"}`))
		default:
			t.Errorf("unexpected GitLab install request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	})
	providerHandler.Store(&initial)
	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: "first"}
	_, err = stack.Credentials.CreateOrganizationGitLabConnection(ctx, credentialssvc.CreateOrganizationGitLabConnectionParams{OrganizationSlug: "first", Provider: "gitlab"})
	require.NoError(t, err)
	install, err := stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentCreate})
	require.NoError(t, err)
	_, err = stack.Credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: "synthetic-code"})
	require.NoError(t, err)
	var connectionID, credentialID int64
	require.NoError(t, db.QueryRow(ctx, "SELECT id, credential_id FROM organization_gitlab_connections WHERE organization_id=10").Scan(&connectionID, &credentialID))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := db.Exec(ctx, "DELETE FROM data_source_bindings WHERE project_environment_id=9722 AND pipeline_spec_id=9722")
		require.NoError(t, err)
		_, err = db.Exec(ctx, "DELETE FROM data_sources WHERE organization_id=10 AND slug='gitlab-schema-fixture'")
		require.NoError(t, err)
		var currentCredentialID int64
		err = db.QueryRow(ctx, "DELETE FROM organization_gitlab_connections WHERE organization_id=10 AND id=$1 RETURNING credential_id", connectionID).Scan(&currentCredentialID)
		require.NoError(t, err)
		_, err = db.Exec(ctx, "DELETE FROM credentials WHERE organization_id=10 AND id IN ($1,$2)", credentialID, currentCredentialID)
		require.NoError(t, err)
	})
	webURL := server.URL + "/gitlab/nested/fixture"
	_, err = db.Exec(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config,organization_gitlab_connection_id)
		SELECT 10,credential_id,'Managed GitLab schema fixture','gitlab-schema-fixture','gitlab',true,
			jsonb_build_object('repository',jsonb_build_object('id','42','name','fixture','full_name','nested/fixture',
			    'web_url',$1::text,'default_branch','saved-main')),id
		FROM organization_gitlab_connections WHERE organization_id=10`, webURL)
	require.NoError(t, err)
	const readStatement = `{"type":"git","operation":"read","path":"sample.csv","format":"csv"}`
	for name, statement := range map[string]string{
		"read":        readStatement,
		"branch-read": `{"type":"git","operation":"read","path":"sample.csv","format":"csv","branch":"query-main"}`,
		"write":       `{"type":"git","operation":"write","path":"sample.csv","content":[{"id":"sample"}]}`,
	} {
		data, err := json.Marshal(map[string]string{"statement": statement})
		require.NoError(t, err)
		_, err = queries.Create(ctx, "first", "gitlab-schema-fixture", model.SystemEventActor(), &queriessvc.CreateParams{Name: name, Data: data})
		require.NoError(t, err)
	}
	_, err = db.Exec(ctx, `
		INSERT INTO roles (organization_id,name,slug) VALUES (10,'GitLab schema fixture','gitlab-schema-fixture');
		INSERT INTO permissions (resource,action) VALUES ('datasources','update'),('queries','execute') ON CONFLICT DO NOTHING;
		INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
			WHERE r.organization_id=10 AND r.slug='gitlab-schema-fixture' AND (p.resource,p.action) IN (('datasources','update'),('queries','execute'));
		INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
			SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','datasources',ds.id FROM data_sources ds
			JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='gitlab-schema-fixture'
			CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
			WHERE ds.organization_id=10 AND ds.slug='gitlab-schema-fixture';
		INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
			SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','queries',q.id FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
			JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='gitlab-schema-fixture'
			CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
			WHERE ds.organization_id=10 AND ds.slug='gitlab-schema-fixture'`)
	require.NoError(t, err)
	providerHandler.Store(nil)
	t.Run("legacy_raw_url_with_oauth", func(t *testing.T) {
		const source = "gitlab-schema-fixture"
		ctx := t.Context()
		var config []byte
		require.NoError(t, db.QueryRow(ctx, "SELECT config FROM data_sources WHERE organization_id=10 AND slug=$1", source).Scan(&config))
		_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_build_object('repo_url',$1::text,'default_branch','saved-main')
            WHERE organization_id=10 AND slug=$2`, server.URL+repoPath, source)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), "UPDATE data_sources SET config=$1 WHERE organization_id=10 AND slug=$2", config, source)
			require.NoError(t, err)
		})
		for _, machine := range []bool{false, true} {
			token := issueToken(t, machine)
			body := request(t, http.MethodPost, path+"/schema", token, "", http.StatusForbidden)
			require.Contains(t, body, datasourcessvc.ErrDelegatedSchemaUnavailable.Code())
			body = request(t, http.MethodPost, path+"/queries/read/execute", token, "{}", http.StatusForbidden)
			require.Contains(t, body, queriessvc.ErrDelegatedQueryUnavailable.Code())
		}
		var queued, releases int
		require.NoError(t, db.QueryRow(ctx, `SELECT
    (SELECT count(*) FROM river_job WHERE kind='data_source_schema_import' AND args->>'organization_slug'='first' AND args->>'data_source_slug'=$1),
    (SELECT count(*) FROM events WHERE organization_id=10 AND entity_slug=$1 AND entity_type='data_source'
        AND event_class='security_audit' AND action='read' AND metadata->>'operation'='runtime')`, source).Scan(&queued, &releases))
		require.Zero(t, queued)
		require.Zero(t, releases)
	})
	t.Run("saved_write_denied", func(t *testing.T) {
		request(t, http.MethodPost, path+"/queries/write/execute", issueToken(t, false), "{}", http.StatusForbidden)
	})

	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	*queryExecutor = broker
	*queuedExecutor = broker
	t.Cleanup(func() {
		*queryExecutor, *queuedExecutor = nil, nil
		require.NoError(t, broker.Close())
	})
	sourceService, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, stack.Credentials,
		datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission, nil,
		eventtest.NewProducer(nil), schemaJobs, datasourcessvc.ServiceConfig{SchemaIntrospectionExecutor: broker})
	require.NoError(t, err)
	worker := consumer.NewDataSourceSchemaImportWorker(sourceService, logger)
	executorDB := proposalExecutorPool(t, db)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(executorDB), cipher, dispatch,
		10*time.Second, connector.NewConnectorWithTransportPolicy(func(ctx context.Context, kind model.DataSourceType, raw, creds []byte) (connector.Connector, error) {
			var config gitconnector.Config
			var credential gitconnector.Credentials
			if err := json.Unmarshal(raw, &config); err != nil {
				return nil, err
			}
			if err := json.Unmarshal(creds, &credential); err != nil {
				return nil, err
			}
			if kind != model.DataSourceTypeGitlab || config.RepoURL != webURL+".git" || config.DefaultBranch != "saved-main" {
				return nil, xerror.Unexpected().Detail("unexpected GitLab schema repository or branch")
			}
			config.AllowPrivateHosts = true
			return gitconnector.New(ctx, config, credential)
		}, true), logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, isolated.Close()) })
	seedQueuedReadPipeline(t, db, 9722, model.DataSourceTypeGitlab, "gitlab", "gitlab-schema-fixture", "git", queuedGitReadStatement)
	pipelineWorker := consumer.NewPipelineRunExecutionWorker(pipelines, logger)
	replay := newQueuedReadReplayFixture(t, db, webhooks, webhookCipher, 9722, "gitlab", "git", replayGitReadStatement)

	var rotated atomic.Bool
	for _, tc := range []struct {
		name                                string
		machine, expired, dispatch, refuse  bool
		refreshes, accounts, projects, refs int32
		savedStatus                         int
		queued, replay                      bool
	}{
		{name: "current", machine: true, dispatch: true, accounts: 1, projects: 1, refs: 1},
		{name: "revoked-before-renewal", expired: true, refuse: true},
		{name: "wrong-instance", expired: true, refuse: true},
		{name: "renewed", expired: true, dispatch: true, refreshes: 1, accounts: 1, projects: 1, refs: 1},
		{name: "revoked-during-renewal", expired: true, refuse: true, refreshes: 1},
		{name: "changed-token-account", expired: true, refuse: true, refreshes: 1, accounts: 1},
		{name: "revoked-before-project-lookup", refuse: true, accounts: 1},
		{name: "different-clone-path", refuse: true, accounts: 1, projects: 1},
		{name: "changed-credential-after-handoff", dispatch: true, refuse: true, accounts: 1, projects: 1},
		{name: "changed-account-after-handoff", dispatch: true, refuse: true, accounts: 1, projects: 1},
		{name: "revoked-before-upload-pack", dispatch: true, refuse: true, accounts: 1, projects: 1, refs: 1},
		{name: "truncated-pack", dispatch: true, accounts: 1, projects: 1, refs: 1},
		{name: "current", machine: true, dispatch: true, accounts: 1, projects: 1, refs: 1, savedStatus: http.StatusOK},
		{name: "renewed", expired: true, dispatch: true, refreshes: 1, accounts: 1, projects: 1, refs: 1, savedStatus: http.StatusOK},
		{name: "explicit-branch", dispatch: true, accounts: 1, projects: 1, refs: 1, savedStatus: http.StatusOK},
		{name: "revoked-during-renewal", expired: true, refreshes: 1, savedStatus: http.StatusForbidden},
		{name: "changed-token-account", expired: true, refreshes: 1, accounts: 1, savedStatus: http.StatusForbidden},
		{name: "revoked-before-project-lookup", accounts: 1, savedStatus: http.StatusForbidden},
		{name: "different-clone-path", accounts: 1, projects: 1, savedStatus: http.StatusForbidden},
		{name: "changed-credential-after-handoff", dispatch: true, accounts: 1, projects: 1, savedStatus: http.StatusForbidden},
		{name: "changed-account-after-handoff", dispatch: true, accounts: 1, projects: 1, savedStatus: http.StatusForbidden},
		{name: "changed-statement-after-handoff", dispatch: true, accounts: 1, projects: 1, savedStatus: http.StatusForbidden},
		{name: "expired-token-after-handoff", dispatch: true, accounts: 1, projects: 1, savedStatus: http.StatusForbidden},
		{name: "revoked-before-upload-pack", dispatch: true, accounts: 1, projects: 1, refs: 1, savedStatus: http.StatusForbidden},
		{name: "truncated-pack", dispatch: true, accounts: 1, projects: 1, refs: 1, savedStatus: http.StatusUnprocessableEntity},
		{name: "current", queued: true, machine: true, dispatch: true, accounts: 1, projects: 1, refs: 1},
		{name: "renewed", queued: true, expired: true, dispatch: true, refreshes: 1, accounts: 1, projects: 1, refs: 1},
		{name: "retained-file", queued: true, dispatch: true, accounts: 1, projects: 1, refs: 1},
		{name: "write-denied", queued: true, refuse: true},
		{name: "wrong-instance", queued: true, expired: true, refuse: true},
		{name: "revoked-before-renewal", queued: true, expired: true, refuse: true},
		{name: "revoked-during-renewal", queued: true, expired: true, refuse: true, refreshes: 1},
		{name: "changed-token-account", queued: true, expired: true, refuse: true, refreshes: 1, accounts: 1},
		{name: "different-clone-path", queued: true, refuse: true, accounts: 1, projects: 1},
		{name: "changed-project-after-handoff", queued: true, dispatch: true, refuse: true, accounts: 1, projects: 1},
		{name: "changed-account-after-handoff", queued: true, dispatch: true, refuse: true, accounts: 1, projects: 1},
		{name: "reduced-scopes-after-handoff", queued: true, dispatch: true, refuse: true, accounts: 1, projects: 1},
		{name: "expired-token-after-handoff", queued: true, dispatch: true, refuse: true, accounts: 1, projects: 1},
		{name: "revoked-before-upload-pack", queued: true, dispatch: true, refuse: true, accounts: 1, projects: 1, refs: 1},
		{name: "truncated-pack", queued: true, dispatch: true, accounts: 1, projects: 1, refs: 1},
		{name: "current", queued: true, replay: true, machine: true, dispatch: true, accounts: 1, projects: 1, refs: 1},
		{name: "renewed", queued: true, replay: true, expired: true, dispatch: true, refreshes: 1, accounts: 1, projects: 1, refs: 1},
		{name: "retained-file", queued: true, replay: true, dispatch: true, accounts: 1, projects: 1, refs: 1},
		{name: "revoked-during-renewal", queued: true, replay: true, expired: true, refuse: true, refreshes: 1},
		{name: "changed-account-after-handoff", queued: true, replay: true, dispatch: true, refuse: true, accounts: 1, projects: 1},
		{name: "lost-trigger-after-handoff", queued: true, replay: true, dispatch: true, refuse: true, accounts: 1, projects: 1},
		{name: "envelope-replaced-before-fetch", queued: true, replay: true, dispatch: true, refuse: true, accounts: 1, projects: 1, refs: 1},
		{name: "truncated-pack", queued: true, replay: true, dispatch: true, accounts: 1, projects: 1, refs: 1},
		{name: "reduced-scopes-on-renewal", expired: true, refuse: true, refreshes: 1},
	} {
		saved := tc.savedStatus != 0
		prefix := "schema_"
		switch {
		case saved:
			prefix = "saved_"
		case tc.replay:
			prefix = "replay_"
		case tc.queued:
			prefix = "queued_"
		}
		t.Run(prefix+tc.name, func(t *testing.T) {
			if tc.name == "retained-file" && runtime.GOOS != "linux" {
				t.Skip("retained Git files require Linux process limits")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			replayDelivery := "replay-" + tc.name
			queryID := int64(9722)
			if tc.replay {
				queryID += 100
			}
			token := issueToken(t, tc.machine)
			revoke := func() {
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				assert.NoError(t, err)
			}
			if tc.expired {
				_, err := db.Exec(ctx, "UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute' WHERE credential_id=$1", credentialID)
				require.NoError(t, err)
			}
			if tc.name == "wrong-instance" {
				providers["gitlab"] = makeProvider(t, server.URL+"/other-instance")
				t.Cleanup(func() { providers["gitlab"] = gitLab })
			}
			access := func() string {
				if rotated.Load() {
					return renewedAccess
				}
				return initialAccess
			}
			var refreshes, accounts, projects, refs, uploads atomic.Int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/gitlab/oauth/token":
					assert.Equal(t, http.MethodPost, r.Method)
					r.Body = http.MaxBytesReader(w, r.Body, 4096)
					assert.NoError(t, r.ParseForm())
					assert.Equal(t, "refresh_token", r.Form.Get("grant_type"))
					expected := initialRefresh
					if rotated.Load() {
						expected = renewedRefresh
					}
					assert.Equal(t, expected, r.Form.Get("refresh_token"))
					refreshes.Add(1)
					rotated.Store(true)
					if tc.name == "revoked-during-renewal" {
						revoke()
					}
					granted := scopes
					if tc.name == "reduced-scopes-on-renewal" {
						granted = "read_user read_api"
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":%q,"expires_in":3600,"scope":%q}`, renewedAccess, renewedRefresh, granted)
				case "/gitlab/api/v4/user":
					accounts.Add(1)
					assert.Equal(t, "Bearer "+access(), r.Header.Get("Authorization"))
					id := 36
					if tc.name == "changed-token-account" {
						id = 37
					}
					if tc.name == "revoked-before-project-lookup" {
						revoke()
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = fmt.Fprintf(w, `{"id":%d,"name":"Fixture Account","username":"fixture"}`, id)
				case "/gitlab/api/v4/projects/42":
					projects.Add(1)
					assert.Equal(t, "Bearer "+access(), r.Header.Get("Authorization"))
					cloneURL := webURL + ".git"
					if tc.name == "different-clone-path" {
						cloneURL = server.URL + "/gitlab/nested/other.git"
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = fmt.Fprintf(w, `{"id":42,"name":"fixture","path_with_namespace":"nested/fixture","web_url":%q,"http_url_to_repo":%q,"default_branch":"different-main"}`, webURL, cloneURL)
				case repoPath + "/info/refs":
					refs.Add(1)
					assert.Equal(t, http.MethodGet, r.Method)
					assert.Equal(t, "service=git-upload-pack", r.URL.RawQuery)
					if tc.name == "revoked-before-upload-pack" {
						revoke()
					}
					if tc.name == "envelope-replaced-before-fetch" {
						assert.NoError(t, replay.invalidateEnvelope(ctx, replayDelivery))
					}
				case repoPath + "/git-upload-pack":
					uploads.Add(1)
					assert.Equal(t, http.MethodPost, r.Method)
					if tc.name == "truncated-pack" {
						w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
						w.Header().Set("Content-Length", "64")
						_, _ = w.Write([]byte("0008NAK\n"))
						return
					}
				default:
					t.Errorf("unexpected GitLab request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				if r.URL.Path == repoPath+"/info/refs" || r.URL.Path == repoPath+"/git-upload-pack" {
					user, password, ok := r.BasicAuth()
					assert.True(t, ok)
					assert.Equal(t, "oauth2", user)
					assert.Equal(t, access(), password)
					backend.ServeHTTP(w, r)
				}
			})
			providerHandler.Store(&handler)
			t.Cleanup(func() { providerHandler.Store(nil) })
			cache := func() (string, string, int64) {
				t.Helper()
				var schema, status string
				var revision int64
				require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(sm.schema_data::text,''), ds.schema_import_status, ds.connection_test_revision
					FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id=ds.id
					WHERE ds.organization_id=10 AND ds.slug='gitlab-schema-fixture'`).Scan(&schema, &status, &revision))
				return schema, status, revision
			}
			before, _, revisionBefore := cache()
			var originalExpiry time.Time
			if tc.name == "expired-token-after-handoff" {
				require.NoError(t, db.QueryRow(ctx, "SELECT access_token_expires_at FROM credential_oauth_grants WHERE credential_id=$1", credentialID).Scan(&originalExpiry))
			}
			processed := make(chan error, 1)
			if tc.dispatch {
				go func() {
					select {
					case id := <-dispatch:
						if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
							processed <- err
							return
						}
						var kind string
						if err := db.QueryRow(ctx, "SELECT kind FROM execution_requests WHERE id=$1", id.String()).Scan(&kind); err != nil {
							processed <- err
							return
						}
						switch {
						case saved:
							assert.Equal(t, "delegated_gitlab_saved_query", kind)
							var account string
							if err := db.QueryRow(ctx, "SELECT gitlab_account_id FROM execution_saved_query_targets WHERE request_id=$1", id.String()).Scan(&account); err != nil {
								processed <- err
								return
							}
							assert.Equal(t, "36", account)
						case tc.queued:
							assert.Equal(t, "delegated_pipeline_gitlab_read", kind)
							var account string
							if err := db.QueryRow(ctx, "SELECT gitlab_account_id FROM execution_pipeline_connector_targets WHERE request_id=$1", id.String()).Scan(&account); err != nil {
								processed <- err
								return
							}
							assert.Equal(t, "36", account)
						default:
							assert.Equal(t, "delegated_gitlab_schema_introspection", kind)
						}
						var err error
						if tc.replay {
							bound, err := replay.checkHandoff(ctx, id.String(), replayDelivery)
							if err != nil {
								processed <- err
								return
							}
							assert.True(t, bound, "executor request must bind the retained replay")
						}
						switch tc.name {
						case "lost-trigger-after-handoff":
							err = replay.dropTriggerPermission(t, ctx)
						case "changed-credential-after-handoff":
							_, err = db.Exec(ctx, "UPDATE credentials SET updated_at=clock_timestamp() WHERE id=$1", credentialID)
						case "changed-account-after-handoff":
							_, err = db.Exec(ctx, `UPDATE credential_oauth_grants SET account=jsonb_set(account,'{ID}','"37"') WHERE credential_id=$1`, credentialID)
						case "reduced-scopes-after-handoff":
							_, err = db.Exec(ctx, `UPDATE credential_oauth_grants SET scopes=ARRAY['read_user','read_api'] WHERE credential_id=$1`, credentialID)
						case "changed-project-after-handoff":
							_, err = db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(config,'{repository,id}','"43"') WHERE organization_id=10 AND slug='gitlab-schema-fixture'`)
						case "expired-token-after-handoff":
							_, err = db.Exec(ctx, "UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp() WHERE credential_id=$1", credentialID)
						case "changed-statement-after-handoff":
							_, err = db.Exec(ctx, `UPDATE queries q SET data=jsonb_build_object('statement',$1::text) FROM data_sources ds
								WHERE q.data_source_id=ds.id AND ds.organization_id=10 AND ds.slug='gitlab-schema-fixture' AND q.slug='read'`,
								`{"type":"git","operation":"read","path":"other.csv","format":"csv"}`)
						}
						if err == nil {
							_, err = isolated.Process(ctx, id)
						}
						if err == nil && tc.queued {
							var sealed bool
							err = db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM retained_file_streams WHERE request_id=$1 AND sealed)", id.String()).Scan(&sealed)
							assert.Equal(t, tc.name == "retained-file", sealed)
						}
						processed <- err
					case <-ctx.Done():
						processed <- ctx.Err()
					}
				}()
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				var err error
				switch tc.name {
				case "changed-account-after-handoff":
					_, err = db.Exec(ctx, `UPDATE credential_oauth_grants SET account=jsonb_set(account,'{ID}','"36"') WHERE credential_id=$1`, credentialID)
				case "reduced-scopes-after-handoff":
					_, err = db.Exec(ctx, `UPDATE credential_oauth_grants SET scopes=ARRAY['read_user','read_api','read_repository'] WHERE credential_id=$1`, credentialID)
				case "changed-project-after-handoff":
					_, err = db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(config,'{repository,id}','"42"') WHERE organization_id=10 AND slug='gitlab-schema-fixture'`)
				case "write-denied":
					_, err = db.Exec(ctx, `UPDATE queries SET data=jsonb_build_object('statement',$1::text) WHERE id=$2`, readStatement, queryID)
				case "retained-file":
					_, err = db.Exec(ctx, `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb(replace(data->>'statement','"file"','"csv"'))) WHERE id=$1`, queryID)
				case "expired-token-after-handoff":
					_, err = db.Exec(ctx, "UPDATE credential_oauth_grants SET access_token_expires_at=$2 WHERE credential_id=$1", credentialID, originalExpiry)
				case "changed-statement-after-handoff":
					_, err = db.Exec(ctx, `UPDATE queries q SET data=jsonb_build_object('statement',$1::text) FROM data_sources ds
						WHERE q.data_source_id=ds.id AND ds.organization_id=10 AND ds.slug='gitlab-schema-fixture' AND q.slug='read'`, readStatement)
				}
				require.NoError(t, err)
			})
			switch {
			case saved:
				history := func() int {
					t.Helper()
					var count int
					require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM query_executions e JOIN queries q ON q.id=e.query_id
						JOIN data_sources ds ON ds.id=q.data_source_id WHERE ds.organization_id=10 AND ds.slug='gitlab-schema-fixture'`).Scan(&count))
					return count
				}
				prior := history()
				query, marker := "read", mainRow
				if tc.name == "explicit-branch" {
					query, marker = "branch-read", branchRow
				}
				body := request(t, http.MethodPost, path+"/queries/"+query+"/execute", token, "{}", tc.savedStatus)
				if tc.savedStatus == http.StatusOK {
					require.Contains(t, body, marker)
					require.Equal(t, prior+1, history())
					require.Positive(t, uploads.Load())
				} else {
					require.NotContains(t, body, mainRow)
					require.NotContains(t, body, branchRow)
					require.Equal(t, prior, history())
					if tc.savedStatus == http.StatusForbidden {
						require.Zero(t, uploads.Load())
					} else {
						require.EqualValues(t, 1, uploads.Load())
					}
				}
				require.NotContains(t, body, renewedAccess)
				require.NotContains(t, body, renewedRefresh)
			case tc.queued:
				const pipelinePath = "/organizations/first/projects/visible/environments/queued-gitlab-qa/pipelines/queued-gitlab-read:execute"
				history := func() int {
					t.Helper()
					var count int
					require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM query_executions WHERE query_id=$1", queryID).Scan(&count))
					return count
				}
				prior := history()
				switch tc.name {
				case "write-denied":
					_, err := db.Exec(ctx, `UPDATE queries SET data=jsonb_build_object('statement',$1::text) WHERE id=$2`,
						`{"type":"git","operation":"write","path":"sample.csv","content":"synthetic"}`, queryID)
					require.NoError(t, err)
				case "retained-file":
					_, err := db.Exec(ctx, `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb(replace(data->>'statement','"csv"','"file"'))) WHERE id=$1`, queryID)
					require.NoError(t, err)
				}
				if tc.replay {
					job := replay.enqueue(t, replayDelivery, token, false, request)
					require.NotContains(t, string(job.EncodedArgs), initialRefresh)
					require.NotContains(t, string(job.EncodedArgs), renewedAccess)
					workErr := replay.worker.Work(ctx, job)
					wantHistory := prior
					var wantError error
					wantStatus := "succeeded"
					switch {
					case tc.name == "envelope-replaced-before-fetch":
						wantError, wantStatus = authorization.ErrQueuedDelegationDenied, "canceled"
						require.Zero(t, uploads.Load())
					case tc.refuse:
						wantError, wantStatus = authorization.ErrQueuedAuthorityLost, "canceled"
						require.Zero(t, uploads.Load())
					case tc.name == "truncated-pack":
						wantStatus = "failed"
						require.EqualValues(t, 1, uploads.Load())
					default:
						wantHistory++
						require.Positive(t, uploads.Load())
					}
					timeline := replay.checkOutcome(t, job, workErr, wantError, wantStatus)
					require.NotContains(t, timeline, renewedAccess)
					require.NotContains(t, timeline, renewedRefresh)
					require.Equal(t, wantHistory, history())
					break
				}
				request(t, http.MethodPost, pipelinePath, token, `{"run_slug":"`+tc.name+`"}`, http.StatusAccepted)
				job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, db.QueryRow(ctx, `UPDATE river_job j SET state='running' FROM pipeline_runs run
WHERE run.worker_job_id=j.id AND run.project_environment_id=9722 AND run.run_slug=$1 RETURNING j.id,j.args,j.queue`, tc.name).
					Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.Equal(t, jobs.DelegatedPipelineRunQueue, job.Queue)
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				require.NotContains(t, string(job.EncodedArgs), initialRefresh)
				require.NotContains(t, string(job.EncodedArgs), renewedAccess)
				if tc.name == "revoked-before-renewal" {
					revoke()
				}
				workErr := pipelineWorker.Work(ctx, job)
				var status, timeline string
				require.NoError(t, db.QueryRow(ctx, "SELECT status,timeline::text FROM pipeline_runs WHERE project_environment_id=9722 AND run_slug=$1", tc.name).
					Scan(&status, &timeline))
				require.NotContains(t, timeline, renewedAccess)
				require.NotContains(t, timeline, renewedRefresh)
				switch {
				case tc.refuse:
					require.ErrorIs(t, workErr, authorization.ErrQueuedAuthorityLost, timeline)
					require.Equal(t, "canceled", status, timeline)
					require.Equal(t, prior, history())
					require.Zero(t, uploads.Load())
				case tc.name == "truncated-pack":
					require.NoError(t, workErr)
					require.Equal(t, "failed", status, timeline)
					require.NotContains(t, timeline, mainRow)
					require.Equal(t, prior, history())
					require.EqualValues(t, 1, uploads.Load())
				default:
					require.NoError(t, workErr)
					require.Equal(t, "succeeded", status, timeline)
					require.Equal(t, prior+1, history())
					require.Positive(t, uploads.Load())
				}
			default:
				request(t, http.MethodPost, path+"/schema", token, "", http.StatusAccepted)
				job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, db.QueryRow(ctx, `SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
					WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug='gitlab-schema-fixture'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				require.Equal(t, "36", job.Args.Provider.GitLabAccountID)
				require.NotContains(t, string(job.EncodedArgs), initialRefresh)
				require.NotContains(t, string(job.EncodedArgs), renewedAccess)
				if tc.name == "revoked-before-renewal" {
					revoke()
				}
				err := worker.Work(ctx, job)
				after, status, _ := cache()
				switch {
				case tc.refuse:
					require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
					require.Equal(t, "failed", status)
					require.Equal(t, before, after)
					require.Zero(t, uploads.Load())
				case tc.name == "truncated-pack":
					require.NoError(t, err)
					require.Equal(t, "failed", status)
					require.Equal(t, before, after)
					require.EqualValues(t, 1, uploads.Load())
				default:
					require.NoError(t, err)
					require.Equal(t, "ready", status)
					require.Contains(t, after, "qualified_gitlab")
					require.Positive(t, uploads.Load())
				}
			}
			if tc.dispatch {
				require.NoError(t, <-processed)
			}
			require.Equal(t, tc.refreshes, refreshes.Load())
			require.Equal(t, tc.accounts, accounts.Load())
			require.Equal(t, tc.projects, projects.Load())
			require.Equal(t, tc.refs, refs.Load())
			_, _, revisionAfter := cache()
			require.Equal(t, revisionBefore+int64(tc.refreshes), revisionAfter)
		})
	}

	t.Run("repository selection", func(t *testing.T) {
		providerHandler.Store(&initial)
		install, err := stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{
			Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentRotate,
		})
		require.NoError(t, err)
		_, err = stack.Credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: "synthetic-code"})
		require.NoError(t, err)
		_, err = db.Exec(ctx, "UPDATE data_sources SET read_only=true WHERE organization_id=10 AND slug='gitlab-schema-fixture'")
		require.NoError(t, err)
		grantRepositorySelectionRead(t, ctx, db, "gitlab-schema-fixture")
		*branchExecutor = broker
		t.Cleanup(func() { *branchExecutor = nil })
		user, machine := issueToken(t, false), issueToken(t, true)
		var accounts, contacts, probes, refreshes atomic.Int32
		access := func() string {
			if refreshes.Load() != 0 {
				return renewedAccess
			}
			return initialAccess
		}
		var revokeAfterProject, wrongClone, changeDuringAccount atomic.Bool
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/gitlab/oauth/token":
				r.Body = http.MaxBytesReader(w, r.Body, 4096)
				assert.NoError(t, r.ParseForm())
				assert.Equal(t, "refresh_token", r.Form.Get("grant_type"))
				assert.Equal(t, initialRefresh, r.Form.Get("refresh_token"))
				refreshes.Add(1)
				_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":%q,"expires_in":3600,"scope":%q}`, renewedAccess, renewedRefresh, scopes)
			case "/gitlab/api/v4/user":
				accounts.Add(1)
				assert.Equal(t, "Bearer "+access(), r.Header.Get("Authorization"))
				if changeDuringAccount.CompareAndSwap(true, false) {
					_, err := db.Exec(r.Context(), "UPDATE data_sources SET connection_test_revision=connection_test_revision+1 WHERE organization_id=10 AND slug='gitlab-schema-fixture'")
					assert.NoError(t, err)
				}
				_, _ = fmt.Fprint(w, `{"id":36,"name":"Fixture Account","username":"fixture"}`)
			case "/gitlab/api/v4/projects/42":
				assert.Equal(t, "Bearer "+access(), r.Header.Get("Authorization"))
				contacts.Add(1)
				if revokeAfterProject.Load() {
					_, err := db.Exec(r.Context(), "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(machine))
					assert.NoError(t, err)
				}
				clone := webURL + ".git"
				if wrongClone.Load() {
					clone = server.URL + "/gitlab/nested/unselected.git"
				}
				_, _ = fmt.Fprintf(w, `{"id":42,"name":"fixture","path_with_namespace":"nested/fixture","web_url":%q,"http_url_to_repo":%q,"default_branch":"saved-main"}`, webURL, clone)
			case repoPath + "/info/refs", repoPath + "/git-upload-pack":
				probes.Add(1)
				login, secret, ok := r.BasicAuth()
				assert.True(t, ok)
				assert.Equal(t, "oauth2", login)
				assert.Equal(t, access(), secret)
				backend.ServeHTTP(w, r)
			default:
				t.Errorf("unexpected GitLab request %q", r.URL.Path)
				http.NotFound(w, r)
			}
		})
		providerHandler.Store(&handler)
		t.Cleanup(func() { providerHandler.Store(nil) })
		const tool = "select_data_source_provider_repository"
		const args = `{"path":{"ds_slug":"gitlab-schema-fixture"},"body":{"repository_id":"42"}}`
		for _, action := range []string{"read", "update"} {
			t.Run("missing "+action+" permission", func(t *testing.T) {
				var roleIDs []int64
				var permissionID int64
				// Earlier catalog fixtures can also grant these callers organization-wide authority.
				require.NoError(t, db.QueryRow(ctx, `
WITH caller_roles AS (
    SELECT role_id FROM organization_members WHERE organization_id=10 AND id=19
    UNION SELECT role_id FROM api_keys WHERE organization_id=10 AND id=15
    UNION SELECT g.role_id FROM authorization_scoped_grants g
    WHERE g.organization_id=10 AND (g.member_id=19 OR g.api_key_id=15) AND (
        g.scope='organization' OR (g.scope='resource' AND g.target_kind='datasources'
            AND g.target_id=(SELECT id FROM data_sources WHERE organization_id=10 AND slug='gitlab-schema-fixture')))
), removed AS (
    DELETE FROM role_permissions rp USING permissions p, caller_roles r
    WHERE rp.role_id=r.role_id AND rp.permission_id=p.id AND (p.resource,p.action)=('datasources',$1)
    RETURNING rp.role_id,rp.permission_id
)
SELECT coalesce(array_agg(role_id), '{}'::bigint[]), coalesce(max(permission_id), 0) FROM removed`, action).Scan(&roleIDs, &permissionID))
				t.Cleanup(func() {
					_, err := db.Exec(context.WithoutCancel(ctx), `INSERT INTO role_permissions (role_id,permission_id)
SELECT unnest($1::bigint[]),$2`, roleIDs, permissionID)
					require.NoError(t, err)
				})
				require.NotEmpty(t, roleIDs)
				for _, token := range []string{user, machine} {
					request(t, http.MethodPut, path+"/provider-repository", token, `{"repository_id":"42"}`, http.StatusForbidden)
					require.Contains(t, modern(token, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
					require.Contains(t, compatibility(token, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
				}
				require.Zero(t, accounts.Load())
				require.Zero(t, contacts.Load())
				require.Zero(t, probes.Load())
				require.Empty(t, dispatch)
			})
		}
		const refresh = "refresh_organization_gitlab_connection"
		_, err = db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
WHERE credential_id=(SELECT credential_id FROM organization_gitlab_connections WHERE organization_id=10)`)
		require.NoError(t, err)
		requireMCPErrorCode(t, modern(user, tool, args, http.StatusOK), "GITLAB_REPOSITORY_GRANT_EXPIRED")
		requireMCPErrorCode(t, compatibility(machine, tool, args, http.StatusOK), "GITLAB_REPOSITORY_GRANT_EXPIRED")
		require.Contains(t, request(t, http.MethodPut, path+"/provider-repository", user, `{"repository_id":"42"}`, http.StatusBadRequest), "GITLAB_REPOSITORY_GRANT_EXPIRED")
		require.Zero(t, contacts.Load())
		require.Zero(t, probes.Load())
		require.Zero(t, refreshes.Load())
		var renewalRole int64
		require.NoError(t, db.QueryRow(ctx, `INSERT INTO roles(organization_id,slug,name)
VALUES (10,'gitlab-selection-renewal','GitLab selection renewal') RETURNING id`).Scan(&renewalRole))
		t.Cleanup(func() {
			cleanupCtx := context.WithoutCancel(ctx)
			_, err := db.Exec(cleanupCtx, `DELETE FROM authorization_scoped_grants WHERE role_id=$1`, renewalRole)
			require.NoError(t, err)
			_, err = db.Exec(cleanupCtx, `DELETE FROM roles WHERE id=$1`, renewalRole)
			require.NoError(t, err)
		})
		_, err = db.Exec(ctx, `INSERT INTO permissions(resource,action) VALUES('organizations','update') ON CONFLICT DO NOTHING`)
		require.NoError(t, err)
		_, err = db.Exec(ctx, `INSERT INTO role_permissions(role_id,permission_id) SELECT $1,id FROM permissions WHERE (resource,action)=('organizations','update')`, renewalRole)
		require.NoError(t, err)
		_, err = db.Exec(ctx, `INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES(10,19,$1,'organization','organizations',10)`, renewalRole)
		require.NoError(t, err)
		result := mcpStructuredResult(t, modern(user, refresh, "{}", http.StatusOK))
		require.Contains(t, result, `"status":"active"`)
		require.NotContains(t, result, renewedAccess)
		require.EqualValues(t, 1, refreshes.Load())
		wrongClone.Store(true)
		denied := modern(user, tool, args, http.StatusOK)
		require.Contains(t, denied, "AUTH_FORBIDDEN")
		require.Zero(t, probes.Load())
		wrongClone.Store(false)
		const branchesTool = "list_data_source_branches"
		const branchesArgs = `{"path":{"ds_slug":"gitlab-schema-fixture"}}`
		_, err = db.Exec(ctx, `UPDATE data_sources SET is_active=true, config=jsonb_build_object('repo_url',$1::text,'default_branch','saved-main')
WHERE organization_id=10 AND slug='gitlab-schema-fixture'`, server.URL+repoPath)
		require.NoError(t, err)
		providerHandler.Store(nil)
		code := datasourcessvc.ErrGitLabBranchRepositoryBinding.Code()
		require.Contains(t, request(t, http.MethodGet, path+"/branches", user, "", http.StatusBadRequest), code)
		requireMCPErrorCode(t, modern(user, branchesTool, branchesArgs, http.StatusOK), code)
		requireMCPErrorCode(t, compatibility(machine, branchesTool, branchesArgs, http.StatusOK), code)
		require.Empty(t, dispatch)
		providerHandler.Store(&handler)
		for _, principal := range []struct {
			token string
			call  mcpFixtureCall
		}{{user, modern}, {machine, compatibility}} {
			rest := verifyRepositorySelectionProbe(t, ctx, db, dispatch, isolated, func() string {
				return request(t, http.MethodPut, path+"/provider-repository", principal.token, `{"repository_id":"42"}`, http.StatusOK)
			})
			mcp := mcpStructuredResult(t, verifyRepositorySelectionProbe(t, ctx, db, dispatch, isolated, func() string {
				return principal.call(principal.token, tool, args, http.StatusOK)
			}))
			for _, body := range []string{rest, mcp} {
				require.Contains(t, body, `"full_name":"nested/fixture"`)
				require.Contains(t, body, `"is_active":true`)
				require.Contains(t, body, `"read_only":true`)
				require.Contains(t, body, `"name":"Managed GitLab schema fixture"`)
				require.NotContains(t, body, initialAccess)
				require.NotContains(t, body, renewedAccess)
			}
		}
		require.EqualValues(t, 9, contacts.Load())
		require.GreaterOrEqual(t, probes.Load(), int32(4))
		changeDuringAccount.Store(true)
		denied = modern(user, tool, args, http.StatusOK)
		require.Contains(t, denied, "AUTH_FORBIDDEN")
		require.EqualValues(t, 9, contacts.Load())
		require.Empty(t, dispatch)
		t.Run("branches after binding", func(t *testing.T) {
			// Managed branch transport requires a public remote, so stop at the worker boundary.
			*branchExecutor = datasourcee2e.GitBranchExecutorFunc(func(ctx context.Context, req datasourcessvc.GitBranchRequest) ([]datasourcessvc.DataSourceBranch, error) {
				if err := providercall.Check(ctx); err != nil {
					return nil, err
				}
				assert.NotEmpty(t, req.Delegated.Authorization.TargetID)
				assert.Equal(t, datasourcessvc.ListDataSourceBranchesOperation, req.Delegated.GitOperation())
				config, err := datasourcessvc.GitLabFileReadConfig(req.Delegated.Config, req.Auth.GitLabFileRead)
				if err != nil {
					return nil, err
				}
				assert.JSONEq(t, fmt.Sprintf(`{"repo_url":%q,"default_branch":"saved-main"}`, webURL+".git"), string(config))
				return []datasourcessvc.DataSourceBranch{{Name: "saved-main", IsDefault: true}, {Name: "query-main"}}, nil
			})
			t.Cleanup(func() { *branchExecutor = broker })
			const expected = `{"branches":[{"name":"saved-main","is_default":true},{"name":"query-main","is_default":false}]}`
			require.JSONEq(t, expected, request(t, http.MethodGet, path+"/branches", user, "", http.StatusOK))
			require.JSONEq(t, expected, mcpStructuredResult(t, modern(user, branchesTool, branchesArgs, http.StatusOK)))
			require.JSONEq(t, expected, mcpStructuredResult(t, compatibility(machine, branchesTool, branchesArgs, http.StatusOK)))
		})
		var revision int64
		require.NoError(t, db.QueryRow(ctx, "SELECT connection_test_revision FROM data_sources WHERE organization_id=10 AND slug='gitlab-schema-fixture'").Scan(&revision))
		before := probes.Load()
		revokeAfterProject.Store(true)
		denied = compatibility(machine, tool, args, http.StatusOK)
		require.Contains(t, denied, "AUTH_FORBIDDEN")
		require.Equal(t, before, probes.Load())
		require.Empty(t, dispatch)
		var after int64
		require.NoError(t, db.QueryRow(ctx, "SELECT connection_test_revision FROM data_sources WHERE organization_id=10 AND slug='gitlab-schema-fixture'").Scan(&after))
		require.Equal(t, revision, after)
	})

	t.Run("shared connection attachment", func(t *testing.T) {
		providerHandler.Store(&initial)
		install, err := stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{
			Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentRotate,
		})
		require.NoError(t, err)
		_, err = stack.Credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: "synthetic-code"})
		require.NoError(t, err)

		const sourceSlug = "gitlab-schema-fixture"
		legacy, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
			Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: sourceSlug},
			CredentialType: credentialssvc.StaticCredentialTypeGit,
			PlaintextJSON:  []byte(`{"auth_type":"https","username":"fixture","token":"synthetic-legacy-credential"}`),
		})
		require.NoError(t, err)
		var config string
		var revision int64
		require.NoError(t, db.QueryRow(ctx, `
UPDATE data_sources ds SET credential_id=c.id, organization_gitlab_connection_id=NULL, read_only=true
FROM credentials c WHERE (ds.organization_id,ds.slug)=(10,$1) AND (c.organization_id,c.slug)=(10,$2)
RETURNING ds.config::text, ds.connection_test_revision`, sourceSlug, legacy.Slug).Scan(&config, &revision))

		*branchExecutor = broker
		t.Cleanup(func() { *branchExecutor = nil })
		user, machine := issueToken(t, false), issueToken(t, true)
		var accounts, lookups, probes, refreshes atomic.Int32
		access := func() string {
			if refreshes.Load() != 0 {
				return renewedAccess
			}
			return initialAccess
		}
		var wrongProject, expireAfterLookup, changeDuringAccount atomic.Bool
		handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/gitlab/oauth/token":
				r.Body = http.MaxBytesReader(w, r.Body, 4096)
				assert.NoError(t, r.ParseForm())
				assert.Equal(t, "refresh_token", r.Form.Get("grant_type"))
				assert.Equal(t, initialRefresh, r.Form.Get("refresh_token"))
				refreshes.Add(1)
				_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":%q,"expires_in":3600,"scope":%q}`, renewedAccess, renewedRefresh, scopes)
			case "/gitlab/api/v4/user":
				accounts.Add(1)
				assert.Equal(t, "Bearer "+access(), r.Header.Get("Authorization"))
				if changeDuringAccount.CompareAndSwap(true, false) {
					_, err := db.Exec(r.Context(), "UPDATE data_sources SET connection_test_revision=connection_test_revision+1 WHERE organization_id=10 AND slug=$1", sourceSlug)
					assert.NoError(t, err)
				}
				_, _ = fmt.Fprint(w, `{"id":36,"name":"Fixture Account","username":"fixture"}`)
			case "/gitlab/api/v4/projects/42":
				assert.Equal(t, "Bearer "+access(), r.Header.Get("Authorization"))
				lookups.Add(1)
				if expireAfterLookup.Load() {
					_, err := db.Exec(r.Context(), "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(machine))
					assert.NoError(t, err)
				}
				project := webURL
				if wrongProject.Load() {
					project = server.URL + "/gitlab/nested/another"
				}
				_, _ = fmt.Fprintf(w, `{"id":42,"name":"fixture","path_with_namespace":"nested/fixture","web_url":%q,"http_url_to_repo":%q,"default_branch":"saved-main"}`, project, project+".git")
			case repoPath + "/info/refs", repoPath + "/git-upload-pack":
				probes.Add(1)
				login, secret, ok := r.BasicAuth()
				assert.True(t, ok)
				assert.Equal(t, "oauth2", login)
				assert.Equal(t, access(), secret)
				backend.ServeHTTP(w, r)
			default:
				t.Errorf("unexpected GitLab request %q", r.URL.Path)
				http.NotFound(w, r)
			}
		})
		providerHandler.Store(&handler)
		t.Cleanup(func() { providerHandler.Store(nil) })
		const tool = "attach_data_source_organization_gitlab_connection"
		const args = `{"path":{"ds_slug":"gitlab-schema-fixture"}}`
		const refreshTool = "refresh_organization_gitlab_connection"
		_, err = db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
WHERE credential_id=(SELECT credential_id FROM organization_gitlab_connections WHERE organization_id=10)`)
		require.NoError(t, err)
		requireMCPErrorCode(t, modern(user, tool, args, http.StatusOK), "GITLAB_REPOSITORY_GRANT_EXPIRED")
		requireMCPErrorCode(t, compatibility(machine, tool, args, http.StatusOK), "GITLAB_REPOSITORY_GRANT_EXPIRED")
		require.Contains(t, request(t, http.MethodPost, path+"/gitlab-connection", user, "", http.StatusBadRequest), "GITLAB_REPOSITORY_GRANT_EXPIRED")
		requireMCPErrorCode(t, modern(user, refreshTool, "{}", http.StatusOK), "AUTH_FORBIDDEN")
		require.Zero(t, refreshes.Load())
		require.Zero(t, accounts.Load())
		require.Zero(t, probes.Load())
		var renewalRole int64
		require.NoError(t, db.QueryRow(ctx, `INSERT INTO roles(organization_id,slug,name)
VALUES (10,'gitlab-attachment-renewal','GitLab attachment renewal') RETURNING id`).Scan(&renewalRole))
		t.Cleanup(func() {
			cleanupCtx := context.WithoutCancel(ctx)
			_, err := db.Exec(cleanupCtx, `DELETE FROM authorization_scoped_grants WHERE role_id=$1`, renewalRole)
			require.NoError(t, err)
			_, err = db.Exec(cleanupCtx, `DELETE FROM roles WHERE id=$1`, renewalRole)
			require.NoError(t, err)
		})
		_, err = db.Exec(ctx, `INSERT INTO permissions(resource,action) VALUES('organizations','update') ON CONFLICT DO NOTHING`)
		require.NoError(t, err)
		_, err = db.Exec(ctx, `INSERT INTO role_permissions(role_id,permission_id) SELECT $1,id FROM permissions WHERE (resource,action)=('organizations','update')`, renewalRole)
		require.NoError(t, err)
		_, err = db.Exec(ctx, `INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES(10,19,$1,'organization','organizations',10)`, renewalRole)
		require.NoError(t, err)
		result := mcpStructuredResult(t, modern(user, refreshTool, "{}", http.StatusOK))
		require.Contains(t, result, `"status":"active"`)
		require.NotContains(t, result, renewedAccess)
		require.EqualValues(t, 1, refreshes.Load())
		wrongProject.Store(true)
		denied := modern(user, tool, args, http.StatusOK)
		require.Contains(t, denied, "AUTH_FORBIDDEN")
		require.Zero(t, probes.Load())
		require.Empty(t, dispatch)
		var attached bool
		var currentRevision int64
		require.NoError(t, db.QueryRow(ctx, `
SELECT organization_gitlab_connection_id IS NOT NULL, connection_test_revision
FROM data_sources WHERE (organization_id,slug)=(10,$1)`, sourceSlug).Scan(&attached, &currentRevision))
		require.False(t, attached)
		require.Equal(t, revision, currentRevision)
		wrongProject.Store(false)

		// The same numeric project ID on a different GitLab instance does not identify this source.
		_, err = db.Exec(ctx, `
UPDATE data_sources SET config=jsonb_set(config,'{repository,web_url}',to_jsonb($1::text))
WHERE (organization_id,slug)=(10,$2)`, server.URL+"/other-gitlab/nested/fixture", sourceSlug)
		require.NoError(t, err)
		beforeAccounts, beforeLookups := accounts.Load(), lookups.Load()
		denied = modern(user, tool, args, http.StatusOK)
		require.Contains(t, denied, "AUTH_FORBIDDEN")
		require.Equal(t, beforeAccounts, accounts.Load())
		require.Equal(t, beforeLookups, lookups.Load())
		require.Empty(t, dispatch)
		_, err = db.Exec(ctx, "UPDATE data_sources SET config=$1::jsonb WHERE (organization_id,slug)=(10,$2)", config, sourceSlug)
		require.NoError(t, err)

		changeDuringAccount.Store(true)
		denied = modern(user, tool, args, http.StatusOK)
		require.Contains(t, denied, "AUTH_FORBIDDEN")
		require.Equal(t, beforeAccounts+1, accounts.Load())
		require.Equal(t, beforeLookups, lookups.Load())
		require.Empty(t, dispatch)

		verifyRepositorySelectionProbe(t, ctx, db, dispatch, isolated, func() string {
			return request(t, http.MethodPost, path+"/gitlab-connection", user, "", http.StatusNoContent)
		})
		for _, principal := range []struct {
			token string
			call  mcpFixtureCall
		}{{user, modern}, {machine, compatibility}} {
			body := verifyRepositorySelectionProbe(t, ctx, db, dispatch, isolated, func() string {
				return principal.call(principal.token, tool, args, http.StatusOK)
			})
			require.NotContains(t, body, initialAccess)
			require.NotContains(t, body, renewedAccess)
		}
		var currentConfig, priorStatus string
		var active, readOnly bool
		require.NoError(t, db.QueryRow(ctx, `
SELECT ds.config::text, ds.is_active, ds.read_only, ds.connection_test_revision, legacy.status
FROM data_sources ds JOIN organization_gitlab_connections conn
    ON (ds.organization_id,ds.credential_id,ds.organization_gitlab_connection_id)=(conn.organization_id,conn.credential_id,conn.id)
JOIN credentials legacy ON (legacy.organization_id,legacy.slug)=(ds.organization_id,$2)
WHERE (ds.organization_id,ds.slug)=(10,$1)`, sourceSlug, legacy.Slug).Scan(&currentConfig, &active, &readOnly, &currentRevision, &priorStatus))
		require.Equal(t, config, currentConfig)
		require.True(t, active)
		require.True(t, readOnly)
		require.Equal(t, "rotated", priorStatus)
		require.GreaterOrEqual(t, probes.Load(), int32(3))

		before := probes.Load()
		expireAfterLookup.Store(true)
		denied = compatibility(machine, tool, args, http.StatusOK)
		require.Contains(t, denied, "AUTH_FORBIDDEN")
		require.Equal(t, before, probes.Load())
		require.Empty(t, dispatch)
		var finalRevision int64
		require.NoError(t, db.QueryRow(ctx, "SELECT connection_test_revision FROM data_sources WHERE (organization_id,slug)=(10,$1)", sourceSlug).Scan(&finalRevision))
		require.Equal(t, currentRevision, finalRevision)
	})

	t.Run("managed GitLab backend adoption", func(t *testing.T) {
		const source = "gitlab-schema-fixture"
		const writerScopes = "read_user api write_repository"
		const commit = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		const fixturePipeline = `{"metadata":{"slug":"adopted","name":"Adopted pipeline"},"steps":[{"kind":"query","slug":"read","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-orders"}}]}`
		ctx := t.Context()
		projectSlugs := []string{"gitlab-adopt-rest", "gitlab-adopt-modern", "gitlab-adopt-legacy", "gitlab-adopt-wrong-origin", "gitlab-adopt-legacy-receipt"}
		_, err := db.Exec(ctx, "INSERT INTO projects(organization_id,name,slug) SELECT 10,slug,slug FROM unnest($1::text[]) slug", projectSlugs)
		require.NoError(t, err)
		// Each managed setup owns its source slug and stays on its original project.
		_, err = db.Exec(ctx, `
INSERT INTO project_repository_setups (organization_id,project_id,slug,request,result,status)
SELECT p.organization_id,p.id,setup.slug,
    jsonb_build_object('provider','gitlab','owner','nested','repository_name','fixture',
                       'tracked_branch',p.slug,'pipeline_dir','pipelines','create_private_repository',true),
    jsonb_strip_nulls(jsonb_build_object('repository_id','42','repository_url',setup.url,'repository_instance',setup.instance,
                       'first_commit_sha','bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb','future_field','retained')),
    'source_created'
FROM (VALUES ($1::text,'gitlab-schema-fixture',$3::text,$4::text),($2::text,'unrelated-gitlab-setup',$3,$4),
             ($5::text,$5,$3,$7::text),($6::text,$6,$3||'.git',NULL)) setup(project,slug,url,instance)
JOIN projects p ON p.organization_id=10 AND p.slug=setup.project`, projectSlugs[1], projectSlugs[2], webURL, server.URL+"/gitlab",
			projectSlugs[3], projectSlugs[4], server.URL[:strings.LastIndex(server.URL, ":")]+":1/gitlab")
		require.NoError(t, err)
		assertSetupStatus := func(project, expected string) {
			t.Helper()
			var status, future, firstCommit string
			var hasLease bool
			require.NoError(t, db.QueryRow(ctx, `SELECT s.status,s.result->>'future_field',s.result->>'first_commit_sha',s.lease_owner IS NOT NULL
FROM project_repository_setups s JOIN projects p ON p.id=s.project_id AND p.organization_id=s.organization_id
WHERE p.organization_id=10 AND p.slug=$1`, project).Scan(&status, &future, &firstCommit, &hasLease))
			require.Equal(t, expected, status)
			require.Equal(t, "retained", future)
			require.Equal(t, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", firstCommit)
			require.False(t, hasLease)
		}
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), "DELETE FROM projects WHERE organization_id=10 AND slug=ANY($1)", projectSlugs)
			require.NoError(t, err)
			_, err = db.Exec(context.WithoutCancel(ctx), "DELETE FROM data_sources WHERE organization_id=10 AND slug=ANY($1)", projectSlugs[3:])
			require.NoError(t, err)
		})
		_, err = db.Exec(ctx, `
INSERT INTO permissions(resource,action) VALUES ('projects','update'),('datasources','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id)
SELECT r.id,p.id FROM roles r CROSS JOIN permissions p WHERE (r.organization_id,r.slug)=(10,'gitlab-schema-fixture')
AND (p.resource,p.action) IN (('projects','update'),('datasources','read')) ON CONFLICT DO NOTHING;`)
		require.NoError(t, err)
		_, err = db.Exec(ctx, `
INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','projects',p.id FROM projects p
JOIN roles r ON (r.organization_id,r.slug)=(10,'gitlab-schema-fixture')
CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
WHERE p.organization_id=10 AND p.slug=ANY($1);`, projectSlugs)
		require.NoError(t, err)
		enableFixture := func() {
			t.Helper()
			_, err := db.Exec(ctx, "UPDATE data_sources SET is_active=true, read_only=false WHERE organization_id=10 AND slug=$1", source)
			require.NoError(t, err)
		}
		enableFixture()
		repository := repostore.NormalizeRemoteURL(webURL)
		payload := func(branch string) string {
			sourceSlug := source
			if branch == projectSlugs[3] || branch == projectSlugs[4] {
				sourceSlug = branch
			}
			return fmt.Sprintf(`{"mode":"adopt_existing","data_source_slug":%q,"tracked_branch":%q,"pipeline_dir":"pipelines","expected_repository":%q}`,
				sourceSlug, branch, repository)
		}
		user, machine := issueToken(t, false), issueToken(t, true)
		mcp := func(call mcpFixtureCall, token, project string) string {
			return call(token, "adopt_project_pipeline_backend", mcpODCSArguments(t, project, "", "", payload(project), nil), http.StatusOK)
		}
		setWriteScope := func(enabled bool) error {
			_, err := db.Exec(ctx, `UPDATE credential_oauth_grants SET scopes=CASE
    WHEN $1::bool THEN array_append(array_remove(scopes,'write_repository'),'write_repository')
    ELSE array_remove(scopes,'write_repository') END
WHERE credential_id=(SELECT credential_id FROM organization_gitlab_connections WHERE organization_id=10)`, enabled)
			return err
		}
		var rejectedRequest pipelinegit.RemoteSourceRequest
		var snapshots int
		loseWriteScope := false
		invalidPipeline := false
		executor := projectBackendSnapshotFunc(func(checkCtx context.Context, req pipelinegit.RemoteSourceRequest) (*pipelinegit.RemoteSourceSnapshot, error) {
			if err := providercall.Check(checkCtx); err != nil {
				return nil, err
			}
			snapshots++
			assert.Equal(t, datasourcessvc.AdoptPipelineBackendOperation, req.Delegated.Git.GitOperation())
			assert.Equal(t, repository, req.Delegated.Repository)
			assert.NotNil(t, req.Auth.GitLabFileRead)
			if loseWriteScope {
				loseWriteScope = false
				rejectedRequest = req
				if err := setWriteScope(false); err != nil {
					return nil, err
				}
			}
			ref := "refs/heads/" + req.Branch
			lastCommit := commit
			body := fixturePipeline
			if invalidPipeline {
				body = `{"metadata":`
			}
			return &pipelinegit.RemoteSourceSnapshot{
				SourceRepo: &repository, SourceRef: &ref, LastAppliedCommit: &lastCommit,
				Files: map[string][]byte{"pipelines/adopted.pipeline.json": []byte(body)},
			}, nil
		})
		projectService.adopt = projectssvc.New(stack.Txm, projects.NewRepository(), nil, nil, sourceService,
			pipelineStore, nil, nil, nil, projectssvc.WithRemotePipelineBackendExecution(executor, 8<<20))
		t.Cleanup(func() { projectService.adopt = nil })
		providerHandler.Store(nil)
		requireMCPErrorCode(t, mcp(modern, user, projectSlugs[1]), "AUTH_FORBIDDEN")
		require.Zero(t, snapshots)
		var contacts atomic.Int32
		writer := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/gitlab/oauth/token":
				_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":%q,"expires_in":3600,"scope":%q}`, initialAccess, initialRefresh, writerScopes)
			case "/gitlab/api/v4/user":
				assert.Equal(t, "Bearer "+initialAccess, r.Header.Get("Authorization"))
				_, _ = fmt.Fprint(w, `{"id":36,"name":"Fixture Account","username":"fixture"}`)
			case "/gitlab/api/v4/projects/42":
				assert.Equal(t, "Bearer "+initialAccess, r.Header.Get("Authorization"))
				contacts.Add(1)
				_, _ = fmt.Fprintf(w, `{"id":42,"name":"fixture","path_with_namespace":"nested/fixture","web_url":%q,"http_url_to_repo":%q,"default_branch":"saved-main"}`, webURL, webURL+".git")
			default:
				t.Errorf("unexpected GitLab request %q", r.URL.Path)
				http.NotFound(w, r)
			}
		})
		providerHandler.Store(&writer)
		t.Cleanup(func() { providerHandler.Store(nil) })
		install, err := stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{
			Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentRotate, IncludeWriteScopes: true,
		})
		require.NoError(t, err)
		_, err = stack.Credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: "synthetic-writer"})
		require.NoError(t, err)
		enableFixture()
		loseWriteScope = true
		requireMCPErrorCode(t, mcp(modern, user, projectSlugs[1]), "AUTH_FORBIDDEN")
		require.Equal(t, 1, snapshots)
		var untouched bool
		require.NoError(t, db.QueryRow(ctx, "SELECT pipeline_backend_data_source_id IS NULL FROM projects WHERE organization_id=10 AND slug=$1", projectSlugs[1]).Scan(&untouched))
		require.True(t, untouched)
		assertSetupStatus(projectSlugs[1], "source_created")
		binding := rejectedRequest.Delegated
		require.NotNil(t, binding)
		credentialSlug, revision, valid := strings.Cut(rejectedRequest.Auth.CredentialReference, "/")
		require.True(t, valid)
		updatedAt, err := time.Parse(time.RFC3339Nano, revision)
		require.NoError(t, err)
		executions := executionrequests.New()
		id := uuid.New()
		deadline := time.Now().Add(time.Minute)
		require.NoError(t, executions.Create(ctx, db, executionrequests.Request{
			ID: id, OrganizationSlug: "first", Kind: "delegated_odcs_source_snapshot",
			RequestCiphertext: []byte("synthetic"), DeadlineAt: deadline,
		}, deadline))
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), "DELETE FROM execution_requests WHERE id=$1", id)
			require.NoError(t, err)
		})
		target := executionrequests.ProjectGitSourceTarget{
			Project: binding.Project, ProjectTarget: binding.ProjectGrant.TargetID,
			Repository: binding.Repository, Branch: binding.Branch, PipelineDir: binding.PipelineDir,
			GitBranchTarget: executionrequests.GitBranchTarget{
				RequestID: id, Operation: binding.Git.GitOperation(), Source: binding.Source, SourceType: model.DataSourceTypeGitlab,
				Config: binding.Git.Config, ConnectionRevision: binding.Git.Revision, Authority: binding.Git.Authorization,
				Credential: credentialSlug, CredentialUpdatedAt: updatedAt, GitLabAccountID: rejectedRequest.Auth.GitLabFileRead.AccountID,
			},
		}
		bound, err := executions.BindDelegatedProjectGitSource(ctx, db, target)
		require.NoError(t, err)
		require.False(t, bound)
		require.NoError(t, setWriteScope(true))
		bound, err = executions.BindDelegatedProjectGitSource(ctx, db, target)
		require.NoError(t, err)
		require.True(t, bound)
		claim, claimed, err := executions.Claim(ctx, executorDB, id)
		require.NoError(t, err)
		require.True(t, claimed)
		checkClaim := func() executionrequests.ProjectGitSourceAuthorization {
			t.Helper()
			operation := datasourcessvc.AdoptPipelineBackendOperation
			facts, err := executions.ClaimedProjectGitSourceAuthorization(ctx, executorDB, id, claim.ClaimToken,
				authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation),
				authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, operation),
				binding.PipelineDir, "projects:update")
			require.NoError(t, err)
			return facts
		}
		require.Equal(t, binding.ProjectGrant.TargetID, checkClaim().Project.TargetID)
		require.NoError(t, setWriteScope(false))
		require.Empty(t, checkClaim().Project.TargetID)
		require.NoError(t, setWriteScope(true))

		invalidPipeline = true
		denied := mcp(modern, user, projectSlugs[1])
		require.Contains(t, denied, `"isError":true`)
		require.NoError(t, db.QueryRow(ctx, "SELECT pipeline_backend_data_source_id IS NULL FROM projects WHERE organization_id=10 AND slug=$1", projectSlugs[1]).Scan(&untouched))
		require.True(t, untouched)
		assertSetupStatus(projectSlugs[1], "source_created")
		invalidPipeline = false

		_, err = db.Exec(ctx, `UPDATE project_repository_setups SET lease_owner='fixture',lease_until=clock_timestamp()+interval '3 minutes'
WHERE organization_id=10 AND slug=$1`, source)
		require.NoError(t, err)
		denied = mcp(modern, user, projectSlugs[1])
		require.Contains(t, denied, `"isError":true`)
		require.NoError(t, db.QueryRow(ctx, "SELECT pipeline_backend_data_source_id IS NULL FROM projects WHERE organization_id=10 AND slug=$1", projectSlugs[1]).Scan(&untouched))
		require.True(t, untouched)
		_, err = db.Exec(ctx, "UPDATE project_repository_setups SET lease_owner=NULL,lease_until=NULL WHERE organization_id=10 AND slug=$1", source)
		require.NoError(t, err)
		assertSetupStatus(projectSlugs[1], "source_created")

		for _, raw := range []string{
			request(t, http.MethodPut, "/organizations/first/projects/"+projectSlugs[0]+"/pipeline-backend", user, payload(projectSlugs[0]), http.StatusOK),
			mcpStructuredResult(t, mcp(modern, user, projectSlugs[1])),
			mcpStructuredResult(t, mcp(compatibility, machine, projectSlugs[2])),
		} {
			require.Contains(t, raw, commit)
			require.NotContains(t, raw, initialAccess)
		}
		assertSetupStatus(projectSlugs[1], "attached")
		assertSetupStatus(projectSlugs[2], "source_created")

		// Use independent sources for the wrong-instance and legacy receipt cases.
		_, err = db.Exec(ctx, `WITH sources AS (
    INSERT INTO data_sources(organization_id,credential_id,name,slug,type,is_active,config,organization_gitlab_connection_id)
    SELECT 10,credential_id,s,s,type,true,config,organization_gitlab_connection_id
    FROM data_sources CROSS JOIN unnest($1::text[]) s WHERE organization_id=10 AND slug=$2 RETURNING id
)
INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','datasources',sources.id FROM sources
CROSS JOIN roles r CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
WHERE r.organization_id=10 AND r.slug=$2`, projectSlugs[3:], source)
		require.NoError(t, err)
		require.Contains(t, mcpStructuredResult(t, mcp(modern, user, projectSlugs[3])), commit)
		assertSetupStatus(projectSlugs[3], "source_created")

		require.Contains(t, mcpStructuredResult(t, mcp(compatibility, machine, projectSlugs[4])), commit)
		assertSetupStatus(projectSlugs[4], "attached")
		require.Equal(t, 8, snapshots)
		require.EqualValues(t, 8, contacts.Load())
	})
}

type projectBackendSnapshotFunc func(context.Context, pipelinegit.RemoteSourceRequest) (*pipelinegit.RemoteSourceSnapshot, error)

func (f projectBackendSnapshotFunc) SupportsDelegatedProjectSource() bool { return true }

func (f projectBackendSnapshotFunc) ExecuteGitSourceSnapshot(ctx context.Context, request pipelinegit.RemoteSourceRequest) (*pipelinegit.RemoteSourceSnapshot, error) {
	return f(ctx, request)
}

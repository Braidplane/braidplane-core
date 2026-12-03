package e2e

import (
	"encoding/json"
	"encoding/pem"
	"log/slog"
	"net/http"
	"net/http/cgi" //nolint:gosec // Synthetic Git HTTP backend on the pinned Go toolchain.
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkLegacyManagedGitSources(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack,
	sources datasourcessvc.Service, nativeExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, native, user, machine string,
) {
	t.Helper()
	const field = "legacy_git_column"
	const row = "synthetic-legacy-git-row"
	root := t.TempDir()
	repo := filepath.Join(root, "legacy.git")
	gitPath, err := exec.LookPath("git")
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(repo, 0o700))
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), gitPath, args...)
		cmd.Dir, cmd.Env = repo, repostore.SanitizedGitEnv(os.Environ(), nil)
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	}
	runGit("init", "--initial-branch=main")
	require.NoError(t, os.WriteFile(filepath.Join(repo, "data.csv"), []byte(field+"\n"+row+"\n"), 0o600))
	runGit("add", "data.csv")
	runGit("-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--no-gpg-sign", "-m", "seed fixture")

	pool, err := connector.NewManager(connector.NewConnector, connector.RuntimePoolSettings{})
	require.NoError(t, err)
	*nativeExecutor, err = queriessvc.NewLocalConnectorExecutor(pool)
	require.NoError(t, err)
	t.Cleanup(func() {
		*nativeExecutor = nil
		require.NoError(t, pool.Close())
	})
	worker := consumer.NewDataSourceSchemaImportWorker(sources, slog.New(slog.DiscardHandler))

	for _, provider := range []string{"github", "gitlab"} {
		t.Run(provider, func(t *testing.T) {
			ctx := t.Context()
			source := slug.Slug("legacy-" + provider)
			path := "/organizations/first/data-sources/" + source.String()
			providerToken := "synthetic-" + source.String() + "-token"
			backend := &cgi.Handler{
				Path: gitPath, Args: []string{"http-backend"},
				Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture"},
			}
			var requests, uploads atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				username, password, ok := r.BasicAuth()
				if !ok || username != "fixture" || password != providerToken {
					w.Header().Set("WWW-Authenticate", `Basic realm="fixture"`)
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				switch {
				case r.Method == http.MethodGet && r.URL.RequestURI() == "/legacy.git/info/refs?service=git-upload-pack":
				case r.Method == http.MethodPost && r.URL.RequestURI() == "/legacy.git/git-upload-pack":
					uploads.Add(1)
				default:
					t.Errorf("unexpected Git request %s %s", r.Method, r.URL.RequestURI())
					w.WriteHeader(http.StatusNotFound)
					return
				}
				backend.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			caPath := filepath.Join(t.TempDir(), "fixture.pem")
			require.NoError(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600))
			t.Setenv("GIT_SSL_CAINFO", caPath)

			credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
				Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: source},
				CredentialType: credentialssvc.StaticCredentialTypeGit,
				PlaintextJSON:  []byte(`{"auth_type":"https","username":"fixture","token":"` + providerToken + `"}`),
			})
			require.NoError(t, err)
			_, err = db.Exec(ctx, `
INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
    SELECT 10,id,$2,$2,$3,true,jsonb_build_object('repo_url',$4::text,'default_branch','main','allow_private_hosts',true)
    FROM credentials WHERE organization_id=10 AND slug=$1;
INSERT INTO queries (data_source_id,slug,name,data)
    SELECT id,'read','Legacy read',jsonb_build_object('statement','{"type":"git","operation":"read","path":"data.csv","format":"csv"}'::text)
    FROM data_sources WHERE organization_id=10 AND slug=$2;
INSERT INTO roles (organization_id,name,slug) VALUES (10,$2,$2);
INSERT INTO permissions (resource,action) VALUES ('datasources','update'),('queries','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
    WHERE r.organization_id=10 AND r.slug=$2 AND (p.resource,p.action) IN (('datasources','update'),('queries','execute'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource',target.kind,target.id
    FROM roles r JOIN data_sources ds ON ds.organization_id=r.organization_id AND ds.slug=$2
    JOIN queries q ON q.data_source_id=ds.id AND q.slug='read'
    CROSS JOIN LATERAL (VALUES ('datasources',ds.id),('queries',q.id)) target(kind,id)
    CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
    WHERE r.organization_id=10 AND r.slug=$2;`, pgx.QueryExecModeSimpleProtocol, credential.Slug, source, provider, server.URL+"/legacy.git")
			require.NoError(t, err)

			request(t, http.MethodPost, path+"/schema", native, "", http.StatusAccepted)
			job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(ctx, `SELECT id,args,queue FROM river_job WHERE kind='data_source_schema_import'
    AND args->>'organization_slug'='first' AND args->>'data_source_slug'=$1`, source).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.Equal(t, jobs.DataSourceSchemaImportQueue, job.Queue)
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			require.False(t, job.Args.Delegated)
			require.NotContains(t, string(job.EncodedArgs), providerToken)
			require.NoError(t, worker.Work(ctx, job))
			require.Positive(t, uploads.Load())
			schemaUploads := uploads.Load()
			body := request(t, http.MethodPost, path+"/queries/read/execute", native, "{}", http.StatusOK)
			require.Contains(t, body, row)
			require.NotContains(t, body, providerToken)
			require.Greater(t, uploads.Load(), schemaUploads)

			type retainedState struct {
				attempt, status, schema string
				jobs, reads, releases   int
			}
			readState := func(t *testing.T) retainedState {
				t.Helper()
				var state retainedState
				require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(ds.schema_import_attempt_id,''),ds.schema_import_status,sm.schema_data::text,
    (SELECT count(*) FROM river_job WHERE kind='data_source_schema_import' AND args->>'organization_slug'='first' AND args->>'data_source_slug'=$1),
    (SELECT count(*) FROM query_executions qe JOIN queries q ON q.id=qe.query_id WHERE q.data_source_id=ds.id),
    (SELECT count(*) FROM events e WHERE e.organization_id=10 AND e.entity_slug=$1 AND e.entity_type='data_source'
        AND e.event_class='security_audit' AND e.action='read' AND e.metadata->>'operation'='runtime')
    FROM data_sources ds JOIN schema_metadata sm ON sm.data_source_id=ds.id WHERE ds.organization_id=10 AND ds.slug=$1`, source).
					Scan(&state.attempt, &state.status, &state.schema, &state.jobs, &state.reads, &state.releases))
				return state
			}
			before := readState(t)
			require.Equal(t, "ready", before.status)
			require.Contains(t, before.schema, field)
			require.NotContains(t, before.schema, providerToken)
			require.Equal(t, 1, before.jobs)
			require.Equal(t, 1, before.reads)
			require.Equal(t, 2, before.releases)
			requestsBefore := requests.Load()
			for _, actor := range []struct{ name, token string }{{"user", user}, {"machine", machine}} {
				t.Run(actor.name, func(t *testing.T) {
					body := request(t, http.MethodPost, path+"/schema", actor.token, "", http.StatusForbidden)
					require.Contains(t, body, datasourcessvc.ErrDelegatedSchemaUnavailable.Code())
					require.NotContains(t, body, providerToken)
					body = request(t, http.MethodPost, path+"/queries/read/execute", actor.token, "{}", http.StatusForbidden)
					require.Contains(t, body, queriessvc.ErrDelegatedQueryUnavailable.Code())
					require.NotContains(t, body, providerToken)
					require.NotContains(t, body, row)
					require.Equal(t, requestsBefore, requests.Load())
					require.Equal(t, before, readState(t))
				})
			}
		})
	}
}

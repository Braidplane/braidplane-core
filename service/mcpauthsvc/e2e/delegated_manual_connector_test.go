package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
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
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkIsolatedManualConnectorCalls(t *testing.T, db *pgxpool.Pool, service pipelinesvc.Service, refs datasourcerefssvc.Service, stack *datasourcee2e.Stack,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
	machineToken string, executor *queriessvc.ConnectorExecutor,
) {
	t.Helper()
	const path = "/organizations/first/projects/visible/environments/isolated-run-qa/pipelines/isolated-manual-run:execute"
	const sourceSlug = "isolated-run-source"
	credential, err := stack.Credentials.CreateStaticSecret(t.Context(), credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: sourceSlug},
		CredentialType: credentialssvc.StaticCredentialTypeHTTP, PlaintextJSON: []byte(`{"bearer_token":"synthetic-run-token"}`),
	})
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `
INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
SELECT 10,id,'Isolated run source',$1,'http',true,'{"base_url":"https://initial.example.test"}' FROM credentials WHERE organization_id=10 AND slug=$2`,
		sourceSlug, credential.Slug)
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `
INSERT INTO environments (id,organization_id,slug,name) VALUES (981,10,'isolated-run-qa','Isolated run QA');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (981,10,11,981);
INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit)
VALUES (982,11,'isolated-manual-run','Isolated manual run',
    '{"metadata":{"slug":"isolated-manual-run","name":"Isolated manual run"},"steps":[{"kind":"query","slug":"read","query":{"data_source_ref":"remote","operation_type":"http","operation_ref":"fetch-json"}}]}',
    'pipelines/isolated-manual-run.json','refs/heads/main',repeat('c',40));
INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
    SELECT 982,project_id,slug,spec_jsonb,repeat('c',64) FROM pipeline_specs WHERE id=982;
UPDATE pipeline_specs SET current_version_id=982 WHERE id=982;
INSERT INTO pipeline_references (id,project_id,slug,name,current_version_id) VALUES (982,11,'isolated-manual-run','Isolated manual run',982);
INSERT INTO pipeline_deployments (id,project_id,project_environment_id,pipeline_slug,current_version_id,deployed_by_actor_type,deployed_by_actor_slug)
    VALUES (982,11,981,'isolated-manual-run',982,'user','member');
INSERT INTO data_source_refs (id,slug,name,data_source_type,required_capabilities,pipeline_spec_id)
    VALUES (983,'remote','Remote source','http',ARRAY['pipeline_source'],982);
INSERT INTO data_source_bindings (project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
    SELECT 981,983,id,10,11,982 FROM data_sources WHERE slug='isolated-run-source' AND organization_id=10;
INSERT INTO queries (id,data_source_id,slug,name,data)
    SELECT 984,id,'fetch-json','Fetch JSON',jsonb_build_object('statement','{"type":"http","method":"GET","path":"/first"}'::text)
    FROM data_sources WHERE slug='isolated-run-source' AND organization_id=10;
INSERT INTO roles (id,organization_id,name,slug) VALUES (982,10,'Isolated run starter','isolated-run-starter');
INSERT INTO permissions (resource,action) VALUES ('pipelines','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 982,id FROM permissions WHERE resource='pipelines' AND action='execute';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    VALUES (10,19,NULL,982,'resource','pipelines',982),(10,NULL,15,982,'resource','pipelines',982);
`)
	require.NoError(t, err)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 15*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		15*time.Second, connector.NewConnector, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	*executor = broker
	t.Cleanup(func() {
		*executor = nil
		require.NoError(t, isolated.Close())
	})
	worker := consumer.NewPipelineRunExecutionWorker(service, logger)
	for _, tc := range []struct {
		name        string
		machine     bool
		first, next int32
	}{
		{name: "allowed-user", first: 1, next: 1},
		{name: "allowed-machine", machine: true, first: 1, next: 1},
		{name: "allowed-retained-file", first: 1, next: 1},
		{name: "revoked-before-dispatch"},
		{name: "rotated-credential"},
		{name: "changed-binding"},
		{name: "changed-configuration"},
		{name: "revoked-before-follow-up", first: 1},
		{name: "revoked-during-response", first: 1, next: 1},
		{name: "incomplete-provider-response", first: 1, next: 1},
		{name: "allowed-captured-plan", first: 1, next: 1},
		{name: "captured-binding-changed-before-claim"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			allowed := strings.HasPrefix(tc.name, "allowed-")
			token := machineToken
			if !tc.machine {
				token = issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			}
			revoke := func() error {
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				return err
			}
			var first, next atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "Bearer synthetic-run-token", r.Header.Get("Authorization"))
				assert.Equal(t, http.MethodGet, r.Method)
				if r.URL.Path == "/first" {
					first.Add(1)
					if tc.name == "revoked-before-follow-up" {
						assert.NoError(t, revoke())
					}
					http.Redirect(w, r, "/next", http.StatusFound)
					return
				}
				assert.Equal(t, "/next", r.URL.Path)
				next.Add(1)
				if tc.name == "revoked-during-response" {
					assert.NoError(t, revoke())
				}
				if tc.name == "allowed-retained-file" {
					w.Header().Set("Content-Type", "application/octet-stream")
					w.Header().Set("Content-Disposition", `attachment; filename="fixture.txt"`)
					_, _ = w.Write([]byte("synthetic-retained-file"))
					return
				}
				w.Header().Set("Content-Type", "application/json")
				if tc.name == "incomplete-provider-response" {
					w.Header().Set("Content-Length", "200")
				}
				_, _ = w.Write([]byte(`{"marker":"synthetic-isolated-run-result"}`))
			}))
			t.Cleanup(server.Close)
			previous := http.DefaultTransport
			http.DefaultTransport = server.Client().Transport
			t.Cleanup(func() { http.DefaultTransport = previous })
			_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_build_object('base_url',$1::text,'allow_private_hosts',true)
				WHERE organization_id=10 AND slug=$2`, server.URL, sourceSlug)
			require.NoError(t, err)
			captured := strings.Contains(tc.name, "captured-")
			if captured {
				pinManualConnectorFixturePlan(t, db, refs, sourceSlug)
			}
			var historiesBefore int
			require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM query_executions WHERE query_id=984").Scan(&historiesBefore))
			request(t, http.MethodPost, path, token, `{"run_slug":"`+tc.name+`"}`, http.StatusAccepted)
			job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(ctx, `UPDATE river_job j SET state='running' FROM pipeline_runs run
				WHERE run.worker_job_id=j.id AND run.project_environment_id=981 AND run.run_slug=$1 RETURNING j.id,j.args,j.queue`, tc.name).
				Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.Equal(t, jobs.DelegatedPipelineRunQueue, job.Queue)
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			if tc.name == "captured-binding-changed-before-claim" {
				_, err := db.Exec(ctx, "DELETE FROM data_source_bindings WHERE project_environment_id=981 AND pipeline_spec_id=982")
				require.NoError(t, err)
				require.NoError(t, worker.Work(ctx, job))
				var status string
				require.NoError(t, db.QueryRow(ctx, "SELECT status FROM pipeline_runs WHERE project_environment_id=981 AND run_slug=$1", tc.name).Scan(&status))
				require.Equal(t, "failed", status)
				require.Empty(t, dispatch)
				require.Zero(t, first.Load())
				return
			}

			done := make(chan error, 1)
			go func() { done <- worker.Work(ctx, job) }()
			var workErr error
			select {
			case err := <-done:
				var status, timeline string
				require.NoError(t, db.QueryRow(ctx, "SELECT status,timeline::text FROM pipeline_runs WHERE project_environment_id=981 AND run_slug=$1", tc.name).Scan(&status, &timeline))
				t.Fatalf("run %s before isolated dispatch: %v\n%s", status, err, timeline)
			case <-ctx.Done():
				t.Fatal("run did not dispatch")
			case id := <-dispatch:
				require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
				var kind string
				var capturedPlan bool
				require.NoError(t, db.QueryRow(ctx, `SELECT req.kind, run.deployment_resolution_digest IS NOT NULL
					FROM execution_requests req JOIN execution_pipeline_connector_targets target ON target.request_id=req.id
					JOIN pipeline_runs run ON run.id=target.run_id WHERE req.id=$1`, id).Scan(&kind, &capturedPlan))
				require.Equal(t, "delegated_pipeline_connector", kind)
				require.Equal(t, captured, capturedPlan)
				switch tc.name {
				case "revoked-before-dispatch":
					require.NoError(t, revoke())
				case "rotated-credential":
					_, err := db.Exec(ctx, "UPDATE credentials SET updated_at=clock_timestamp() WHERE organization_id=10 AND slug=$1", credential.Slug)
					require.NoError(t, err)
				case "changed-configuration":
					_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(config,'{base_url}','"https://changed.example.test"')
						WHERE organization_id=10 AND slug=$1`, sourceSlug)
					require.NoError(t, err)
				case "changed-binding":
					_, err := db.Exec(ctx, "DELETE FROM data_source_bindings WHERE project_environment_id=981 AND pipeline_spec_id=982")
					require.NoError(t, err)
					t.Cleanup(func() {
						_, err := db.Exec(context.WithoutCancel(ctx), `INSERT INTO data_source_bindings
							(project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
							SELECT 981,983,id,10,11,982 FROM data_sources WHERE organization_id=10 AND slug=$1`, sourceSlug)
						require.NoError(t, err)
					})
				}
				_, err := isolated.Process(ctx, id)
				require.NoError(t, err)
				workErr = <-done
				var sealed []byte
				require.NoError(t, db.QueryRow(ctx, "SELECT result_ciphertext FROM execution_requests WHERE id=$1", id).Scan(&sealed))
				raw, err := cipher.Decrypt(sealed)
				require.NoError(t, err)
				var outcome struct {
					Code   string `json:"error_code"`
					Detail string `json:"public_detail"`
				}
				require.NoError(t, json.Unmarshal(raw, &outcome))
				switch {
				case allowed:
					require.Empty(t, outcome.Code, "%s, provider calls %d and %d", outcome.Detail, first.Load(), next.Load())
				case tc.name == "incomplete-provider-response":
					require.Equal(t, "query_failed", outcome.Code, "%s", outcome.Detail)
					require.NotContains(t, string(raw), "synthetic-isolated-run-result")
				default:
					require.Equal(t, "delegated_provider_authority_lost", outcome.Code, "%s", outcome.Detail)
				}
				var sealedFile bool
				require.NoError(t, db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM retained_file_streams WHERE request_id=$1 AND sealed)", id).Scan(&sealedFile))
				require.Equal(t, tc.name == "allowed-retained-file", sealedFile)
			}
			var status, timeline string
			var histories int
			require.NoError(t, db.QueryRow(ctx, `SELECT status,timeline::text,(SELECT count(*) FROM query_executions WHERE query_id=984)
				FROM pipeline_runs WHERE project_environment_id=981 AND run_slug=$1`, tc.name).Scan(&status, &timeline, &histories))
			switch {
			case allowed:
				require.NoError(t, workErr)
				require.Equal(t, "succeeded", status, timeline)
				if captured {
					require.Equal(t, historiesBefore, histories)
				} else {
					require.Equal(t, historiesBefore+1, histories)
				}
			case tc.name == "incomplete-provider-response":
				require.NoError(t, workErr)
				require.Equal(t, "failed", status, timeline)
				require.NotContains(t, timeline, "synthetic-isolated-run-result")
				require.Equal(t, historiesBefore, histories)
			default:
				require.ErrorIs(t, workErr, authorization.ErrQueuedAuthorityLost)
				require.Equal(t, "canceled", status, timeline)
				require.NotContains(t, timeline, "synthetic-isolated-run-result")
				require.Equal(t, historiesBefore, histories, "refusal cannot produce query history")
			}
			require.Equal(t, tc.first, first.Load())
			require.Equal(t, tc.next, next.Load())
		})
	}
}

func pinManualConnectorFixturePlan(t *testing.T, db *pgxpool.Pool, refs datasourcerefssvc.Service, source slug.Slug) {
	t.Helper()
	ctx := t.Context()
	var authored, config []byte
	require.NoError(t, db.QueryRow(ctx, "SELECT spec_jsonb FROM pipeline_specs WHERE id=982").Scan(&authored))
	require.NoError(t, db.QueryRow(ctx, "SELECT config FROM data_sources WHERE organization_id=10 AND slug=$1", source).Scan(&config))
	compiled, digest, err := contractplan.Compile(contractplan.Input{
		Source:   contractplan.Source{Commit: strings.Repeat("c", 40), Path: "pipelines/isolated-manual-run.json"},
		Authored: authored,
		Operations: []contractplan.Operation{{
			Step: "read", Role: "query", DataSource: "remote", Slug: "fetch-json", Revision: "fixture",
			Content: json.RawMessage(`{"data":{"statement":"{\"type\":\"http\",\"method\":\"GET\",\"path\":\"/first\"}"},"parameters":[]}`),
		}},
	})
	require.NoError(t, err)
	parsed, err := contractplan.Read(compiled, digest)
	require.NoError(t, err)
	portable, err := parsed.RuntimePipeline()
	require.NoError(t, err)
	resolved, err := refs.ResolvePipelineDataSourceRefs(ctx, "first", "visible", "isolated-run-qa", portable)
	require.NoError(t, err)
	require.Len(t, resolved.Resolutions, 1)
	configDigest, err := connector.PublicConfigDigest(model.DataSourceTypeHTTP, config)
	require.NoError(t, err)
	plan, planDigest, err := deploymentplan.Encode(deploymentplan.Plan{
		Organization: "first", Project: "visible", Environment: "isolated-run-qa", Pipeline: resolved.Pipeline, Inputs: resolved.Inputs,
		TemplateDigest: digest, CompiledDigest: digest, CompiledPlan: compiled,
		Targets: []deploymentplan.Target{{Step: "read", Role: "query", Reference: "remote", DataSource: source, ConfigDigest: configDigest, BindingRevision: resolved.Resolutions[0].BindingRevision}},
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
		VALUES (985,11,'isolated-manual-run',$1,$2) ON CONFLICT (id) DO NOTHING`, authored, parsed.AuthoredSpecHash)
	require.NoError(t, err)
	repo := compiledplans.NewRepository()
	stored, err := repo.Create(ctx, db, "first", "visible", compiledplans.CreateParams{
		PipelineSlug: "isolated-manual-run", Digest: digest, AuthoredSpecHash: parsed.AuthoredSpecHash,
		FormatVersion: contractplan.FormatVersion, Materialization: compiled,
	})
	if err != nil {
		require.ErrorIs(t, err, compiledplans.ErrNotFound)
		stored, err = repo.Find(ctx, db, "first", "visible", "isolated-manual-run", digest)
	}
	require.NoError(t, err)
	require.Equal(t, compiled, stored.Materialization)
	_, err = deploymentresolutions.NewRepository().Create(ctx, db, "first", "visible", "isolated-run-qa", "isolated-manual-run", digest, planDigest, plan)
	require.NoError(t, err)
	_, err = db.Exec(ctx, `UPDATE pipeline_deployments SET current_version_id=985,current_resolution_digest=$1 WHERE id=982`, planDigest)
	require.NoError(t, err)
}

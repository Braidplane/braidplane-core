package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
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
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkIsolatedPipelineSinks(t *testing.T, db *pgxpool.Pool, service pipelinesvc.Service, stack *datasourcee2e.Stack, sources datasourcessvc.Service, providers credentialssvc.ProviderRegistry,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
	executor *queriessvc.ConnectorExecutor, runSource *func(context.Context) (*result.ExecutionResult, error),
) {
	t.Helper()
	const path = "/organizations/first/projects/visible/environments/isolated-sink-qa/pipelines/isolated-sink:execute"
	params := datasourcee2e.NewPostgresDataSourceParams("queued-sink-source", "Synthetic row source")
	params.ConfigJSON = json.RawMessage(`{"host":"queued-schema.example.test","port":5432,"database":"app","ssl_mode":"verify-full"}`)
	_, err := sources.Create(t.Context(), "first", model.SystemEventActor(), params)
	require.NoError(t, err)
	credential, err := stack.Credentials.CreateStaticSecret(t.Context(), credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: "isolated-sink-destination"},
		CredentialType: credentialssvc.StaticCredentialTypeHTTP, PlaintextJSON: []byte(`{"bearer_token":"synthetic-sink-token"}`),
	})
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
		SELECT 10,id,'Synthetic sink','isolated-sink-destination','http',true,'{"base_url":"https://invalid.example.test"}'
		FROM credentials WHERE organization_id=10 AND slug=$1`, credential.Slug)
	require.NoError(t, err)
	const spec = `{
		"metadata":{"slug":"isolated-sink","name":"Isolated record sink"},
		"steps":[
			{"kind":"query","slug":"read","query":{"data_source_ref":"rows","operation_type":"sql","operation_ref":"fetch-rows",
				"output_contract":{"name":"synthetic-rows","representation":"rows","fields":[{"name":"id","type":"string","required":true},{"name":"name","type":"string","required":true}]}}},
			{"kind":"sink","slug":"publish","sink":{"input":"read","data_source_ref":"destination","operation_type":"http",
				"input_contract":{"name":"synthetic-rows","representation":"rows","fields":[{"name":"id","type":"string","required":true},{"name":"name","type":"string","required":true}]},
				"idempotency_class":"deduplicated_by_ledger",
				"operation_inline":{"type":"http","method":"PUT","path":"/records/{{runtime.sink.record_id}}","body":"{{input}}"},
				"config":{"record_updates":{"identity_field":"id","readback":{"identity_field":"id"},"fields":{"name":"label"},"max_records":1}}
			}}
		]
	}`
	_, err = db.Exec(t.Context(), `INSERT INTO environments (id,organization_id,slug,name) VALUES (991,10,'isolated-sink-qa','Isolated sink QA');
		INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (991,10,11,991);
		INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit)
			VALUES (992,11,'isolated-sink','Isolated sink','{}','pipelines/sink.json','refs/heads/main',repeat('c',40));
		INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
			SELECT 992,project_id,slug,spec_jsonb,repeat('c',64) FROM pipeline_specs WHERE id=992;
		UPDATE pipeline_specs SET current_version_id=992 WHERE id=992;
		INSERT INTO pipeline_references (id,project_id,slug,name,current_version_id) VALUES (992,11,'isolated-sink','Isolated sink',992);
		INSERT INTO pipeline_deployments (id,project_id,project_environment_id,pipeline_slug,current_version_id,deployed_by_actor_type,deployed_by_actor_slug)
			VALUES (992,11,991,'isolated-sink',992,'user','member');
		INSERT INTO data_source_refs (id,slug,name,data_source_type,required_capabilities,pipeline_spec_id)
			VALUES (993,'rows','Synthetic rows','postgres',ARRAY['pipeline_source'],992),
				(994,'destination','Synthetic destination','http',ARRAY['pipeline_sink'],992);
		INSERT INTO data_source_bindings (project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
			SELECT 991,993,id,10,11,992 FROM data_sources WHERE slug='queued-sink-source' AND organization_id=10
			UNION ALL SELECT 991,994,id,10,11,992 FROM data_sources WHERE slug='isolated-sink-destination' AND organization_id=10;
		INSERT INTO queries (id,data_source_id,slug,name,data)
			SELECT 995,id,'fetch-rows','Fetch rows',jsonb_build_object('statement','{"type":"postgres","sql":"SELECT 1"}'::text)
			FROM data_sources WHERE slug='queued-sink-source' AND organization_id=10;
		INSERT INTO roles (id,organization_id,name,slug) VALUES (992,10,'Sink run starter','sink-run-starter');
		INSERT INTO permissions (resource,action) VALUES ('pipelines','execute') ON CONFLICT DO NOTHING;
		INSERT INTO role_permissions (role_id,permission_id) SELECT 992,id FROM permissions WHERE resource='pipelines' AND action='execute';
		INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
			VALUES (10,19,992,'resource','pipelines',992);`)
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), "UPDATE pipeline_specs SET spec_jsonb=$1 WHERE id=992", spec)
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), "UPDATE pipeline_versions SET spec_jsonb=$1 WHERE id=992", spec)
	require.NoError(t, err)
	*runSource = func(context.Context) (*result.ExecutionResult, error) {
		return result.NewSQLResult("postgres", &result.SQLResult{
			ColumnNames: []string{"id", "name"}, Rows: []map[string]any{{"id": "fixture", "name": "synthetic-value"}},
		}, 0, nil), nil
	}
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
		*runSource = nil
		require.NoError(t, isolated.Close())
	})
	worker := consumer.NewPipelineRunExecutionWorker(service, logger)
	for _, tc := range []struct {
		name, runStatus, ledgerState string
		puts, reads                  int32
		reconcile                    bool
	}{
		{"confirmed-readback", "succeeded", "succeeded", 1, 1, false},
		{"revoked-before-write", "canceled", "in_progress", 0, 0, false},
		{"revoked-before-readback", "canceled", "in_progress", 1, 0, false},
		{"revoked-during-readback", "canceled", "in_progress", 1, 1, false},
		{"unconfirmed-readback", "failed", "in_progress", 1, 1, false},
		{"reconcile-existing-claim", "succeeded", "succeeded", 0, 1, true},
		{"revoked-before-reconciling-claim", "canceled", "in_progress", 0, 0, true},
		{"reconcile-different-record", "failed", "in_progress", 0, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			revoke := func() error {
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				return err
			}
			var puts, reads atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "Bearer synthetic-sink-token", r.Header.Get("Authorization"))
				assert.Equal(t, "/records/fixture", r.URL.Path)
				if r.Method == http.MethodPut {
					puts.Add(1)
					var body map[string]string
					assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
					assert.Equal(t, map[string]string{"label": "synthetic-value"}, body)
					if tc.name == "revoked-before-readback" {
						assert.NoError(t, revoke())
					}
					w.WriteHeader(http.StatusNoContent)
					return
				}
				assert.Equal(t, http.MethodGet, r.Method)
				reads.Add(1)
				if tc.name == "revoked-during-readback" {
					assert.NoError(t, revoke())
				}
				w.Header().Set("Content-Type", "application/json")
				if tc.name == "unconfirmed-readback" {
					_, _ = w.Write([]byte(`{"id":"fixture"}`))
					return
				}
				if tc.name == "reconcile-different-record" {
					_, _ = w.Write([]byte(`{"id":"fixture","label":"different"}`))
					return
				}
				_, _ = w.Write([]byte(`{"id":"fixture","label":"synthetic-value"}`))
			}))
			t.Cleanup(server.Close)
			previous := http.DefaultTransport
			http.DefaultTransport = server.Client().Transport
			t.Cleanup(func() { http.DefaultTransport = previous })
			_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_build_object('base_url',$1::text,'allow_private_hosts',true)
				WHERE organization_id=10 AND slug='isolated-sink-destination'`, server.URL)
			require.NoError(t, err)
			request(t, http.MethodPost, path, token, `{"run_slug":"`+tc.name+`"}`, http.StatusAccepted)
			if tc.reconcile {
				key := fmt.Sprintf("record:v1:%x", sha256.Sum256([]byte(tc.name+"\x00publish\x00fixture")))
				_, err := db.Exec(ctx, `INSERT INTO pipeline_sink_effects (project_environment_id,run_slug,sink_step_slug,idempotency_key,idempotency_class,replay_method,replay_decision)
					VALUES (991,$1,'publish',$2,'deduplicated_by_ledger','durable_effect_ledger','execute_first_attempt')`, tc.name, key)
				require.NoError(t, err)
			}
			job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(ctx, `UPDATE river_job j SET state='running' FROM pipeline_runs run
				WHERE run.worker_job_id=j.id AND run.project_environment_id=991 AND run.run_slug=$1 RETURNING j.id,j.args,j.queue`, tc.name).
				Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			done := make(chan error, 1)
			go func() { done <- worker.Work(ctx, job) }()
			select {
			case err := <-done:
				var timeline string
				require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE project_environment_id=991 AND run_slug=$1", tc.name).Scan(&timeline))
				t.Fatalf("run finished before isolated sink dispatch: %v\n%s", err, timeline)
			case <-ctx.Done():
				t.Fatal("sink did not dispatch")
			case id := <-dispatch:
				require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
				var kind, ledgerState string
				require.NoError(t, db.QueryRow(ctx, `SELECT req.kind, effect.state FROM execution_requests req
					JOIN execution_pipeline_connector_targets target ON target.request_id=req.id
					JOIN pipeline_runs run ON run.id=target.run_id
					JOIN pipeline_sink_effects effect ON (effect.project_environment_id,effect.run_slug)=(run.project_environment_id,run.run_slug)
					WHERE req.id=$1`, id).Scan(&kind, &ledgerState))
				require.Equal(t, "delegated_pipeline_connector", kind)
				require.Equal(t, "in_progress", ledgerState)
				if tc.name == "revoked-before-write" || tc.name == "revoked-before-reconciling-claim" {
					require.NoError(t, revoke())
				}
				_, err := isolated.Process(ctx, id)
				require.NoError(t, err)
				code := ""
				if strings.HasPrefix(tc.name, "revoked-") {
					code = "delegated_provider_authority_lost"
				} else if tc.name == "unconfirmed-readback" {
					code = "http_acknowledgement_uncertain"
				}
				assertIsolatedSinkOutcome(t, db, cipher, id.String(), code)
			}
			err = <-done
			if strings.HasPrefix(tc.name, "revoked-") {
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			} else {
				require.NoError(t, err)
			}
			var status, ledgerState, timeline string
			require.NoError(t, db.QueryRow(ctx, `SELECT run.status,effect.state,run.timeline::text FROM pipeline_runs run
				JOIN pipeline_sink_effects effect ON (effect.project_environment_id,effect.run_slug)=(run.project_environment_id,run.run_slug)
				WHERE run.project_environment_id=991 AND run.run_slug=$1`, tc.name).Scan(&status, &ledgerState, &timeline))
			require.Equal(t, tc.runStatus, status, timeline)
			require.Equal(t, tc.ledgerState, ledgerState)
			if tc.name == "unconfirmed-readback" {
				require.Contains(t, timeline, `"automatic_retry_prohibited": true`)
			}
			require.Equal(t, tc.puts, puts.Load())
			require.Equal(t, tc.reads, reads.Load())
		})
	}
	t.Run("s3", func(t *testing.T) {
		checkIsolatedS3Sink(t, db, stack, cipher, dispatch, isolated, worker.Work, spec, path, request, issueToken)
	})
	t.Run("hubspot", func(t *testing.T) {
		checkIsolatedHubSpotSink(t, db, stack, providers, cipher, dispatch, isolated, worker.Work, spec, path, request, issueToken, runSource)
	})
}

func checkIsolatedS3Sink(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, cipher crypto.AES256,
	dispatch proposalDispatchFixture, isolated *executionbroker.Broker,
	work func(context.Context, *river.Job[jobs.PipelineRunExecutionArgs]) error, spec, path string,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
) {
	t.Helper()
	credential, err := stack.Credentials.CreateStaticSecret(t.Context(), credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: "isolated-s3-destination"},
		CredentialType: credentialssvc.StaticCredentialTypeS3, PlaintextJSON: []byte(`{"access_key_id":"fixture-key","secret_access_key":"fixture-secret"}`),
	})
	require.NoError(t, err)
	var sourceID int64
	require.NoError(t, db.QueryRow(t.Context(), `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
		SELECT 10,id,'Synthetic object sink','isolated-s3-destination','s3',true,'{"bucket":"fixtures","region":"test"}'
		FROM credentials WHERE organization_id=10 AND slug=$1 RETURNING id`, credential.Slug).Scan(&sourceID))
	apply := func(t *testing.T, query string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), query, args...)
		require.NoError(t, err)
	}
	var pipeline pipelinespec.Pipeline
	require.NoError(t, json.Unmarshal([]byte(spec), &pipeline))
	sink := pipeline.Steps[1].Sink
	sink.OperationType = "s3"
	sink.IdempotencyClass = pipelinespec.SinkIdempotencyClassNaturallyIdempotent
	sink.Config = map[string]any{"key": "record.json", "format": "json", "overwrite": true}
	sink.OperationInline = map[string]any{"type": "s3", "operation": "write", "key": "record.json", "format": "json", "overwrite": true}
	s3Spec, err := json.Marshal(pipeline)
	require.NoError(t, err)
	apply(t, `INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
		VALUES (996,11,'isolated-sink',$1,repeat('d',64))`, s3Spec)
	apply(t, `UPDATE pipeline_specs SET spec_jsonb=$1,current_version_id=996 WHERE id=992`, s3Spec)
	apply(t, `UPDATE pipeline_references SET current_version_id=996 WHERE id=992`)
	apply(t, `UPDATE pipeline_deployments SET current_version_id=996 WHERE id=992`)
	apply(t, `UPDATE data_source_refs SET data_source_type='s3' WHERE id=994`)
	apply(t, `UPDATE data_source_bindings SET data_source_id=$1 WHERE data_source_ref_id=994`, sourceID)
	const preparationKind = "delegated_pipeline_s3_preparation"
	const queryKind = "delegated_pipeline_connector"
	const expectedObject = `[{"id":"fixture","name":"synthetic-value"}]`
	for _, tc := range []struct {
		name, runStatus, ledgerState string
		reconcile                    bool
		kinds                        []string
		puts, reads                  int32
	}{
		{"write", "succeeded", "succeeded", false, []string{preparationKind, queryKind}, 1, 0},
		{"revoked-before-preparation", "canceled", "", false, []string{preparationKind}, 0, 0},
		{"revoked-between-preparation-and-write", "canceled", "in_progress", false, []string{preparationKind, queryKind}, 0, 0},
		{"revoked-after-write", "canceled", "in_progress", false, []string{preparationKind, queryKind}, 1, 0},
		{"reconcile-existing-claim", "succeeded", "succeeded", true, []string{preparationKind, preparationKind}, 0, 1},
		{"revoked-before-reconciliation", "canceled", "in_progress", true, []string{preparationKind, preparationKind}, 0, 0},
		{"revoked-during-reconciliation", "canceled", "in_progress", true, []string{preparationKind, preparationKind}, 0, 1},
		{"unconfirmed-object", "failed", "in_progress", true, []string{preparationKind, preparationKind}, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			name := "s3-" + tc.name
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			revoke := func() error {
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				return err
			}
			var puts, reads atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/fixtures/record.json", r.URL.Path)
				assert.Contains(t, r.Header.Get("Authorization"), "Credential=fixture-key/")
				if r.Method == http.MethodPut {
					puts.Add(1)
					var body io.Reader = r.Body
					if strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") {
						body = httputil.NewChunkedReader(body)
					}
					payload, err := io.ReadAll(body)
					assert.NoError(t, err)
					assert.Equal(t, sha256.Sum256([]byte(expectedObject)), sha256.Sum256(payload), "PUT must send the exact prepared bytes")
					if tc.name == "revoked-after-write" {
						assert.NoError(t, revoke())
					}
					w.WriteHeader(http.StatusOK)
					return
				}
				assert.Equal(t, http.MethodGet, r.Method)
				reads.Add(1)
				if tc.name == "revoked-during-reconciliation" {
					assert.NoError(t, revoke())
				}
				w.Header().Set("Content-Type", "application/json")
				if tc.name == "unconfirmed-object" {
					_, _ = w.Write([]byte(`[]`))
					return
				}
				_, _ = w.Write([]byte(expectedObject))
			}))
			t.Cleanup(server.Close)
			previous := http.DefaultTransport
			http.DefaultTransport = server.Client().Transport
			t.Cleanup(func() { http.DefaultTransport = previous })
			apply(t, `UPDATE data_sources SET config=jsonb_build_object('endpoint',$1::text,'region','test','bucket','fixtures',
				'allow_private_hosts',true,'force_path_style',true) WHERE id=$2`, server.URL, sourceID)
			request(t, http.MethodPost, path, token, `{"run_slug":"`+name+`"}`, http.StatusAccepted)
			job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(ctx, `UPDATE river_job j SET state='running' FROM pipeline_runs run
				WHERE run.worker_job_id=j.id AND run.project_environment_id=991 AND run.run_slug=$1 RETURNING j.id,j.args,j.queue`, name).
				Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			done := make(chan error, 1)
			go func() { done <- work(ctx, job) }()
			for step, wantKind := range tc.kinds {
				select {
				case err := <-done:
					var timeline string
					require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE project_environment_id=991 AND run_slug=$1", name).Scan(&timeline))
					t.Fatalf("run finished before isolated S3 stage %d: %v\n%s", step, err, timeline)
				case <-ctx.Done():
					t.Fatalf("no isolated S3 stage %d", step)
				case id := <-dispatch:
					require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
					var kind string
					var encrypted []byte
					require.NoError(t, db.QueryRow(ctx, "SELECT kind,request_ciphertext FROM execution_requests WHERE id=$1", id).Scan(&kind, &encrypted))
					require.Equal(t, wantKind, kind)
					if step == 0 && tc.reconcile {
						raw, err := cipher.Decrypt(encrypted)
						require.NoError(t, err)
						var envelope queriessvc.ConnectorExecutionRequest
						require.NoError(t, json.Unmarshal(raw, &envelope))
						key, ok := envelope.Parameters[sinkbinding.InternalIdempotencyKey].Value.(string)
						require.True(t, ok)
						require.NotEmpty(t, key)
						apply(t, `INSERT INTO pipeline_sink_effects (project_environment_id,run_slug,sink_step_slug,idempotency_key,idempotency_class,replay_method,replay_decision)
							VALUES (991,$1,'publish',$2,'naturally_idempotent','deterministic_external_write','execute_first_attempt')`, name, key)
					}
					if (step == 0 && tc.name == "revoked-before-preparation") || (step == 1 && (tc.name == "revoked-between-preparation-and-write" || tc.name == "revoked-before-reconciliation")) {
						require.NoError(t, revoke())
					}
					_, err := isolated.Process(ctx, id)
					require.NoError(t, err)
					code := ""
					if step == len(tc.kinds)-1 && strings.HasPrefix(tc.name, "revoked-") {
						code = "delegated_provider_authority_lost"
					} else if step == 1 && tc.name == "unconfirmed-object" {
						code = "sink_effect_unknown"
					}
					assertIsolatedSinkOutcome(t, db, cipher, id.String(), code)
				}
			}
			err := <-done
			if strings.HasPrefix(tc.name, "revoked-") {
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			} else {
				require.NoError(t, err)
			}
			var status, ledgerState, timeline string
			require.NoError(t, db.QueryRow(ctx, `SELECT run.status,COALESCE(effect.state,''),run.timeline::text FROM pipeline_runs run
				LEFT JOIN pipeline_sink_effects effect ON (effect.project_environment_id,effect.run_slug)=(run.project_environment_id,run.run_slug)
				WHERE run.project_environment_id=991 AND run.run_slug=$1`, name).Scan(&status, &ledgerState, &timeline))
			require.Equal(t, tc.runStatus, status, timeline)
			require.Equal(t, tc.ledgerState, ledgerState)
			require.Equal(t, tc.puts, puts.Load())
			require.Equal(t, tc.reads, reads.Load())
		})
	}
}

func assertIsolatedSinkOutcome(t *testing.T, db *pgxpool.Pool, cipher crypto.AES256, id, wantCode string) {
	t.Helper()
	var encrypted []byte
	require.NoError(t, db.QueryRow(t.Context(), "SELECT result_ciphertext FROM execution_requests WHERE id=$1", id).Scan(&encrypted))
	raw, err := cipher.Decrypt(encrypted)
	require.NoError(t, err)
	var response struct {
		Code   string          `json:"error_code"`
		Result json.RawMessage `json:"result"`
	}
	require.NoError(t, json.Unmarshal(raw, &response))
	require.Equal(t, wantCode, response.Code)
	if wantCode != "" {
		require.Empty(t, response.Result)
	}
}

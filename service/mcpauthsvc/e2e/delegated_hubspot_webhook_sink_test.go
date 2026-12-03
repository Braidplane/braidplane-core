package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/hubspot/crm"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkHubSpotWebhookSink(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, path string,
	seedEvent func(*testing.T, string, json.RawMessage),
	loadJob func(*testing.T, string, int, bool) *river.Job[jobs.PipelineWebhookDeliveryArgs],
	work func(context.Context, *river.Job[jobs.PipelineWebhookDeliveryArgs]) error,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
	machineToken string, dispatch proposalDispatchFixture, isolated *executionbroker.Broker,
) {
	t.Helper()
	const sourceSlug = "replay-hubspot-destination"
	const totalRows = 2*crm.MaxBatchUpsertInputs + 1
	credential, err := stack.Credentials.CreateStaticSecret(t.Context(), credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: sourceSlug},
		CredentialType: credentialssvc.StaticCredentialTypeHubSpot,
		PlaintextJSON:  []byte(`{"private_app_token":"synthetic-replay-hubspot-token"}`),
	})
	require.NoError(t, err)
	apply := func(t *testing.T, query string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), query, args...)
		require.NoError(t, err)
	}
	apply(t, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
		SELECT 10,id,'Replay HubSpot sink',$1,'hubspot',true,'{}' FROM credentials WHERE organization_id=10 AND slug=$2`,
		sourceSlug, credential.Slug)
	const fields = `"fields":[{"name":"id","type":"string","required":true},{"name":"name","type":"string","required":true}]`
	const eventContract = `{"name":"webhook-records","representation":"json","root_shape":"array",` + fields + `}`
	const rowContract = `{"name":"upsert-rows","representation":"rows",` + fields + `}`
	const spec = `{
		"metadata":{"slug":"replay-pipeline","name":"Synthetic replay sink"},
		"steps":[
			{"kind":"input","slug":"event","input":{"output_contract":` + eventContract + `}},
			{"kind":"transform","slug":"project","transform":{"inputs":{"input":"event"},"sql":"SELECT id, name FROM input","output_kind":"rows",
				"input_contract":` + eventContract + `,"output_contract":` + rowContract + `}},
			{"kind":"sink","slug":"publish","sink":{"input":"project","data_source_ref":"hubspot","operation_type":"hubspot",
				"input_contract":` + rowContract + `,"idempotency_class":"idempotent_with_key",
				"operation_inline":{"type":"hubspot","operation":"upsert","object_type":"companies","id_property":"key",
					"property_mapping":{"id":"key","name":"name"},"rows":"{{input}}"}}}
		]
	}`
	apply(t, `INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash) VALUES (977,11,'replay-pipeline',$1,repeat('b',64))`, spec)
	apply(t, `UPDATE pipeline_specs SET spec_jsonb=$1,current_version_id=977 WHERE id=972`, spec)
	apply(t, `UPDATE pipeline_references SET current_version_id=977 WHERE id=972;
		UPDATE pipeline_deployments SET current_version_id=977 WHERE id=972;
		INSERT INTO data_source_refs (id,slug,name,data_source_type,required_capabilities,pipeline_spec_id)
		VALUES (978,'hubspot','HubSpot fixture','hubspot',ARRAY['pipeline_sink'],972);
		INSERT INTO permissions (resource,action) VALUES ('pipeline_triggers','read') ON CONFLICT DO NOTHING;
		INSERT INTO role_permissions (role_id,permission_id) SELECT 971,id FROM permissions WHERE (resource,action)=('pipeline_triggers','read')
		ON CONFLICT DO NOTHING`)
	apply(t, `INSERT INTO data_source_bindings (project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
		SELECT 971,978,id,10,11,972 FROM data_sources WHERE slug=$1 AND organization_id=10`, sourceSlug)
	rows := make([]map[string]string, 0, totalRows)
	for i := range totalRows {
		rows = append(rows, map[string]string{"id": fmt.Sprintf("event-key-%03d", i), "name": "synthetic-webhook-row"})
	}
	event, err := json.Marshal(rows)
	require.NoError(t, err)
	pinProposalFixtureDNS(t)

	for _, tc := range []struct {
		name, deliveryStatus, runStatus, ledgerState, decision string
		posts                                                  int32
		progress                                               *crm.UpsertBatchError
	}{
		{name: "machine-write", deliveryStatus: "succeeded", runStatus: "succeeded", ledgerState: "succeeded", posts: 3},
		{
			name: "revoked-between-batches", deliveryStatus: "rejected", runStatus: "canceled", ledgerState: "in_progress", decision: "queued_authority_unavailable", posts: 1,
			progress: &crm.UpsertBatchError{Confirmed: 100, Undispatched: 101},
		},
		{
			name: "lost-batch-acknowledgement", deliveryStatus: "failed", runStatus: "failed", ledgerState: "in_progress", decision: "provider_outcome_uncertain", posts: 2,
			progress: &crm.UpsertBatchError{Confirmed: 100, Unresolved: 100, Undispatched: 1},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			name := "replay-hubspot-" + tc.name
			seedEvent(t, name, event)
			apply(t, `INSERT INTO pipeline_runs (project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,
				pipeline_slug,run_slug,source_type,source_environment_slug,source_root_run_slug,status,duration_ms,step_slug,timeline,ended_at)
				VALUES (11,971,977,repeat('b',64),'v1','replay-pipeline',$1,'webhook','replay-qa',$1,'failed',0,'publish',
					jsonb_build_object('execution_context',jsonb_build_object('at',now())),now())`, name)
			token := machineToken
			if tc.name != "machine-write" {
				token = issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			}
			var posts, properties atomic.Int32
			serveProposalFixtureForHost(t, "api.hubapi.com", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "api.hubapi.com", r.Host)
				assert.Equal(t, "Bearer synthetic-replay-hubspot-token", r.Header.Get("Authorization"))
				w.Header().Set("Content-Type", "application/json")
				switch r.Method + " " + r.URL.Path {
				case "GET /crm/properties/2026-03/companies":
					properties.Add(1)
					_, _ = fmt.Fprint(w, `{"results":[{"name":"key","hasUniqueValue":true},{"name":"name"}]}`)
				case "POST /crm/objects/2026-03/companies/batch/upsert":
					batch := posts.Add(1)
					var body struct{ Inputs []crm.UpsertInput }
					assert.NoError(t, json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&body))
					offset := int(batch-1) * crm.MaxBatchUpsertInputs
					assert.Len(t, body.Inputs, min(crm.MaxBatchUpsertInputs, totalRows-offset))
					records := make([]map[string]string, 0, len(body.Inputs))
					for i, input := range body.Inputs {
						assert.Equal(t, rows[offset+i]["id"], input.ID)
						assert.Equal(t, rows[offset+i]["name"], input.Properties["name"])
						records = append(records, map[string]string{"id": "private-fixture-" + input.ID})
					}
					if tc.name == "revoked-between-batches" && batch == 1 {
						_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
						assert.NoError(t, err)
					}
					if tc.name == "lost-batch-acknowledgement" && batch == 2 {
						panic(http.ErrAbortHandler)
					}
					assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"status": "COMPLETE", "results": records}))
				default:
					t.Errorf("unexpected HubSpot request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))

			request(t, http.MethodPost, path+name+"/replay", token, "{}", http.StatusOK)
			job := loadJob(t, name, 2, false)
			apply(t, "UPDATE river_job SET state='running' WHERE id=$1", job.ID)
			done := make(chan error, 1)
			go func() { done <- work(ctx, job) }()
			select {
			case err := <-done:
				var delivery, timeline string
				require.NoError(t, db.QueryRow(ctx, `SELECT delivery.status,run.timeline::text
					FROM pipeline_webhook_deliveries delivery JOIN pipeline_runs run ON run.source_webhook_delivery_id=delivery.id
					WHERE delivery.delivery_id=$1 AND run.worker_job_id=$2`, name, job.ID).Scan(&delivery, &timeline))
				t.Fatalf("replay finished before HubSpot dispatch: %v, %s\n%s", err, delivery, timeline)
			case <-ctx.Done():
				t.Fatal("HubSpot replay did not dispatch")
			case id := <-dispatch:
				require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
				var kind, destination string
				require.NoError(t, db.QueryRow(ctx, `SELECT request.kind,destination.slug FROM execution_requests request
					JOIN execution_pipeline_connector_targets target ON target.request_id=request.id
					JOIN data_sources destination ON destination.id=target.source_id WHERE request.id=$1 AND target.job_id=$2`,
					id, job.ID).Scan(&kind, &destination))
				require.Equal(t, "delegated_pipeline_connector", kind)
				require.Equal(t, sourceSlug, destination)
				_, err := isolated.Process(ctx, id)
				require.NoError(t, err)
			}
			workErr := <-done
			if tc.runStatus == "canceled" {
				require.ErrorIs(t, workErr, authorization.ErrQueuedAuthorityLost)
				var closures int
				require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM pipeline_run_logical_closures
					WHERE project_environment_id=971 AND root_run_slug=$1`, name).Scan(&closures))
				require.Zero(t, closures)
			} else {
				require.NoError(t, workErr)
			}
			var status, runStatus, state, decision string
			var raw []byte
			require.NoError(t, db.QueryRow(ctx, `SELECT delivery.status,run.status,effect.state,coalesce(delivery.decision_reason,''),run.timeline
				FROM pipeline_webhook_deliveries delivery JOIN pipeline_runs run ON run.source_webhook_delivery_id=delivery.id
				JOIN pipeline_sink_effects effect ON (effect.project_environment_id,effect.run_slug)=(run.project_environment_id,delivery.run_slug)
				WHERE delivery.delivery_id=$1 AND run.worker_job_id=$2`, name, job.ID).Scan(&status, &runStatus, &state, &decision, &raw))
			require.Equal(t, tc.deliveryStatus, status)
			require.Equal(t, tc.runStatus, runStatus, string(raw))
			require.Equal(t, tc.ledgerState, state)
			require.Equal(t, tc.decision, decision)
			require.NotContains(t, string(raw), "private-fixture-")
			require.NotContains(t, string(raw), "synthetic-replay-hubspot-token")
			if tc.progress != nil {
				var timeline pipelinerun.RunTimeline
				require.NoError(t, json.Unmarshal(raw, &timeline))
				require.NotNil(t, timeline.Failure)
				require.Equal(t, tc.progress.PublicDetail(), timeline.Failure.Error)
				require.True(t, timeline.Failure.AutomaticRetryProhibited)
				require.Equal(t, tc.progress.Unresolved > 0, timeline.Failure.OutcomeUncertain)
				var retries int
				require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM river_job WHERE kind='pipeline_webhook_delivery'
					AND args->>'delivery_id'=$1 AND (args->>'run_attempt')::int > 2`, name).Scan(&retries))
				require.Zero(t, retries)
			}
			if tc.name == "lost-batch-acknowledgement" {
				body := request(t, http.MethodGet, path+name, token, "", http.StatusOK)
				require.Contains(t, body, "provider_outcome_uncertain")
				require.NotContains(t, body, "event-key-")
			}
			require.Equal(t, tc.posts, posts.Load())
			require.EqualValues(t, 1, properties.Load())
		})
	}
}

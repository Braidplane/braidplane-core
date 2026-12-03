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
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/hubspot/crm"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	hubspotcredential "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/hubspot"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkIsolatedHubSpotSink(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	cipher crypto.AES256, dispatch proposalDispatchFixture, isolated *executionbroker.Broker,
	work func(context.Context, *river.Job[jobs.PipelineRunExecutionArgs]) error, spec, path string,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
	runSource *func(context.Context) (*result.ExecutionResult, error),
) {
	t.Helper()
	const sourceSlug = "isolated-hubspot-destination"
	const scopes = `["oauth","crm.objects.companies.read","crm.objects.companies.write"]`
	const totalRows = 2*crm.MaxBatchUpsertInputs + 1
	pinProposalFixtureDNS(t)
	var active atomic.Pointer[http.HandlerFunc]
	serveProposalFixtureForHost(t, "api.hubapi.com", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "api.hubapi.com", r.Host)
		w.Header().Set("Content-Type", "application/json")
		r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
		if r.URL.Path == "/oauth/2026-03/token" {
			assert.NoError(t, r.ParseForm())
			if r.Form.Get("grant_type") == "authorization_code" {
				_, _ = fmt.Fprintf(w, `{"access_token":"synthetic-initial","refresh_token":"synthetic-refresh","hub_id":812,"expires_in":3600,"scopes":%s}`, scopes)
				return
			}
		}
		handler := active.Load()
		if handler == nil {
			t.Errorf("unexpected HubSpot request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		(*handler)(w, r)
	}))
	provider, err := hubspotcredential.New(hubspotcredential.Config{ClientID: "synthetic-client", ClientSecret: "synthetic-secret", RedirectURI: "https://example.test/return"})
	require.NoError(t, err)
	providers["hubspot"] = provider
	t.Cleanup(func() { delete(providers, "hubspot") })
	sources := stack.Service(t, datasourcee2e.ConnectionTestExecutorFunc(func(context.Context, datasourcessvc.ConnectionTestRequest) error { return nil }))
	readOnly := false
	install, err := sources.StartProviderDataSourceInstall(t.Context(), "first", model.ExternalEventActor(), "hubspot", &datasourcessvc.StartProviderDataSourceInstallParams{
		Name: "Synthetic HubSpot destination", Slug: sourceSlug, Type: model.DataSourceTypeHubSpot, ConfigJSON: []byte("{}"), ReadOnly: &readOnly,
	})
	require.NoError(t, err)
	_, err = sources.CompleteProviderOAuthCallback(t.Context(), credentialssvc.CompleteOAuthCallbackParams{Provider: "hubspot", State: install.Install.State, Code: "synthetic-code"})
	require.NoError(t, err)
	var pipeline pipelinespec.Pipeline
	require.NoError(t, json.Unmarshal([]byte(spec), &pipeline))
	sink := pipeline.Steps[1].Sink
	sink.OperationType = pipelinespec.OperationTypeHubSpot
	sink.IdempotencyClass = pipelinespec.SinkIdempotencyClassIdempotentWithKey
	sink.Config = nil
	sink.OperationInline = map[string]any{
		"type": "hubspot", "operation": "upsert", "object_type": "companies", "id_property": "key",
		"property_mapping": map[string]any{"id": "key", "name": "name"}, "rows": "{{input}}",
	}
	document, err := json.Marshal(pipeline)
	require.NoError(t, err)
	apply := func(t *testing.T, query string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), query, args...)
		require.NoError(t, err)
	}
	apply(t, `INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
		VALUES (997,11,'isolated-sink',$1,repeat('e',64))`, document)
	apply(t, `UPDATE pipeline_specs SET spec_jsonb=$1,current_version_id=997 WHERE id=992`, document)
	apply(t, `UPDATE pipeline_references SET current_version_id=997 WHERE id=992;
		UPDATE pipeline_deployments SET current_version_id=997 WHERE id=992;
		UPDATE data_source_refs SET data_source_type='hubspot' WHERE id=994`)
	apply(t, `UPDATE data_source_bindings SET data_source_id=(SELECT id FROM data_sources WHERE organization_id=10 AND slug=$1)
		WHERE data_source_ref_id=994`, sourceSlug)
	apply(t, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
		WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, sourceSlug)
	*runSource = func(context.Context) (*result.ExecutionResult, error) {
		rows := make([]map[string]any, 0, totalRows)
		for i := range totalRows {
			rows = append(rows, map[string]any{"id": fmt.Sprintf("key-%03d", i), "name": "synthetic-row"})
		}
		return result.NewSQLResult("postgres", &result.SQLResult{ColumnNames: []string{"id", "name"}, Rows: rows}, 0, nil), nil
	}
	t.Cleanup(func() { *runSource = nil })
	for _, tc := range []struct {
		name, status, code          string
		posts, properties, renewals int32
		progress                    *crm.UpsertBatchError
	}{
		{name: "same-portal-renewal", status: "succeeded", posts: 3, properties: 1, renewals: 1},
		{name: "revoked-before-dispatch", status: "canceled", code: "delegated_provider_authority_lost"},
		{name: "credential-revised-before-dispatch", status: "canceled", code: "delegated_provider_authority_lost"},
		{
			name: "revoked-between-batches", status: "canceled", code: "delegated_provider_authority_lost", posts: 1, properties: 1,
			progress: &crm.UpsertBatchError{Confirmed: 100, Undispatched: 101},
		},
		{
			name: "revoked-during-final-acknowledgement", status: "canceled", code: "delegated_provider_authority_lost", posts: 3, properties: 1,
			progress: &crm.UpsertBatchError{Confirmed: totalRows},
		},
		{
			name: "lost-batch-acknowledgement", status: "failed", code: "data_source_connection_failed", posts: 2, properties: 1,
			progress: &crm.UpsertBatchError{Confirmed: 100, Unresolved: 100, Undispatched: 1},
		},
		{name: "revoked-during-renewal", status: "canceled", renewals: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			run := "hubspot-" + tc.name
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			revoke := func() error {
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				return err
			}
			var posts, properties, renewals atomic.Int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.Path {
				case "POST /oauth/2026-03/token":
					renewals.Add(1)
					assert.Equal(t, "refresh_token", r.Form.Get("grant_type"))
					if tc.name == "revoked-during-renewal" {
						assert.Equal(t, "synthetic-rotated-refresh", r.Form.Get("refresh_token"))
						assert.NoError(t, revoke())
						_, _ = fmt.Fprintf(w, `{"access_token":"synthetic-final","refresh_token":"synthetic-final-refresh","hub_id":812,"expires_in":3600,"scopes":%s}`, scopes)
						return
					}
					assert.Equal(t, "synthetic-refresh", r.Form.Get("refresh_token"))
					_, _ = fmt.Fprintf(w, `{"access_token":"synthetic-rotated","refresh_token":"synthetic-rotated-refresh","hub_id":812,"expires_in":3600,"scopes":%s}`, scopes)
				case "GET /crm/properties/2026-03/companies":
					properties.Add(1)
					assert.Equal(t, "Bearer synthetic-rotated", r.Header.Get("Authorization"))
					_, _ = fmt.Fprint(w, `{"results":[{"name":"key","hasUniqueValue":true},{"name":"name"}]}`)
				case "POST /crm/objects/2026-03/companies/batch/upsert":
					batch := posts.Add(1)
					assert.Equal(t, "Bearer synthetic-rotated", r.Header.Get("Authorization"))
					var body struct{ Inputs []crm.UpsertInput }
					assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
					offset := int(batch-1) * crm.MaxBatchUpsertInputs
					assert.Len(t, body.Inputs, min(crm.MaxBatchUpsertInputs, totalRows-offset))
					if tc.name == "lost-batch-acknowledgement" && batch == 2 {
						panic(http.ErrAbortHandler)
					}
					if (tc.name == "revoked-between-batches" && batch == 1) || (tc.name == "revoked-during-final-acknowledgement" && batch == 3) {
						assert.NoError(t, revoke())
					}
					records := make([]map[string]string, 0, len(body.Inputs))
					for i, input := range body.Inputs {
						assert.Equal(t, fmt.Sprintf("key-%03d", offset+i), input.ID)
						assert.Equal(t, "key", input.IDProperty)
						records = append(records, map[string]string{"id": "private-fixture-" + input.ID})
					}
					assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"status": "COMPLETE", "results": records}))
				default:
					t.Errorf("unexpected HubSpot request %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			})
			active.Store(&handler)
			t.Cleanup(func() { active.Store(nil) })
			revokeDuringRenewal := tc.name == "revoked-during-renewal"
			var previousVersion time.Time
			credentialVersion := func() time.Time {
				t.Helper()
				var revision time.Time
				require.NoError(t, db.QueryRow(ctx, `SELECT c.updated_at FROM credentials c JOIN data_sources d ON d.credential_id=c.id
					WHERE d.organization_id=10 AND d.slug=$1`, sourceSlug).Scan(&revision))
				return revision
			}
			if revokeDuringRenewal {
				previousVersion = credentialVersion()
				apply(t, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
					WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, sourceSlug)
			}
			request(t, http.MethodPost, path, token, `{"run_slug":"`+run+`"}`, http.StatusAccepted)
			job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(ctx, `UPDATE river_job j SET state='running' FROM pipeline_runs run
				WHERE run.worker_job_id=j.id AND run.project_environment_id=991 AND run.run_slug=$1 RETURNING j.id,j.args,j.queue`, run).
				Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			done := make(chan error, 1)
			go func() { done <- work(ctx, job) }()
			var runErr error
			select {
			case err := <-done:
				if !revokeDuringRenewal {
					var timeline string
					require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE project_environment_id=991 AND run_slug=$1", run).Scan(&timeline))
					t.Fatalf("run finished before isolated HubSpot dispatch: %v\n%s", err, timeline)
				}
				runErr = err
				require.True(t, credentialVersion().After(previousVersion), "the provider's rotation must survive revocation")
			case <-ctx.Done():
				t.Fatal("HubSpot sink did not dispatch")
			case id := <-dispatch:
				require.False(t, revokeDuringRenewal, "revocation during renewal must prevent CRM dispatch")
				require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
				if tc.name == "revoked-before-dispatch" {
					require.NoError(t, revoke())
				}
				if tc.name == "credential-revised-before-dispatch" {
					apply(t, `UPDATE credentials SET updated_at=clock_timestamp()
						WHERE id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, sourceSlug)
				}
				_, err := isolated.Process(ctx, id)
				require.NoError(t, err)
				var encrypted []byte
				require.NoError(t, db.QueryRow(ctx, "SELECT result_ciphertext FROM execution_requests WHERE id=$1", id).Scan(&encrypted))
				raw, err := cipher.Decrypt(encrypted)
				require.NoError(t, err)
				var response struct {
					Code     string                `json:"error_code"`
					Progress *crm.UpsertBatchError `json:"hubspot_upsert_progress"`
				}
				require.NoError(t, json.Unmarshal(raw, &response))
				require.Equal(t, tc.code, response.Code, string(raw))
				require.Equal(t, tc.progress, response.Progress)
				if tc.code != "" {
					require.NotContains(t, string(raw), "private-fixture-")
				}
				runErr = <-done
			}
			if tc.status == "canceled" {
				require.ErrorIs(t, runErr, authorization.ErrQueuedAuthorityLost)
			} else {
				require.NoError(t, runErr)
			}
			var status, ledgerState string
			var raw []byte
			require.NoError(t, db.QueryRow(ctx, `SELECT run.status,effect.state,run.timeline FROM pipeline_runs run
				JOIN pipeline_sink_effects effect ON (effect.project_environment_id,effect.run_slug)=(run.project_environment_id,run.run_slug)
				WHERE run.project_environment_id=991 AND run.run_slug=$1`, run).Scan(&status, &ledgerState, &raw))
			require.Equal(t, tc.status, status, string(raw))
			require.NotContains(t, string(raw), "private-fixture-")
			if tc.status == "succeeded" {
				require.Equal(t, "succeeded", ledgerState)
			} else {
				require.Equal(t, "in_progress", ledgerState)
			}
			if tc.progress != nil {
				var timeline pipelinerun.RunTimeline
				require.NoError(t, json.Unmarshal(raw, &timeline))
				require.NotNil(t, timeline.Failure)
				require.Equal(t, tc.progress.PublicDetail(), timeline.Failure.Error)
				require.True(t, timeline.Failure.AutomaticRetryProhibited)
				require.Equal(t, tc.progress.Unresolved > 0, timeline.Failure.OutcomeUncertain)
				if tc.progress.Unresolved > 0 {
					require.Equal(t, pipelinerun.FailureReasonCodeSinkAcknowledgementUncertain, timeline.Failure.ReasonCode)
					require.Contains(t, timeline.Failure.ActionHint, "Automatic retry is disabled.")
				}
			}
			if tc.name == "lost-batch-acknowledgement" {
				job.Attempt++
				require.NoError(t, work(ctx, job))
				require.Empty(t, dispatch, "River redelivery must not dispatch the ambiguous write")
			}
			require.Equal(t, tc.posts, posts.Load())
			require.Equal(t, tc.properties, properties.Load())
			require.Equal(t, tc.renewals, renewals.Load())
		})
	}
}

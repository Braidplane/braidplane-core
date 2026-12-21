package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/bigquery/v2"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func checkQueuedBigQueryRead(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service,
	webhookCipher crypto.CredentialCipher, queuedExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const pipelineID = 9937
	const name, source = "bigquery-queued", "bigquery-queued-oauth"
	const config = `{"project_id":"saved-project","location":"EU","maximum_bytes_billed":10000000}`
	const path = "/organizations/first/projects/visible/environments/queued-bigquery-queued-qa/pipelines/queued-bigquery-queued-read:execute"
	const read = `{"type":"bigquery","sql":"SELECT id FROM analytics.orders WHERE priority >= 1 ORDER BY id LIMIT 2"}`
	const replayRead = `{"type":"bigquery","sql":"SELECT id FROM analytics.orders WHERE priority >= {{count}} ORDER BY id LIMIT 2"}`
	const metadata = "/bigquery/v2/projects/saved-project/datasets/analytics/tables/orders"
	const query = "/bigquery/v2/projects/saved-project/queries"
	const poll = query + "/fixture-job"
	const job = `"jobReference":{"projectId":"saved-project","jobId":"fixture-job","location":"EU"}`
	const schema = `"schema":{"fields":[{"name":"id","type":"STRING"}]}`
	const fileContract = `{"name":"retained-bigquery","representation":"file"}`
	fixture := newBigQueryProviderFixture(t, db, stack, providers, schemaJobs, name, config, true)
	previous := *queuedExecutor
	*queuedExecutor = fixture.control
	t.Cleanup(func() {
		*queuedExecutor = previous
		require.NoError(t, fixture.control.Close())
	})
	seedQueuedReadPipeline(t, db, pipelineID, model.DataSourceTypeBigQuery, name, source, "bigquery", read)
	replay := newQueuedReadReplayFixture(t, db, webhooks, webhookCipher, pipelineID, name, "bigquery", replayRead)
	worker := consumer.NewPipelineRunExecutionWorker(pipelines, slog.New(slog.DiscardHandler))
	refreshed := false
	for _, viaReplay := range []bool{false, true} {
		for _, tc := range []struct {
			name, status         string
			file, handoff, renew bool
			routes               []string
		}{
			{"rows", "succeeded", false, true, false, []string{metadata, query, poll}},
			{"service-account", "succeeded", false, true, false, []string{"/token", metadata, query, poll}},
			{"renewed", "succeeded", false, true, true, []string{"/token", "/v1/userinfo", metadata, query, poll}},
			{"revoked-during-renewal", "canceled", false, false, true, []string{"/token"}},
			{"custom-token-endpoint", "failed", false, true, false, nil},
			{"foreign-table", "canceled", false, false, false, nil},
			{"function", "canceled", false, false, false, nil},
			{"view", "failed", false, true, false, []string{metadata}},
			{"changed-account-at-claim", "canceled", false, true, false, nil},
			{"changed-account-before-query", "canceled", false, true, false, []string{metadata}},
			{"foreign-job", "failed", false, true, false, []string{metadata, query}},
			{"rows-lost-page", "failed", false, true, false, []string{metadata, query, poll}},
			{"two-file-pages", "succeeded", true, true, false, []string{metadata, query, query, poll}},
			{"file-lost-page", "failed", true, true, false, []string{metadata, query, query, poll}},
			{"file-repeated-page", "failed", true, true, false, []string{metadata, query, query, poll}},
			{"file-revoked-before-sealing", "canceled", true, true, false, []string{metadata, query, query, poll}},
		} {
			mode := "manual"
			if viaReplay {
				mode = "replay"
			}
			t.Run(mode+"-"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				token := issueToken(t, viaReplay)
				bound := source
				switch tc.name {
				case "service-account":
					bound = name + "-static"
				case "custom-token-endpoint":
					bound = name + "-custom-token"
				}
				statement := read
				versionID, outputPath := int64(pipelineID), "{steps,0,query,output_contract}"
				if viaReplay {
					statement, versionID, outputPath = replayRead, pipelineID+100, "{steps,2,query,output_contract}"
				}
				switch tc.name {
				case "foreign-table":
					statement = `{"type":"bigquery","sql":"SELECT id FROM other-project.analytics.orders"}`
				case "function":
					statement = `{"type":"bigquery","sql":"SELECT analytics.external_callback(id) FROM analytics.orders"}`
				}
				if tc.file {
					statement = statement[:len(statement)-1] + `,"format":"file"}`
				}
				_, err := db.Exec(ctx, `
UPDATE data_source_bindings SET data_source_id=(SELECT id FROM data_sources WHERE slug=$3 AND organization_id=10) WHERE data_source_ref_id=$1;
WITH saved AS (
    INSERT INTO queries (data_source_id,slug,name,data)
    SELECT d.id,q.slug,q.name,jsonb_set(q.data,'{statement}',to_jsonb($4::text))
    FROM queries q CROSS JOIN data_sources d WHERE q.id=$2 AND d.slug=$3 AND d.organization_id=10
    ON CONFLICT (data_source_id,slug) DO UPDATE SET data=excluded.data RETURNING id
)
INSERT INTO query_parameters (query_id,slug,name,data_type,is_required)
SELECT saved.id,p.slug,p.name,p.data_type,p.is_required FROM saved CROSS JOIN query_parameters p WHERE p.query_id=$2
ON CONFLICT (query_id,slug) DO NOTHING;
UPDATE pipeline_versions SET spec_jsonb=CASE WHEN $6::bool THEN jsonb_set(spec_jsonb,$5::text[],$7::jsonb) ELSE spec_jsonb #- $5::text[] END WHERE id=$2;
UPDATE pipeline_specs SET spec_jsonb=(SELECT spec_jsonb FROM pipeline_versions WHERE id=$2) WHERE id=$1 AND id=$2;`,
					pgx.QueryExecModeSimpleProtocol, pipelineID, versionID, bound, statement, outputPath, tc.file, fileContract)
				require.NoError(t, err)
				if tc.renew {
					_, err := db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
                            WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, source)
					require.NoError(t, err)
					t.Cleanup(func() {
						_, err := db.Exec(context.WithoutCancel(ctx), `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()+interval '1 hour'
                            WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, source)
						require.NoError(t, err)
					})
				}
				changeAccount := func(ctx context.Context, account string) error {
					_, err := db.Exec(ctx, `UPDATE credential_oauth_grants SET account=account || jsonb_build_object('ID',$2::text)
                        WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, source, account)
					return err
				}
				if tc.name == "changed-account-at-claim" || tc.name == "changed-account-before-query" {
					t.Cleanup(func() { require.NoError(t, changeAccount(context.WithoutCancel(ctx), "bigquery-account")) })
				}
				revoke := func() {
					_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
					assert.NoError(t, err)
				}
				var calls atomic.Int32
				handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					call := int(calls.Add(1))
					if call > len(tc.routes) {
						t.Errorf("unexpected BigQuery request %s %s", r.Method, r.URL.Path)
						http.NotFound(w, r)
						return
					}
					assert.Equal(t, tc.routes[call-1], r.URL.Path)
					access := "oauth-initial"
					if tc.name == "service-account" {
						access = "service-account-access"
					} else if tc.renew || refreshed {
						access = "oauth-renewed"
					}
					switch r.URL.Path {
					case "/token":
						assert.Equal(t, "oauth2.googleapis.com", r.Host)
						if tc.renew {
							assert.Equal(t, "fixture-refresh", r.Form.Get("refresh_token"))
						} else {
							assert.NotEmpty(t, r.Form.Get("assertion"))
						}
						if tc.name == "revoked-during-renewal" {
							revoke()
						}
						_, _ = fmt.Fprintf(w, `{"access_token":%q,"expires_in":3600,"token_type":"Bearer"}`, access)
						return
					case "/v1/userinfo":
						assert.Equal(t, "openidconnect.googleapis.com", r.Host)
						assert.Equal(t, "Bearer "+access, r.Header.Get("Authorization"))
						_, _ = fmt.Fprint(w, `{"sub":"bigquery-account","email":"fixture@example.test","email_verified":true}`)
						return
					}
					assert.Equal(t, "bigquery.googleapis.com", r.Host)
					assert.Equal(t, "Bearer "+access, r.Header.Get("Authorization"))
					switch r.URL.Path {
					case metadata:
						if tc.name == "changed-account-before-query" {
							assert.NoError(t, changeAccount(ctx, "other-account"))
						}
						kind := "TABLE"
						if tc.name == "view" {
							kind = "VIEW"
						}
						_, _ = fmt.Fprintf(w, `{"tableReference":{"projectId":"saved-project","datasetId":"analytics","tableId":"orders"},"type":%q}`, kind)
					case query:
						var submitted bigquery.QueryRequest
						if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&submitted)) {
							http.Error(w, "invalid query", http.StatusBadRequest)
							return
						}
						expected := "SELECT id FROM `saved-project.analytics.orders` WHERE priority >= 1 ORDER BY id LIMIT 2"
						if viaReplay {
							expected = "SELECT id FROM `saved-project.analytics.orders` WHERE priority >= @count ORDER BY id LIMIT 2"
							if assert.Len(t, submitted.QueryParameters, 1) {
								assert.Equal(t, "count", submitted.QueryParameters[0].Name)
								assert.Equal(t, "1", submitted.QueryParameters[0].ParameterValue.Value)
							}
						}
						assert.Equal(t, expected, submitted.Query)
						assert.Equal(t, "EU", submitted.Location)
						assert.EqualValues(t, 10000000, submitted.MaximumBytesBilled)
						if tc.file && call == 2 {
							assert.True(t, submitted.DryRun)
							_, _ = fmt.Fprint(w, `{"statementType":"SELECT"}`)
							return
						}
						assert.False(t, submitted.DryRun)
						if tc.file {
							assert.Positive(t, submitted.JobTimeoutMs)
						}
						switch {
						case tc.name == "foreign-job":
							_, _ = fmt.Fprint(w, `{"jobComplete":false,"jobReference":{"projectId":"another-project","jobId":"other-job","location":"EU"}}`)
						case tc.name == "file-repeated-page":
							_, _ = fmt.Fprint(w, `{"jobComplete":true,`+job+`,`+schema+`,"totalRows":"3","pageToken":"page-2","rows":[{"f":[{"v":"first"}]}]}`)
						case tc.file:
							_, _ = fmt.Fprint(w, `{"jobComplete":true,`+job+`,`+schema+`,"totalRows":"2","pageToken":"page-2","rows":[{"f":[{"v":"first"}]}]}`)
						default:
							_, _ = fmt.Fprint(w, `{"jobComplete":false,`+job+`}`)
						}
					case poll:
						assert.Equal(t, http.MethodGet, r.Method)
						assert.Equal(t, "EU", r.URL.Query().Get("location"))
						if tc.file {
							assert.Equal(t, "page-2", r.URL.Query().Get("pageToken"))
						}
						switch tc.name {
						case "file-lost-page", "rows-lost-page":
							_, _ = fmt.Fprint(w, `{"jobComplete":true,`+job+`,"totalRows":"2","rows":[]}`)
						case "file-repeated-page":
							_, _ = fmt.Fprint(w, `{"jobComplete":true,`+job+`,"totalRows":"3","pageToken":"page-2","rows":[{"f":[{"v":"first"}]}]}`)
						default:
							if tc.name == "file-revoked-before-sealing" {
								revoke()
							}
							total := 1
							if tc.file {
								total = 2
							}
							_, _ = fmt.Fprintf(w, `{"jobComplete":true,`+job+`,`+schema+`,"totalRows":"%d","rows":[{"f":[{"v":"second"}]}]}`, total)
						}
					default:
						t.Errorf("unexpected BigQuery path %s", r.URL.Path)
						http.NotFound(w, r)
					}
				})
				fixture.provider.Store(&handler)
				defer fixture.provider.Store(nil)
				run := mode + "-" + tc.name
				var jobID int64
				var work func() error
				if viaReplay {
					job := replay.enqueue(t, run, token, false, request)
					jobID, work = job.ID, func() error { return replay.worker.Work(ctx, job) }
				} else {
					request(t, http.MethodPost, path, token, `{"run_slug":"`+run+`"}`, http.StatusAccepted)
					job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
					require.NoError(t, db.QueryRow(ctx, `UPDATE river_job job SET state='running' FROM pipeline_runs run
                        WHERE run.worker_job_id=job.id AND run.project_environment_id=$1 AND run.run_slug=$2 RETURNING job.id,job.args,job.queue`, pipelineID, run).
						Scan(&job.ID, &job.EncodedArgs, &job.Queue))
					require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
					jobID, work = job.ID, func() error { return worker.Work(ctx, job) }
				}
				var requestID string
				var workErr error
				if tc.handoff {
					done := make(chan error, 1)
					go func() { done <- work() }()
					select {
					case err := <-done:
						var timeline string
						require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&timeline))
						t.Fatalf("run stopped before BigQuery handoff: %v\n%s", err, timeline)
					case <-ctx.Done():
						t.Fatal("run did not dispatch to the BigQuery executor")
					case id := <-fixture.dispatch:
						require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
						requestID = id.String()
						var kind, ds, account string
						require.NoError(t, db.QueryRow(ctx, `SELECT r.kind,ds.slug,coalesce(target.bigquery_account_id,'') FROM execution_requests r
                            JOIN execution_pipeline_connector_targets target ON target.request_id=r.id
                            JOIN data_sources ds ON ds.id=target.source_id WHERE r.id=$1 AND target.job_id=$2`, requestID, jobID).Scan(&kind, &ds, &account))
						require.Equal(t, "delegated_pipeline_bigquery", kind)
						require.Equal(t, bound, ds)
						if bound == source {
							require.Equal(t, "bigquery-account", account)
						} else {
							require.Empty(t, account)
						}
						if tc.name == "changed-account-at-claim" {
							require.NoError(t, changeAccount(ctx, "other-account"))
						}
						_, err := fixture.isolated.Process(ctx, id)
						require.NoError(t, err)
					}
					workErr = <-done
				} else {
					workErr = work()
				}
				if tc.status == "canceled" {
					require.ErrorIs(t, workErr, authorization.ErrQueuedAuthorityLost)
				} else {
					require.NoError(t, workErr)
				}
				var status, timeline string
				require.NoError(t, db.QueryRow(ctx, "SELECT status,timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&status, &timeline))
				require.Equal(t, tc.status, status, timeline)
				require.NotContains(t, timeline, "fixture-refresh")
				require.Equal(t, len(tc.routes), int(calls.Load()))
				require.Empty(t, fixture.dispatch)
				if tc.name == "renewed" {
					refreshed = true
				}
				if tc.file {
					var retained, sealed int
					require.NoError(t, db.QueryRow(ctx, "SELECT count(*), count(*) FILTER (WHERE sealed) FROM retained_file_streams WHERE request_id=$1", requestID).Scan(&retained, &sealed))
					want := 0
					if tc.status == "succeeded" {
						want = 1
					}
					require.Equal(t, want, retained)
					require.Equal(t, want, sealed)
				}
			})
		}
	}
}

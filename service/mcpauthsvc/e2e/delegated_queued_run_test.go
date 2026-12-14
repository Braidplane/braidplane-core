package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

type queuedRunConnector func(context.Context, queriessvc.ConnectorExecutionRequest) (*result.ExecutionResult, error)

func (conn queuedRunConnector) ExecuteConnector(ctx context.Context, req queriessvc.ConnectorExecutionRequest) (*result.ExecutionResult, error) {
	return conn(ctx, req)
}

func checkQueuedManualRun(t *testing.T, db *pgxpool.Pool, service pipelinesvc.Service, sources datasourcessvc.Service,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
	execute *func(context.Context) (*result.ExecutionResult, error),
	server *transport.Server, tokens *mcpauthsvc.TokenService, machineToken string,
) {
	t.Helper()
	const path = "/organizations/first/projects/visible/environments/manual-run-qa/pipelines/queued-manual-run:execute"
	const route = `"path":{"project_slug":"visible","environment_slug":"manual-run-qa","pipeline_slug":"queued-manual-run"}`
	const tool = "execute_pipeline"
	params := datasourcee2e.NewPostgresDataSourceParams("queued-run-source", "Queued run source")
	params.ConfigJSON = json.RawMessage(`{"host":"queued-schema.example.test","port":5432,"database":"app","ssl_mode":"verify-full"}`)
	_, err := sources.Create(t.Context(), "first", model.SystemEventActor(), params)
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `
INSERT INTO environments (id,organization_id,slug,name) VALUES (961,10,'manual-run-qa','Manual run QA');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (961,10,11,961);
INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit) VALUES (962,11,'queued-manual-run','Queued manual run',
    '{"metadata":{"slug":"queued-manual-run","name":"Queued manual run"},"steps":[{"kind":"query","slug":"read","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-rows"}}]}',
    'pipelines/queued-manual-run.json','refs/heads/main',repeat('b',40));
INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
    SELECT 962,project_id,slug,spec_jsonb,repeat('a',64) FROM pipeline_specs WHERE id=962;
UPDATE pipeline_specs SET current_version_id=962 WHERE id=962;
INSERT INTO pipeline_references (id,project_id,slug,name,current_version_id) VALUES (962,11,'queued-manual-run','Queued manual run',962);
INSERT INTO pipeline_deployments (id,project_id,project_environment_id,pipeline_slug,current_version_id,deployed_by_actor_type,deployed_by_actor_slug)
    VALUES (962,11,961,'queued-manual-run',962,'user','member');
INSERT INTO data_source_refs (id,slug,name,data_source_type,required_capabilities,pipeline_spec_id)
    VALUES (963,'warehouse','Warehouse','postgres',ARRAY['pipeline_source'],962);
INSERT INTO data_source_bindings (project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
    SELECT 961,963,id,10,11,962 FROM data_sources WHERE slug='queued-run-source' AND organization_id=10;
INSERT INTO queries (id,data_source_id,slug,name,data)
    SELECT 964,id,'fetch-rows','Fetch rows',jsonb_build_object('statement','{"type":"postgres","sql":"SELECT 1"}'::text)
    FROM data_sources WHERE slug='queued-run-source' AND organization_id=10;
INSERT INTO roles (id,organization_id,name,slug) VALUES (962,10,'Run starter','run-starter');
INSERT INTO permissions (resource,action) VALUES ('pipelines','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 962,id FROM permissions WHERE resource='pipelines' AND action='execute';
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
    VALUES (10,19,962,'resource','pipelines',962);
INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
    VALUES (10,15,962,'resource','pipelines',962);
`)
	require.NoError(t, err)
	reader := issueToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
	request(t, http.MethodPost, path, reader, "{}", http.StatusForbidden)
	modern := newMCPFixtureCall(t, server, tokens)
	requireMCPErrorCode(t, modern(reader, tool, `{`+route+`,"body":{}}`, http.StatusOK), "AUTH_FORBIDDEN")
	worker := consumer.NewPipelineRunExecutionWorker(service, slog.New(slog.DiscardHandler))
	for _, tc := range []struct {
		slug, revokeAt, version string
	}{
		{slug: "allowed-run", version: "2026-07-28"},
		{slug: "allowed-machine", version: "2025-11-25"},
		{slug: "denied-claim", revokeAt: "claim", version: "2026-07-28"},
		{slug: "retired-legacy-queue", revokeAt: "legacy-queue"},
		{slug: "denied-dispatch", revokeAt: "dispatch"},
		{slug: "rotated-credential", revokeAt: "credential"},
		{slug: "changed-configuration", revokeAt: "config"},
		{slug: "withheld-run", revokeAt: "publication"},
	} {
		t.Run(tc.slug, func(t *testing.T) {
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			if tc.version == "2025-11-25" {
				token = machineToken
			}
			requestBody := fmt.Sprintf(`{"run_slug":%q,"input":{"fixture_number":9007199254740993}}`, tc.slug)
			if tc.version == "" {
				require.Contains(t, request(t, http.MethodPost, path, token, fmt.Sprintf(`{"run_slug":%q}`, tc.slug), http.StatusAccepted), "queued")
			} else {
				call := newMCPFixtureCallForVersion(t, server, tokens, tc.version)
				body := mcpStructuredResult(t, call(token, tool, `{`+route+`,"body":`+requestBody+`}`, http.StatusOK))
				require.JSONEq(t, fmt.Sprintf(`{"project_slug":"visible","environment_slug":"manual-run-qa","pipeline_slug":"queued-manual-run","run_slug":%q,"status":"accepted"}`, tc.slug), body)
			}
			job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(t.Context(), `
                SELECT j.id,j.args,j.queue FROM river_job j JOIN pipeline_runs r ON r.worker_job_id=j.id
                WHERE r.project_id=11 AND r.run_slug=$1`, tc.slug).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.Equal(t, jobs.DelegatedPipelineRunQueue, job.Queue)
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			if tc.version != "" {
				require.Equal(t, "MCP run", job.Args.Source.Summary)
				require.Equal(t, model.PipelineRunSourceTypeAPI, job.Args.Source.Type)
				require.Equal(t, model.PipelineRunSourceEntrypointAPI, job.Args.Source.Entrypoint)
				require.Equal(t, json.Number("9007199254740993"), job.Args.RuntimeInput["fixture_number"])
				require.Contains(t, job.Args.Source.ParameterKeys, "input.fixture_number")
				require.Equal(t, job.Args.Source.ActorType, job.Args.Actor.Type)
				require.Equal(t, job.Args.Source.ActorSlug, job.Args.Actor.Slug)
				require.Regexp(t, "^[0-9a-f]{24}$", job.Args.Actor.MCPClientFingerprint)
			} else {
				require.Empty(t, job.Args.Actor.MCPClientFingerprint)
			}
			if tc.revokeAt == "legacy-queue" {
				job.Queue = jobs.LegacyDelegatedPipelineRunQueue
				_, err := db.Exec(t.Context(), "UPDATE river_job SET queue=$1 WHERE id=$2", job.Queue, job.ID)
				require.NoError(t, err)
			}
			revoke := func(ctx context.Context) error {
				_, err := db.Exec(ctx, `UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1`, oauthflow.HashState(token))
				return err
			}
			if tc.revokeAt == "claim" {
				require.NoError(t, revoke(t.Context()))
			}
			calls := 0
			*execute = func(ctx context.Context) (*result.ExecutionResult, error) {
				if tc.revokeAt == "dispatch" {
					if err := revoke(ctx); err != nil {
						return nil, err
					}
				}
				if tc.revokeAt == "credential" {
					if _, err := db.Exec(ctx, `UPDATE credentials SET updated_at=clock_timestamp()
						WHERE id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug='queued-run-source')`); err != nil {
						return nil, err
					}
				}
				if tc.revokeAt == "config" {
					const changed = `"changed-runtime-host.example.test"`
					if _, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(config,'{host}',$1)
						WHERE organization_id=10 AND slug='queued-run-source'`, changed); err != nil {
						return nil, err
					}
					t.Cleanup(func() {
						_, err := db.Exec(context.WithoutCancel(ctx), `UPDATE data_sources SET config=jsonb_set(config,'{host}','"queued-schema.example.test"')
							WHERE organization_id=10 AND slug='queued-run-source'`)
						require.NoError(t, err)
					})
				}
				if !providercall.HasCheck(ctx) {
					return nil, authorization.ErrQueuedAuthorityLost
				}
				if err := providercall.Check(ctx); err != nil {
					return nil, err
				}
				calls++
				if tc.revokeAt == "publication" {
					if err := revoke(ctx); err != nil {
						return nil, err
					}
				}
				return result.NewSQLResult("postgres", &result.SQLResult{
					Rows: []map[string]any{{"synthetic_column": "synthetic result"}}, ColumnNames: []string{"synthetic_column"}, RowCount: 1,
				}, 1, nil), nil
			}
			t.Cleanup(func() { *execute = nil })
			const countResults = `SELECT count(*) FROM query_executions WHERE query_id=964`
			var before, after int
			require.NoError(t, db.QueryRow(t.Context(), countResults).Scan(&before))
			err := worker.Work(t.Context(), job)
			var status, timeline, summary, sourceType string
			require.NoError(t, db.QueryRow(t.Context(), `
                SELECT status,timeline::text,source_summary,source_type FROM pipeline_runs WHERE project_id=11 AND run_slug=$1`, tc.slug).Scan(&status, &timeline, &summary, &sourceType))
			if tc.version != "" {
				require.Equal(t, "MCP run", summary)
				require.Equal(t, model.PipelineRunSourceTypeAPI.String(), sourceType)
				require.NotContains(t, timeline, "9007199254740993")
			}
			if tc.revokeAt == "" {
				require.NoError(t, err)
				require.Equal(t, 1, calls, timeline)
				require.Equal(t, "succeeded", status, timeline)
				require.Contains(t, timeline, "synthetic_column")
			} else {
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
				require.Equal(t, "canceled", status)
				require.NotContains(t, timeline, "synthetic_column")
				if tc.revokeAt == "publication" {
					require.Equal(t, 1, calls)
				} else {
					require.Zero(t, calls)
				}
			}
			require.NoError(t, db.QueryRow(t.Context(), countResults).Scan(&after))
			var closures int
			require.NoError(t, db.QueryRow(t.Context(), `
				SELECT count(*) FROM pipeline_run_logical_closures WHERE project_environment_id = 961 AND root_run_slug = $1
			`, tc.slug).Scan(&closures))
			if tc.revokeAt == "" {
				require.Equal(t, before+1, after)
				require.Equal(t, 1, closures)
			} else {
				require.Equal(t, before, after)
				require.Zero(t, closures, "a refused run cannot produce completion-trigger work")
			}
		})
	}
	t.Run("interrupted claim", func(t *testing.T) {
		token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		request(t, http.MethodPost, path, token, `{"run_slug":"abandoned-run"}`, http.StatusAccepted)
		_, err := db.Exec(t.Context(), `
			UPDATE river_job job SET state = 'discarded', attempt = 1, finalized_at = clock_timestamp()
			FROM pipeline_runs run WHERE run.worker_job_id = job.id AND run.project_id = 11 AND run.run_slug = 'abandoned-run'
		`)
		require.NoError(t, err)
		require.NoError(t, service.ReconcileInterruptedRuns(t.Context(), time.Now().Add(10*time.Minute)))
		var status string
		var closures int
		require.NoError(t, db.QueryRow(t.Context(), `
			SELECT run.status, (SELECT count(*) FROM pipeline_run_logical_closures WHERE project_environment_id = 961 AND root_run_slug = run.run_slug)
			FROM pipeline_runs run WHERE run.project_id = 11 AND run.run_slug = 'abandoned-run'
		`).Scan(&status, &closures))
		require.Equal(t, "canceled", status)
		require.Zero(t, closures)
	})
	t.Run("captured backfill window", func(t *testing.T) {
		_, err := db.Exec(t.Context(), `
			UPDATE pipeline_versions SET spec_jsonb = jsonb_set(spec_jsonb, '{steps,0,query,incremental}',
				'{"checkpoint_kind":"watermark","field":"id","ordering":["id"],"dedupe_key":"id"}')
			WHERE id = 962
		`)
		require.NoError(t, err)
		token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		const requestBody = `{"run_slug":"bounded-backfill","backfill":{"source_windows":{"read":{"lower_bound":{"\u0076alue":9007199254740993},"upper_bound":{"value":9007199254740995}}}}}`
		call := newMCPFixtureCall(t, server, tokens)
		require.Contains(t, mcpStructuredResult(t, call(token, tool, `{`+route+`,"body":`+requestBody+`}`, http.StatusOK)), "bounded-backfill")
		job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
		require.NoError(t, db.QueryRow(t.Context(), `
			SELECT job.id, job.args, job.queue FROM river_job job JOIN pipeline_runs run ON run.worker_job_id = job.id
			WHERE run.project_id = 11 AND run.run_slug = 'bounded-backfill'
		`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
		require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
		var lower, upper struct {
			Value int64 `json:"value"`
		}
		window := job.Args.Incremental.SourceWindows["read"]
		require.NoError(t, json.Unmarshal(window.LowerBound, &lower))
		require.Equal(t, int64(9007199254740993), lower.Value)
		require.NoError(t, json.Unmarshal(window.UpperBound, &upper))
		require.Equal(t, int64(9007199254740995), upper.Value)
		require.True(t, job.Args.Incremental.SkipCheckpointCommit)
		window.LowerBound = json.RawMessage(`{"value":9007199254740992}`)
		job.Args.Incremental.SourceWindows["read"] = window
		var canceled *river.JobCancelError
		require.ErrorAs(t, worker.Work(t.Context(), job), &canceled)
		require.ErrorIs(t, canceled, authorization.ErrQueuedDelegationDenied)

		require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
		*execute = func(context.Context) (*result.ExecutionResult, error) {
			return result.NewSQLResult("postgres", &result.SQLResult{ColumnNames: []string{"id"}}, 0, nil), nil
		}
		t.Cleanup(func() { *execute = nil })
		require.NoError(t, worker.Work(t.Context(), job))
		var status string
		require.NoError(t, db.QueryRow(t.Context(), `
			SELECT status FROM pipeline_runs WHERE project_id = 11 AND run_slug = 'bounded-backfill'
		`).Scan(&status))
		require.Contains(t, []string{"succeeded", "failed"}, status, "the stored backfill must pass queue authorization")
	})
}

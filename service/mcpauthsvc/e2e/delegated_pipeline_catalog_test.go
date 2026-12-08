package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	"github.com/Braidplane/braidplane-core/postgres/driftimpact"
	"github.com/Braidplane/braidplane-core/postgres/incrementalcheckpoints"
	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/pipelinesinkeffects"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/admissionsvc"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	workerproducer "github.com/Braidplane/braidplane-core/service/worker/producer"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

// Catalog paths must not call execution dependencies or fetch anything from Git.
type unavailablePipelineExecution struct {
	pipelinegit.SourceResolver
	workerproducer.PipelineRunProducer
	workerproducer.PipelineGitProducer
	datasourcerefssvc.Service
	pipelineruntime.EnvironmentSecretResolver
}

func newPipelineCatalog(t *testing.T, db *pgxpool.Pool, txm postgres.TransactionManager, policy authorization.Service, admission admissionsvc.Service, dataSources datasourcessvc.Service, refs datasourcerefssvc.Service, queries queriessvc.Service, projects pipelinegit.ProjectBackendService, source pipelinegit.SourceResolver, audit workerproducer.EventProducer, gitJobs workerproducer.PipelineGitProducer, runJobs workerproducer.PipelineRunProducer, candidateProducer notificationsvc.CandidateProducer) (pipelinesvc.Service, pipelinesvc.PipelineStore) {
	t.Helper()
	store, err := pipelinesvc.NewPipelineStore(db, txm, pipelines.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	deps := unavailablePipelineExecution{Service: refs}
	runs := pipelineruns.New()
	notifier := testutil.FakeRunSucceededNotifier{}
	runStore := pipelineruntime.NewRunStore(txm, db, nil, notifier, runs)
	ledger, err := pipelinesvc.NewSinkEffectLedger(txm, pipelinesinkeffects.New())
	require.NoError(t, err)
	service, err := pipelinesvc.New(compiledplans.NewRepository(), deploymentresolutions.NewRepository(),
		store, db, txm, runs, incrementalcheckpoints.New(), runStore, driftimpact.New(), queries, policy, admission,
		dataSources, projects, source, nil, runJobs, gitJobs, audit, deps, ledger, proofreceipts.New(), candidateProducer,
		pipelinesvc.WithFTPArtifactExecution(queries, unexpectedArtifactDispatch{t: t}))
	require.NoError(t, err)
	return service, store
}

func checkPipelineCatalog(t *testing.T, db *pgxpool.Pool, bindingService proofreceiptsvc.BindingResolver, user, writer, machine, native string, request func(*testing.T, string, string, string, string, int) string, server *transport.Server, tokens *mcpauthsvc.TokenService, admission *observedAdmission, notificationService notificationsvc.Service, slack *queuedSlackTest) {
	t.Helper()
	const (
		org              = "/organizations/first"
		foreign          = "/organizations/second/projects/visible/pipelines"
		visible          = org + "/projects/visible/pipelines"
		hidden           = org + "/projects/hidden/pipelines"
		pipeline         = "/catalog"
		draft            = visible + pipeline + "/draft"
		versions         = pipeline + "/versions"
		capabilities     = org + "/pipeline-operational-capabilities"
		format           = org + "/pipeline-spec:format"
		deploymentEnv    = org + "/projects/visible/environments/catalog-qa"
		deploymentTarget = deploymentEnv + "/pipelines/catalog"
		deploymentList   = deploymentEnv + "/pipeline-deployments"
		runList          = deploymentEnv + "/runs"
		runProgress      = runList + "/retained/progress"
		reports          = org + "/projects/visible/drift-impact-reports"
		report           = reports + "/local-drift"
		validations      = deploymentEnv + "/pipeline-validation-results"
		validation       = validations + "/local-validation"
		spec             = `{"metadata":{"slug":"catalog","name":"Synthetic catalog spec"},"steps":[{"kind":"query","slug":"read-orders","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-orders"}}]}`
		projectArgs      = `{"path":{"project_slug":"visible"}}`
		pipelineArgs     = `{"path":{"project_slug":"visible","pipeline_slug":"catalog"}}`
		environmentArgs  = `{"path":{"project_slug":"visible","environment_slug":"catalog-qa"}}`
		deploymentArgs   = `{"path":{"project_slug":"visible","environment_slug":"catalog-qa","pipeline_slug":"catalog"}}`
	)
	withBody := func(path, body string) string { return strings.TrimSuffix(path, "}") + `,"body":` + body + "}" }
	withPath := func(path, field, value string) string {
		return strings.TrimSuffix(path, "}}") + fmt.Sprintf(`,%q:%q}}`, field, value)
	}
	call := newMCPFixtureCall(t, server, tokens)
	invoke := func(token, name, args string) string { return call(token, name, args, http.StatusOK) }
	denied := func(t *testing.T, token, name, args string) {
		t.Helper()
		require.Contains(t, invoke(token, name, args), "AUTH_FORBIDDEN")
	}
	parity := func(t *testing.T, token, name, args, rest string) {
		t.Helper()
		require.JSONEq(t, rest, mcpStructuredResult(t, invoke(token, name, args)))
	}
	version := versions + "/" + strings.Repeat("a", 64)
	versionArgs := withPath(pipelineArgs, "spec_hash", strings.Repeat("a", 64))
	reportArgs := withPath(projectArgs, "report_slug", "local-drift")
	validationArgs := withPath(environmentArgs, "validation_slug", "local-validation")
	filteredReports := strings.TrimSuffix(projectArgs, "}") + `,"query":{"pipeline_slug":"catalog","limit":1.0}}`
	legacyReporting := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	callReporting := func(token, name, args string) string {
		if token == machine {
			return legacyReporting(token, name, args, http.StatusOK)
		}
		return invoke(token, name, args)
	}
	exec := func(t *testing.T, sql string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), sql, args...)
		require.NoError(t, err)
	}
	exec(t, `
INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,spec_hash,source_path,source_ref,last_applied_commit) VALUES
    (71,11,'catalog','Visible local pipeline',$1,repeat('a',64),'pipelines/catalog.json','refs/heads/main',repeat('b',40)),
    (72,12,'catalog','Hidden local pipeline',$1,repeat('a',64),'pipelines/catalog.json','refs/heads/main',repeat('b',40)),
    (73,21,'catalog','Foreign pipeline',$1,repeat('a',64),'pipelines/catalog.json','refs/heads/main',repeat('b',40));`, spec)
	exec(t, `
INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash) VALUES
    (71,11,'catalog',$1,repeat('a',64)),(72,12,'catalog',$1,repeat('a',64)),(73,21,'catalog',$1,repeat('a',64));`, spec)
	exec(t, `
UPDATE pipeline_specs SET current_version_id=id WHERE id IN (71,72,73);
INSERT INTO pipeline_references (id,project_id,slug,name,current_version_id) VALUES
    (71,11,'catalog','Visible local pipeline',71),(72,12,'catalog','Hidden local pipeline',72),(73,21,'catalog','Foreign pipeline',73);
INSERT INTO users (id,slug,email,role,verified_at) VALUES (90,'catalog-other','catalog-other@example.test','user',now());
INSERT INTO organization_members (id,organization_id,user_id,role_id) VALUES (90,10,90,13);
INSERT INTO environments (id,organization_id,slug,name) VALUES
    (72,10,'catalog-staging','Catalog Staging'),(73,20,'catalog-qa','Foreign QA');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES
    (72,10,11,72),(73,20,21,73);
INSERT INTO pipeline_deployments (id,project_id,project_environment_id,pipeline_slug,current_version_id,deployed_by_actor_type,deployed_by_actor_slug,revision) VALUES
    (71,11,71,'catalog',71,'user','member',2),(73,21,73,'catalog',73,'user','member',5);
INSERT INTO pipeline_runs (project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,
    pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_count,step_slug,failure_kind,error_summary,request_id,started_at,ended_at,replay_of_run_slug,timeline) VALUES
    (11,71,71,repeat('a',64),'v1','catalog','retained','catalog-qa','failed',50,1,'read-orders',
     'data_source','synthetic-provider-diagnostic','synthetic-request-id','2026-01-02T03:00:00Z','2026-01-02T03:00:01Z','synthetic-original-run',
     '{"events":[{"at":"2026-01-02T03:00:00Z","type":"step_started","step":"read-orders","status":"running"},
                {"at":"2026-01-02T03:00:01Z","type":"step_failed","step":"read-orders","status":"failed","message":"synthetic-timeline-diagnostic"}],
       "failure":{"step":"read-orders","at":"2026-01-02T03:00:01Z","kind":"data_source","error":"synthetic-timeline-diagnostic","data_source_slug":"private-run-source"},
       "snapshots":[{"step":"read-orders","kind":"source","input":{"organization_slug":"first","environment_slug":"catalog-qa","data_source_slug":"private-run-source","operation_ref":"private-run-query","parameter_keys":["private-run-parameter"]},"output":{"duration_ms":42,"vendor_type":"postgres","result_type":"sql","details":{"kind":"rows","row_count":3,"column_names":["private-run-column"]}}}]}'),
    (21,73,73,repeat('a',64),'v1','catalog','foreign-run','catalog-qa','succeeded',50,1,'read-orders',NULL,NULL,NULL,now(),now(),NULL,'{}'),
    (11,71,71,repeat('a',64),'v1','catalog','synthetic-original-run','catalog-qa','failed',50,1,'read-orders',NULL,NULL,NULL,'2026-01-01T10:00:00Z','2026-01-01T10:00:01Z',NULL,'{}');
INSERT INTO roles (id,organization_id,name,slug) VALUES (72,10,'Pipeline reader','pipeline-reader');
INSERT INTO roles (id,organization_id,name,slug) VALUES (129,10,'Drift source reader','drift-source-reader');
INSERT INTO permissions (resource,action) VALUES ('pipelines','read'),('pipelines','update'),('datasources','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 72,id FROM permissions WHERE resource='pipelines' AND action IN ('read','update');
INSERT INTO role_permissions (role_id,permission_id) SELECT 129,id FROM permissions WHERE (resource,action)=('datasources','read');
INSERT INTO drift_impact_reports (pipeline_spec_id,slug,report_type,status,severity,summary,changes,impacts) VALUES
    (71,'local-drift','contract_impact','open','safe','synthetic-private-drift',
     '[{"kind":"field_type","path":"/id","before":"synthetic-private-before","severity":"safe"}]','[]'),
    (72,'hidden-drift','contract_impact','open','safe','Hidden drift','[]','[]'),
    (73,'foreign-drift','contract_impact','open','safe','Foreign drift','[]','[]');
INSERT INTO pipeline_validation_results (project_id,project_environment_id,pipeline_id,pipeline_version_id,validation_slug,pipeline_slug,source,valid,spec_hash,diagnostics) VALUES
    (11,71,71,71,'local-validation','catalog','revalidate',false,repeat('a',64),
     '[{"severity":"error","code":"SOURCE_FAILED","message":"synthetic-private-validation"}]'),
    (21,73,73,73,'foreign-validation','catalog','revalidate',true,repeat('a',64),'[]');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,72,'resource','pipelines',71),(10,NULL,15,72,'resource','pipelines',71);
`)
	materialization, compiledDigest, err := contractplan.Compile(contractplan.Input{
		Source:   contractplan.Source{Commit: strings.Repeat("b", 40), Path: "pipelines/private-plan-path.json"},
		Authored: json.RawMessage(spec),
		Operations: []contractplan.Operation{{
			Step: "read-orders", Role: "query", DataSource: "warehouse", Slug: "fetch-orders", Revision: "private-plan-revision",
			Content: json.RawMessage(`{"data":{"statement":"private-plan-statement"}}`),
		}},
	})
	require.NoError(t, err)
	plan, err := contractplan.Read(materialization, compiledDigest)
	require.NoError(t, err)
	exec(t, `INSERT INTO pipeline_compiled_plans (project_id,pipeline_slug,digest,authored_spec_hash,format_version,materialization)
VALUES (11,'catalog',$1,$2,$3,$4),(12,'catalog',$1,$2,$3,$4),(21,'catalog',$1,$2,$3,$4)`,
		compiledDigest, plan.AuthoredSpecHash, plan.FormatVersion, materialization)
	compiled := pipeline + "/compiled-plans/" + compiledDigest
	exec(t, `INSERT INTO pipeline_drafts (id,organization_id,project_id,pipeline_slug,member_id,spec_jsonb) VALUES (90,10,11,'catalog',90,$1)`,
		strings.Replace(spec, "Synthetic catalog spec", "Other member draft", 1))
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id IN (72,129)`)
		require.NoError(t, err)
	})
	formatRequest, err := json.Marshal(map[string]string{"format": "json", "data": spec})
	require.NoError(t, err)
	comparisonPath := deploymentTarget + "/deployment:compare"
	candidate := strings.Replace(spec, "Synthetic catalog spec", "synthetic-private-candidate", 1)
	exec(t, `
DELETE FROM authorization_scoped_grants WHERE role_id=72;
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,72,'environment','environments',71),(10,NULL,15,72,'environment','environments',71);
`)
	t.Run("saved pipeline revalidation respects exact runtime target and input checks", func(t *testing.T) {
		const tool = "revalidate_pipeline"
		const path = deploymentTarget + ":revalidate"
		const invalidSpec = `{"metadata":{"slug":"catalog","name":"Synthetic invalid stored pipeline"},"steps":[]}`
		calls := []mcpFixtureCall{newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")}
		exec(t, `INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,129,'organization','organizations',10)`)
		t.Cleanup(func() {
			ctx := context.WithoutCancel(t.Context())
			_, err := db.Exec(ctx, `UPDATE pipeline_specs SET spec_jsonb=$1 WHERE id=71`, spec)
			require.NoError(t, err)
			_, err = db.Exec(ctx, `DELETE FROM authorization_scoped_grants WHERE role_id=129 AND member_id=19;
DELETE FROM authorization_scoped_grants WHERE role_id=72 AND member_id=19 AND target_kind='pipelines' AND target_id=71;
DELETE FROM pipeline_validation_results WHERE project_id=11 AND pipeline_slug='catalog' AND validation_slug<>'local-validation'`)
			require.NoError(t, err)
		})
		count := func() (int, int) {
			t.Helper()
			var records, runs int
			require.NoError(t, db.QueryRow(t.Context(), `SELECT
 (SELECT count(*) FROM pipeline_validation_results WHERE project_id=11 AND pipeline_slug='catalog'),
 (SELECT count(*) FROM pipeline_runs WHERE project_id=11 AND pipeline_slug='catalog')`).Scan(&records, &runs))
			return records, runs
		}
		beforeRecords, beforeRuns := count()
		for _, call := range calls {
			requireMCPErrorCode(t, call(writer, tool, deploymentArgs, http.StatusOK), "AUTH_FORBIDDEN")
			requireMCPErrorCode(t, call(user, tool, deploymentArgs, http.StatusOK), "AUTH_FORBIDDEN")
			requireMCPErrorCode(t, call(machine, tool, deploymentArgs, http.StatusOK), "AUTH_FORBIDDEN")
			requireMCPErrorCode(t, call(writer, tool, strings.Replace(deploymentArgs, "catalog-qa", "catalog-staging", 1), http.StatusOK), "AUTH_FORBIDDEN")
		}
		request(t, http.MethodPost, path, writer, "", http.StatusForbidden)
		exec(t, `INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,72,'resource','pipelines',71)`)
		for _, call := range calls {
			requireMCPErrorCode(t, call(writer, tool, deploymentArgs, http.StatusOK), "AUTH_FORBIDDEN")
		}
		restDenied := request(t, http.MethodPost, path, writer, "", http.StatusForbidden)
		require.Contains(t, restDenied, "PIPELINE_INPUT_FORBIDDEN")
		records, runs := count()
		require.Equal(t, beforeRecords, records)
		require.Equal(t, beforeRuns, runs)
		exec(t, `UPDATE pipeline_specs SET spec_jsonb=$1 WHERE id=71`, invalidSpec)
		checkStatus := func(raw string) {
			t.Helper()
			var result api.PipelineValidationResultRecord
			require.NoError(t, json.Unmarshal([]byte(raw), &result))
			require.NotEmpty(t, result.ValidationSlug)
			require.Equal(t, "catalog", result.PipelineSlug)
			require.Equal(t, "catalog-qa", result.EnvironmentSlug)
			require.Equal(t, "revalidate", string(result.Source))
			require.False(t, result.Valid)
			require.Empty(t, result.Diagnostics)
		}
		for _, call := range calls {
			checkStatus(mcpStructuredResult(t, call(writer, tool, deploymentArgs, http.StatusOK)))
		}
		checkStatus(request(t, http.MethodPost, path, writer, "", http.StatusOK))
		records, runs = count()
		require.Equal(t, beforeRecords+3, records)
		require.Equal(t, beforeRuns, runs)
		var detailed int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_validation_results
WHERE project_id=11 AND pipeline_slug='catalog' AND validation_slug<>'local-validation' AND jsonb_array_length(diagnostics)>0`).Scan(&detailed))
		require.Equal(t, 3, detailed)
		t.Run("validation alerts recheck the queued origin and Slack destination", func(t *testing.T) {
			checkDelegatedValidationNotification(t, db, writer, path, deploymentArgs, request, calls, notificationService, slack)
		})
	})
	t.Run("recency expectation writes retain deployment scope and revision", func(t *testing.T) {
		const tool = "update_successful_run_recency"
		const path = deploymentTarget + "/successful-run-recency"
		const enabled = `{"expected_revision":0,"maximum_age_seconds":900,"enabled":true}`
		const disabled = `{"expected_revision":1,"maximum_age_seconds":900,"enabled":false}`
		alternatePath := strings.Replace(path, "catalog-qa", "catalog-staging", 1)
		alternateArgs := strings.Replace(deploymentArgs, "catalog-qa", "catalog-staging", 1)
		denied(t, user, tool, withBody(deploymentArgs, enabled))
		for _, token := range []string{writer, machine} {
			denied(t, token, tool, withBody(alternateArgs, enabled))
			request(t, http.MethodPut, alternatePath, token, enabled, http.StatusForbidden)
			request(t, http.MethodPut, strings.Replace(path, "/first/", "/second/", 1), token, enabled, http.StatusUnauthorized)
		}

		created := mcpStructuredResult(t, invoke(writer, tool, withBody(deploymentArgs, strings.Replace(enabled, ":900", ":9e2", 1))))
		require.Contains(t, created, `"revision":1`)
		require.Contains(t, created, `"enabled":true`)
		require.Contains(t, created, `"maximum_age_seconds":900`)
		requireMCPErrorCode(t, invoke(writer, tool, withBody(deploymentArgs, enabled)), "RUN_RECENCY_EXPECTATION_CONFLICT")
		request(t, http.MethodPut, path, writer, enabled, http.StatusConflict)

		replaced := mcpStructuredResult(t, legacyReporting(machine, tool, withBody(deploymentArgs, disabled), http.StatusOK))
		require.Contains(t, replaced, `"revision":2`)
		require.Contains(t, replaced, `"enabled":false`)
		require.Contains(t, request(t, http.MethodGet, path, writer, "", http.StatusOK), `"revision":2`)

		var records int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_run_recency_expectations
WHERE project_environment_id=71 AND pipeline_slug='catalog'`).Scan(&records))
		require.Equal(t, 2, records)
	})

	for _, token := range []string{user, machine} {
		deployment := request(t, http.MethodGet, deploymentTarget+"/deployment", token, "", http.StatusOK)
		parity(t, token, "get_pipeline_deployment", deploymentArgs, deployment)
		denied(t, token, "get_pipeline", pipelineArgs)
		request(t, http.MethodPost, comparisonPath, token, candidate, http.StatusForbidden)
		request(t, http.MethodPost, deploymentTarget+"/deployment:preview", token, `{"spec_hash":"`+strings.Repeat("a", 64)+`"}`, http.StatusForbidden)
	}
	t.Run("find the failed run in the authorized time window", func(t *testing.T) {
		checkMCPFailedRunDiscovery(t, server, tokens, user, machine, runList, request)
	})
	request(t, http.MethodPost, comparisonPath, native, candidate, http.StatusOK)
	exec(t, `
DELETE FROM authorization_scoped_grants WHERE role_id=72;
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,72,'resource','pipelines',71),(10,NULL,15,72,'resource','pipelines',71);
`)
	for _, token := range []string{user, machine} {
		result := request(t, http.MethodPost, comparisonPath, token, candidate, http.StatusOK)
		require.Contains(t, result, `"deployment_revision":2`)
		require.Contains(t, result, `"baseline_spec_hash":"`+strings.Repeat("a", 64)+`"`)
		require.Contains(t, result, "metadata.name")
		require.NotContains(t, result, "synthetic-private-candidate")
		request(t, http.MethodPost, strings.Replace(comparisonPath, "catalog-qa", "catalog-staging", 1), token, candidate, http.StatusForbidden)
		request(t, http.MethodPost, strings.Replace(comparisonPath, "/first/", "/second/", 1), token, candidate, http.StatusUnauthorized)
	}
	for _, token := range []string{user, machine, native} {
		retainedVersions := request(t, http.MethodGet, visible+versions, token, "", http.StatusOK)
		require.Contains(t, retainedVersions, strings.Repeat("a", 64))
		retainedVersion := request(t, http.MethodGet, visible+version, token, "", http.StatusOK)
		require.Contains(t, retainedVersion, "Synthetic catalog spec")
		deployment := request(t, http.MethodGet, deploymentTarget+"/deployment", token, "", http.StatusOK)
		require.Contains(t, deployment, `"revision":2`)
		control := request(t, http.MethodGet, deploymentTarget+"/execution-control", token, "", http.StatusOK)
		require.Contains(t, control, `"paused":false`)
		require.Contains(t, request(t, http.MethodGet, deploymentTarget+"/successful-run-recency", token, "", http.StatusOK), `"enabled":false`)
		if token != native {
			parity(t, token, "list_pipeline_versions", pipelineArgs, retainedVersions)
			parity(t, token, "get_pipeline_version", versionArgs, retainedVersion)
			parity(t, token, "get_pipeline_execution_control", deploymentArgs, control)
			recency := mcpStructuredResult(t, invoke(token, "get_successful_run_recency", deploymentArgs))
			require.Contains(t, recency, `"enabled":false`)
			denied(t, token, "list_pipeline_deployments", environmentArgs)
			denied(t, token, "list_pipelines", projectArgs)
			denied(t, token, "get_successful_run_recency", strings.Replace(deploymentArgs, "catalog-qa", "catalog-staging", 1))
			denied(t, token, "get_pipeline_operational_capabilities", "{}")
			denied(t, token, "format_pipeline_spec", `{"body":`+string(formatRequest)+`}`)
			require.Contains(t, callReporting(token, "list_drift_impact_reports", filteredReports), "AUTH_FORBIDDEN")
			require.Contains(t, callReporting(token, "get_drift_impact_report", reportArgs), "AUTH_FORBIDDEN")
			require.Contains(t, callReporting(token, "get_pipeline_validation_result", validationArgs), "AUTH_FORBIDDEN")
		}
		request(t, http.MethodGet, strings.Replace(deploymentTarget, "catalog-qa", "catalog-staging", 1)+"/successful-run-recency", token, "", http.StatusForbidden)
		request(t, http.MethodGet, deploymentList, token, "", http.StatusForbidden)
		progress := request(t, http.MethodGet, runProgress, token, "", http.StatusOK)
		require.Contains(t, progress, `"type":"step_failed"`)
		require.NotContains(t, progress, "synthetic-timeline-diagnostic")
		if token == native {
			require.Contains(t, progress, "synthetic-provider-diagnostic")
		} else {
			require.NotContains(t, progress, "synthetic-provider-diagnostic")
			require.NotContains(t, progress, "synthetic-request-id")
		}
		request(t, http.MethodGet, runList, token, "", http.StatusForbidden)
		request(t, http.MethodGet, runList+"/missing/progress", token, "", http.StatusForbidden)
		request(t, http.MethodGet, reports+"?pipeline_slug=catalog", token, "", http.StatusForbidden)
		request(t, http.MethodGet, report, token, "", http.StatusForbidden)
		request(t, http.MethodGet, validation, token, "", http.StatusForbidden)
		request(t, http.MethodGet, visible, token, "", http.StatusForbidden)
		request(t, http.MethodGet, hidden+version, token, "", http.StatusForbidden)
		request(t, http.MethodGet, capabilities, token, "", http.StatusForbidden)
		request(t, http.MethodPost, format, token, string(formatRequest), http.StatusForbidden)
	}
	if !t.Run("scoped progress protects the replay parent identity", func(t *testing.T) {
		exec(t, `
DELETE FROM authorization_scoped_grants WHERE role_id=72;
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member_id, actor.api_key_id, 72, 'resource', 'runs', r.id
FROM pipeline_runs r CROSS JOIN (VALUES (19,NULL::bigint),(NULL::integer,15)) actor(member_id,api_key_id)
WHERE r.project_environment_id=71 AND r.run_slug='retained';
`)
		for _, token := range []string{user, machine} {
			response := request(t, http.MethodGet, runProgress, token, "", http.StatusOK)
			require.NotContains(t, response, "synthetic-original-run")
			request(t, http.MethodGet, runList+"/synthetic-original-run/progress", token, "", http.StatusForbidden)
		}
		nativeProgress := request(t, http.MethodGet, runProgress, native, "", http.StatusOK)
		require.Contains(t, nativeProgress, `"replay_of_run_slug":"synthetic-original-run"`)
		exec(t, `
DELETE FROM authorization_scoped_grants WHERE role_id=72;
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,72,'resource','pipelines',71),(10,NULL,15,72,'resource','pipelines',71);
`)
	}) {
		return
	}
	if !t.Run("execution control permits pause without permitting delegated resume", func(t *testing.T) {
		const path = deploymentTarget + "/execution-control"
		const pause = `{"paused":true,"expected_revision":0}`
		exec(t, `DELETE FROM authorization_scoped_grants WHERE role_id=72`)
		for _, token := range []string{writer, machine} {
			request(t, http.MethodPut, path, token, pause, http.StatusForbidden)
			denied(t, token, "set_pipeline_execution_control", withBody(deploymentArgs, pause))
		}
		exec(t, `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,72,'environment','environments',71),(10,NULL,15,72,'environment','environments',71);
`)
		request(t, http.MethodPut, path, user, pause, http.StatusForbidden)
		denied(t, user, "set_pipeline_execution_control", withBody(deploymentArgs, pause))
		for i, token := range []string{writer, machine} {
			request(t, http.MethodPut, strings.Replace(path, "/first/", "/second/", 1), token, pause, http.StatusUnauthorized)
			request(t, http.MethodPut, strings.Replace(path, "catalog-qa", "catalog-staging", 1), token, pause, http.StatusForbidden)
			revision := i * 2
			requestBody := fmt.Sprintf(`{"paused":true,"expected_revision":%d}`, revision)
			for attempt := range 2 {
				var raw string
				if attempt == 0 {
					decimalRevision := fmt.Sprintf(`{"paused":true,"expected_revision":%d.0}`, revision)
					raw = mcpStructuredResult(t, invoke(token, "set_pipeline_execution_control", withBody(deploymentArgs, decimalRevision)))
				} else {
					raw = request(t, http.MethodPut, path, token, requestBody, http.StatusOK)
				}
				var state api.PipelineExecutionControl
				require.NoError(t, json.Unmarshal([]byte(raw), &state))
				require.True(t, state.Paused)
				require.EqualValues(t, revision+1, state.Revision)
			}
			resume := fmt.Sprintf(`{"paused":false,"expected_revision":%d}`, revision+1)
			require.Contains(t, request(t, http.MethodPut, path, token, resume, http.StatusForbidden), "PIPELINE_EXECUTION_RESUME_FORBIDDEN")
			denied(t, token, "set_pipeline_execution_control", withBody(deploymentArgs, resume))
			require.Contains(t, request(t, http.MethodGet, path, user, "", http.StatusOK), `"paused":true`)
			require.Contains(t, request(t, http.MethodPut, path, native, resume, http.StatusOK), `"paused":false`)
		}
		exec(t, `
DELETE FROM authorization_scoped_grants WHERE role_id=72;
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,72,'resource','pipelines',71),(10,NULL,15,72,'resource','pipelines',71);
`)
	}) {
		return
	}
	if !t.Run("sink recovery prepares review without starting a run", func(t *testing.T) {
		admission.afterWriteCheck = func(context.Context) error { return admissionsvc.ErrAdmissionDenied }
		t.Cleanup(func() { admission.afterWriteCheck = nil })
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		const tool = "prepare_pipeline_run_recovery"
		const failedRun = runList + "/recovery-review-fixture"
		const recovery = failedRun + "/recovery-review"
		const browser = "https://api.example.test/orgs/first/projects/visible/runs/recovery-review-fixture?environment_slug=catalog-qa&section=attempts"
		args := withPath(environmentArgs, "run_slug", "recovery-review-fixture")
		exec(t, `
INSERT INTO roles (id,organization_id,name,slug) VALUES (8306,10,'Recovery operator','recovery-review-operator');
INSERT INTO permissions (resource,action) VALUES ('pipelines','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 8306,id FROM permissions WHERE (resource,action)=('pipelines','execute');
INSERT INTO pipeline_runs (project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,
    pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline)
VALUES (11,71,71,repeat('a',64),'v1','catalog','recovery-review-fixture','catalog-qa','failed',50,'delivery',
    '{"failure":{"step":"delivery","at":"2026-01-01T00:00:00Z","side":"sink","error":"synthetic-private-sink-detail"}}');
`)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=8306;
DELETE FROM roles WHERE id=8306;
DELETE FROM pipeline_runs WHERE project_environment_id=71 AND run_slug='recovery-review-fixture';`)
			require.NoError(t, err)
		})
		denied(t, writer, tool, args)
		request(t, http.MethodGet, recovery, writer, "", http.StatusForbidden)
		exec(t, `INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,actor.member,actor.key,8306,'resource','runs',r.id FROM pipeline_runs r
CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member,key)
WHERE r.project_environment_id=71 AND r.run_slug IN ('recovery-review-fixture','retained');`)
		setCount := func() int {
			var count int
			require.NoError(t, db.QueryRow(t.Context(), "SELECT count(*) FROM pipeline_runs WHERE project_environment_id=71").Scan(&count))
			return count
		}
		before := setCount()
		denied(t, user, tool, args)
		denied(t, writer, tool, strings.Replace(args, "catalog-qa", "catalog-staging", 1))
		for _, token := range []string{writer, machine} {
			raw := request(t, http.MethodGet, recovery, token, "", http.StatusOK)
			var review api.PipelineRunRecoveryReview
			require.NoError(t, json.Unmarshal([]byte(raw), &review))
			require.Equal(t, browser, review.ReviewUrl)
			require.False(t, review.WorkerLoss)
			require.NotContains(t, raw, "synthetic-private-sink-detail")
			parity(t, token, tool, args, raw)
			require.JSONEq(t, raw, mcpStructuredResult(t, legacy(token, tool, args, http.StatusOK)))
			request(t, http.MethodPost, failedRun+":recover", token, `{}`, http.StatusForbidden)
			request(t, http.MethodGet, runList+"/retained/recovery-review", token, "", http.StatusBadRequest)
		}
		require.Equal(t, before, setCount())
	}) {
		return
	}

	exec(t, `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,129,'organization','organizations',10),(10,NULL,15,129,'organization','organizations',10);
INSERT INTO pipeline_specs (project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit)
VALUES (11,'another-drift-pipeline','Other visible project pipeline','{}','pipelines/other.json','refs/heads/main',repeat('c',40));
INSERT INTO drift_impact_reports (pipeline_spec_id,slug,report_type,status,severity,summary,changes,impacts,created_at)
SELECT id,'different-pipeline-drift','contract_impact','open','safe','Other pipeline drift','[]','[]','2026-02-01T04:00:00Z'
FROM pipeline_specs WHERE project_id=11 AND slug='another-drift-pipeline';
INSERT INTO drift_impact_reports (pipeline_spec_id,slug,report_type,status,severity,summary,changes,impacts,created_at)
VALUES (71,'earlier-catalog-drift','contract_impact','open','safe','Earlier catalog drift','[]','[]','2026-02-01T01:00:00Z');
UPDATE drift_impact_reports SET created_at='2026-02-01T02:00:00Z' WHERE pipeline_spec_id=71 AND slug='local-drift';
`)
	assertReportSlugs := func(raw string, want ...string) {
		t.Helper()
		var response api.DriftImpactReportListResponse
		require.NoError(t, json.Unmarshal([]byte(raw), &response))
		actual := make([]string, 0, len(response.Reports))
		for _, item := range response.Reports {
			actual = append(actual, item.Slug)
		}
		require.Equal(t, want, actual)
	}
	for _, token := range []string{user, machine, native} {
		allFiltered := request(t, http.MethodGet, reports+"?pipeline_slug=catalog", token, "", http.StatusOK)
		assertReportSlugs(allFiltered, "local-drift", "earlier-catalog-drift")
		if token != native {
			allArgs := strings.Replace(filteredReports, `,"limit":1.0`, "", 1)
			assertReportSlugs(mcpStructuredResult(t, callReporting(token, "list_drift_impact_reports", allArgs)), "local-drift", "earlier-catalog-drift")
		}
		for _, path := range []string{reports + "?pipeline_slug=catalog&limit=1", report} {
			detail := request(t, http.MethodGet, path, token, "", http.StatusOK)
			require.Contains(t, detail, "local-drift")
			require.NotContains(t, detail, "foreign-drift")
			if path != report {
				assertReportSlugs(detail, "local-drift")
			}
			if token == native {
				require.Contains(t, detail, "synthetic-private-drift")
			} else {
				require.NotContains(t, detail, "synthetic-private-")
				name, args := "list_drift_impact_reports", filteredReports
				if path == report {
					name, args = "get_drift_impact_report", reportArgs
				}
				require.JSONEq(t, detail, mcpStructuredResult(t, callReporting(token, name, args)))
			}
		}
		request(t, http.MethodGet, reports, token, "", http.StatusForbidden)
		request(t, http.MethodGet, reports+"?pipeline_slug=missing", token, "", http.StatusForbidden)
		if token != native {
			require.Contains(t, callReporting(token, "list_drift_impact_reports", projectArgs), "AUTH_FORBIDDEN")
			require.Contains(t, callReporting(token, "list_drift_impact_reports", strings.Replace(filteredReports, `"pipeline_slug":"catalog"`, `"pipeline_slug":"missing"`, 1)), "AUTH_FORBIDDEN")
			require.Contains(t, callReporting(token, "get_drift_impact_report", withPath(strings.Replace(projectArgs, `"project_slug":"visible"`, `"project_slug":"hidden"`, 1), "report_slug", "hidden-drift")), "AUTH_FORBIDDEN")
		}
		request(t, http.MethodGet, strings.Replace(reports, "/visible/", "/hidden/", 1)+"/hidden-drift", token, "", http.StatusForbidden)
		status := request(t, http.MethodGet, validation, token, "", http.StatusOK)
		require.Contains(t, status, `"valid":false`)
		if token == native {
			require.Contains(t, status, "synthetic-private-validation")
		} else {
			require.NotContains(t, status, "synthetic-private-validation")
			require.JSONEq(t, status, mcpStructuredResult(t, callReporting(token, "get_pipeline_validation_result", validationArgs)))
			require.Contains(t, callReporting(token, "list_pipeline_validation_results", environmentArgs), "AUTH_FORBIDDEN")
			wrongEnvironment := strings.Replace(validationArgs, `"environment_slug":"catalog-qa"`, `"environment_slug":"catalog-staging"`, 1)
			require.Contains(t, callReporting(token, "get_pipeline_validation_result", wrongEnvironment), "AUTH_FORBIDDEN")
		}
		request(t, http.MethodGet, validations, token, "", http.StatusForbidden)
	}
	request(t, http.MethodGet, strings.Replace(reports, "/first/", "/second/", 1)+"/foreign-drift", machine, "", http.StatusUnauthorized)
	request(t, http.MethodGet, strings.Replace(validations, "/first/", "/second/", 1)+"/foreign-validation", machine, "", http.StatusUnauthorized)
	exec(t, `DELETE FROM authorization_scoped_grants WHERE role_id=129;
DELETE FROM drift_impact_reports WHERE pipeline_spec_id=71 AND slug='earlier-catalog-drift';
DELETE FROM pipeline_specs WHERE project_id=11 AND slug='another-drift-pipeline';`)
	for _, token := range []string{user, machine} {
		pipelineDetail := request(t, http.MethodGet, visible+pipeline, token, "", http.StatusOK)
		require.Contains(t, pipelineDetail, `"has_pending_spec":false`)
		require.NotContains(t, pipelineDetail, "Other member draft")
		parity(t, token, "get_pipeline", pipelineArgs, pipelineDetail)
	}
	require.Contains(t, request(t, http.MethodGet, visible+pipeline, native, "", http.StatusOK), `"has_pending_spec":true`)
	request(t, http.MethodGet, draft, user, "", http.StatusNotFound)
	request(t, http.MethodGet, draft, machine, "", http.StatusForbidden)
	denied(t, machine, "get_pipeline_draft", pipelineArgs)
	draftSpec := strings.Replace(spec, "Synthetic catalog spec", "Delegated member draft", 1)
	draftBody := `{"spec":` + strings.Replace(draftSpec, `"slug":"catalog",`, "", 1) + `}`
	t.Run("member draft save through MCP", func(t *testing.T) {
		const tool = "save_pipeline_draft"
		modern := newMCPFixtureCall(t, server, tokens)
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		stale := strings.TrimSuffix(draftBody, "}") + `,"expected_spec_hash":"` + strings.Repeat("b", 64) + `"}`
		baseline := `,"expected_spec_hash":"` + strings.Repeat("a", 64) + `"`
		requireMCPErrorCode(t, modern(writer, tool, withBody(pipelineArgs, stale), http.StatusOK), "PIPELINE_DRAFT_CONFLICT")
		request(t, http.MethodGet, draft, user, "", http.StatusNotFound)
		duplicate := strings.TrimSuffix(stale, "}") + baseline + `}`
		requireMCPErrorCode(t, modern(writer, tool, withBody(pipelineArgs, duplicate), http.StatusOK), "VALIDATION_FAILED")
		requireMCPErrorCode(t, legacy(machine, tool, withBody(pipelineArgs, draftBody), http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, modern(user, tool, withBody(pipelineArgs, draftBody), http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, modern(writer, tool, withBody(strings.Replace(pipelineArgs, `"visible"`, `"hidden"`, 1), draftBody), http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, modern(writer, tool, withBody(withPath(pipelineArgs, "member_slug", "catalog-other"), draftBody), http.StatusOK), "VALIDATION_FAILED")

		// Drafts preserve work that still needs validation, including incomplete contracts.
		for _, contract := range []string{
			`{"name":"orders","representation":"rows"}`,
			`{"name":"orders","representation":"rows","fields":[{"name":"amount","type":"decimal","required":true}]}`,
			`{"name":"orders","representation":"rows","fields":[{"name":"amount","type":"integer","required":true,"validations":{"min":1.0,"max":1e2,"enum":[1.0]}},{"name":"price","type":"decimal","required":true,"precision":18.0,"scale":2e0},{"name":"order_id","type":"string","required":true,"validations":{"min_length":1.0}}]}`,
		} {
			incomplete := strings.Replace(draftBody, `"operation_type":"sql"`, `"operation_type":"sql","output_contract":`+contract, 1)
			restInput := strings.NewReplacer(`"precision":18.0`, `"precision":18`, `"scale":2e0`, `"scale":2`, `"min_length":1.0`, `"min_length":1`).Replace(incomplete)
			rest := request(t, http.MethodPut, draft, writer, restInput, http.StatusOK)
			var saved api.PipelineDraftResponse
			require.NoError(t, json.Unmarshal([]byte(rest), &saved))
			receipt := mcpStructuredResult(t, modern(writer, tool, withBody(pipelineArgs, incomplete), http.StatusOK))
			require.JSONEq(t, fmt.Sprintf(`{"pipeline_slug":"catalog","draft_spec_hash":%q}`, saved.Draft.DraftSpecHash), receipt)
		}

		large := strings.Replace(strings.TrimSuffix(draftBody, "}")+baseline+`}`, `"operation_type":"sql"`, `"operation_type":"sql","parameters":{"fixture":"`+strings.Repeat("<", 18_000)+`"}`, 1)
		modernReceipt := mcpStructuredResult(t, modern(writer, tool, withBody(pipelineArgs, large), http.StatusOK))
		legacyReceipt := mcpStructuredResult(t, legacy(writer, tool, withBody(pipelineArgs, large), http.StatusOK))
		require.JSONEq(t, modernReceipt, legacyReceipt)
		saved := request(t, http.MethodGet, draft, user, "", http.StatusOK)
		require.Greater(t, len(saved), 96*1024)
		var result api.PipelineDraftResponse
		require.NoError(t, json.Unmarshal([]byte(saved), &result))
		require.JSONEq(t, fmt.Sprintf(`{"pipeline_slug":"catalog","draft_spec_hash":%q}`, result.Draft.DraftSpecHash), modernReceipt)
		requireMCPErrorCode(t, legacy(writer, tool, withBody(pipelineArgs, stale), http.StatusOK), "PIPELINE_DRAFT_CONFLICT")
		require.JSONEq(t, saved, request(t, http.MethodGet, draft, user, "", http.StatusOK))
		request(t, http.MethodDelete, draft, writer, "", http.StatusNoContent)
	})
	request(t, http.MethodPut, draft, user, draftBody, http.StatusForbidden)
	request(t, http.MethodPut, draft, machine, draftBody, http.StatusForbidden)
	request(t, http.MethodPut, hidden+pipeline+"/draft", writer, draftBody, http.StatusForbidden)
	require.Contains(t, request(t, http.MethodPut, draft, writer, draftBody, http.StatusOK), "Delegated member draft")
	exec(t, `UPDATE pipeline_drafts SET failure_message='synthetic-provider-diagnostic', proposal_url='https://git.example.test/pull/42?token=synthetic-secret'
    WHERE organization_id=10 AND project_id=11 AND pipeline_slug='catalog' AND member_id=19`)
	for _, path := range []string{draft, visible + pipeline} {
		detail := request(t, http.MethodGet, path, user, "", http.StatusOK)
		require.Contains(t, detail, "Delegated member draft")
		require.Contains(t, detail, "https://git.example.test/pull/42")
		require.NotContains(t, detail, "synthetic-provider-diagnostic")
		require.NotContains(t, detail, "synthetic-secret")
	}
	parity(t, user, "get_pipeline_draft", pipelineArgs, request(t, http.MethodGet, draft, user, "", http.StatusOK))
	request(t, http.MethodDelete, draft, machine, "", http.StatusForbidden)
	request(t, http.MethodDelete, draft, user, "", http.StatusForbidden)
	request(t, http.MethodDelete, foreign+pipeline+"/draft", writer, "", http.StatusUnauthorized)
	t.Run("member draft discard through MCP", func(t *testing.T) {
		const discardTool = "delete_pipeline_draft"
		for _, mcp := range []func(string, string, string, int) string{
			newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25"),
		} {
			requireMCPErrorCode(t, mcp(machine, discardTool, pipelineArgs, http.StatusOK), "AUTH_FORBIDDEN")
			requireMCPErrorCode(t, mcp(user, discardTool, pipelineArgs, http.StatusOK), "AUTH_FORBIDDEN")
			requireMCPErrorCode(t, mcp(writer, discardTool, strings.Replace(pipelineArgs, `"visible"`, `"hidden"`, 1), http.StatusOK), "AUTH_FORBIDDEN")
			requireMCPErrorCode(t, mcp(writer, discardTool, withPath(pipelineArgs, "member_slug", "catalog-other"), http.StatusOK), "VALIDATION_FAILED")
			require.JSONEq(t, `{}`, mcpStructuredResult(t, mcp(writer, discardTool, pipelineArgs, http.StatusOK)))
			request(t, http.MethodGet, draft, user, "", http.StatusNotFound)
			requireMCPErrorCode(t, mcp(writer, discardTool, pipelineArgs, http.StatusOK), "NOT_FOUND")
			request(t, http.MethodPut, draft, writer, draftBody, http.StatusOK)
		}
	})
	request(t, http.MethodDelete, draft, writer, "", http.StatusNoContent)
	request(t, http.MethodGet, draft, user, "", http.StatusNotFound)
	var otherDrafts int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_drafts WHERE member_id=90 AND pipeline_slug='catalog'`).Scan(&otherDrafts))
	require.Equal(t, 1, otherDrafts)
	var canonicalVersion int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT current_version_id FROM pipeline_references WHERE id=71`).Scan(&canonicalVersion))
	require.Equal(t, 71, canonicalVersion)
	exec(t, `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,72,'project','projects',11),(10,NULL,15,72,'project','projects',11),
       (10,19,NULL,129,'organization','organizations',10),(10,NULL,15,129,'organization','organizations',10);
`)
	for _, token := range []string{user, machine, native} {
		list := request(t, http.MethodGet, visible, token, "", http.StatusOK)
		require.Contains(t, list, "Visible local pipeline")
		require.NotContains(t, list, "Hidden local pipeline")
		require.NotContains(t, list, "Foreign pipeline")
		deployments := request(t, http.MethodGet, deploymentList, token, "", http.StatusOK)
		require.Contains(t, deployments, `"revision":2`)
		require.NotContains(t, deployments, `"revision":5`)
		runs := request(t, http.MethodGet, runList+"?pipeline_slug=catalog", token, "", http.StatusOK)
		require.Contains(t, runs, `"run_slug":"retained"`)
		require.NotContains(t, runs, "foreign-run")
		detail := request(t, http.MethodGet, runList+"/retained", token, "", http.StatusOK)
		var run api.PipelineRunRecord
		require.NoError(t, json.Unmarshal([]byte(detail), &run))
		require.Equal(t, api.PipelineRunReplaySafetyStatusBlocked, run.Metadata.Incremental.ReplaySafetyStatus)
		require.Equal(t, api.PipelineRunReplaySafetyStatusBlocked, run.IncrementalDiagnostics.ReplaySafety.Status)
		require.Contains(t, detail, `"type":"step_failed"`)
		require.Contains(t, detail, `"row_count":3`)
		compiledDetail := request(t, http.MethodGet, visible+compiled, token, "", http.StatusOK)
		require.Contains(t, compiledDetail, `"status":"available"`)
		require.Contains(t, compiledDetail, compiledDigest)
		require.NotContains(t, compiledDetail, "private-plan-statement")
		if token != native {
			require.NotContains(t, runs, "synthetic-provider-diagnostic")
			require.NotContains(t, runs, "synthetic-request-id")
			require.Contains(t, detail, "The run failed.")
			require.NotContains(t, detail, "private-run-")
			require.NotContains(t, detail, "synthetic-timeline-diagnostic")
			require.NotContains(t, detail, "synthetic-request-id")
			require.NotContains(t, compiledDetail, "private-plan-")
			require.NotContains(t, compiledDetail, "fetch-orders")
			parity(t, token, "list_pipelines", projectArgs, list)
			parity(t, token, "list_pipeline_deployments", environmentArgs, deployments)
			parity(t, token, "get_pipeline_compiled_plan", withPath(pipelineArgs, "digest", compiledDigest), compiledDetail)
			denied(t, token, "get_pipeline_compiled_plan", withPath(strings.Replace(pipelineArgs, "visible", "hidden", 1), "digest", compiledDigest))
			request(t, http.MethodGet, hidden+compiled, token, "", http.StatusForbidden)
		} else {
			require.Contains(t, detail, "private-run-source")
			require.Contains(t, detail, "private-run-column")
			require.Contains(t, detail, "synthetic-timeline-diagnostic")
			require.Contains(t, compiledDetail, "private-plan-path")
			require.Contains(t, compiledDetail, "private-plan-revision")
		}
		request(t, http.MethodGet, hidden, token, "", http.StatusForbidden)
		history := request(t, http.MethodGet, validations, token, "", http.StatusOK)
		require.Contains(t, history, "local-validation")
		require.NotContains(t, history, "foreign-validation")
		if token != native {
			require.NotContains(t, history, "synthetic-private-validation")
			require.JSONEq(t, history, mcpStructuredResult(t, callReporting(token, "list_pipeline_validation_results", environmentArgs)))
			filtered := request(t, http.MethodGet, validations+"?limit=1&pipeline_slug=catalog", token, "", http.StatusOK)
			filter := strings.TrimSuffix(environmentArgs, "}") + `,"query":{"limit":1e0,"pipeline_slug":"catalog"}}`
			require.JSONEq(t, filtered, mcpStructuredResult(t, callReporting(token, "list_pipeline_validation_results", filter)))
		}
	}
	t.Run("creation proposal reads are filtered by owner before pagination", func(t *testing.T) {
		checkCreationProposalCatalog(t, db, user, writer, machine, native, request, newMCPFixtureCall(t, server, tokens))
	})
	exec(t, `DELETE FROM authorization_scoped_grants WHERE role_id=129`)
	exec(t, `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,72,'organization','organizations',10),(10,NULL,15,72,'organization','organizations',10);
`)
	for _, token := range []string{user, machine, native} {
		operational := request(t, http.MethodGet, capabilities, token, "", http.StatusOK)
		require.Contains(t, operational, "successful_run_recency")
		formatted := request(t, http.MethodPost, format, token, string(formatRequest), http.StatusOK)
		require.Contains(t, formatted, "Synthetic catalog spec")
		if token != native {
			parity(t, token, "get_pipeline_operational_capabilities", "{}", operational)
			parity(t, token, "format_pipeline_spec", `{"body":`+string(formatRequest)+`}`, formatted)
		}
	}
	for _, token := range []string{user, machine} {
		request(t, http.MethodGet, foreign+version, token, "", http.StatusUnauthorized)
		request(t, http.MethodGet, foreign+compiled, token, "", http.StatusUnauthorized)
		request(t, http.MethodGet, visible+pipeline+"/compiled-plans/sha256:"+strings.Repeat("0", 64), token, "", http.StatusNotFound)
		request(t, http.MethodGet, strings.Replace(deploymentTarget, "/first/", "/second/", 1)+"/deployment", token, "", http.StatusUnauthorized)
		request(t, http.MethodGet, strings.Replace(runList, "/first/", "/second/", 1)+"/foreign-run/progress", token, "", http.StatusUnauthorized)
		request(t, http.MethodGet, strings.Replace(runList, "/first/", "/second/", 1)+"/foreign-run", token, "", http.StatusUnauthorized)
		request(t, http.MethodPost, visible+pipeline+"/draft:publish", token, `{}`, http.StatusForbidden)
	}
	t.Run("project bindings retain independent shared-source authority", func(t *testing.T) {
		checkBindingCatalog(t, db, bindingService, user, writer, machine, native, request, server, tokens, admission)
	})
	t.Run("trigger and delivery reads honor revision and completion endpoint authority", func(t *testing.T) {
		modern := newMCPFixtureCall(t, server, tokens)
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		checkTriggerCatalog(t, db, user, writer, machine, native, request, modern, legacy, func(token, name, args string, status int) string {
			if token == machine {
				return legacy(token, name, args, status)
			}
			return modern(token, name, args, status)
		})
	})
	t.Run("completion reads require persisted trigger and related run authority", func(t *testing.T) {
		checkCompletionCatalog(t, db, user, machine, request, newMCPFixtureCall(t, server, tokens))
	})
}

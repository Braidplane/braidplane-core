package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/ftp"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
)

type unexpectedArtifactDispatch struct{ t testing.TB }

func (b unexpectedArtifactDispatch) PrepareFTPArtifact(context.Context, executionbroker.FTPArtifactRequest) (ftp.ArtifactEvidence, error) {
	b.t.Error("catalog fixture dispatched FTP preparation")
	return ftp.ArtifactEvidence{}, xerror.Unexpected()
}

func (b unexpectedArtifactDispatch) PublishFTPArtifact(context.Context, executionbroker.FTPArtifactRequest) error {
	b.t.Error("catalog fixture dispatched FTP publication")
	return xerror.Unexpected()
}

func (b unexpectedArtifactDispatch) ReadFTPArtifact(context.Context, executionbroker.FTPArtifactRequest) (*result.FileResult, error) {
	b.t.Error("catalog fixture dispatched FTP read")
	return nil, xerror.Unexpected()
}

func checkReviewedArtifactDeployment(t *testing.T, db *pgxpool.Pool, user, machine, native string,
	request func(*testing.T, string, string, string, string, int) string, call, legacyCall mcpFixtureCall,
) {
	t.Helper()
	const (
		base        = "/organizations/first/projects/visible/environments/artifact-deployment-qa/pipelines/"
		producer    = "artifact-deployment-producer"
		consumer    = "artifact-deployment-consumer"
		previewTool = "preview_deployment_targets"
		deployTool  = "confirm_pipeline_deployment"
	)
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement, args...)
		require.NoError(t, err)
	}
	var wasEnabled bool
	require.NoError(t, db.QueryRow(t.Context(), `SELECT enabled FROM braidplane_admin.pipeline_artifact_activation WHERE singleton`).Scan(&wasEnabled))
	t.Cleanup(func() {
		ctx := context.WithoutCancel(t.Context())
		_, err := db.Exec(ctx, `UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=$1 WHERE singleton`, wasEnabled)
		require.NoError(t, err)
		_, err = db.Exec(ctx, `
DELETE FROM authorization_scoped_grants WHERE role_id BETWEEN 4001 AND 4003;
DELETE FROM roles WHERE id BETWEEN 4001 AND 4003;
DELETE FROM braidplane_admin.ftp_artifact_qualifications WHERE project_environment_id=4001;
DELETE FROM pipeline_deployments WHERE project_environment_id=4001;
DELETE FROM pipeline_deployment_resolutions WHERE project_environment_id=4001;
DELETE FROM project_environments WHERE id=4001;
DELETE FROM environments WHERE id=4001;
DELETE FROM pipeline_compiled_plans WHERE project_id=11 AND pipeline_slug IN ('artifact-deployment-producer','artifact-deployment-consumer');
DELETE FROM pipeline_specs WHERE id IN (4001,4002);
DELETE FROM data_sources WHERE id=4001;
DELETE FROM credentials WHERE id=4001;
DELETE FROM events WHERE organization_id=10 AND metadata->>'environment_slug'='artifact-deployment-qa';`)
		require.NoError(t, err)
	})
	config := []byte(`{"host":"artifact-deployment.example.test","port":21,"base_path":"/"}`)
	configDigest, err := connector.PublicConfigDigest(model.DataSourceTypeFTP, config)
	require.NoError(t, err)
	exec(`
INSERT INTO environments (id,organization_id,slug,name) VALUES (4001,10,'artifact-deployment-qa','Artifact deployment QA');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (4001,10,11,4001);
INSERT INTO credentials (id,organization_id,slug,kind,status,credential_type,encrypted_payload)
 VALUES (4001,10,'artifact-fixture-credential','static_secret','active','ftp','unreadable-fixture-credential'::bytea);`)
	exec(`INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active)
 VALUES (4001,10,4001,'artifact-files','Qualified FTP files','ftp',$1,true)`, config)
	exec(`
INSERT INTO queries (id,data_source_id,slug,name,data)
SELECT id,4001,name,name,jsonb_build_object('statement',statement) FROM (VALUES
 (4001,'read-source','{"operation":"read","format":"csv","path":"source.csv"}'),
 (4002,'write-artifact','{"operation":"write","format":"csv","path":"orders.csv"}'),
 (4003,'read-artifact','{"operation":"read","format":"csv","path":"placeholder.csv"}'),
 (4004,'write-output','{"operation":"write","format":"csv","path":"output.csv"}')
) saved(id,name,statement);
INSERT INTO roles (id,organization_id,name,slug) VALUES
 (4001,10,'Artifact deployment editor','artifact-deployment-editor'),
 (4002,10,'Artifact deployment source reader','artifact-deployment-source-reader'),
 (4003,10,'Artifact deployment operation reader','artifact-deployment-operation-reader');
INSERT INTO permissions (resource,action) VALUES ('pipelines','read'),('pipelines','update'),('pipelines','execute'),
 ('environments','read'),('datasources','read'),('queries','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 4001,id FROM permissions
 WHERE (resource,action) IN (('pipelines','read'),('pipelines','update'),('pipelines','execute'),('environments','read'))
 UNION ALL SELECT 4002,id FROM permissions WHERE (resource,action)=('datasources','read')
 UNION ALL SELECT 4003,id FROM permissions WHERE (resource,action)=('queries','read');`)
	rows := &payload.Contract{Name: "orders", Representation: model.ContractRepresentationRows, Fields: []payload.ContractField{
		{Name: "id", Type: model.ContractFieldTypeValueString, Required: true},
	}}
	type target struct {
		pipeline       slug.Slug
		hash, compiled string
		retained       string
	}
	var targets []target
	for _, spec := range []struct {
		id                int
		name, read, write slug.Slug
		output            string
		produces          bool
	}{
		{4001, producer, "read-source", "write-artifact", "qualified-nested/orders.csv", true},
		{4002, consumer, "read-artifact", "write-output", "ordinary/output.csv", false},
	} {
		pipeline := pipelinespec.Pipeline{Metadata: pipelinespec.Metadata{Slug: spec.name, Name: spec.name.String()}, Steps: []pipelinespec.Step{
			{Kind: "query", Slug: "read", Query: &pipelinespec.QueryRef{DataSourceSlug: "files", OperationType: "ftp", OperationRef: spec.read, ArtifactInput: !spec.produces, OutputContract: rows}},
			{
				Kind: "sink", Slug: "write",
				Sink: &pipelinespec.SinkSpec{
					DataSourceSlug: "files", OperationType: "ftp", OperationRef: spec.write,
					ArtifactDelivery: spec.produces, Input: &pipelinespec.StepInput{FromStep: "read"}, InputContract: rows,
					IdempotencyClass: pipelinespec.SinkIdempotencyClassUnsafe, Config: map[string]any{"path": spec.output},
				},
			},
		}}
		raw, err := json.Marshal(pipeline)
		require.NoError(t, err)
		hash := fmt.Sprintf("%x", sha256.Sum256(raw))
		exec(`
WITH inserted AS (
 INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,spec_hash,source_path,source_ref,last_applied_commit)
 VALUES ($1,11,$2::text,$2::text,$3,$4,'pipelines/artifact.json','refs/heads/main',repeat('a',40))
 RETURNING id,project_id,slug,spec_jsonb,spec_hash,last_applied_commit,source_path
)
INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash,git_commit_sha,source_path)
 SELECT id,project_id,slug,spec_jsonb,spec_hash,last_applied_commit,source_path FROM inserted;`, spec.id, spec.name, raw, hash)
		targets = append(targets, target{pipeline: spec.name, hash: hash})
	}
	exec(`
UPDATE pipeline_specs SET current_version_id=id WHERE id IN (4001,4002);
INSERT INTO pipeline_references (id,project_id,slug,name,current_version_id)
 SELECT id,project_id,slug,name,id FROM pipeline_specs WHERE id IN (4001,4002);
INSERT INTO data_source_refs (id,pipeline_spec_id,slug,name,data_source_type,required_capabilities)
 SELECT id,id,'files','Artifact storage','ftp',ARRAY['pipeline_source','pipeline_sink'] FROM pipeline_specs WHERE id IN (4001,4002);
INSERT INTO data_source_bindings (id,organization_id,project_id,pipeline_spec_id,project_environment_id,data_source_ref_id,data_source_id)
 SELECT id,10,11,id,4001,id,4001 FROM pipeline_specs WHERE id IN (4001,4002);
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member, actor.key, target.role, target.scope, target.kind, target.id
FROM (VALUES (19,NULL::bigint),(NULL::bigint,15)) actor(member,key)
CROSS JOIN (VALUES
 (4001,'environment','environments',4001),(4001,'resource','pipelines',4001),(4001,'resource','pipelines',4002),
 (4002,'resource','data_source_bindings',4001),(4002,'resource','data_source_bindings',4002),(4002,'resource','datasources',4001),
 (4003,'resource','queries',4001),(4003,'resource','queries',4002),(4003,'resource','queries',4003),(4003,'resource','queries',4004)
) target(role,scope,kind,id);`)
	args := func(tgt target, body string) string {
		return fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"artifact-deployment-qa","pipeline_slug":%q},"body":%s}`, tgt.pipeline, body)
	}
	for i := range targets {
		tgt := &targets[i]
		compileArgs := fmt.Sprintf(`{"path":{"project_slug":"visible","pipeline_slug":%q,"spec_hash":%q},"query":{"environment_slug":"artifact-deployment-qa"}}`, tgt.pipeline, tgt.hash)
		var plan api.PipelineCompiledPlan
		require.NoError(t, json.Unmarshal([]byte(mcpStructuredResult(t, call(user, "compile_pipeline_version", compileArgs, http.StatusOK))), &plan))
		require.NotEmpty(t, plan.Digest)
		tgt.compiled = plan.Digest
	}
	produce, consume := targets[0], targets[1]
	requestBody := func(tgt target) string {
		if tgt.retained != "" {
			return fmt.Sprintf(`{"spec_hash":%q,"resolution_digest":%q}`, tgt.hash, tgt.retained)
		}
		return fmt.Sprintf(`{"spec_hash":%q,"compiled_plan_digest":%q}`, tgt.hash, tgt.compiled)
	}
	confirmBody := func(tgt target, preview api.PipelineDeploymentPreview) string {
		body := requestBody(tgt)
		return fmt.Sprintf(`%s,"preview_digest":%q,"expected_revision":%d}`, body[:len(body)-1], preview.PreviewDigest, preview.DeploymentRevision)
	}
	preview := func(token string, tgt target, invoke mcpFixtureCall) api.PipelineDeploymentPreview {
		t.Helper()
		body := requestBody(tgt)
		raw := request(t, http.MethodPost, base+tgt.pipeline.String()+"/deployment:preview", token, body, http.StatusOK)
		require.JSONEq(t, raw, mcpStructuredResult(t, invoke(token, previewTool, args(tgt, body), http.StatusOK)))
		for _, private := range []string{"artifact-deployment.example.test", "artifact-fixture-credential", "qualified-nested", "placeholder.csv"} {
			require.NotContains(t, raw, private)
		}
		var reviewed api.PipelineDeploymentPreview
		require.NoError(t, json.Unmarshal([]byte(raw), &reviewed))
		require.Len(t, reviewed.CandidateTargets, 2)
		return reviewed
	}
	exec(`UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=false WHERE singleton`)
	require.Contains(t, request(t, http.MethodPost, base+producer+"/deployment:preview", user, requestBody(produce), http.StatusUnprocessableEntity), "DEPLOYMENT_ARTIFACT_UNAVAILABLE")
	require.Contains(t, call(user, previewTool, args(produce, requestBody(produce)), http.StatusOK), "DEPLOYMENT_ARTIFACT_UNAVAILABLE")
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=4003 AND member_id=19 AND target_id=4002`)
	require.Contains(t, call(user, previewTool, args(produce, requestBody(produce)), http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
 VALUES (10,19,4003,'resource','queries',4002);
UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=true WHERE singleton;`)
	request(t, http.MethodPost, base+producer+"/deployment:preview", user, requestBody(produce), http.StatusBadRequest)

	var credentialRevision, bindingRevision time.Time
	require.NoError(t, db.QueryRow(t.Context(), `SELECT updated_at FROM credentials WHERE id=4001`).Scan(&credentialRevision))
	require.NoError(t, db.QueryRow(t.Context(), `SELECT updated_at FROM data_source_bindings WHERE id=4001`).Scan(&bindingRevision))
	const credential = "artifact-fixture-credential/"
	exec(`
INSERT INTO braidplane_admin.ftp_artifact_qualifications (project_environment_id,data_source_id,binding_revision,config_digest,credential_reference,directory)
 VALUES (4001,4001,$1,$2,$3,'qualified-nested');`,
		bindingRevision.UTC().Format(time.RFC3339Nano), configDigest, credential+credentialRevision.UTC().Format(time.RFC3339Nano))
	consumerReview := preview(machine, consume, legacyCall)
	exec(`UPDATE braidplane_admin.ftp_artifact_qualifications SET directory='alternate-nested' WHERE project_environment_id=4001`)
	require.Contains(t, legacyCall(machine, deployTool, args(consume, confirmBody(consume, consumerReview)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
	exec(`UPDATE braidplane_admin.ftp_artifact_qualifications SET directory='qualified-nested' WHERE project_environment_id=4001`)

	producerReview := preview(user, produce, call)
	holder, err := db.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = holder.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = holder.Exec(t.Context(), `SELECT id FROM credentials WHERE id=4001 FOR UPDATE`)
	require.NoError(t, err)
	requireMCPErrorCode(t, call(user, deployTool, args(produce, confirmBody(produce, producerReview)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
	require.NoError(t, holder.Rollback(t.Context()))
	exec(`UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=false WHERE singleton`)
	require.Contains(t, call(user, deployTool, args(produce, confirmBody(produce, producerReview)), http.StatusOK), "DEPLOYMENT_ARTIFACT_UNAVAILABLE")
	exec(`UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=true WHERE singleton`)
	exec(`UPDATE environments SET protected=true WHERE id=4001`)
	request(t, http.MethodPost, base+producer+"/deployment:preview", user, requestBody(produce), http.StatusBadRequest)
	exec(`UPDATE environments SET protected=false WHERE id=4001`)

	deployed := mcpStructuredResult(t, call(user, deployTool, args(produce, confirmBody(produce, preview(user, produce, call))), http.StatusOK))
	require.JSONEq(t, deployed, request(t, http.MethodGet, base+producer+"/deployment", user, "", http.StatusOK))
	deployed = mcpStructuredResult(t, legacyCall(machine, deployTool, args(consume, confirmBody(consume, preview(machine, consume, legacyCall))), http.StatusOK))
	require.JSONEq(t, deployed, request(t, http.MethodGet, base+consumer+"/deployment", machine, "", http.StatusOK))
	updated := request(t, http.MethodPost, base+producer+":deploy", user, confirmBody(produce, preview(user, produce, call)), http.StatusOK)
	require.Contains(t, updated, `"revision":2`)
	var reviewedConsumerDigest string
	for _, c := range []struct {
		tgt            target
		initial, token string
		invoke         mcpFixtureCall
	}{{produce, updated, user, call}, {consume, deployed, machine, legacyCall}} {
		var state api.PipelineDeployment
		require.NoError(t, json.Unmarshal([]byte(c.initial), &state))
		require.NotNil(t, state.CurrentResolutionDigest)
		rollback := c.tgt
		rollback.retained = *state.CurrentResolutionDigest
		review := preview(c.token, rollback, c.invoke)
		if rollback.pipeline == consumer {
			exec(`UPDATE braidplane_admin.ftp_artifact_qualifications SET directory='alternate-nested' WHERE project_environment_id=4001`)
			requireMCPErrorCode(t, c.invoke(c.token, previewTool, args(rollback, requestBody(rollback)), http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")
			requireMCPErrorCode(t, c.invoke(c.token, deployTool, args(rollback, confirmBody(rollback, review)), http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")
			exec(`UPDATE braidplane_admin.ftp_artifact_qualifications SET directory='qualified-nested' WHERE project_environment_id=4001`)
		}
		var retained []byte
		require.NoError(t, db.QueryRow(t.Context(), `SELECT materialization FROM pipeline_deployment_resolutions
WHERE project_environment_id=4001 AND pipeline_slug=$1 AND digest=$2`, rollback.pipeline, rollback.retained).Scan(&retained))
		stored, err := deploymentplan.Read(retained, rollback.retained)
		require.NoError(t, err)
		qualification := stored.ArtifactQualificationDigest
		require.NotEmpty(t, qualification)
		stored.ArtifactQualificationDigest = ""
		legacy, legacyDigest, err := deploymentplan.Encode(*stored)
		require.NoError(t, err)
		exec(`INSERT INTO pipeline_deployment_resolutions
(project_id,project_environment_id,pipeline_slug,compiled_digest,digest,materialization,created_at)
SELECT project_id,project_environment_id,pipeline_slug,compiled_digest,$2,$3,created_at - interval '1 second'
FROM pipeline_deployment_resolutions WHERE project_environment_id=4001 AND pipeline_slug=$1 AND digest=$4`,
			rollback.pipeline, legacyDigest, legacy, rollback.retained)
		legacyRollback := rollback
		legacyRollback.retained = legacyDigest
		confirmed := mcpStructuredResult(t, c.invoke(c.token, deployTool, args(rollback, confirmBody(rollback, review)), http.StatusOK))
		require.JSONEq(t, confirmed, request(t, http.MethodGet, base+rollback.pipeline.String()+"/deployment", c.token, "", http.StatusOK))

		exec(`UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=false WHERE singleton`)
		requireMCPErrorCode(t, c.invoke(c.token, previewTool, args(legacyRollback, requestBody(legacyRollback)), http.StatusOK), "DEPLOYMENT_ARTIFACT_UNAVAILABLE")
		exec(`UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=true WHERE singleton`)
		legacyReview := preview(c.token, legacyRollback, c.invoke)
		if rollback.pipeline == consumer {
			exec(`UPDATE braidplane_admin.ftp_artifact_qualifications SET directory='alternate-nested' WHERE project_environment_id=4001`)
			requireMCPErrorCode(t, c.invoke(c.token, deployTool, args(legacyRollback, confirmBody(legacyRollback, legacyReview)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
			exec(`UPDATE braidplane_admin.ftp_artifact_qualifications SET directory='qualified-nested' WHERE project_environment_id=4001`)
		}
		confirmed = mcpStructuredResult(t, c.invoke(c.token, deployTool, args(legacyRollback, confirmBody(legacyRollback, legacyReview)), http.StatusOK))
		if rollback.pipeline == producer {
			confirmed = request(t, http.MethodPost, base+producer+":deploy", c.token,
				confirmBody(legacyRollback, preview(c.token, legacyRollback, c.invoke)), http.StatusOK)
		}
		require.JSONEq(t, confirmed, request(t, http.MethodGet, base+rollback.pipeline.String()+"/deployment", c.token, "", http.StatusOK))
		require.NoError(t, json.Unmarshal([]byte(confirmed), &state))
		require.NotNil(t, state.CurrentResolutionDigest)
		var newMaterialization, originalMaterialization []byte
		require.NoError(t, db.QueryRow(t.Context(), `SELECT new.materialization, old.materialization
FROM pipeline_deployment_resolutions new JOIN pipeline_deployment_resolutions old
  ON old.project_environment_id = new.project_environment_id AND old.pipeline_slug = new.pipeline_slug
WHERE new.project_environment_id=4001 AND new.pipeline_slug=$1 AND new.digest=$2 AND old.digest=$3`,
			rollback.pipeline, *state.CurrentResolutionDigest, legacyDigest).Scan(&newMaterialization, &originalMaterialization))
		requalified, err := deploymentplan.Read(newMaterialization, *state.CurrentResolutionDigest)
		require.NoError(t, err)
		require.Equal(t, legacyDigest, requalified.RevalidatedFrom)
		require.Equal(t, qualification, requalified.ArtifactQualificationDigest)
		require.JSONEq(t, string(legacy), string(originalMaterialization))
		if rollback.pipeline == consumer {
			reviewedConsumerDigest = *state.CurrentResolutionDigest
		}
	}
	producerScope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationPublishPipelineFTPArtifact)
	userHash := oauthflow.HashState(user)
	exec(`UPDATE mcp_oauth_grants g SET operation_scope_keys=array_remove(g.operation_scope_keys,$2)
 FROM mcp_oauth_credentials c WHERE g.grant_id=c.grant_id AND c.credential_hash=$1`, userHash, producerScope)
	requireMCPErrorCode(t, call(user, "execute_pipeline", args(produce, "{}"), http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")
	exec(`UPDATE mcp_oauth_grants g SET operation_scope_keys=array_append(g.operation_scope_keys,$2)
 FROM mcp_oauth_credentials c WHERE g.grant_id=c.grant_id AND c.credential_hash=$1`, userHash, producerScope)
	requireMCPErrorCode(t, legacyCall(machine, "execute_pipeline", args(consume, "{}"), http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")
	var runs, deliveries, requests int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT
 (SELECT count(*) FROM pipeline_runs WHERE project_environment_id=4001),
 (SELECT count(*) FROM pipeline_artifact_deliveries WHERE project_environment_id=4001),
 (SELECT count(*) FROM execution_requests WHERE organization_id=10 AND data_source_id=4001)`).Scan(&runs, &deliveries, &requests))
	require.Zero(t, runs)
	require.Zero(t, deliveries)
	require.Zero(t, requests)
	t.Run("activates and captures an authorized artifact handoff", func(t *testing.T) {
		plans, err := dbgen.New(db).LoadArtifactCompletionPlans(t.Context(), dbgen.LoadArtifactCompletionPlansParams{
			OrgSlug: "first", ProjectSlug: "visible", EnvironmentSlug: "artifact-deployment-qa",
			ProducerSlug: produce.pipeline.String(), ConsumerSlug: consume.pipeline.String(), ConsumerVersion: consume.hash,
		})
		require.NoError(t, err)
		require.NotEmpty(t, reviewedConsumerDigest)
		require.Equal(t, reviewedConsumerDigest, plans.ConsumerDigest)
		resolution, err := deploymentplan.Read(plans.ConsumerPlan, plans.ConsumerDigest)
		require.NoError(t, err)
		require.NotEmpty(t, resolution.ArtifactQualificationDigest)
		checkArtifactTriggerActivation(t, db, user, machine, native, consume.hash, request, call, legacyCall)
	})
}

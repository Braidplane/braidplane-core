package e2e

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/datasourcerefs"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	"github.com/Braidplane/braidplane-core/postgres/driftimpact"
	"github.com/Braidplane/braidplane-core/postgres/incrementalcheckpoints"
	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/contractplansvc"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc/connector"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinetriggersvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

type handoffFixtureOperations struct {
	queriessvc.Service
	req queriessvc.ConnectorExecutionRequest
}

func (q handoffFixtureOperations) ResolveFTPArtifactWrite(_ context.Context, _, _ slug.Slug, pin contractplan.OperationContent) (queriessvc.ConnectorExecutionRequest, error) {
	req := q.req
	req.SinkExecution = true
	req.StatementJSON, _ = queriessvc.ExtractQueryStatement(pin.Data)
	return req, nil
}

func (q handoffFixtureOperations) ResolveFTPArtifactRead(_ context.Context, _, _ slug.Slug, pin contractplan.OperationContent) (queriessvc.ConnectorExecutionRequest, error) {
	req := q.req
	req.StatementJSON, _ = queriessvc.ExtractQueryStatement(pin.Data)
	return req, nil
}

type handoffFixtureTransport struct {
	artifactFixtureBroker
	receipts []uuid.UUID
	reads    []executionbroker.FTPArtifactRequest
}

func (b *handoffFixtureTransport) ReadFTPArtifact(_ context.Context, req executionbroker.FTPArtifactRequest) (*result.FileResult, error) {
	b.reads = append(b.reads, req)
	if len(b.reads) == 1 {
		return nil, executionbroker.FTPArtifactError("artifact_read_transient")
	}
	value := "delivered-first"
	if len(b.receipts) > 1 && req.DeliveryID == b.receipts[1] {
		value = "delivered-second"
	}
	return &result.FileResult{Rows: []map[string]any{{"id": value}}, RowCount: 1, ColumnNames: []string{"id"}}, nil
}

type handoffFixtureSink struct {
	noopQueryExecutor
	readCalls int
	writes    []any
}

func (e *handoffFixtureSink) ExecuteSnapshot(_ context.Context, _, _ slug.Slug, content contractplan.OperationContent, args map[string]any, _ *pipelinerun.IncrementalCheckpointInput) (*result.ExecutionResult, *pipelinerun.IncrementalCheckpointObservation, error) {
	if strings.Contains(string(content.Data), "result.csv") {
		e.writes = append(e.writes, args["input"])
		return &result.ExecutionResult{}, nil, nil
	}
	e.readCalls++
	return result.NewFTPResult(&result.FileResult{Rows: []map[string]any{{"id": "input"}}, RowCount: 1, ColumnNames: []string{"id"}}, 0, nil), nil, nil
}

func TestArtifactHandoffRetryUsesPinnedReceiptThroughCompletionLifecycle(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "artifact pipeline lifecycle")
	ctx := t.Context()
	txm := postgres.NewTransactionManager(pool)
	org, project, env := slug.Slug("artifact-lifecycle"), defaultProjectSlug, slug.Slug("dev")
	seedPipelineDeploymentOrg(t, pool, org)
	seedPipelineDeploymentEnvironment(t, pool, org, project, env)
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, sql, args...)
		require.NoError(t, err)
	}
	exec(`UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=true`)
	config := []byte(`{"host":"ftp.example.test","port":21,"base_path":"/"}`)
	digest, err := connector.PublicConfigDigest(model.DataSourceTypeFTP, config)
	require.NoError(t, err)
	editor := slug.Slug("artifact-editor")
	exec(`INSERT INTO users(slug,email,role,verified_at) VALUES($1,$2,'user',NOW())`, editor, editor.String()+"@example.test")
	exec(`WITH role AS (INSERT INTO roles(organization_id,slug,name) SELECT id,'artifact-editor','Editor' FROM organizations WHERE slug=$1 RETURNING id,organization_id)
        INSERT INTO organization_members(organization_id,user_id,role_id) SELECT role.organization_id,u.id,role.id FROM role CROSS JOIN users u WHERE u.slug=$2`, org, editor)
	exec(`INSERT INTO permissions(resource,action) VALUES('*','*') ON CONFLICT DO NOTHING`)
	exec(`INSERT INTO role_permissions(role_id,permission_id)
        SELECT r.id,p.id FROM roles r JOIN organizations o ON o.id=r.organization_id CROSS JOIN permissions p
        WHERE o.slug=$1 AND r.slug='artifact-editor' AND p.resource='*' AND p.action='*'`, org)
	var orgID, envID, sourceID int64
	var credentialRevision time.Time
	require.NoError(t, pool.QueryRow(ctx, `WITH credential AS (
        INSERT INTO credentials(organization_id,slug,kind,credential_type,status,encrypted_payload)
        SELECT id,'ftp-credential','static_secret','ftp','active','fixture'::bytea FROM organizations WHERE slug=$1 RETURNING id,organization_id,updated_at
    ), source AS (
        INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active)
        SELECT organization_id,id,'physical-ftp','FTP','ftp',$2,true FROM credential RETURNING id,organization_id
    ) SELECT pe.organization_id,pe.id,source.id,credential.updated_at FROM project_environments pe
      JOIN source ON source.organization_id=pe.organization_id CROSS JOIN credential`, org, config).Scan(&orgID, &envID, &sourceID, &credentialRevision))
	t.Cleanup(func() {
		_, err := pool.Exec(context.WithoutCancel(ctx), `DELETE FROM execution_requests WHERE organization_id=$1`, orgID)
		require.NoError(t, err)
	})
	credentialReference := "ftp-credential/" + credentialRevision.UTC().Format(time.RFC3339Nano)
	for query, statement := range map[slug.Slug]string{
		"source":  `{"operation":"read","format":"csv","path":"orders.csv"}`,
		"deliver": `{"operation":"write","format":"csv","path":"orders.csv"}`,
		"verify":  `{"operation":"read","format":"csv","path":"orders.csv"}`,
		"record":  `{"operation":"write","format":"csv","path":"result.csv"}`,
	} {
		raw, err := json.Marshal(map[string]any{"statement": statement})
		require.NoError(t, err)
		_, _, err = queries.New().Create(ctx, pool, org, "physical-ftp", &queries.CreateParams{Slug: query, Name: query.String(), Data: raw})
		require.NoError(t, err)
	}
	rows := pipelineFixtureContract()
	rows.Representation = model.ContractRepresentationRows
	makePipeline := func(name, query, sink slug.Slug, producer bool) *pipelinespec.Pipeline {
		outputPath := "ordinary/result.csv"
		if producer {
			outputPath = "reserved/orders.csv"
		}
		return &pipelinespec.Pipeline{Metadata: pipelinespec.Metadata{Slug: name, Name: name.String()}, Steps: []pipelinespec.Step{
			{Kind: "query", Slug: "read", Query: &pipelinespec.QueryRef{DataSourceSlug: "files", OperationType: "ftp", OperationRef: query, ArtifactInput: !producer, OutputContract: rows}},
			{Kind: "sink", Slug: "write", Sink: &pipelinespec.SinkSpec{
				Input: &pipelinespec.StepInput{FromStep: "read"}, InputContract: rows,
				DataSourceSlug: "files", OperationType: "ftp", OperationRef: sink, ArtifactDelivery: producer, IdempotencyClass: pipelinespec.SinkIdempotencyClassUnsafe, Config: map[string]any{"path": outputPath},
			}},
		}}
	}
	producerSpec, consumerSpec := makePipeline("producer", "source", "deliver", true), makePipeline("consumer", "verify", "record", false)
	sources := &fakes.DataSourceService{FindBySlugFn: func(_ context.Context, _, name slug.Slug) (*datasourcessvc.DataSource, error) {
		return &datasourcessvc.DataSource{
			Slug: name, Type: model.DataSourceTypeFTP, Config: config, IsActive: true,
			Credential: &credentialssvc.CredentialMetadata{Kind: credentialssvc.CredentialKindStaticSecret, Status: credentialssvc.CredentialStatusActive},
		}, nil
	}}
	store, err := pipelinesvc.NewPipelineStore(pool, txm, pipelines.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	events := eventtest.NewProducer(nil)
	refs := datasourcerefssvc.New(txm, datasourcerefs.NewRepository(), sources, events)
	materializePipelines(t, ctx, store, org, project, producerSpec, consumerSpec)
	actor := model.UserEventActor(editor)
	for _, p := range []*pipelinespec.Pipeline{producerSpec, consumerSpec} {
		_, err = refs.SyncPipelineDataSourceRefs(ctx, org, project, p, actor)
		require.NoError(t, err)
		binding, err := refs.UpsertEnvironmentBinding(ctx, org, project, p.Metadata.Slug, env, "files",
			model.UpsertDataSourceBinding{DataSourceSlug: "physical-ftp"}, actor)
		require.NoError(t, err)
		exec(`INSERT INTO braidplane_admin.ftp_artifact_qualifications(project_environment_id,data_source_id,binding_revision,config_digest,credential_reference,directory)
            VALUES($1,$2,$3,$4,$5,'reserved') ON CONFLICT DO NOTHING`, envID, sourceID, binding.UpdatedAt.UTC().Format(time.RFC3339Nano), digest, credentialReference)
	}
	plans := compiledplans.NewRepository()
	compiler, err := contractplansvc.New(pipelines.New(), txm, plans, queries.New(), odcscontracts.NewRepository(), store, refs)
	require.NoError(t, err)
	broker := &handoffFixtureTransport{}
	broker.publish = func(ctx context.Context, req executionbroker.FTPArtifactRequest) error {
		broker.receipts = append(broker.receipts, req.DeliveryID)
		return txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
			_, err := db.Exec(ctx, `UPDATE pipeline_artifact_deliveries SET submitted_at=clock_timestamp(),
                submission_token=$2, permit_spent_at=clock_timestamp() WHERE id=$1`, req.DeliveryID, req.PublishRequestID)
			if err != nil {
				return err
			}
			_, err = db.Exec(ctx, `INSERT INTO execution_requests(id,organization_id,data_source_id,kind,state,request_ciphertext,result_ciphertext,deadline_at,expires_at,completed_at)
                VALUES($1,$2,$3,'ftp_artifact_publish','succeeded','fixture','fixture',clock_timestamp()+interval '1 minute',clock_timestamp()+interval '1 hour',clock_timestamp())`, req.PublishRequestID, orgID, sourceID)
			return err
		})
	}
	privateResolver := handoffFixtureOperations{req: queriessvc.ConnectorExecutionRequest{
		OrganizationSlug: org, DataSourceSlug: "physical-ftp", DataSourceType: model.DataSourceTypeFTP,
		ConfigJSON: config, PinnedConfigDigest: digest, CredentialReference: credentialReference,
	}}
	executor := &handoffFixtureSink{}
	jobs := &resolutionRunProducer{}
	runRepo := pipelineruns.New()
	svc, err := pipelinesvc.New(plans, deploymentresolutions.NewRepository(), store, pool, txm, runRepo, incrementalcheckpoints.New(),
		pipelineruntime.NewRunStore(txm, pool, clock.New(), testutil.FakeRunSucceededNotifier{}, runRepo), driftimpact.New(), executor,
		allowAuthorizationService{}, &fakes.AdmissionService{}, sources, &fakes.ProjectsService{}, &ownershipGitSourceResolver{}, clock.New(), jobs, noopPipelineGitProducer{},
		events, resolutionRuntimeResolver{refs}, testSinkEffectLedger(t, txm), newTestProofLinks(), testutil.FakeRunSucceededNotifier{},
		pipelinesvc.WithFTPArtifactExecution(privateResolver, broker))
	require.NoError(t, err)
	deploy := func(p *pipelinespec.Pipeline) string {
		t.Helper()
		spec, err := store.FindSpec(ctx, org, project, p.Metadata.Slug)
		require.NoError(t, err)
		hash := *spec.CurrentVersionSpecHash
		compiled, err := compiler.CompileVersion(ctx, org, project, p.Metadata.Slug, hash, env, nil, nil)
		require.NoError(t, err)
		revision := int64(0)
		_, err = svc.Deploy(ctx, org, project, env, p.Metadata.Slug, actor, pipelinesvc.DeployPipelineRequest{
			SpecHash: hash, ExpectedRevision: &revision, CompiledPlanDigest: &compiled.Digest,
		})
		require.NoError(t, err)
		return hash
	}
	deploy(producerSpec)
	consumerHash := deploy(consumerSpec)
	triggerRepo := pipelinetriggers.NewRepository()
	triggers := pipelinetriggersvc.New(true, txm, triggerRepo, svc, events, nil)
	_, err = triggers.CreatePipelineTrigger(ctx, org, project, env, model.NewPipelineTrigger{
		Name: "Handoff", Slug: "handoff", Type: model.PipelineTriggerTypeCompletion, Enabled: true, PipelineSlug: "consumer",
		VersionPolicy: model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModePinned, PinnedVersionHash: &consumerHash},
		CompletionConfig: &model.PipelineTriggerCompletionConfig{
			UpstreamPipelineSlug: "producer", Condition: model.PipelineCompletionConditionSuccess, ExecutionGrantEnabled: true,
			ArtifactHandoff: &model.PipelineArtifactHandoff{UpstreamSinkStepSlug: "write", DownstreamQueryStepSlug: "read"},
		},
		RetryPolicy: model.PipelineTriggerRetryPolicy{
			Enabled: true, MaxAttempts: 2, BackoffStrategy: model.PipelineTriggerBackoffStrategyNone,
			RetryableFailureKinds: []model.PipelineTriggerRetryFailureKind{model.PipelineTriggerRetryFailureKindDataSource},
		},
	}, actor)
	require.NoError(t, err)
	dispatcher, err := pipelinetriggersvc.NewCompletionDispatcher(true, txm, triggerRepo, triggers, svc, jobs)
	require.NoError(t, err)
	start := func(run slug.Slug) {
		t.Helper()
		_, err = svc.StartRun(ctx, org, project, env, "producer", &run, nil, actor, pipelinerun.RunSourceSummary{
			Type: model.PipelineRunSourceTypeAPI, Entrypoint: model.PipelineRunSourceEntrypointAPI, ActorType: model.EventActorTypeUser,
			Summary: "Fixture producer", EnvironmentSlug: env,
		}, nil)
		require.NoError(t, err)
	}
	start("producer-first")
	start("producer-second")
	require.Len(t, jobs.args, 2)
	require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, jobs.args[0]))
	require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, jobs.args[1]))
	require.Len(t, broker.receipts, 2)
	require.NotEqual(t, broker.receipts[0], broker.receipts[1])
	require.NoError(t, dispatcher.Dispatch(ctx))
	require.Len(t, jobs.args, 4)

	first, second := jobs.args[2], jobs.args[3]
	require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, first))
	require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, first), "duplicate delivery cannot read again")
	failed, err := svc.GetRun(ctx, org, project, env, first.RunSlug.String())
	require.NoError(t, err)
	require.Equal(t, pipelinerun.FailureReasonCodeArtifactReadTransient, failed.Timeline.Failure.ReasonCode)
	require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, second))
	require.NoError(t, dispatcher.Dispatch(ctx))
	require.Len(t, jobs.args, 5)
	retry := jobs.args[4]
	require.Equal(t, first.CompletionSnapshotID, retry.CompletionSnapshotID)
	require.Equal(t, first.PipelineVersionHash, retry.PipelineVersionHash)
	require.Equal(t, first.DeploymentResolutionDigest, retry.DeploymentResolutionDigest)
	require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, retry))
	finished, err := svc.GetRun(ctx, org, project, env, retry.RunSlug.String())
	require.NoError(t, err)
	require.Equal(t, "succeeded", finished.Metadata.Status)
	require.Len(t, broker.reads, 3)
	require.Equal(t, broker.receipts[0], broker.reads[0].DeliveryID)
	require.Equal(t, broker.receipts[1], broker.reads[1].DeliveryID)
	require.Equal(t, broker.reads[0].ArtifactEvidence, broker.reads[2].ArtifactEvidence)
	require.Equal(t, 2, broker.publishes)
	require.Equal(t, 2, executor.readCalls)
	require.Equal(t, []any{[]any{map[string]any{"id": "delivered-second"}}, []any{map[string]any{"id": "delivered-first"}}}, executor.writes)

	start("producer-before-disable")
	require.Len(t, jobs.args, 6)
	require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, jobs.args[5]))
	require.NoError(t, dispatcher.Dispatch(ctx))
	require.Len(t, jobs.args, 7)
	waiting := jobs.args[6]
	exec(`UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=false`)
	require.NoError(t, dispatcher.Dispatch(ctx), "repair must terminalize refused work instead of requeueing it")
	require.Len(t, jobs.args, 7)
	refused, err := svc.GetRun(ctx, org, project, env, waiting.RunSlug.String())
	require.NoError(t, err)
	require.Equal(t, "failed", refused.Metadata.Status)
	require.Contains(t, refused.Timeline.Failure.Error, "artifact_disabled")
	require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, waiting), "a stale delivery cannot restart refused work")
	require.Len(t, broker.reads, 3)
	require.NoError(t, dispatcher.Dispatch(ctx))
	var decision string
	require.NoError(t, pool.QueryRow(ctx, `SELECT a.decision_reason FROM pipeline_trigger_retry_attempts a
        WHERE a.project_environment_id=$1 AND a.root_run_slug=$2 AND a.retry_of_run_slug=$2`, envID, waiting.RunSlug).Scan(&decision))
	require.Equal(t, "artifact_disabled", decision)
}

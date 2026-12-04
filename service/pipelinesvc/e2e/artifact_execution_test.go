package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	ftpclient "github.com/jlaffaye/ftp"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/filedata"
	"github.com/Braidplane/braidplane-core/connector/ftp"
	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/depsports"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinevars "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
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
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/postgres/retention"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/contractplansvc"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinetriggersvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	workerjobs "github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type handoffFixtureProofLinks struct {
	proofreceipts.LifecycleRepository
	consumer *proofreceipts.LifecycleLink
}

func (r *handoffFixtureProofLinks) FindDeploymentLink(ctx context.Context, db postgres.DBTX, org, project, env, pipeline slug.Slug) (*proofreceipts.LifecycleLink, error) {
	if r.consumer != nil && pipeline == "consumer" {
		return r.consumer, nil
	}
	return r.LifecycleRepository.FindDeploymentLink(ctx, db, org, project, env, pipeline)
}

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
	receipts  []uuid.UUID
	reads     []executionbroker.FTPArtifactRequest
	afterRead func()
	provider  *ftp.Connector
}

func (b *handoffFixtureTransport) ReadFTPArtifact(ctx context.Context, req executionbroker.FTPArtifactRequest) (*result.FileResult, error) {
	b.reads = append(b.reads, req)
	if b.afterRead != nil {
		b.afterRead()
	}
	if b.provider != nil {
		rows, err := b.provider.FetchArtifactCSV(ctx, req.ArtifactEvidence, 1024, filedata.ParseCSVOptions{})
		if xerror.Is(err, ftp.ErrArtifactChanged) {
			return nil, executionbroker.FTPArtifactError("artifact_changed")
		}
		return rows, err
	}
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

func (e *handoffFixtureSink) ExecuteSnapshot(ctx context.Context, _, _ slug.Slug, content contractplan.OperationContent, args map[string]any, _ *pipelinerun.IncrementalCheckpointInput) (*result.ExecutionResult, *pipelinerun.IncrementalCheckpointObservation, error) {
	if strings.Contains(string(content.Data), "result.csv") {
		if err := queriessvc.ClaimFileSink(ctx); err != nil {
			return nil, nil, err
		}
		e.writes = append(e.writes, args["input"])
		return &result.ExecutionResult{}, nil, nil
	}
	e.readCalls++
	snapshot, _ := pipelinevars.ExecutionContextFrom(ctx)
	rows := []map[string]any{{"id": snapshot.RunSlug}}
	if strings.HasPrefix(snapshot.RunSlug, "walkthrough-") {
		rows = []map[string]any{{"id": "101"}, {"id": "102"}}
	}
	return result.NewFTPResult(&result.FileResult{Rows: rows, RowCount: len(rows), ColumnNames: []string{"id"}}, 0, nil), nil, nil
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
	exec := func(t *testing.T, sql string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, sql, args...)
		require.NoError(t, err)
	}
	exec(t, `UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=true`)
	config := []byte(`{"host":"ftp.example.test","port":21,"base_path":"/"}`)
	digest, err := connector.PublicConfigDigest(model.DataSourceTypeFTP, config)
	require.NoError(t, err)
	editor := slug.Slug("artifact-editor")
	exec(t, `INSERT INTO users(slug,email,role,verified_at) VALUES($1,$2,'user',NOW())`, editor, editor.String()+"@example.test")
	exec(t, `WITH role AS (INSERT INTO roles(organization_id,slug,name) SELECT id,'artifact-editor','Editor' FROM organizations WHERE slug=$1 RETURNING id,organization_id)
        INSERT INTO organization_members(organization_id,user_id,role_id) SELECT role.organization_id,u.id,role.id FROM role CROSS JOIN users u WHERE u.slug=$2`, org, editor)
	exec(t, `INSERT INTO permissions(resource,action) VALUES('*','*') ON CONFLICT DO NOTHING`)
	exec(t, `INSERT INTO role_permissions(role_id,permission_id)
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
		"source":           `{"operation":"read","format":"csv","path":"orders.csv"}`,
		"deliver":          `{"operation":"write","format":"CSV","path":"orders.csv","Delimiter":","}`,
		"verify":           `{"operation":"read","format":"csv","path":"receipt-placeholder.csv"}`,
		"record":           `{"operation":"write","format":"csv","path":"result.csv"}`,
		"verify-delimiter": `{"operation":"read","format":"csv","path":"receipt-placeholder.csv","Delimiter":";"}`,
		"verify-header":    `{"operation":"read","format":"csv","path":"receipt-placeholder.csv","Has_Header":false}`,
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
			outputPath = "nested/orders.csv"
		}
		querySQL := "SELECT id FROM fetched"
		if !producer {
			querySQL += " WHERE id <> '101'"
		}
		return &pipelinespec.Pipeline{Metadata: pipelinespec.Metadata{Slug: name, Name: name.String()}, Steps: []pipelinespec.Step{
			{Kind: "query", Slug: "read", Query: &pipelinespec.QueryRef{DataSourceSlug: "files", OperationType: "ftp", OperationRef: query, ArtifactInput: !producer, OutputContract: rows}},
			{Kind: "transform", Slug: "select-orders", Transform: &pipelinespec.TransformSpec{
				SQL: querySQL, OutputKind: model.TransformOutputKindRows, Inputs: map[string]pipelinespec.StepInput{"fetched": {FromStep: "read"}},
			}},
			{Kind: "sink", Slug: "write", Sink: &pipelinespec.SinkSpec{
				Input: &pipelinespec.StepInput{FromStep: "select-orders"}, InputContract: rows,
				DataSourceSlug: "files", OperationType: "ftp", OperationRef: sink, ArtifactDelivery: producer, IdempotencyClass: pipelinespec.SinkIdempotencyClassUnsafe, Config: map[string]any{"path": outputPath},
			}},
		}}
	}
	producerSpec, consumerSpec := makePipeline("producer", "source", "deliver", true), makePipeline("consumer", "verify", "record", false)
	ordinarySpec := &pipelinespec.Pipeline{Metadata: pipelinespec.Metadata{Slug: "ordinary", Name: "Ordinary"}, Steps: producerSpec.Steps[:1]}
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
	materializePipelines(t, ctx, store, org, project, producerSpec, consumerSpec, ordinarySpec)
	actor := model.UserEventActor(editor)
	for _, p := range []*pipelinespec.Pipeline{producerSpec, consumerSpec, ordinarySpec} {
		_, err = refs.SyncPipelineDataSourceRefs(ctx, org, project, p, actor)
		require.NoError(t, err)
		binding, err := refs.UpsertEnvironmentBinding(ctx, org, project, p.Metadata.Slug, env, "files",
			model.UpsertDataSourceBinding{DataSourceSlug: "physical-ftp"}, actor)
		require.NoError(t, err)
		exec(t, `INSERT INTO braidplane_admin.ftp_artifact_qualifications(project_environment_id,data_source_id,binding_revision,config_digest,credential_reference,directory)
            VALUES($1,$2,$3,$4,$5,'nested') ON CONFLICT DO NOTHING`, envID, sourceID, binding.UpdatedAt.UTC().Format(time.RFC3339Nano), digest, credentialReference)
	}
	plans := compiledplans.NewRepository()
	compiler, err := contractplansvc.New(pipelines.New(), txm, plans, queries.New(), odcscontracts.NewRepository(), store, refs)
	require.NoError(t, err)
	broker := &handoffFixtureTransport{}
	type publicationBarrier struct{ arrived, release chan struct{} }
	pair := map[string]publicationBarrier{
		"producer-first":  {make(chan struct{}), make(chan struct{})},
		"producer-second": {make(chan struct{}), make(chan struct{})},
	}
	broker.publish = func(ctx context.Context, req executionbroker.FTPArtifactRequest) error {
		snapshot, _ := pipelinevars.ExecutionContextFrom(ctx)
		if barrier, ok := pair[snapshot.RunSlug]; ok {
			close(barrier.arrived)
			select {
			case <-barrier.release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if broker.provider != nil {
			var input []any
			if err := json.Unmarshal(req.Content, &input); err != nil {
				return err
			}
			_, body, err := ftp.PrepareArtifactCSV(ftp.Config{}, req.Directory, "orders.csv", req.DeliveryID, 1024, input, filedata.ParseCSVOptions{})
			if err != nil {
				return err
			}
			if err := broker.provider.PublishArtifact(ctx, req.ArtifactEvidence, bytes.NewReader(body), func(context.Context) error { return nil }); err != nil {
				return err
			}
		}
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
	var readClockOffset time.Duration
	executionClock := testutil.FakeClock{NowFn: func() time.Time { return time.Now().Add(readClockOffset) }}
	proofLinks := &handoffFixtureProofLinks{LifecycleRepository: newTestProofLinks()}
	svc, err := pipelinesvc.New(plans, deploymentresolutions.NewRepository(), store, pool, txm, runRepo, incrementalcheckpoints.New(),
		pipelineruntime.NewRunStore(txm, pool, clock.New(), testutil.FakeRunSucceededNotifier{}, runRepo), driftimpact.New(), executor,
		allowAuthorizationService{}, &fakes.AdmissionService{}, sources, &fakes.ProjectsService{}, &ownershipGitSourceResolver{}, executionClock, jobs, noopPipelineGitProducer{},
		events, resolutionRuntimeResolver{refs}, testSinkEffectLedger(t, txm), proofLinks, testutil.FakeRunSucceededNotifier{},
		pipelinesvc.WithFTPArtifactExecution(privateResolver, broker))
	require.NoError(t, err)
	deploy := func(t *testing.T, p *pipelinespec.Pipeline, revision int64) string {
		t.Helper()
		spec, err := store.FindSpec(ctx, org, project, p.Metadata.Slug)
		require.NoError(t, err)
		hash := *spec.CurrentVersionSpecHash
		compiled, err := compiler.CompileVersion(ctx, org, project, p.Metadata.Slug, hash, env, nil, nil)
		require.NoError(t, err)
		_, err = svc.Deploy(ctx, org, project, env, p.Metadata.Slug, actor, pipelinesvc.DeployPipelineRequest{
			SpecHash: hash, ExpectedRevision: &revision, CompiledPlanDigest: &compiled.Digest,
		})
		require.NoError(t, err)
		return hash
	}
	deploy(t, producerSpec, 0)
	consumerHash := deploy(t, consumerSpec, 0)
	deploy(t, ordinarySpec, 0)
	t.Run("scheduled preflight refuses an artifact pipeline", func(t *testing.T) {
		target, err := svc.ResolveScheduledPreflight(ctx, org, project, env, "consumer",
			model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModeLatestDeployed}, nil, nil)
		require.ErrorContains(t, err, "artifact pipelines do not support scheduled preflight")
		require.Nil(t, target.Pipeline)
	})
	t.Run("delegated artifact producer is refused before enqueue", func(t *testing.T) {
		for _, principal := range []authorization.DelegatedPrincipal{
			{Organization: org, User: "fixture-member", PrincipalID: "member:1"},
			{Organization: org, APIKey: "fixture-key", PrincipalID: "api_key:2"},
		} {
			source := principal.Source()
			t.Run(string(source), func(t *testing.T) {
				delegated := authorization.WithDelegatedPrincipal(t.Context(), principal,
					[]string{authorization.DelegationScopeKey(source, "executePipeline")}, func(context.Context, postgres.DBTX) error { return nil })
				actor := authorization.DelegatedActor(delegated)
				sourceType := model.PipelineRunSourceTypeManual
				if source == authorization.SourceDelegatedMachine {
					sourceType = model.PipelineRunSourceTypeAPI
				}
				run := slug.Slug("delegated-artifact-attempt")
				before := len(jobs.args)
				_, err := svc.StartRun(delegated, org, project, env, "producer", &run, nil, actor, pipelinerun.RunSourceSummary{
					Type: sourceType, Entrypoint: model.PipelineRunSourceEntrypointAPI, Summary: "Synthetic delegated artifact attempt",
					ActorType: actor.Type, ActorSlug: actor.Slug,
				}, nil)
				require.ErrorIs(t, err, pipelinesvc.ErrDeploymentPreviewDenied)
				require.Len(t, jobs.args, before)
				var exists bool
				require.NoError(t, pool.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM pipeline_runs
					WHERE project_environment_id=$1 AND run_slug=$2)`, envID, run).Scan(&exists))
				require.False(t, exists)
			})
		}
	})
	t.Run("direct refusal leaves no proof-linked run", func(t *testing.T) {
		deployed, err := svc.GetDeployment(ctx, org, project, env, "consumer")
		require.NoError(t, err)
		proofLinks.consumer = &proofreceipts.LifecycleLink{
			SpecHash:   consumerHash,
			Identifier: "consumer:" + consumerHash + ":" + deployed.DeployedAt.UTC().Format(time.RFC3339Nano),
		}
		t.Cleanup(func() { proofLinks.consumer = nil })
		run := slug.Slug("unbound-proof-run")
		_, err = svc.Execute(ctx, org, project, env, "consumer", &run, nil, actor, pipelinerun.RunSourceSummary{
			Type: model.PipelineRunSourceTypeAPI, Entrypoint: model.PipelineRunSourceEntrypointAPI,
			ActorType: actor.Type, ActorSlug: actor.Slug, Summary: "Synthetic proof-linked refusal",
		}, nil)
		require.ErrorContains(t, err, "artifact_binding_refused")
		var exists bool
		require.NoError(t, pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug=$2)`, envID, run).Scan(&exists))
		require.False(t, exists)
	})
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
	startRun := func(t *testing.T, pipeline, run slug.Slug) workerjobs.PipelineRunExecutionArgs {
		t.Helper()
		_, err := svc.StartRun(ctx, org, project, env, pipeline, &run, nil, actor, pipelinerun.RunSourceSummary{
			Type: model.PipelineRunSourceTypeAPI, Entrypoint: model.PipelineRunSourceEntrypointAPI, ActorType: model.EventActorTypeUser,
			Summary: "Fixture producer", EnvironmentSlug: env,
		}, nil)
		require.NoError(t, err)
		return jobs.args[len(jobs.args)-1]
	}
	t.Run("a changed consumer binding blocks new producer work", func(t *testing.T) {
		var bindingID int64
		var changedAt time.Time
		require.NoError(t, pool.QueryRow(ctx, `UPDATE data_source_bindings b SET updated_at=b.updated_at+interval '1 second'
            FROM pipeline_specs p WHERE b.pipeline_spec_id=p.id AND b.project_environment_id=$1 AND p.slug='consumer'
            RETURNING b.id,b.updated_at`, envID).Scan(&bindingID, &changedAt))
		t.Cleanup(func() {
			_, err := pool.Exec(context.WithoutCancel(ctx), `UPDATE data_source_bindings SET updated_at=$2 WHERE id=$1`, bindingID, changedAt.Add(-time.Second))
			require.NoError(t, err)
		})
		run := slug.Slug("stale-consumer-binding")
		_, err := svc.StartRun(ctx, org, project, env, "producer", &run, nil, actor, pipelinerun.RunSourceSummary{
			Type: model.PipelineRunSourceTypeAPI, Entrypoint: model.PipelineRunSourceEntrypointAPI,
			ActorType: actor.Type, ActorSlug: actor.Slug, Summary: "Fixture producer with stale consumer binding",
		}, nil)
		require.ErrorContains(t, err, "artifact_binding_refused")
		require.Empty(t, jobs.args)
		require.Zero(t, broker.prepares)
		trigger, err := triggers.GetPipelineTrigger(ctx, org, project, env, "handoff")
		require.NoError(t, err)
		_, err = triggers.UpdatePipelineTrigger(ctx, org, project, env, "handoff", model.UpdatePipelineTrigger{
			Name: trigger.Name, Type: trigger.Type, Enabled: true, PipelineSlug: trigger.PipelineSlug,
			VersionPolicy: trigger.VersionPolicy, RetryPolicy: trigger.RetryPolicy, CompletionConfig: trigger.CompletionConfig,
		}, actor)
		require.ErrorContains(t, err, "artifact handoff endpoints or saved read authority do not match")
	})
	t.Run("a changed saved read blocks new producer work", func(t *testing.T) {
		const shiftRead = `UPDATE queries SET updated_at=updated_at+($2::int * INTERVAL '1 second')
            WHERE data_source_id=$1 AND slug='verify'`
		exec(t, shiftRead, sourceID, 1)
		t.Cleanup(func() { exec(t, shiftRead, sourceID, -1) })
		run := slug.Slug("stale-saved-read")
		_, err := svc.StartRun(ctx, org, project, env, "producer", &run, nil, actor, pipelinerun.RunSourceSummary{
			Type: model.PipelineRunSourceTypeAPI, Entrypoint: model.PipelineRunSourceEntrypointAPI,
			ActorType: actor.Type, ActorSlug: actor.Slug, Summary: "Producer with a stale saved read", EnvironmentSlug: env,
		}, nil)
		require.ErrorContains(t, err, "artifact_binding_refused")
		require.Empty(t, jobs.args)
		require.Zero(t, broker.prepares)
	})
	startRun(t, "producer", "producer-first")
	startRun(t, "producer", "producer-second")
	require.Len(t, jobs.args, 2)
	pairCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	var producers sync.WaitGroup
	defer func() {
		cancel()
		producers.Wait()
	}()
	type producerAttempt struct {
		done    chan error
		release chan struct{}
	}
	runUntilPublish := func(args workerjobs.PipelineRunExecutionArgs) producerAttempt {
		t.Helper()
		barrier := pair[args.RunSlug.String()]
		done := make(chan error, 1)
		producers.Go(func() { done <- dispatcher.ExecuteQueuedPipelineRun(pairCtx, args) })
		select {
		case <-barrier.arrived:
		case err := <-done:
			t.Fatalf("%s completed before publication: %v", args.RunSlug, err)
		case <-pairCtx.Done():
			t.Fatalf("%s did not reach publication: %v", args.RunSlug, pairCtx.Err())
		}
		return producerAttempt{done: done, release: barrier.release}
	}
	firstAttempt := runUntilPublish(jobs.args[0])
	preparing, err := svc.GetRunCompletion(ctx, org, project, env, "producer-first")
	require.NoError(t, err)
	require.NotNil(t, preparing.ArtifactDelivery)
	require.Equal(t, "not_dispatched", preparing.ArtifactDelivery.Status)
	require.Nil(t, preparing.ArtifactDelivery.ConfirmedAt)
	require.Nil(t, preparing.ArtifactDelivery.SHA256)
	require.Nil(t, preparing.ArtifactDelivery.SizeBytes)
	require.Nil(t, preparing.ArtifactDelivery.ExpiresAt)
	secondAttempt := runUntilPublish(jobs.args[1])
	close(firstAttempt.release)
	require.NoError(t, <-firstAttempt.done)
	close(secondAttempt.release)
	require.NoError(t, <-secondAttempt.done)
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
	require.NotEqual(t, broker.reads[0].SHA256, broker.reads[1].SHA256, "overlapping producers published different bytes")
	require.Equal(t, broker.reads[0].ArtifactEvidence, broker.reads[2].ArtifactEvidence)
	require.Equal(t, 2, broker.publishes)
	require.Equal(t, 2, executor.readCalls)
	require.Equal(t, []any{[]any{map[string]any{"id": "delivered-second"}}, []any{map[string]any{"id": "delivered-first"}}}, executor.writes)

	producerEvidence, err := svc.GetRunCompletion(ctx, org, project, env, "producer-first")
	require.NoError(t, err)
	require.NotNil(t, producerEvidence.ArtifactDelivery)
	require.Equal(t, broker.receipts[0], producerEvidence.ArtifactDelivery.ReceiptID)
	require.Equal(t, "physical-ftp", producerEvidence.ArtifactDelivery.SourceSlug.String())
	require.Equal(t, path.Base(broker.reads[0].FinalPath), producerEvidence.ArtifactDelivery.Basename)
	require.Equal(t, broker.reads[0].SHA256, *producerEvidence.ArtifactDelivery.SHA256)
	require.Equal(t, broker.reads[0].SizeBytes, *producerEvidence.ArtifactDelivery.SizeBytes)
	require.Len(t, producerEvidence.Children, 1)
	require.Equal(t, retry.RunSlug, *producerEvidence.Children[0].ChildFinalAttemptSlug)
	childEvidence, err := svc.GetRunCompletion(ctx, org, project, env, retry.RunSlug)
	require.NoError(t, err)
	require.Nil(t, childEvidence.ArtifactDelivery)
	require.NotNil(t, childEvidence.Parent)
	require.Equal(t, producerEvidence.ArtifactDelivery.ReceiptID, childEvidence.Parent.ArtifactDelivery.ReceiptID)

	t.Run("documented FTP walkthrough", func(t *testing.T) {
		if os.Getenv("FTP_CONNECTOR_PORT") == "" {
			t.Skip("requires the disposable FTP fixture")
		}
		provider, err := ftp.New(transportsecurity.WithPlaintext(ctx), ftp.Config{
			Host: "127.0.0.1", Port: depsports.FTPConnectorPort(), BasePath: "/", AllowPrivateHosts: true,
		}, ftp.Credentials{Username: "braidplane", Password: "braidplanepass"})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, provider.Close()) })
		writes, inputReads := executor.writes, executor.readCalls
		broker.provider = provider
		t.Cleanup(func() {
			broker.provider = nil
			executor.writes, executor.readCalls = writes, inputReads
		})

		for _, changed := range []bool{false, true} {
			run := slug.Slug("walkthrough-clean")
			if changed {
				run = "walkthrough-changed"
			}
			parent := startRun(t, "producer", run)
			require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, parent))
			require.NoError(t, dispatcher.Dispatch(ctx))
			child := jobs.args[len(jobs.args)-1]
			require.NotZero(t, child.CompletionSnapshotID)
			if changed {
				delivery, err := svc.GetRunCompletion(ctx, org, project, env, run)
				require.NoError(t, err)
				require.NotNil(t, delivery.ArtifactDelivery)
				client, err := ftpclient.Dial(fmt.Sprintf("127.0.0.1:%d", depsports.FTPConnectorPort()), ftpclient.DialWithContext(ctx))
				require.NoError(t, err)
				require.NoError(t, client.Login("braidplane", "braidplanepass"))
				require.NoError(t, client.Stor(path.Join("nested", delivery.ArtifactDelivery.Basename), strings.NewReader("id\n101\n103\n")))
				require.NoError(t, client.Quit())
			}
			beforeWrites := len(executor.writes)
			require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, child))
			observed, err := svc.GetRun(ctx, org, project, env, child.RunSlug.String())
			require.NoError(t, err)
			if changed {
				require.Equal(t, "failed", observed.Metadata.Status)
				require.Equal(t, pipelinerun.FailureReasonCodeArtifactChanged, observed.Timeline.Failure.ReasonCode)
				evidence, err := svc.GetRunCompletion(ctx, org, project, env, child.RunSlug)
				require.NoError(t, err)
				require.NotNil(t, evidence.Parent)
				require.Equal(t, "artifact_changed", evidence.Parent.ChildArtifactFailureReason)
				require.Len(t, executor.writes, beforeWrites)
			} else {
				require.Equal(t, "succeeded", observed.Metadata.Status)
				require.Len(t, executor.writes, beforeWrites+1)
				require.Equal(t, []any{map[string]any{"id": "102"}}, executor.writes[beforeWrites])
			}
		}
	})

	t.Run("expiry during verification prevents output", func(t *testing.T) {
		parent := startRun(t, "producer", "expires-during-read")
		require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, parent))
		require.NoError(t, dispatcher.Dispatch(ctx))
		child := jobs.args[len(jobs.args)-1]
		broker.afterRead = func() { readClockOffset = 24 * time.Hour }
		t.Cleanup(func() { broker.afterRead, readClockOffset = nil, 0 })
		require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, child))
		failed, err := svc.GetRun(ctx, org, project, env, child.RunSlug.String())
		require.NoError(t, err)
		require.Equal(t, "failed", failed.Metadata.Status)
		require.Equal(t, pipelinerun.FailureReasonCodeArtifactExpired, failed.Timeline.Failure.ReasonCode)
		require.Equal(t, "Run the producer again to deliver a fresh artifact.", failed.Timeline.Failure.ActionHint)
		require.Len(t, executor.writes, 2, "expired results must never reach the sink")
	})
	t.Run("a changed consumer binding refuses an accepted read", func(t *testing.T) {
		parent := startRun(t, "producer", "rebound-consumer")
		require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, parent))
		require.NoError(t, dispatcher.Dispatch(ctx))
		child := jobs.args[len(jobs.args)-1]
		require.NotZero(t, child.CompletionSnapshotID)
		const shiftBinding = `UPDATE data_source_bindings b SET updated_at=b.updated_at+($2::int * INTERVAL '1 second')
            FROM pipeline_specs p WHERE b.pipeline_spec_id=p.id AND b.project_environment_id=$1 AND p.slug='consumer'`
		exec(t, shiftBinding, envID, 1)
		t.Cleanup(func() { exec(t, shiftBinding, envID, -1) })
		reads := len(broker.reads)
		require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, child))
		require.Len(t, broker.reads, reads)
		failed, err := svc.GetRun(ctx, org, project, env, child.RunSlug.String())
		require.NoError(t, err)
		require.Equal(t, "failed", failed.Metadata.Status)
		require.Equal(t, pipelinerun.FailureReasonCodeArtifactBindingRefused, failed.Timeline.Failure.ReasonCode)
	})
	readsBeforeRefusals := len(broker.reads)

	parent := startRun(t, "producer", "producer-before-disable")
	require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, parent))
	require.NoError(t, dispatcher.Dispatch(ctx))
	waiting := jobs.args[len(jobs.args)-1]
	queued := len(jobs.args)
	exec(t, `UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=false`)
	require.NoError(t, dispatcher.Dispatch(ctx), "repair must terminalize refused work instead of requeueing it")
	require.Len(t, jobs.args, queued)
	refused, err := svc.GetRun(ctx, org, project, env, waiting.RunSlug.String())
	require.NoError(t, err)
	require.Equal(t, "failed", refused.Metadata.Status)
	require.Contains(t, refused.Timeline.Failure.Error, "artifact_disabled")
	require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, waiting), "a stale delivery cannot restart refused work")
	require.Len(t, broker.reads, readsBeforeRefusals)
	require.NoError(t, dispatcher.Dispatch(ctx))
	var decision string
	require.NoError(t, pool.QueryRow(ctx, `SELECT a.decision_reason FROM pipeline_trigger_retry_attempts a
        WHERE a.project_environment_id=$1 AND a.root_run_slug=$2 AND a.retry_of_run_slug=$2`, envID, waiting.RunSlug).Scan(&decision))
	require.Equal(t, "artifact_disabled", decision)

	t.Run("drain after a trigger edit", func(t *testing.T) {
		exec(t, `UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=true`)
		parent := startRun(t, "producer", "before-trigger-edit")
		require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, parent))
		require.NoError(t, dispatcher.Dispatch(ctx))
		child := jobs.args[len(jobs.args)-1]
		require.Equal(t, consumerHash, child.PipelineVersionHash)

		current, err := svc.GetDeployment(ctx, org, project, env, "consumer")
		require.NoError(t, err)
		replacement := *consumerSpec
		replacement.Metadata.Name = "Replacement consumer"
		materializePipelines(t, ctx, store, org, project, producerSpec, &replacement, ordinarySpec)
		replacementHash := deploy(t, &replacement, current.Revision)
		require.NotEqual(t, consumerHash, replacementHash)
		check, err := triggers.CheckCompletionSnapshot(ctx, org, project, env, child.CompletionSnapshotID)
		require.NoError(t, err)
		require.Equal(t, consumerHash, check.VersionHash, "a deployment change cannot repin a snapshot")

		trigger, err := triggers.GetPipelineTrigger(ctx, org, project, env, "handoff")
		require.NoError(t, err)
		_, err = triggers.UpdatePipelineTrigger(ctx, org, project, env, "handoff", model.UpdatePipelineTrigger{
			Name: trigger.Name, Type: trigger.Type, Enabled: true, PipelineSlug: trigger.PipelineSlug,
			VersionPolicy: model.PipelineTriggerVersionPolicy{
				Mode: model.PipelineTriggerVersionPolicyModePinned, PinnedVersionHash: &replacementHash,
			},
			RetryPolicy: trigger.RetryPolicy, CompletionConfig: trigger.CompletionConfig,
		}, actor)
		require.NoError(t, err)
		require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, child))
		run, err := svc.GetRun(ctx, org, project, env, child.RunSlug.String())
		require.NoError(t, err)
		require.Equal(t, "failed", run.Metadata.Status)
		require.Contains(t, run.Timeline.Failure.Error, "trigger_changed")
		require.Len(t, broker.reads, readsBeforeRefusals)
		require.NoError(t, dispatcher.Dispatch(ctx))

		acceptedParent := startRun(t, "producer", "drain-accepted")
		require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, acceptedParent))
		require.NoError(t, dispatcher.Dispatch(ctx))
		drainChild := jobs.args[len(jobs.args)-1]
		require.NotZero(t, drainChild.CompletionSnapshotID)
		require.Equal(t, replacementHash, drainChild.PipelineVersionHash, "a later closure uses the new authorized trigger revision")
		pendingParent := startRun(t, "producer", "drain-pending")
		require.NoError(t, dispatcher.ExecuteQueuedPipelineRun(ctx, pendingParent))
		ordinary := startRun(t, "ordinary", "drain-ordinary")
		testArtifactDrain(t, ctx, pool, txm, dispatcher, runRepo, orgID, envID, sourceID, drainChild, ordinary, broker.reads[2])
		require.Len(t, broker.reads, readsBeforeRefusals, "compatible control workers must terminalize before reading")
	})

	t.Run("terminal snapshots keep their producer receipts until pruned", func(t *testing.T) {
		var state string
		require.NoError(t, pool.QueryRow(ctx, `SELECT state FROM pipeline_completion_snapshots
            WHERE project_environment_id=$1 AND root_run_slug='producer-first'`, envID).Scan(&state))
		require.Equal(t, "completed", state)
		hasEvidence := func() bool {
			t.Helper()
			var present bool
			require.NoError(t, pool.QueryRow(ctx, `SELECT EXISTS (
                SELECT 1 FROM pipeline_artifact_deliveries d
                JOIN pipeline_runs pr ON pr.project_environment_id=d.project_environment_id AND pr.run_slug=d.producer_attempt_slug
                WHERE d.project_environment_id=$1 AND d.id=$2)`, envID, broker.receipts[0]).Scan(&present))
			return present
		}
		cutoff := time.Now().Add(time.Hour)
		repo := retention.New()
		_, err := repo.DeletePipelineRunsBefore(ctx, pool, org, cutoff)
		require.NoError(t, err)
		require.True(t, hasEvidence())
		require.NoError(t, repo.PruneCompletionDetailsBefore(ctx, pool, org, cutoff))
		_, err = repo.DeletePipelineRunsBefore(ctx, pool, org, cutoff)
		require.NoError(t, err)
		require.False(t, hasEvidence())
	})

	for _, option := range []slug.Slug{"delimiter", "header"} {
		t.Run("mismatched CSV "+option.String()+" blocks trigger activation and producer intake", func(t *testing.T) {
			exec(t, `UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=true`)
			current, err := svc.GetDeployment(ctx, org, project, env, "consumer")
			require.NoError(t, err)
			candidate := *consumerSpec
			candidate.Steps = append([]pipelinespec.Step(nil), consumerSpec.Steps...)
			read := *candidate.Steps[0].Query
			read.OperationRef = "verify-" + option
			candidate.Steps[0].Query = &read
			materializePipelines(t, ctx, store, org, project, producerSpec, &candidate, ordinarySpec)
			hash := deploy(t, &candidate, current.Revision)
			trigger, err := triggers.GetPipelineTrigger(ctx, org, project, env, "handoff")
			require.NoError(t, err)
			trigger.VersionPolicy.PinnedVersionHash = &hash
			// The downgrade fixture removed the artifact binding from this trigger.
			trigger.CompletionConfig.ArtifactHandoff = &model.PipelineArtifactHandoff{UpstreamSinkStepSlug: "write", DownstreamQueryStepSlug: "read"}
			_, err = triggers.UpdatePipelineTrigger(ctx, org, project, env, "handoff", model.UpdatePipelineTrigger{
				Name: trigger.Name, Type: trigger.Type, Enabled: true, PipelineSlug: trigger.PipelineSlug,
				VersionPolicy: trigger.VersionPolicy, RetryPolicy: trigger.RetryPolicy, CompletionConfig: trigger.CompletionConfig,
			}, actor)
			require.ErrorContains(t, err, "same CSV delimiter and header setting")

			// A stale or legacy trigger can bypass activation. Producer intake must still refuse it.
			exec(t, `UPDATE pipeline_triggers t SET pinned_pipeline_version_id=v.id,revision=t.revision+1,
                completion_config=t.completion_config || '{"artifact_handoff":{"upstream_sink_step_slug":"write","downstream_query_step_slug":"read"}}'
                FROM pipeline_versions v WHERE t.project_environment_id=$1 AND t.slug='handoff'
                    AND v.project_id=t.project_id AND v.pipeline_slug=t.pipeline_slug AND v.spec_hash=$2`, envID, hash)
			run := "mismatched-csv-" + option
			queued, prepares := len(jobs.args), broker.prepares
			_, err = svc.StartRun(ctx, org, project, env, "producer", &run, nil, actor, pipelinerun.RunSourceSummary{
				Type: model.PipelineRunSourceTypeAPI, Entrypoint: model.PipelineRunSourceEntrypointAPI,
				ActorType: actor.Type, ActorSlug: actor.Slug, Summary: "Mismatched artifact dialect", EnvironmentSlug: env,
			}, nil)
			require.ErrorContains(t, err, "artifact_binding_refused")
			require.Len(t, jobs.args, queued)
			require.Equal(t, prepares, broker.prepares)
		})
	}

	t.Run("producer and consumer must use distinct saved operations", func(t *testing.T) {
		exec(t, `UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=true`)
		exec(t, `UPDATE pipeline_triggers SET enabled=false, revision=revision+1 WHERE project_environment_id=$1 AND slug='handoff'`, envID)
		exec(t, `UPDATE queries SET updated_at=clock_timestamp(), data=jsonb_build_object('statement',$2::text)
            WHERE data_source_id=$1 AND slug='deliver'`, sourceID, `{"operation":"read","format":"csv","path":"receipt-placeholder.csv"}`)
		current, err := svc.GetDeployment(ctx, org, project, env, "consumer")
		require.NoError(t, err)
		candidate := *consumerSpec
		candidate.Steps = append([]pipelinespec.Step(nil), consumerSpec.Steps...)
		read := *candidate.Steps[0].Query
		read.OperationRef = "deliver"
		candidate.Steps[0].Query = &read
		materializePipelines(t, ctx, store, org, project, producerSpec, &candidate, ordinarySpec)
		hash := deploy(t, &candidate, current.Revision)
		_, err = triggers.CreatePipelineTrigger(ctx, org, project, env, model.NewPipelineTrigger{
			Name: "Same operation", Slug: "same-operation", Type: model.PipelineTriggerTypeCompletion, Enabled: true, PipelineSlug: "consumer",
			VersionPolicy: model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModePinned, PinnedVersionHash: &hash},
			RetryPolicy:   model.PipelineTriggerRetryPolicy{MaxAttempts: 1, BackoffStrategy: model.PipelineTriggerBackoffStrategyNone},
			CompletionConfig: &model.PipelineTriggerCompletionConfig{
				UpstreamPipelineSlug: "producer", Condition: model.PipelineCompletionConditionSuccess, ExecutionGrantEnabled: true,
				ArtifactHandoff: &model.PipelineArtifactHandoff{UpstreamSinkStepSlug: "write", DownstreamQueryStepSlug: "read"},
			},
		}, actor)
		require.ErrorContains(t, err, "artifact delivery and input require distinct saved operations")
	})
}

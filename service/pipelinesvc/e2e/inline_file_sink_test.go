package e2e

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ftpclient "github.com/jlaffaye/ftp"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/depsports"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	pipelinevalidate "github.com/Braidplane/braidplane-core/pkg/pipeline/validate"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/gitsshfixture"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/datasourcerefs"
	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	queriesrepo "github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func TestGitAndFTPCSVSinkAuthoringForms(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL, FTP, and Git SSH fixtures")
	}
	ctx := t.Context()
	pool := openE2EPool(t)
	org := datasourcee2e.UniqueSlug(t, "inline-file-sinks")
	project, environment := defaultProjectSlug, slug.Slug("test")
	seedOrganization(t, pool, org, "Inline file sinks")
	seedPipelineDeploymentEnvironment(t, pool, org, project, environment)
	stack := datasourcee2e.NewStack(t, pool)
	sources := stack.Service(t, nil)
	refs := datasourcerefssvc.New(stack.Txm, datasourcerefs.NewRepository(), sources, eventtest.NewProducer(nil))
	actor := model.SystemEventActor()
	git := gitsshfixture.StartWritable(t)
	ftpPort := depsports.FTPConnectorPort()
	ftpRead, err := ftpclient.Dial(net.JoinHostPort("127.0.0.1", strconv.Itoa(ftpPort)), ftpclient.DialWithContext(ctx))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ftpRead.Quit()) })
	require.NoError(t, ftpRead.Login("braidplane", "braidplanepass"))

	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	factory := func(ctx context.Context, kind model.DataSourceType, config, credentials []byte) (connector.Connector, error) {
		return connector.NewConnector(transportsecurity.WithPlaintext(ctx), kind, config, credentials)
	}
	broker, err := executionbroker.New(stack.Txm, cipher, executionbroker.NewPollerDispatcher(), time.Minute, factory, slog.New(slog.DiscardHandler), testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, broker.Close()) })
	require.NoError(t, broker.Start(ctx, 1))
	limits := queriessvc.ExecutionLimits{
		QueryTimeout: 30 * time.Second, ConnectorTimeout: 30 * time.Second,
		MaxResultRows: 100, MaxResponseBytes: 1 << 20, MaxFileBytes: 1 << 20, ConnectorConcurrencyPerDataSource: 1,
		HTTPTimeout: 30 * time.Second, HTTPMaxRedirects: 1, HTTPMaxRequestBytes: 1 << 20, HTTPMaxResponseBytes: 1 << 20, HTTPRetryAttempts: 1,
	}
	queries, err := queriessvc.NewWithExecutionLimits(stack.Txm, queriesrepo.New(), sources, broker, stack.Credentials, clock.New(), limits, eventtest.NewProducer(nil))
	require.NoError(t, err)
	store, err := pipelinesvc.NewPipelineStore(pool, stack.Txm, pipelinesrepo.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	runs := pipelineruntime.NewRunStore(stack.Txm, pool, clock.New(), testutil.FakeRunSucceededNotifier{}, pipelineruns.New())
	ledger := testSinkEffectLedger(t, stack.Txm)
	sinkRuntime := pipelineruntime.NewSinkRuntime(queries, ledger)
	runner, err := pipelineruntime.NewRunner(fileTransferQueryAdapter{queries}, clock.New(), runs, sources, sinkRuntime)
	require.NoError(t, err)
	event, err := pipelinerun.NewVerifiedJSONEventInput("source", json.RawMessage(`[{"id":1,"name":"A, sample"},{"id":2,"name":"B"}]`))
	require.NoError(t, err)

	for _, destination := range []struct {
		backend     string
		config      map[string]any
		credentials map[string]string
	}{
		{"git", map[string]any{"repo_url": git.URL, "default_branch": "main", "allow_private_hosts": true}, map[string]string{"auth_type": "ssh", "ssh_private_key": git.PrivateKey, "ssh_known_hosts": git.KnownHosts}},
		{"ftp", map[string]any{"host": "127.0.0.1", "port": ftpPort, "base_path": "nested", "allow_private_hosts": true}, map[string]string{"username": "braidplane", "password": "braidplanepass"}},
	} {
		t.Run(destination.backend, func(t *testing.T) {
			backend := destination.backend
			source := slug.Slug(backend + "-output")
			credentialType, err := credentialssvc.StaticCredentialTypeString(backend)
			require.NoError(t, err)
			secret, err := json.Marshal(destination.credentials)
			require.NoError(t, err)
			credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
				Owner: credentialssvc.CredentialOwner{OrgSlug: org, DataSourceSlug: source}, CredentialType: credentialType, PlaintextJSON: secret,
			})
			require.NoError(t, err)
			config, err := json.Marshal(destination.config)
			require.NoError(t, err)
			_, err = pool.Exec(ctx, `INSERT INTO data_sources(organization_id,credential_id,name,slug,type,config,is_active,read_only)
				SELECT organization_id,id,$3,$3,$4,$5,true,false FROM credentials WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1) AND slug=$2`,
				org, credential.Slug, source, backend, config)
			require.NoError(t, err)
			stored, err := json.Marshal(map[string]string{"statement": `{"type":"` + backend + `","operation":"write","path":"unused.json"}`})
			require.NoError(t, err)
			defaultPath := org.String() + "-saved-captured.csv"
			_, err = queries.Create(ctx, org, source, actor, &queriessvc.CreateParams{Name: "Saved auto", Data: stored})
			require.NoError(t, err)
			stored, err = json.Marshal(map[string]string{"statement": `{"type":"` + backend + `","operation":"write","path":"unused.json","format":"csv"}`})
			require.NoError(t, err)
			saved, err := queries.Create(ctx, org, source, actor, &queriessvc.CreateParams{
				Name: "Saved CSV", Data: stored,
				Parameters: []*queriessvc.QueryParameter{{Name: "target_name", DataType: queriessvc.ParameterDataTypeText, DefaultValue: &defaultPath}},
			})
			require.NoError(t, err)
			require.Len(t, saved.Parameters, 1)
			param := saved.Parameters[0]
			captured := contractplan.OperationContent{Data: saved.Data, Parameters: []contractplan.OperationParameter{
				{Slug: param.Slug, Name: param.Name, DataType: param.DataType.String(), Default: param.DefaultValue},
			}}

			type sinkCase struct {
				name       string
				outputKind model.TransformOutputKind
				want       string
			}
			cases := []sinkCase{
				{"inline-rows", model.TransformOutputKindRows, "id,name\n1,\"A, sample\"\n2,B\n"},
				{"inline-csv", model.TransformOutputKindCSV, "name,id\n\"A, sample\",1\nB,2\n"},
				{"saved-auto", model.TransformOutputKindCSV, "name,id\n\"A, sample\",1\nB,2\n"},
				{"saved-captured", model.TransformOutputKindRows, "id,name\n1,\"A, sample\"\n2,B\n"},
				{"saved-invalid-path", model.TransformOutputKindRows, ""},
				{"saved-incompatible-format", model.TransformOutputKindCSV, ""},
				{"saved-invalid-delimiter", model.TransformOutputKindRows, ""},
				{"invalid-resolved-path", model.TransformOutputKindRows, ""},
				{"inline-incompatible-format", model.TransformOutputKindCSV, ""},
				{"inline-invalid-sheet", model.TransformOutputKindRows, ""},
				{"inline-quoted-sheet", model.TransformOutputKindRows, ""},
				{"inline-overlong-sheet", model.TransformOutputKindRows, ""},
				{"inline-invalid-range", model.TransformOutputKindRows, ""},
			}
			if backend == "git" {
				cases = append(cases, sinkCase{"wrong-branch", model.TransformOutputKindRows, ""})
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					name := backend + "-" + tc.name
					path := org.String() + "-" + tc.name + ".csv"
					sink := &pipelinespec.SinkSpec{
						Input: &pipelinespec.StepInput{FromStep: "cleaned"}, DataSourceSlug: "file-output", OperationType: backend,
						IdempotencyClass: pipelinespec.SinkIdempotencyClassDeduplicatedByLedger,
						OperationInline:  map[string]any{"type": backend, "operation": "write", "path": path, "format": "csv"},
					}
					var badField string
					var operationSnapshot *contractplan.OperationContent
					switch tc.name {
					case "inline-csv":
						sink.OperationInline["content"] = "{{input}}"
						sink.OperationInline["path"] = "{{destination}}"
						sink.Config = map[string]any{"destination": path}
						if backend == "git" {
							sink.OperationInline["branch"] = "main"
						}
					case "saved-auto":
						path = org.String() + "-saved-auto.json"
						sink.OperationInline = nil
						sink.OperationRef = "saved-auto"
						sink.Config = map[string]any{"path": path, "format": "csv"}
					case "saved-captured":
						sink.OperationInline = nil
						sink.OperationRef = "saved-csv"
						sink.Config = map[string]any{"path": "{{target_name}}", "format": "json"}
						operationSnapshot = &captured
					case "saved-invalid-path":
						sink.OperationInline = nil
						sink.OperationRef = "saved-auto"
						sink.Config = map[string]any{"path": "../outside.csv", "format": "csv"}
						badField = "sink.config.path"
					case "saved-incompatible-format":
						sink.OperationInline = nil
						sink.OperationRef = "saved-auto"
						sink.Config = map[string]any{"path": path, "format": "json"}
						badField = "sink.config.format"
					case "saved-invalid-delimiter":
						sink.OperationInline = nil
						sink.OperationRef = "saved-auto"
						sink.Config = map[string]any{"path": path, "format": "csv", "delimiter": "||"}
						badField = "sink.config.delimiter"
					case "inline-incompatible-format":
						sink.OperationInline["path"] = org.String() + "-incompatible.json"
						delete(sink.OperationInline, "format")
						badField = "sink.operation_inline.format"
					case "inline-invalid-sheet":
						sink.OperationInline["format"] = "spreadsheet"
						sink.OperationInline["sheet"] = "bad/name"
						badField = "sink.operation_inline.sheet"
					case "inline-quoted-sheet":
						sink.OperationInline["format"] = "spreadsheet"
						sink.OperationInline["sheet"] = "'Orders"
						badField = "sink.operation_inline.sheet"
					case "inline-overlong-sheet":
						sink.OperationInline["format"] = "spreadsheet"
						sink.OperationInline["sheet"] = strings.Repeat("😀", 16)
						badField = "sink.operation_inline.sheet"
					case "inline-invalid-range":
						sink.OperationInline["format"] = "spreadsheet"
						sink.OperationInline["range"] = "A0"
						badField = "sink.operation_inline.range"
					case "invalid-resolved-path":
						sink.OperationInline["path"] = "{{destination}}"
						sink.Config = map[string]any{"destination": "../outside.csv"}
						badField = "sink.operation_inline.path"
					case "wrong-branch":
						sink.OperationInline["branch"] = "other"
						badField = "sink.operation_inline.branch"
					}
					fields := []payload.ContractField{{Name: "id", Type: model.ContractFieldTypeValueInteger, Required: true}, {Name: "name", Type: model.ContractFieldTypeValueString, Required: true}}
					output := &payload.Contract{Name: "cleaned", Representation: model.ContractRepresentationRows, Fields: slices.Clone(fields)}
					if tc.outputKind == model.TransformOutputKindCSV {
						output.Representation = model.ContractRepresentationCSV
						output.Fields[0].Type = model.ContractFieldTypeValueString
					}
					pipeline := &pipelinespec.Pipeline{Metadata: pipelinespec.Metadata{Slug: slug.Slug(name), Name: name}, Steps: []pipelinespec.Step{
						{Kind: "input", Slug: "source", Input: &pipelinespec.InputSpec{OutputContract: &payload.Contract{Name: "source", Representation: model.ContractRepresentationJSON, RootShape: model.ContractRootShapeArray, Fields: fields}}},
						{Kind: "transform", Slug: "cleaned", Transform: &pipelinespec.TransformSpec{Inputs: map[string]pipelinespec.StepInput{"source": {FromStep: "source"}}, SQL: "SELECT name, id FROM source ORDER BY id", OutputKind: tc.outputKind, OutputContract: output}},
						{Kind: "sink", Slug: "write", Sink: sink},
					}}
					require.NoError(t, pipelinevalidate.Validate(pipeline))
					materializePipelines(t, ctx, store, org, project, pipeline)
					current, err := store.FindSpec(ctx, org, project, pipeline.Metadata.Slug)
					require.NoError(t, err)
					require.NotNil(t, current.CurrentVersionID)
					_, err = refs.SyncPipelineDataSourceRefs(ctx, org, project, pipeline, actor)
					require.NoError(t, err)
					_, err = refs.UpsertEnvironmentBinding(ctx, org, project, pipeline.Metadata.Slug, environment, "file-output", model.UpsertDataSourceBinding{DataSourceSlug: source}, actor)
					require.NoError(t, err)
					resolved, err := refs.ResolvePipelineDataSourceRefs(ctx, org, project, environment, pipeline)
					if tc.name == "wrong-branch" {
						require.ErrorIs(t, err, datasourcerefssvc.ErrDataSourceRefIncompatible)
						diagnostic, ok := datasourcerefssvc.AsResolutionDiagnostic(err)
						require.True(t, ok)
						require.Equal(t, "steps[2].sink.operation_inline.branch", diagnostic.Field)
						// Simulate a run reaching the runtime with a stale destination binding.
						sink.DataSourceSlug = source
					} else {
						require.NoError(t, err)
						pipeline = resolved.Pipeline
					}
					var requestsBefore int
					requestCount := `SELECT count(*) FROM execution_requests WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`
					require.NoError(t, pool.QueryRow(ctx, requestCount, org).Scan(&requestsBefore))
					request := pipelineruntime.RunRequest{
						OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment,
						RunSlug: name, Pipeline: pipeline, PipelineVersionID: *current.CurrentVersionID, EventInput: event,
					}
					if operationSnapshot != nil {
						authored, err := json.Marshal(pipeline)
						require.NoError(t, err)
						content, err := json.Marshal(operationSnapshot)
						require.NoError(t, err)
						request.CompiledPlan, request.CompiledPlanDigest, err = contractplan.Compile(contractplan.Input{
							Source:   contractplan.Source{Commit: strings.Repeat("a", 40), Path: "pipelines/" + name + ".json"},
							Authored: authored,
							Operations: []contractplan.Operation{{
								Step: "write", Role: "sink", DataSource: source, Slug: saved.Slug,
								Revision: saved.UpdatedAt.UTC().Format(time.RFC3339Nano), Content: content,
							}},
						})
						require.NoError(t, err)
						request.Pipeline = nil
					}
					run, err := runner.Run(ctx, request)
					if badField != "" {
						require.ErrorIs(t, err, writegate.ErrPreparationFailed)
					} else {
						require.NoError(t, err)
					}
					require.NotNil(t, run)
					var effectCount int
					var idempotencyKey string
					require.NoError(t, pool.QueryRow(ctx, `SELECT count(*), COALESCE(max(e.idempotency_key), '')
						FROM pipeline_sink_effects e JOIN project_environments pe ON pe.id=e.project_environment_id
						WHERE e.run_slug=$1 AND pe.organization_id=(SELECT id FROM organizations WHERE slug=$2)`, name, org).Scan(&effectCount, &idempotencyKey))
					if badField != "" {
						require.Equal(t, "failed", run.Timeline.Status)
						require.NotNil(t, run.Timeline.Failure)
						require.Equal(t, pipelinerun.FailureReasonCodeSinkContractMismatch, run.Timeline.Failure.ReasonCode)
						require.Contains(t, run.Timeline.Failure.Error, badField)
						require.False(t, run.Timeline.Failure.OutcomeUncertain)
						require.Zero(t, effectCount)
						var requestsAfter int
						require.NoError(t, pool.QueryRow(ctx, requestCount, org).Scan(&requestsAfter))
						require.Equal(t, requestsBefore, requestsAfter)
						return
					}
					require.Equal(t, "succeeded", run.Timeline.Status, "%+v", run.Timeline.Failure)
					require.Equal(t, 1, effectCount)
					require.Equal(t, pipelinerun.SinkEffectStateSucceeded, run.Timeline.Snapshots[2].Input.SinkEffectState)
					require.Equal(t, "confirmed", run.Timeline.Snapshots[2].Input.SinkDeliveryOutcome)
					if tc.name == "inline-rows" || tc.name == "saved-captured" || tc.name == "saved-auto" {
						var requestsAfter int
						require.NoError(t, pool.QueryRow(ctx, requestCount, org).Scan(&requestsAfter))
						backend, err := model.SinkBackendString(backend)
						require.NoError(t, err)
						replay := &pipelineruntime.SinkRuntimeInput{
							OrgSlug: org, ProjectSlug: project, EnvironmentSlug: environment, RunSlug: name + "-replay", ReplayIdentity: name,
							SinkStepSlug: "write", SinkBackend: backend, SinkDataSourceSlug: source, SinkOperationInline: sink.OperationInline,
							SinkOperationRef: sink.OperationRef, SinkConfig: sink.Config, OperationSnapshot: operationSnapshot,
							SourceResult: run.StepResults["cleaned"], IdempotencyClass: sink.IdempotencyClass, IdempotencyKey: idempotencyKey,
						}
						replayRuntime := sinkRuntime
						if tc.name == "saved-auto" {
							replayRuntime = pipelineruntime.NewSinkRuntime(fullFileSinkQueue{}, ledger)
						}
						require.NoError(t, replayRuntime.Execute(ctx, replay))
						require.Equal(t, "skip_ledger_succeeded", replay.ReplayDecision)
						var requestsAfterReplay int
						require.NoError(t, pool.QueryRow(ctx, requestCount, org).Scan(&requestsAfterReplay))
						require.Equal(t, requestsAfter, requestsAfterReplay)
					}
					if backend == "git" {
						content, err := os.ReadFile(filepath.Join(git.Repository, path))
						require.NoError(t, err)
						require.Equal(t, tc.want, string(content))
					} else {
						target := "nested/" + path
						response, err := ftpRead.Retr(target)
						require.NoError(t, err)
						t.Cleanup(func() { require.NoError(t, ftpRead.Delete(target)) })
						content, err := io.ReadAll(response)
						closeErr := response.Close()
						require.NoError(t, err)
						require.NoError(t, closeErr)
						require.Equal(t, tc.want, string(content))
					}
				})
			}
		})
	}
}

type fullFileSinkQueue struct{}

func (fullFileSinkQueue) Execute(context.Context, slug.Slug, slug.Slug, slug.Slug, model.EventActor, map[string]any, ...queriessvc.ExecuteOption) (*result.ExecutionResult, error) {
	return nil, xerror.ExecutionConcurrencyLimitExceeded().Detail("fixture connector queue is full")
}

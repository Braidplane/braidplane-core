package pipelinesvc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

type pipelineStorageFixtureDB struct {
	fakeDBTX
	query func(string, []any) pgx.Row
}

func (d *pipelineStorageFixtureDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	return d.query(sql, args)
}

type pipelineStorageFixtureRow func([]any) error

func (r pipelineStorageFixtureRow) Scan(dst ...any) error { return r(dst) }

type artifactSnapshotChecker struct {
	current *model.PipelineCompletionSnapshot
	err     error
}

func (c artifactSnapshotChecker) CheckCompletionSnapshot(context.Context, slug.Slug, slug.Slug, slug.Slug, int) (*model.PipelineCompletionSnapshot, error) {
	return c.current, c.err
}

func TestFTPArtifactReader_RecheckBeforeRead(t *testing.T) {
	t.Parallel()
	spec := testPipelineSpec()
	step := &spec.Steps[0]
	step.Slug = "read"
	step.Query.OperationType = "ftp"
	step.Query.DataSourceSlug = "files"
	step.Query.OperationRef = "read-report"
	step.Query.ArtifactInput = true
	rows := &payload.Contract{Representation: model.ContractRepresentationRows, Fields: []payload.ContractField{{Name: "id", Type: model.ContractFieldTypeValueString, Required: true}}}
	step.Query.OutputContract = rows
	pin := contractplan.OperationContent{Data: mustJSON(t, map[string]string{"statement": `{"operation":"read","format":"csv","path":"input.csv"}`})}
	operation := contractplan.Operation{Step: step.Slug, Role: "query", Slug: step.Query.OperationRef, DataSource: step.Query.DataSourceSlug, DataSourceType: model.DataSourceTypeFTP, Revision: "2026-01-01T00:00:00Z", Content: mustJSON(t, pin)}
	spec.Steps = append(spec.Steps, pipelinespec.Step{Kind: "sink", Slug: "record", Sink: &pipelinespec.SinkSpec{
		InputContract: rows, Input: &pipelinespec.StepInput{FromStep: "read"}, DataSourceSlug: "db", OperationType: "sql", OperationRef: "record", IdempotencyClass: pipelinespec.SinkIdempotencyClassUnsafe,
	}})
	sink := contractplan.Operation{
		Step: "record", Role: "sink", Slug: "record", DataSource: "db", Revision: operation.Revision,
		Content: mustJSON(t, contractplan.OperationContent{Data: mustJSON(t, map[string]string{"statement": `{"sql":"INSERT INTO reports DEFAULT VALUES"}`})}),
	}
	raw, id, err := contractplan.Compile(contractplan.Input{
		Source:   contractplan.Source{Commit: strings.Repeat("a", 40), Path: "pipelines/report.json"},
		Authored: mustJSON(t, spec), Operations: []contractplan.Operation{operation, sink},
	})
	require.NoError(t, err)
	accepted := model.PipelineCompletionSnapshot{ID: 4, State: "accepted", ResolutionDigest: "original", ArtifactDeliveryID: uuid.New(), ArtifactHandoff: &model.PipelineArtifactHandoff{DownstreamQueryStepSlug: "read"}}
	for _, name := range []string{"revoked", "canceled", "state", "handoff", "step", "delivery", "resolution", "corrupt plan", "missing receipt", "storage error"} {
		t.Run(name, func(t *testing.T) {
			current := accepted
			op := operation
			plan := &deploymentplan.Plan{CompiledPlan: raw, CompiledDigest: id, Targets: []deploymentplan.Target{{Step: op.Step, Role: op.Role, DataSource: op.DataSource, BindingRevision: "r1"}}}
			var reads int
			db := &pipelineStorageFixtureDB{query: func(sql string, _ []any) pgx.Row {
				reads++
				require.Contains(t, sql, "FindArtifactDelivery")
				return pipelineStorageFixtureRow(func([]any) error {
					if name == "missing receipt" {
						return pgx.ErrNoRows
					}
					return context.Canceled
				})
			}}
			svc := service{artifact: &ftpArtifactRuntime{}, txm: fakePipelineStoreTxManager{tx: db}}
			checker := artifactSnapshotChecker{current: &current}
			want := error(executionbroker.ErrFTPArtifactBindingRefused)
			switch name {
			case "corrupt plan":
				plan.CompiledPlan = nil
			case "storage error":
				want = context.Canceled
			case "revoked":
				checker.err = context.Canceled
				current.DecisionReason = errArtifactBinding.Message()
			case "canceled":
				checker.err = context.Canceled
				want = context.Canceled
			case "state":
				current.State = "pending"
			case "handoff":
				current.ArtifactHandoff = nil
			case "step":
				op.Step = "different"
			case "delivery":
				current.ArtifactDeliveryID = uuid.New()
			case "resolution":
				current.ResolutionDigest = "replaced"
			}
			reader := svc.artifactReader(artifactCompletionExecution{snapshot: &accepted, checker: checker}, "org", "project", "dev", plan)
			got, err := reader(t.Context(), op)
			if name == "missing receipt" || name == "storage error" {
				require.Equal(t, 1, reads)
			} else {
				require.Zero(t, reads)
			}
			require.Nil(t, got)
			require.True(t, xerror.Is(err, want), "%v", err)
		})
	}
}

type qualifiedReadQueries struct {
	ftpArtifactOperations
	err error
}

func (q qualifiedReadQueries) ResolveFTPArtifactRead(context.Context, slug.Slug, slug.Slug, contractplan.OperationContent) (queriessvc.ConnectorExecutionRequest, error) {
	return queriessvc.ConnectorExecutionRequest{ConfigJSON: []byte(`{"base_path":"root"}`), CredentialReference: "fixture", PinnedConfigDigest: "config"}, q.err
}

type qualifiedReadBroker struct {
	ftpArtifactExecution
	read func(executionbroker.FTPArtifactRequest) (*result.FileResult, error)
}

func (b qualifiedReadBroker) ReadFTPArtifact(_ context.Context, req executionbroker.FTPArtifactRequest) (*result.FileResult, error) {
	return b.read(req)
}

func TestFTPArtifactReader_QualifiedRead(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		want          error
		qualify, read bool
	}{
		{"resolution", context.Canceled, false, false},
		{"unqualified", errArtifactBinding, true, false},
		{"database", errFakeRepositoryMethodNotUsed, true, false},
		{"directory", errArtifactBinding, true, false},
		{"expired", executionbroker.ErrFTPArtifactExpired, true, false},
		{"expires during read", executionbroker.ErrFTPArtifactExpired, true, true},
		{"broker", context.Canceled, true, true},
		{"success", nil, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Unix(100, 0)
			snapshot := &model.PipelineCompletionSnapshot{ID: 12, ArtifactDeliveryID: uuid.New(), ArtifactExpiresAt: now.Add(time.Minute)}
			binding := artifactReadBinding{target: deploymentplan.Target{DataSource: "ftp", BindingRevision: "r1"}, receipt: dbgen.PipelineArtifactDelivery{ProjectEnvironmentID: 5, FinalPath: "/root/exports/report.csv", SizeBytes: 123}}
			if tc.name == "directory" {
				binding.receipt.FinalPath = "/root/other/report.csv"
			}
			if tc.name == "expired" {
				snapshot.ArtifactExpiresAt = now
			}
			var qualified, read bool
			db := &pipelineStorageFixtureDB{query: func(sql string, args []any) pgx.Row {
				require.Contains(t, sql, "QualifiedFTPArtifactStorage")
				require.Equal(t, []any{"org", "project", "dev", "ftp", "r1"}, args)
				qualified = true
				return pipelineStorageFixtureRow(func(dst []any) error {
					if tc.name == "unqualified" {
						return pgx.ErrNoRows
					}
					if tc.name == "database" {
						return errFakeRepositoryMethodNotUsed
					}
					*(dst[0].(*pgtype.Int8)) = pgtype.Int8{Int64: 5, Valid: true}
					for i, v := range []string{"r1", "config", "fixture", "exports"} {
						*(dst[i+1].(*pgtype.Text)) = pgtype.Text{String: v, Valid: true}
					}
					return nil
				})
			}}
			queries := qualifiedReadQueries{}
			if tc.name == "resolution" {
				queries.err = context.Canceled
			}
			svc := service{txm: fakePipelineStoreTxManager{tx: db}, executionClock: fixedClock{at: now}}
			broker := qualifiedReadBroker{read: func(req executionbroker.FTPArtifactRequest) (*result.FileResult, error) {
				read = true
				require.Equal(t, snapshot.ArtifactDeliveryID, req.DeliveryID)
				require.Equal(t, binding.receipt.FinalPath, req.FinalPath)
				require.Equal(t, slug.Slug("attempt"), req.ConsumerAttempt)
				require.Equal(t, snapshot.ID, req.CompletionSnapshotID)
				if tc.name == "expires during read" {
					svc.executionClock = fixedClock{at: snapshot.ArtifactExpiresAt}
				}
				if tc.name == "broker" {
					return nil, context.Canceled
				}
				return &result.FileResult{}, nil
			}}
			svc.artifact = &ftpArtifactRuntime{queries: queries, broker: broker}
			got, err := svc.readFTPArtifact(t.Context(), "org", "project", "dev", binding, snapshot, "attempt")
			require.Equal(t, tc.qualify, qualified)
			require.Equal(t, tc.read, read)
			if tc.want != nil {
				require.Nil(t, got)
				require.True(t, xerror.Is(err, tc.want), "%v", err)
			} else {
				require.NoError(t, err)
				require.NotNil(t, got)
			}
		})
	}
}

func TestFTPArtifactReader_ActivationGate(t *testing.T) {
	t.Parallel()
	svc := service{}
	plan := &deploymentplan.Plan{}
	digest, err := svc.reviewArtifactQualificationDigest(t.Context(), &fakeDBTX{}, plan)
	require.Empty(t, digest)
	require.ErrorIs(t, err, ErrDeploymentArtifactUnavailable)
	svc.artifact = &ftpArtifactRuntime{}
	for _, active := range []bool{false, true} {
		db := &pipelineStorageFixtureDB{query: func(sql string, _ []any) pgx.Row {
			require.Contains(t, sql, "PipelineArtifactHandoffsActive")
			return pipelineStorageFixtureRow(func(dst []any) error { *(dst[0].(*bool)) = active; return nil })
		}}
		digest, err = svc.reviewArtifactQualificationDigest(t.Context(), db, plan)
		require.Empty(t, digest)
		require.Error(t, err)
		require.Equal(t, !active, xerror.Is(err, ErrDeploymentArtifactUnavailable))
	}
	_, err = svc.reviewArtifactQualificationDigest(t.Context(), &fakeDBTX{}, plan)
	require.ErrorIs(t, err, errFakeRepositoryMethodNotUsed)
}

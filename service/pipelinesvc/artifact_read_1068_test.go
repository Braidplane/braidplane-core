package pipelinesvc

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

type pipelineDB1068 struct {
	fakeDBTX
	query func(string, []any) pgx.Row
}

func (d *pipelineDB1068) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	return d.query(sql, args)
}

type pipelineRow1068 func([]any) error

func (r pipelineRow1068) Scan(dst ...any) error { return r(dst) }

type checker1068 struct {
	current *model.PipelineCompletionSnapshot
	err     error
}

func (c checker1068) CheckCompletionSnapshot(context.Context, slug.Slug, slug.Slug, slug.Slug, int) (*model.PipelineCompletionSnapshot, error) {
	return c.current, c.err
}

func TestArtifact1068RecheckBeforeRead(t *testing.T) {
	t.Parallel()
	svc := service{artifact: &ftpArtifactRuntime{}}
	accepted := model.PipelineCompletionSnapshot{ID: 4, State: "accepted", ResolutionDigest: "original", ArtifactDeliveryID: uuid.New(), ArtifactHandoff: &model.PipelineArtifactHandoff{DownstreamQueryStepSlug: "read"}}
	for _, name := range []string{"revoked", "canceled", "state", "handoff", "step", "delivery", "resolution", "corrupt plan"} {
		t.Run(name, func(t *testing.T) {
			current := accepted
			op := contractplan.Operation{Step: "read"}
			checker := checker1068{current: &current}
			want := error(executionbroker.ErrFTPArtifactBindingRefused)
			switch name {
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
			reader := svc.artifactReader(artifactCompletionExecution{snapshot: &accepted, checker: checker}, "org", "project", "dev", &deploymentplan.Plan{})
			got, err := reader(t.Context(), op)
			require.Nil(t, got)
			require.True(t, xerror.Is(err, want), "%v", err)
		})
	}
}

type artifactQueries1068 struct {
	ftpArtifactOperations
	err error
}

func (q artifactQueries1068) ResolveFTPArtifactRead(context.Context, slug.Slug, slug.Slug, contractplan.OperationContent) (queriessvc.ConnectorExecutionRequest, error) {
	return queriessvc.ConnectorExecutionRequest{ConfigJSON: []byte(`{"base_path":"root"}`), CredentialReference: "fixture", PinnedConfigDigest: "config"}, q.err
}

type artifactBroker1068 struct {
	ftpArtifactExecution
	read func(executionbroker.FTPArtifactRequest) (*result.FileResult, error)
}

func (b artifactBroker1068) ReadFTPArtifact(_ context.Context, req executionbroker.FTPArtifactRequest) (*result.FileResult, error) {
	return b.read(req)
}

func TestArtifact1068QualifiedRead(t *testing.T) {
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
			db := &pipelineDB1068{query: func(sql string, args []any) pgx.Row {
				require.Contains(t, sql, "QualifiedFTPArtifactStorage")
				require.Equal(t, []any{"org", "project", "dev", "ftp", "r1"}, args)
				qualified = true
				return pipelineRow1068(func(dst []any) error {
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
			queries := artifactQueries1068{}
			if tc.name == "resolution" {
				queries.err = context.Canceled
			}
			svc := service{txm: fakePipelineStoreTxManager{tx: db}, executionClock: fixedClock{at: now}}
			broker := artifactBroker1068{read: func(req executionbroker.FTPArtifactRequest) (*result.FileResult, error) {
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

func TestArtifact1068ActivationGate(t *testing.T) {
	t.Parallel()
	svc := service{}
	plan := &deploymentplan.Plan{}
	digest, err := svc.reviewArtifactQualificationDigest(t.Context(), &fakeDBTX{}, plan)
	require.Empty(t, digest)
	require.ErrorIs(t, err, ErrDeploymentArtifactUnavailable)
	svc.artifact = &ftpArtifactRuntime{}
	for _, active := range []bool{false, true} {
		db := &pipelineDB1068{query: func(sql string, _ []any) pgx.Row {
			require.Contains(t, sql, "PipelineArtifactHandoffsActive")
			return pipelineRow1068(func(dst []any) error { *(dst[0].(*bool)) = active; return nil })
		}}
		digest, err = svc.reviewArtifactQualificationDigest(t.Context(), db, plan)
		require.Empty(t, digest)
		require.Error(t, err)
		require.Equal(t, !active, xerror.Is(err, ErrDeploymentArtifactUnavailable))
	}
	_, err = svc.reviewArtifactQualificationDigest(t.Context(), &fakeDBTX{}, plan)
	require.ErrorIs(t, err, errFakeRepositoryMethodNotUsed)
}

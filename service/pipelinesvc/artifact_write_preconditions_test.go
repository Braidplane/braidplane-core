package pipelinesvc

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/ftp"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres/pipelinesinkeffects"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

type ordersWriteResolver struct{ credential string }

func (r ordersWriteResolver) ResolveFTPArtifactWrite(context.Context, slug.Slug, slug.Slug, contractplan.OperationContent) (queriessvc.ConnectorExecutionRequest, error) {
	return queriessvc.ConnectorExecutionRequest{CredentialReference: r.credential, PinnedConfigDigest: "config"}, nil
}

type ordersPublicationProbe struct {
	prepared, published bool
	failure             error
}

func (b *ordersPublicationProbe) PrepareFTPArtifact(_ context.Context, req executionbroker.FTPArtifactRequest) (ftp.ArtifactEvidence, error) {
	b.prepared = true
	return req.ArtifactEvidence, b.failure
}

func (b *ordersPublicationProbe) PublishFTPArtifact(context.Context, executionbroker.FTPArtifactRequest) error {
	b.published = true
	return context.Canceled
}

func TestArtifactWriteRefusesPublicationBeforeDurableIntent(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"missing dependencies", "missing pin", "path", "credentials", "encoding", "prepare", "credential revision", "operation revision", "removed query"} {
		t.Run(name, func(t *testing.T) {
			const revision = "2026-01-01T00:00:00Z"
			pin := ordersArtifactOperation(t, "write")
			input := &pipelineruntime.SinkRuntimeInput{
				OrgSlug:            "org",
				ProjectSlug:        "project",
				EnvironmentSlug:    "dev",
				SinkDataSourceSlug: "files",
				SinkOperationRef:   "export",
				OperationRevision:  revision,
				BindingRevision:    "binding",
				OperationSnapshot:  &pin,
				SinkConfig:         map[string]any{"path": "exports/orders.csv"},
			}
			storage := QualifiedFTPStorage{
				Organization:        "org",
				Project:             "project",
				Environment:         "dev",
				EnvironmentID:       4,
				Source:              "files",
				BindingRevision:     "binding",
				Directory:           "exports",
				ConfigDigest:        "config",
				CredentialReference: "credential/" + revision,
			}
			queries := ordersWriteResolver{credential: storage.CredentialReference}
			broker := &ordersPublicationProbe{}
			rows := []map[string]any{{"order": "one"}}
			switch name {
			case "missing pin":
				input.OperationSnapshot = nil
			case "path":
				input.SinkConfig["path"] = "exports/other.csv"
			case "credentials":
				queries.credential = "changed/" + revision
			case "encoding":
				rows[0]["order"] = make(chan int)
			case "prepare":
				broker.failure = context.Canceled
			case "credential revision":
				storage.CredentialReference = "credential"
				queries.credential = storage.CredentialReference
			case "operation revision":
				input.OperationRevision = "invalid"
			}
			lookedUp := false
			db := &pipelineStorageFixtureDB{query: func(sql string, _ []any) pgx.Row {
				require.Contains(t, sql, "FindQueryBySlug")
				lookedUp = true
				return pipelineStorageFixtureRow(func([]any) error { return pgx.ErrNoRows })
			}}
			produce := NewFTPArtifactProducer(fakePipelineStoreTxManager{tx: db}, pipelinesinkeffects.New(), queries, broker, func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, string) (QualifiedFTPStorage, error) {
				return storage, nil
			})
			if name == "missing dependencies" {
				produce = NewFTPArtifactProducer(nil, nil, nil, nil, nil)
			}
			err := produce(t.Context(), input, rows, pipelinerun.SinkEffectAttempt{})
			switch name {
			case "prepare":
				require.ErrorIs(t, err, context.Canceled)
			case "encoding":
				require.Error(t, err)
			default:
				require.ErrorIs(t, err, deploymentplan.ErrInvalid)
			}
			require.Equal(t, name == "removed query", lookedUp)
			require.Equal(t, name == "prepare" || name == "credential revision" || name == "operation revision" || name == "removed query", broker.prepared)
			require.False(t, broker.published)
			require.Empty(t, input.EffectState)
			require.Empty(t, input.DeliveryOutcome)
		})
	}
}

func TestProducerQualificationRejectsDirectoryAndConfigurationDrift(t *testing.T) {
	t.Parallel()
	db := &pipelineStorageFixtureDB{query: func(sql string, _ []any) pgx.Row {
		require.Contains(t, sql, "QualifiedFTPArtifactStorage")
		return pipelineStorageFixtureRow(func(dst []any) error {
			*dst[0].(*pgtype.Int8) = pgtype.Int8{Valid: true, Int64: 4}
			for i, value := range []string{"binding", "config", "credential", "exports"} {
				*dst[i+1].(*pgtype.Text) = pgtype.Text{Valid: true, String: value}
			}
			return nil
		})
	}}
	svc := service{txm: fakePipelineStoreTxManager{tx: db}}
	plan := &deploymentplan.Plan{Organization: "org", Project: "project", Environment: "dev"}
	op := contractplan.Operation{DataSourceType: model.DataSourceTypeFTP, Content: mustJSON(t, ordersArtifactOperation(t, "write"))}
	for _, tc := range []struct{ path, digest string }{{"elsewhere/orders.csv", "config"}, {"exports/orders.csv", "stale"}, {"exports/other.csv", "config"}} {
		step := pipelinespec.Step{Sink: &pipelinespec.SinkSpec{Config: map[string]any{"path": tc.path}}}
		storage, err := svc.artifactTargetQualification(t.Context(), plan, step, op, deploymentplan.Target{BindingRevision: "binding", ConfigDigest: tc.digest, DataSource: "files"}, true)
		require.ErrorIs(t, err, errArtifactBinding)
		require.Zero(t, storage)
	}
}

func TestArtifactWriteConfirmationRecoversOnlyOriginalPublication(t *testing.T) {
	t.Parallel()
	req := executionbroker.FTPArtifactRequest{ArtifactEvidence: ftp.ArtifactEvidence{DeliveryID: uuid.New()}, PublishRequestID: uuid.New(), ProjectEnvironmentID: 4}
	for _, sameRequest := range []bool{false, true} {
		reads := 0
		db := &pipelineStorageFixtureDB{query: func(sql string, args []any) pgx.Row {
			require.Equal(t, [16]byte(req.DeliveryID.UUID), args[0].(pgtype.UUID).Bytes)
			return pipelineStorageFixtureRow(func(dst []any) error {
				reads++
				if reads == 1 {
					require.Contains(t, sql, "ConfirmFTPArtifactDelivery")
					return context.DeadlineExceeded
				}
				require.Contains(t, sql, "FindArtifactDelivery")
				id := req.PublishRequestID
				if !sameRequest {
					id = uuid.New()
				}
				*dst[20].(*pgtype.UUID) = pgtype.UUID{Valid: true, Bytes: id.UUID}
				*dst[24].(*pgtype.Timestamptz) = pgtype.Timestamptz{Valid: true}
				return nil
			})
		}}
		ledger := sinkEffectLedgerService{txm: fakePipelineStoreTxManager{tx: db}}
		err := ledger.confirmFTPArtifact(t.Context(), "org", req)
		require.Equal(t, 2, reads)
		if sameRequest {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, deploymentplan.ErrInvalid)
			require.ErrorIs(t, err, context.DeadlineExceeded)
		}
	}
}

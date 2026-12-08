package reconciliationreports

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

var ErrUnavailable = xerror.New(xerror.KindNotFound, "RECONCILIATION_REPORT_UNAVAILABLE", "Reconciliation report is unavailable")

type Scope struct {
	Organization, Project slug.Slug
	GrantID               int64
	ReportID              uuid.UUID
}

type Report struct {
	EncryptedAccess []byte
	EncryptedChunks [][]byte
	SizeBytes       int32
	SHA256          [sha256.Size]byte
}

type Chunk struct {
	EncryptedAccess []byte
	Ciphertext      []byte
	SizeBytes       int32
	SHA256          [sha256.Size]byte
	ExpiresAt       time.Time
}

type Repository struct{}

func (Repository) Create(ctx context.Context, db postgres.DBTX, scope Scope, report Report) (time.Time, error) {
	expires, err := dbgen.New(db).CreatePipelineReconciliationReport(ctx, dbgen.CreatePipelineReconciliationReportParams{
		OrgSlug: scope.Organization, ProjectSlug: scope.Project, GrantID: scope.GrantID,
		ReportID:        pgtype.UUID{Bytes: scope.ReportID.UUID, Valid: scope.ReportID != uuid.Nil},
		EncryptedAccess: report.EncryptedAccess, EncryptedChunks: report.EncryptedChunks,
		SizeBytes: report.SizeBytes, Sha256: report.SHA256[:],
	})
	return expires.Time, mapError(err)
}

func (Repository) ReadChunk(ctx context.Context, db postgres.DBTX, scope Scope, sequence int32) (Chunk, error) {
	row, err := dbgen.New(db).ReadPipelineReconciliationReportChunk(ctx, dbgen.ReadPipelineReconciliationReportChunkParams{
		OrgSlug: scope.Organization, ProjectSlug: scope.Project, GrantID: scope.GrantID,
		ReportID: pgtype.UUID{Bytes: scope.ReportID.UUID, Valid: scope.ReportID != uuid.Nil}, Sequence: sequence,
	})
	if err != nil {
		return Chunk{}, mapError(err)
	}
	return Chunk{
		EncryptedAccess: row.EncryptedAccess, Ciphertext: row.Ciphertext, SizeBytes: row.SizeBytes,
		SHA256: [sha256.Size]byte(row.Sha256), ExpiresAt: row.ExpiresAt.Time,
	}, nil
}

func mapError(err error) error {
	if err == nil {
		return nil
	}
	if xerror.Is(err, pgx.ErrNoRows) {
		return ErrUnavailable
	}
	return xerror.Unexpected().With(err)
}

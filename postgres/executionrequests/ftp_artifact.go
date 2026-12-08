package executionrequests

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

func (Repository) MarkFTPArtifactSubmitted(ctx context.Context, tx postgres.DBTX, deliveryID uuid.UUID, request Request, projectEnvironmentID int64, submissionToken uuid.UUID) (bool, error) {
	ok, err := dbgen.New(tx).MarkFTPArtifactSubmitted(ctx, dbgen.MarkFTPArtifactSubmittedParams{
		DeliveryID:           pgtype.UUID{Bytes: deliveryID.UUID, Valid: true},
		RequestID:            pgtype.UUID{Bytes: request.ID.UUID, Valid: true},
		OrgSlug:              request.OrganizationSlug,
		SourceSlug:           request.DataSourceSlug,
		ProjectEnvironmentID: projectEnvironmentID,
		SubmissionToken:      pgtype.UUID{Bytes: submissionToken.UUID, Valid: true},
	})
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return ok, nil
}

type FTPArtifactPermit struct {
	DeliveryID uuid.UUID
	DispatchAuthority
	ConfigDigest string
	Statement    []byte
	FinalPath    string
	StagingPath  string
	SizeBytes    int64
	SHA256       string
}

func (Repository) SpendFTPArtifactPermit(ctx context.Context, tx postgres.DBTX, permit FTPArtifactPermit) (bool, error) {
	if permit.CredentialSlug == nil || permit.CredentialUpdatedAt == nil || permit.ReadOnly {
		return false, nil
	}
	ok, err := dbgen.New(tx).SpendFTPArtifactPermit(ctx, dbgen.SpendFTPArtifactPermitParams{
		DeliveryID:         pgtype.UUID{Bytes: permit.DeliveryID.UUID, Valid: true},
		RequestID:          pgtype.UUID{Bytes: permit.RequestID.UUID, Valid: true},
		Claim:              pgtype.UUID{Bytes: permit.ClaimToken.UUID, Valid: true},
		OrgSlug:            permit.Organization,
		SourceSlug:         permit.DataSource,
		ExpectedConfig:     permit.Config,
		ConfigDigest:       permit.ConfigDigest,
		CredentialSlug:     *permit.CredentialSlug,
		CredentialRevision: pgtype.Timestamptz{Time: *permit.CredentialUpdatedAt, Valid: true},
		Statement:          permit.Statement,
		Target:             permit.FinalPath,
		Staging:            permit.StagingPath,
		SizeBytes:          permit.SizeBytes,
		Sha256:             permit.SHA256,
	})
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return ok, nil
}

func (Repository) FTPArtifactSubmissionToken(ctx context.Context, db postgres.DBTX, deliveryID uuid.UUID, request Request, projectEnvironmentID int64) (uuid.UUID, error) {
	token, err := dbgen.New(db).FTPArtifactSubmissionToken(ctx, dbgen.FTPArtifactSubmissionTokenParams{
		DeliveryID:           pgtype.UUID{Bytes: deliveryID.UUID, Valid: true},
		RequestID:            pgtype.UUID{Bytes: request.ID.UUID, Valid: true},
		OrgSlug:              request.OrganizationSlug,
		SourceSlug:           request.DataSourceSlug,
		ProjectEnvironmentID: projectEnvironmentID,
	})
	return uuid.UUID{UUID: token.Bytes}, err
}

func (Repository) CheckFTPArtifactRead(ctx context.Context, db postgres.DBTX, permit FTPArtifactPermit, environmentID, queryID int64, queryRevision time.Time, completionSnapshotID int) (bool, error) {
	return dbgen.New(db).CheckFTPArtifactRead(ctx, dbgen.CheckFTPArtifactReadParams{
		RequestID:            pgtype.UUID{Bytes: permit.RequestID.UUID, Valid: true},
		Claim:                pgtype.UUID{Bytes: permit.ClaimToken.UUID, Valid: true},
		ReceiptID:            pgtype.UUID{Bytes: permit.DeliveryID.UUID, Valid: true},
		ProjectEnvironmentID: environmentID,
		QueryID:              queryID,
		QueryUpdatedAt:       pgtype.Timestamptz{Time: queryRevision, Valid: true},
		CompletionSnapshotID: int64(completionSnapshotID),
		Statement:            permit.Statement,
		ConfigDigest:         permit.ConfigDigest,
		Target:               permit.FinalPath,
		SizeBytes:            permit.SizeBytes,
		Sha256:               permit.SHA256,
	})
}

// ArtifactCompletionAuthority contains current facts for a claimed completion read.
type ArtifactCompletionAuthority struct {
	Completion         model.CompletionAuthoritySnapshot `json:"completion"`
	Query              model.AuthorizationFacts          `json:"query"`
	QualifiedDirectory string                            `json:"qualified_directory"`
	StandingScope      string                            `json:"standing_scope"`
	StandingOperation  string                            `json:"standing_operation"`
}

type ArtifactProducerAuthority struct {
	Native    bool                     `json:"native"`
	Directory string                   `json:"directory"`
	Pipeline  model.AuthorizationFacts `json:"pipeline"`
	Source    model.AuthorizationFacts `json:"source"`
	Query     model.AuthorizationFacts `json:"query"`
}

func (Repository) FTPArtifactProducerAuthority(ctx context.Context, db postgres.DBTX, id, claim uuid.UUID, jobID int64, userScope, machineScope string) (ArtifactProducerAuthority, error) {
	var facts ArtifactProducerAuthority
	raw, err := dbgen.New(db).FTPArtifactProducerAuthority(ctx, dbgen.FTPArtifactProducerAuthorityParams{
		RequestID: pgtype.UUID{Bytes: id.UUID, Valid: true}, Claim: pgtype.UUID{Bytes: claim.UUID, Valid: true},
		JobID: jobID, UserScope: userScope, MachineScope: machineScope,
	})
	if err != nil {
		return facts, xerror.Unexpected().With(err)
	}
	if err := json.Unmarshal(raw, &facts); err != nil {
		return facts, xerror.Unexpected().With(err)
	}
	return facts, nil
}

func (Repository) FTPArtifactCompletionAuthority(ctx context.Context, db postgres.DBTX, permit FTPArtifactPermit, snapshotID int, attempt slug.Slug, queryID int64) (ArtifactCompletionAuthority, error) {
	raw, err := dbgen.New(db).FTPArtifactCompletionAuthority(ctx, dbgen.FTPArtifactCompletionAuthorityParams{
		RequestID:  pgtype.UUID{Bytes: permit.RequestID.UUID, Valid: true},
		Claim:      pgtype.UUID{Bytes: permit.ClaimToken.UUID, Valid: true},
		ReceiptID:  pgtype.UUID{Bytes: permit.DeliveryID.UUID, Valid: true},
		SnapshotID: int64(snapshotID), AttemptSlug: attempt.String(), QueryID: queryID,
	})
	var facts ArtifactCompletionAuthority
	if err != nil {
		return facts, xerror.Unexpected().With(err)
	}
	if err := json.Unmarshal(raw, &facts); err != nil {
		return facts, xerror.Unexpected().With(err)
	}
	return facts, nil
}

// Package postgrescapture persists exclusive ownership of PostgreSQL slots.
// Callers authorize the source before enrollment and every read. A claim
// must commit before opening the stream and outlive all provider feedback.
// Recheck authorization at dispatch. Eligibility locks end at commit.
package postgrescapture

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

// Owner identifies the bound source in a single pipeline version. Digest
// covers the database, timeline, publication and enrolled table layout.
type Owner struct {
	OrganizationID       int32
	ProjectEnvironmentID int64
	PipelineVersionID    int
	DataSourceID         int64
	DataSourceRefID      int64
	BindingID            int
	SourceStepSlug       string
	SystemID             uint64
	SlotName             string
	Digest               [32]byte
}

// ErrOwnership deliberately hides whether a different tenant owns the slot.
var ErrOwnership = xerror.New(xerror.KindForbidden, "POSTGRES_CAPTURE_OWNERSHIP", "PostgreSQL capture ownership could not be verified")

func (o Owner) valid() bool {
	return o.BindingID > 0 && o.SystemID != 0 && o.SlotName != "" && o.SourceStepSlug != "" && o.Digest != [32]byte{}
}

// Enroll reserves a new generation during explicit setup. Never call it
// as a fallback for a failed claim.
func Enroll(ctx context.Context, db postgres.DBTX, o Owner) ([16]byte, error) {
	if !o.valid() {
		return [16]byte{}, ErrOwnership
	}
	return identifier(dbgen.New(db).EnrollPostgresCapture(ctx, dbgen.EnrollPostgresCaptureParams{
		SystemID: strconv.FormatUint(o.SystemID, 10), SlotName: o.SlotName,
		SourceStepSlug: o.SourceStepSlug, SourceDigest: o.Digest[:],
		OrganizationID: o.OrganizationID, ProjectEnvironmentID: o.ProjectEnvironmentID,
		BindingID: o.BindingID, DataSourceID: o.DataSourceID, DataSourceRefID: o.DataSourceRefID, PipelineVersionID: o.PipelineVersionID,
	}))
}

// Claim issues a fresh token only for an idle generation. There is no
// automatic takeover on timeout or worker loss.
func Claim(ctx context.Context, db postgres.DBTX, o Owner, generation [16]byte) ([16]byte, error) {
	return claim(ctx, db, o, generation, nil)
}

// Recovery is a private observation, never a request parameter. It does not
// expose the current token or authorize reads, releases or writes.
type Recovery struct {
	owner      Owner
	generation [16]byte
	digest     [32]byte
	end        uint64
}

func (r Recovery) End() uint64 { return r.end }

// InspectRecovery requires a committed snapshot and an outstanding claim.
func InspectRecovery(ctx context.Context, db postgres.DBTX, o Owner, generation [16]byte) (Recovery, error) {
	if !o.valid() {
		return Recovery{}, ErrOwnership
	}
	row, err := dbgen.New(db).InspectPostgresCaptureRecovery(ctx, dbgen.InspectPostgresCaptureRecoveryParams{
		SystemID: strconv.FormatUint(o.SystemID, 10), SlotName: o.SlotName,
		SourceStepSlug: o.SourceStepSlug, SourceDigest: o.Digest[:],
		OrganizationID: o.OrganizationID, ProjectEnvironmentID: pgtype.Int8{Int64: o.ProjectEnvironmentID, Valid: true},
		BindingID: int64(o.BindingID), DataSourceID: pgtype.Int8{Int64: o.DataSourceID, Valid: true}, DataSourceRefID: o.DataSourceRefID, PipelineVersionID: int64(o.PipelineVersionID),
		Generation: pgtype.UUID{Bytes: generation, Valid: true},
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return Recovery{}, ErrOwnership
	}
	if err != nil {
		return Recovery{}, xerror.Unexpected().With(err)
	}
	if len(row.TokenDigest) != 32 || len(row.EndLsn) != 8 || binary.BigEndian.Uint64(row.EndLsn) == 0 {
		return Recovery{}, ErrOwnership
	}
	return Recovery{owner: o, generation: generation, digest: [32]byte(row.TokenDigest), end: binary.BigEndian.Uint64(row.EndLsn)}, nil
}

// ReplaceClaim must run in a transaction. The caller must read and
// authenticate the checkpoint against r.End() before committing.
func ReplaceClaim(ctx context.Context, db postgres.DBTX, o Owner, r Recovery) (ClaimKey, error) {
	if _, err := postgres.AsPgxTx(db); err != nil || o != r.owner || r.end == 0 {
		return ClaimKey{}, ErrOwnership
	}
	token, err := claim(ctx, db, o, r.generation, r.digest[:])
	if err != nil {
		return ClaimKey{}, err
	}
	return ClaimKey{OrganizationID: o.OrganizationID, Generation: r.generation, Token: token}, nil
}

// TransferClaim consumes the worker's exact token. Unlike operator recovery,
// this also works before the first snapshot has a committed position.
// Verify the run scope and predecessor in the same transaction.
func TransferClaim(ctx context.Context, db postgres.DBTX, owner Owner, key ClaimKey) (ClaimKey, error) {
	if _, err := postgres.AsPgxTx(db); err != nil || key.OrganizationID != owner.OrganizationID || key.Token == [16]byte{} {
		return ClaimKey{}, ErrOwnership
	}
	digest := sha256.Sum256(key.Token[:])
	token, err := claim(ctx, db, owner, key.Generation, digest[:])
	if err != nil {
		return ClaimKey{}, err
	}
	key.Token = token
	return key, nil
}

func claim(ctx context.Context, db postgres.DBTX, o Owner, generation [16]byte, previous []byte) ([16]byte, error) {
	if !o.valid() {
		return [16]byte{}, ErrOwnership
	}
	return identifier(dbgen.New(db).ClaimPostgresCapture(ctx, dbgen.ClaimPostgresCaptureParams{
		SystemID: strconv.FormatUint(o.SystemID, 10), SlotName: o.SlotName,
		SourceStepSlug: o.SourceStepSlug, SourceDigest: o.Digest[:],
		OrganizationID: o.OrganizationID, ProjectEnvironmentID: pgtype.Int8{Int64: o.ProjectEnvironmentID, Valid: true},
		BindingID: int64(o.BindingID), DataSourceID: pgtype.Int8{Int64: o.DataSourceID, Valid: true}, DataSourceRefID: o.DataSourceRefID, PipelineVersionID: int64(o.PipelineVersionID),
		Generation: pgtype.UUID{Bytes: generation, Valid: true}, PreviousDigest: previous,
	}))
}

func identifier(id pgtype.UUID, err error) ([16]byte, error) {
	if xerror.Is(err, pgx.ErrNoRows) {
		return [16]byte{}, ErrOwnership
	}
	if err != nil {
		return [16]byte{}, xerror.Unexpected().With(err)
	}
	return id.Bytes, nil
}

// Release ends a single read after disconnect. It never frees the slot for
// another owner, even if the source binding has since been deleted.
func Release(ctx context.Context, db postgres.DBTX, org int32, generation, token [16]byte) error {
	n, err := dbgen.New(db).ReleasePostgresCapture(ctx, dbgen.ReleasePostgresCaptureParams{
		OrganizationID: org,
		Generation:     pgtype.UUID{Bytes: generation, Valid: true},
		ClaimToken:     pgtype.UUID{Bytes: token, Valid: true},
	})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if n != 1 {
		return ErrOwnership
	}
	return nil
}

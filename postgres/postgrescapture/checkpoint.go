package postgrescapture

import (
	"context"
	"encoding/binary"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

// ClaimKey identifies one committed claim. Never accept one from a source
// query or from a replay request.
type ClaimKey struct {
	OrganizationID int32
	Generation     [16]byte
	Token          [16]byte
}

// Checkpoint pairs the encrypted captured batch with its complete end.
// The caller authenticates the owner, generation and position on decryption.
type Checkpoint struct {
	End        uint64
	Ciphertext []byte
}

// Read returns an empty checkpoint only for a valid claim before bootstrap.
func Read(ctx context.Context, db postgres.DBTX, key ClaimKey) (Checkpoint, error) {
	row, err := dbgen.New(db).ReadPostgresCaptureCheckpoint(ctx, dbgen.ReadPostgresCaptureCheckpointParams{
		OrganizationID: key.OrganizationID,
		Generation:     pgtype.UUID{Bytes: key.Generation, Valid: true},
		ClaimToken:     pgtype.UUID{Bytes: key.Token, Valid: true},
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return Checkpoint{}, ErrOwnership
	}
	if err != nil {
		return Checkpoint{}, xerror.Unexpected().With(err)
	}
	if row.EndLsn == nil && row.Ciphertext == nil {
		return Checkpoint{}, nil
	}
	if len(row.EndLsn) != 8 || binary.BigEndian.Uint64(row.EndLsn) == 0 || len(row.Ciphertext) == 0 {
		return Checkpoint{}, xerror.Unexpected().Detail("invalid PostgreSQL capture checkpoint")
	}
	return Checkpoint{End: binary.BigEndian.Uint64(row.EndLsn), Ciphertext: row.Ciphertext}, nil
}

// Save advances only from the caller's observed predecessor. Zero is reserved
// for the initial snapshot. A successful statement inside a transaction is
// provisional. Feedback must use a later read of committed progress.
func Save(ctx context.Context, db postgres.DBTX, key ClaimKey, expected uint64, next Checkpoint) error {
	if next.End <= expected || len(next.Ciphertext) < 29 || len(next.Ciphertext) > 16<<20 {
		return xerror.ValidationFailed().Detail("invalid PostgreSQL capture batch or position")
	}
	n, err := dbgen.New(db).SavePostgresCaptureCheckpoint(ctx, dbgen.SavePostgresCaptureCheckpointParams{
		OrganizationID: key.OrganizationID,
		Generation:     pgtype.UUID{Bytes: key.Generation, Valid: true},
		ClaimToken:     pgtype.UUID{Bytes: key.Token, Valid: true},
		ExpectedLsn:    binary.BigEndian.AppendUint64(nil, expected),
		EndLsn:         binary.BigEndian.AppendUint64(nil, next.End),
		Ciphertext:     next.Ciphertext,
	})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if n != 1 {
		return ErrOwnership
	}
	return nil
}

// LockRecovery pins the saved batch after ReplaceClaim has locked the
// owner. A concurrent save must be visible or abort this transaction.
func LockRecovery(ctx context.Context, db postgres.DBTX, key ClaimKey) (Checkpoint, error) {
	if _, err := postgres.AsPgxTx(db); err != nil {
		return Checkpoint{}, ErrOwnership
	}
	row, err := dbgen.New(db).LockPostgresCaptureRecovery(ctx, dbgen.LockPostgresCaptureRecoveryParams{
		OrganizationID: key.OrganizationID,
		Generation:     pgtype.UUID{Bytes: key.Generation, Valid: true},
		ClaimToken:     pgtype.UUID{Bytes: key.Token, Valid: true},
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return Checkpoint{}, ErrOwnership
	}
	if err != nil {
		return Checkpoint{}, xerror.Unexpected().With(err)
	}
	if len(row.EndLsn) != 8 || len(row.Ciphertext) == 0 {
		return Checkpoint{}, ErrOwnership
	}
	return Checkpoint{End: binary.BigEndian.Uint64(row.EndLsn), Ciphertext: row.Ciphertext}, nil
}

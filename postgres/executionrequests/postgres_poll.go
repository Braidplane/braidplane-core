package executionrequests

import (
	"context"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

// PostgresPoll identifies one previously enrolled source. Neither the
// worker nor the request supplies a position to acknowledge.
type PostgresPoll struct {
	Generation   [16]byte
	SourceDigest [32]byte
}

func (p PostgresPoll) valid() bool {
	return p.Generation != [16]byte{} && p.SourceDigest != [32]byte{}
}

// BindPostgresPoll runs in the request creation transaction. A false result
// requires rolling back the request. The runner must verify run scope first.
func (Repository) BindPostgresPoll(ctx context.Context, db postgres.DBTX, id uuid.UUID, orgID int32, p PostgresPoll) (bool, error) {
	if !p.valid() {
		return false, nil
	}
	n, err := dbgen.New(db).BindPostgresCapturePoll(ctx, dbgen.BindPostgresCapturePollParams{
		RequestID: pgtype.UUID{Bytes: id.UUID, Valid: true}, OrganizationID: orgID,
		Generation: pgtype.UUID{Bytes: p.Generation, Valid: true}, SourceDigest: p.SourceDigest[:],
	})
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return n == 1, nil
}

// CheckPostgresPoll checks a running executor claim. A nil reader permits
// inspection of an idle source only. Before replication and feedback, pass
// the reader token and independently authenticate the committed checkpoint.
func (Repository) CheckPostgresPoll(ctx context.Context, db postgres.DBTX, a DispatchAuthority, p PostgresPoll, reader *[16]byte) (bool, error) {
	if !p.valid() || a.Type != "postgres" || !a.ReadOnly || len(a.Config) == 0 || a.CredentialSlug == nil || a.CredentialUpdatedAt == nil {
		return false, nil
	}
	var token pgtype.UUID
	if reader != nil {
		if *reader == [16]byte{} {
			return false, nil
		}
		token = pgtype.UUID{Bytes: *reader, Valid: true}
	}
	ok, err := dbgen.New(db).CheckPostgresCapturePoll(ctx, dbgen.CheckPostgresCapturePollParams{
		RequestID:          pgtype.UUID{Bytes: a.RequestID.UUID, Valid: true},
		ExpectedClaimToken: pgtype.UUID{Bytes: a.ClaimToken.UUID, Valid: true},
		Generation:         pgtype.UUID{Bytes: p.Generation, Valid: true}, ReaderToken: token,
		OrganizationSlug: a.Organization, DataSourceSlug: a.DataSource, ExpectedConfig: a.Config,
		CredentialSlug: *a.CredentialSlug, CredentialUpdatedAt: pgtype.Timestamptz{Time: *a.CredentialUpdatedAt, Valid: true},
		SourceDigest: p.SourceDigest[:],
	})
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return ok, nil
}

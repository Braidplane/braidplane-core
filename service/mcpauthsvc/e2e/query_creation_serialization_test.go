package e2e

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

type queryCreationWithSourceUpdate struct {
	queries.Repository
	pool      *pgxpool.Pool
	attempts  int
	conflicts int
}

func (repo *queryCreationWithSourceUpdate) Create(ctx context.Context, tx postgres.DBTX,
	org, source slug.Slug, params *queries.CreateParams,
) (*queries.Query, []*queries.QueryParameter, error) {
	repo.attempts++
	if repo.attempts == 1 {
		// Commit a new version of the FK target after the authorization snapshot starts.
		if _, err := repo.pool.Exec(ctx, "UPDATE data_sources SET slug=slug WHERE id=32"); err != nil {
			return nil, nil, err
		}
	}
	query, queryParams, err := repo.Repository.Create(ctx, tx, org, source, params)
	var conflict *pgconn.PgError
	if xerror.As(err, &conflict) && conflict.Code == "40001" {
		repo.conflicts++
	}
	return query, queryParams, err
}

func TestCreateQuerySerializationConflict(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	db := e2edb.OpenIsolatedPostgresPool(t, "query creation serialization")
	_, err := db.Exec(t.Context(), `
INSERT INTO organizations (id,slug,name) VALUES (10,'fixture','Fixture');
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status,encrypted_payload)
VALUES (31,10,'fixture-key','static_secret','postgres','active','synthetic'::bytea);
INSERT INTO data_sources (id,organization_id,slug,name,type,credential_id,config,is_active)
VALUES (32,10,'fixture-source','Fixture source','postgres',31,'{}',true);
`)
	require.NoError(t, err)
	stack := datasourcee2e.NewStack(t, db)
	repo := &queryCreationWithSourceUpdate{Repository: queries.New(), pool: db}
	svc := newQueryCatalog(t, stack, repo, stack.Service(t, nil), queuedRunConnector(
		func(context.Context, queriessvc.ConnectorExecutionRequest) (*result.ExecutionResult, error) {
			return nil, xerror.Unexpected().Detail("creating a query must not contact a connector")
		},
	))
	ctx := authorization.WithDecisionScope(t.Context())
	var denyRetry bool
	denied := xerror.New(xerror.KindForbidden, "QUERY_PERMISSION_REMOVED", "query permission removed")
	postgres.AddTransactionCheck(ctx, func(ctx context.Context, db postgres.DBTX) error {
		if denyRetry && repo.conflicts != 0 {
			return denied
		}
		var source int64
		return db.QueryRow(ctx, "SELECT id FROM data_sources WHERE id=32 AND deleted_at IS NULL").Scan(&source)
	})

	input := queriessvc.CreateParams{
		Slug: "concurrent-query", Name: "Concurrent query",
		Data: []byte(`{"statement":"{\"type\":\"postgres\",\"sql\":\"SELECT 1\"}","timeout_seconds":30}`),
	}
	query, err := svc.Create(ctx, "fixture", "fixture-source", model.SystemEventActor(), &input)
	require.NoError(t, err)
	require.Equal(t, "concurrent-query", query.Slug.String())
	require.Equal(t, 1, repo.conflicts)
	require.Equal(t, 2, repo.attempts)
	repo.attempts, repo.conflicts = 0, 0
	denyRetry = true
	input.Slug = "revoked-query"
	_, err = svc.Create(ctx, "fixture", "fixture-source", model.SystemEventActor(), &input)
	require.ErrorIs(t, err, denied)
	require.Equal(t, 1, repo.conflicts)
	require.Equal(t, 1, repo.attempts)

	var queryCount int
	require.NoError(t, db.QueryRow(t.Context(), "SELECT count(*) FROM queries WHERE data_source_id=32").Scan(&queryCount))
	require.Equal(t, 1, queryCount)
}

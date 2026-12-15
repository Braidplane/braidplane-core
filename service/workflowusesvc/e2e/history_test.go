package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/postgres/retention"
	use "github.com/Braidplane/braidplane-core/service/workflowusesvc"
)

func TestHistory(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "workflow history")
	txm := postgres.NewTransactionManager(pool)
	repo := queries.New()
	ctx := t.Context()
	_, err := pool.Exec(ctx, `
 INSERT INTO organizations(name,slug) VALUES ('One','one');
 INSERT INTO credentials(organization_id,slug,kind,credential_type,status)
 SELECT id,'secret','static_secret','environment_secret','active' FROM organizations WHERE slug='one';
 INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active)
 SELECT organization_id,id,v.slug,v.slug,v.provider,'{}',true FROM credentials
 CROSS JOIN (VALUES ('sheets','google_workspace'),('warehouse','bigquery'),('local','postgres')) v(slug,provider)
 WHERE credentials.slug='secret';`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `
 INSERT INTO queries(data_source_id,slug,name,data) SELECT id,'report','Report','{}' FROM data_sources;
 INSERT INTO query_executions(query_id,slug,status,result)
 SELECT q.id,'legacy-'||ds.slug,'success','{"rows":[["legacy"]]}' FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id;`)
	require.NoError(t, err)
	_, err = repo.GetExecution(ctx, pool, "one", "local", "report", "legacy-local")
	require.NoError(t, err)
	for source, provider := range map[slug.Slug]model.DataSourceType{"sheets": model.DataSourceTypeGoogleWorkspace, "warehouse": model.DataSourceTypeBigQuery} {
		t.Run(string(source), func(t *testing.T) {
			actor := use.Principal{Kind: "member", Name: "reader", Incarnation: [32]byte{1}}
			save := use.Grant{Recipient: actor, Action: use.Save}
			read := use.Grant{Recipient: actor, Action: use.Read}
			f := &fixture{actor: actor, now: time.Now().UTC().Truncate(time.Microsecond), scope: use.Scope{
				Definition: [32]byte{3}, Purpose: "report", ScheduleUTC: "manual",
				Sources: []use.Source{{Provider: provider, Connection: source, Operation: "report", Resource: "table", Binding: [32]byte{4}}}, Grants: []use.Grant{save, read},
			}}
			svc, err := use.New(txm, f, f)
			require.NoError(t, err)
			r, err := svc.Review(ctx, "one", source)
			require.NoError(t, err)
			rev, err := svc.Decide(ctx, r, use.Approve, f.now.Add(72*time.Hour))
			require.NoError(t, err)
			c := use.Copy{Revision: rev, Kind: "query", Created: f.now}
			write := func(ctx context.Context) error {
				return txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
					_, err := repo.CreateExecution(ctx, tx, "one", source, "report", &queries.CreateExecutionParams{Slug: "approved-" + source, Status: "success", Result: []byte(`{"rows":[["synthetic"]]}`)})
					return err
				})
			}
			require.Error(t, write(ctx))
			require.NoError(t, svc.Use(ctx, "one", source, save, c, write))
			_, err = repo.GetExecution(ctx, pool, "one", source, "report", "approved-"+source)
			require.Error(t, err)
			view := func(ctx context.Context) error {
				return txm.RunRead(ctx, func(ctx context.Context, tx postgres.DBTX) error {
					rows, err := repo.ListExecutions(ctx, tx, "one", source, "report", model.ListRequest{Limit: 10, Order: "desc"})
					require.NoError(t, err)
					require.Len(t, rows, 1)
					require.Equal(t, "approved-"+source, rows[0].Slug)
					_, err = repo.GetExecution(ctx, tx, "one", source, "report", "legacy-"+source)
					require.Error(t, err)
					row, err := repo.GetExecution(ctx, tx, "one", source, "report", "approved-"+source)
					require.NoError(t, err)
					require.JSONEq(t, `{"rows":[["synthetic"]]}`, string(row.Result))
					return nil
				})
			}
			require.Error(t, svc.QueryHistory(ctx, "one", source, "other", "report", actor, view))
			require.Error(t, svc.QueryHistory(ctx, "one", source, source, "other", actor, view))
			require.NoError(t, svc.QueryHistory(ctx, "one", source, source, "report", actor, view))
			f.now = f.now.Add(25 * time.Hour)
			require.NoError(t, svc.QueryHistory(ctx, "one", source, source, "report", actor, func(ctx context.Context) error {
				return txm.RunRead(ctx, func(ctx context.Context, tx postgres.DBTX) error {
					rows, err := repo.ListExecutions(ctx, tx, "one", source, "report", model.ListRequest{Limit: 10, Order: "desc"})
					require.NoError(t, err)
					require.Empty(t, rows)
					return nil
				})
			}))
			r.Revision = rev
			_, err = svc.WithdrawApproval(ctx, "one", source, r.Revision)
			require.NoError(t, err)
			require.Error(t, svc.QueryHistory(ctx, "one", source, source, "report", actor, view))
		})
	}
	_, err = pool.Exec(ctx, "UPDATE data_sources SET deleted_at=now() WHERE slug IN ('sheets','warehouse')")
	require.NoError(t, err)
	n, err := retention.New().DeleteQueryExecutionsBefore(ctx, pool, "one", time.Now().Add(time.Hour))
	require.NoError(t, err)
	require.EqualValues(t, 5, n)
}

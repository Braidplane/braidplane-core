package e2e

import (
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/workflowuse"
)

func TestSavedGoogleResult(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	for _, provider := range []string{"google_workspace", "bigquery"} {
		t.Run(provider, func(t *testing.T) {
			ctx := t.Context()
			url := os.Getenv("DATABASE_URL")
			require.NotEmpty(t, url)
			db, err := pgx.Connect(ctx, url)
			require.NoError(t, err)
			defer func() { require.NoError(t, db.Close(ctx)) }()
			tx, err := db.Begin(ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, tx.Rollback(ctx)) }()
			var org, credential, source, query int64
			require.NoError(t, tx.QueryRow(ctx, "INSERT INTO organizations(name,slug) VALUES ('Synthetic','review-fixture') RETURNING id").Scan(&org))
			require.NoError(t, tx.QueryRow(ctx, "INSERT INTO credentials(organization_id,slug,kind,status) VALUES ($1,'sample','oauth2_grant','active') RETURNING id", org).Scan(&credential))
			require.NoError(t, tx.QueryRow(ctx, "INSERT INTO data_sources(organization_id,credential_id,name,slug,type,config,is_active) VALUES ($1,$2,'Sample','orders',$3,'{}',true) RETURNING id", org, credential, provider).Scan(&source))
			require.NoError(t, tx.QueryRow(ctx, "INSERT INTO queries(data_source_id,slug,name,data) VALUES ($1,'sales','Sales','{}') RETURNING id", source).Scan(&query))
			_, err = tx.Exec(ctx, "INSERT INTO query_executions(query_id,slug,status,result) VALUES ($1,'legacy','success','{}')", query)
			require.NoError(t, err)
			target := queries.WorkflowTarget{Org: "review-fixture", Source: "orders", Operation: "sales"}
			state, err := target.Load(ctx, tx)
			require.NoError(t, err)
			require.True(t, state.Active)
			scope, err := queriessvc.SavedWorkflowScope(target, state)
			require.NoError(t, err)
			_, err = tx.Exec(ctx, `INSERT INTO roles(organization_id,slug,name) SELECT id,'reader','Reader' FROM organizations WHERE slug='review-fixture';
 INSERT INTO roles(organization_id,slug,name) SELECT id,'denied','Denied' FROM organizations WHERE slug='review-fixture';
 INSERT INTO permissions(resource,action) VALUES ('queries','execute'),('organizations','update') ON CONFLICT DO NOTHING;
 INSERT INTO role_permissions(role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p WHERE r.slug='reader' AND r.organization_id=(SELECT id FROM organizations WHERE slug='review-fixture') AND (p.resource,p.action) IN (('queries','execute'),('organizations','update'));
 INSERT INTO users(slug,email,role,verified_at) SELECT n,n||'@example.invalid','user',now() FROM unnest(ARRAY['admin','member','new-member','blocked']) AS n;
 INSERT INTO organization_members(organization_id,user_id,role_id) SELECT r.organization_id,u.id,r.id FROM roles r CROSS JOIN users u WHERE r.organization_id=(SELECT id FROM organizations WHERE slug='review-fixture') AND u.slug IN ('admin','member','blocked') AND r.slug=CASE WHEN u.slug='blocked' THEN 'denied' ELSE 'reader' END;
 INSERT INTO api_keys(organization_id,slug,name,token_hash,token_prefix,role_id) SELECT organization_id,'robot','Robot','synthetic-test-only','test',id FROM roles WHERE slug='reader' AND organization_id=(SELECT id FROM organizations WHERE slug='review-fixture')`)
			require.NoError(t, err)
			now := time.Now().UTC()
			actor := model.UserEventActor("admin")
			decide := func(action string, at time.Time) string {
				state, err := target.Load(ctx, tx)
				require.NoError(t, err)
				review, _, _, err := workflowuse.Decide(scope, state.Decision, state.Digest, true, actor, "review", "", "notice", at)
				require.NoError(t, err)
				_, raw, digest, err := workflowuse.Decide(scope, state.Decision, state.Digest, true, actor, action, review.Fingerprint, "notice", at)
				require.NoError(t, err)
				n, err := target.Save(ctx, tx, raw, digest, state.Digest)
				require.NoError(t, err)
				require.EqualValues(t, 1, n)
				return digest
			}
			digest := decide("approve", now)
			dispatch := func(actor model.EventActor, at time.Time) error {
				return queriessvc.CheckWorkflowDispatch(ctx, testutil.FakeTransactionManager{Tx: tx}, queriessvc.ConnectorExecutionRequest{OrganizationSlug: target.Org, DataSourceSlug: target.Source, DataSourceType: model.DataSourceType(provider), Workflow: &workflowuse.Pin{Organization: target.Org, Source: target.Source, Operation: target.Operation, Digest: digest, Actor: actor}}, at)
			}
			require.NoError(t, dispatch(model.UserEventActor("member"), now))
			require.NoError(t, dispatch(model.APIKeyEventActor("robot"), now))
			require.Error(t, dispatch(model.UserEventActor("blocked"), now))
			require.Error(t, dispatch(model.UserEventActor("new-member"), now))
			_, err = tx.Exec(ctx, "INSERT INTO organization_members(organization_id,user_id,role_id) SELECT r.organization_id,u.id,r.id FROM roles r CROSS JOIN users u WHERE r.organization_id=$1 AND r.slug='reader' AND u.slug='new-member'", org)
			require.NoError(t, err)
			require.NoError(t, dispatch(model.UserEventActor("new-member"), now))
			require.Error(t, dispatch(actor, now.Add(30*24*time.Hour)))
			_, err = tx.Exec(ctx, "UPDATE organization_members SET role_id=(SELECT id FROM roles WHERE organization_id=$1 AND slug='denied') WHERE organization_id=$1 AND user_id=(SELECT id FROM users WHERE slug='member')", org)
			require.NoError(t, err)
			require.Error(t, dispatch(model.UserEventActor("member"), now))
			repo := queries.New()
			_, err = repo.CreateExecution(ctx, tx, target.Org, target.Source, target.Operation, &queries.CreateExecutionParams{Slug: "approved", Status: "success", Result: []byte(`{"rows":[{"total":42}]}`), WorkflowDigest: digest})
			require.NoError(t, err)
			_, err = repo.GetExecution(ctx, tx, target.Org, target.Source, target.Operation, "legacy")
			require.Error(t, err)
			_, err = repo.GetExecution(ctx, tx, "other", target.Source, target.Operation, "approved")
			require.Error(t, err)
			saved, err := repo.GetExecution(ctx, tx, target.Org, target.Source, target.Operation, "approved")
			require.NoError(t, err)
			require.Equal(t, digest, saved.WorkflowDigest)
			decide("withdraw", now.Add(time.Minute))
			require.Error(t, dispatch(actor, now.Add(time.Minute)))
			_, err = repo.GetExecution(ctx, tx, target.Org, target.Source, target.Operation, "approved")
			require.Error(t, err)
			decide("approve", now.Add(2*time.Minute))
			_, err = repo.GetExecution(ctx, tx, target.Org, target.Source, target.Operation, "approved")
			require.Error(t, err)
			_, err = tx.Exec(ctx, "UPDATE data_sources SET deleted_at=now() WHERE id=$1", source)
			require.NoError(t, err)
			var count int
			require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM google_workflow_decisions WHERE query_id=$1", query).Scan(&count))
			require.Zero(t, count)
		})
	}
}

package e2e

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/retentionsvc"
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
			checkPipelineDispatch(t, tx, org, provider, now)
			_, err = tx.Exec(ctx, "UPDATE data_sources SET deleted_at=now() WHERE id=$1", source)
			require.NoError(t, err)
			var count int
			require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM google_workflow_decisions WHERE query_id=$1", query).Scan(&count))
			require.Zero(t, count)
			require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM google_pipeline_decisions WHERE decision #>> '{scope,organization}'='review-fixture'").Scan(&count))
			require.Zero(t, count)
		})
	}
}

func checkPipelineDispatch(t *testing.T, tx pgx.Tx, org int64, provider string, now time.Time) {
	t.Helper()
	ctx := t.Context()
	var project, env, pe, version int64
	require.NoError(t, tx.QueryRow(ctx, "INSERT INTO projects(organization_id,slug,name) VALUES ($1,'reports','Reports') RETURNING id", org).Scan(&project))
	require.NoError(t, tx.QueryRow(ctx, "INSERT INTO environments(organization_id,slug,name) VALUES ($1,'prod','Production') RETURNING id", org).Scan(&env))
	require.NoError(t, tx.QueryRow(ctx, "INSERT INTO project_environments(organization_id,project_id,environment_id) VALUES ($1,$2,$3) RETURNING id", org, project, env).Scan(&pe))
	exec := func(sql string, args ...any) { _, err := tx.Exec(ctx, sql, args...); require.NoError(t, err) }
	exec("INSERT INTO pipeline_specs(project_id,slug,spec_jsonb,source_path,source_ref,last_applied_commit) VALUES ($1,'sales','{}','sales.yaml','main',repeat('a',40))", project)
	require.NoError(t, tx.QueryRow(ctx, "INSERT INTO pipeline_versions(project_id,pipeline_slug,spec_hash) VALUES ($1,'sales',repeat('b',64)) RETURNING id", project).Scan(&version))
	exec("INSERT INTO pipeline_compiled_plans(project_id,pipeline_slug,digest,authored_spec_hash,format_version,materialization) VALUES ($1,'sales',repeat('c',64),repeat('b',64),1,'{}')", project)
	exec("INSERT INTO pipeline_deployment_resolutions(project_id,project_environment_id,pipeline_slug,compiled_digest,digest,materialization) VALUES ($1,$2,'sales',repeat('c',64),repeat('d',64),'{}')", project, pe)
	exec("INSERT INTO pipeline_deployments(project_id,project_environment_id,pipeline_slug,current_version_id,deployed_by_actor_type,current_resolution_digest) VALUES ($1,$2,'sales',$3,'user',repeat('d',64))", project, pe, version)
	exec("INSERT INTO permissions(resource,action) VALUES ('pipelines','execute') ON CONFLICT DO NOTHING")
	exec("INSERT INTO role_permissions(role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p WHERE r.organization_id=$1 AND r.slug='reader' AND p.resource='pipelines' AND p.action='execute'", org)
	target := pipelines.WorkflowTarget{Org: "review-fixture", Project: "reports", Environment: "prod", Pipeline: "sales", Resolution: strings.Repeat("d", 64)}
	state, err := target.Load(ctx, tx)
	require.NoError(t, err)
	policy, err := retentionsvc.PolicyFromSettings(state.Settings)
	require.NoError(t, err)
	scope := workflowuse.Scope{Organization: target.Org, Project: target.Project, Environment: target.Environment, Operation: target.Pipeline, Source: "orders", Provider: provider, Revision: target.Resolution + "/1", Sinks: []slug.Slug{"warehouse"}, Outputs: []string{"totals"}, Schedule: "On demand and enabled schedules []", Recipients: "report readers", Purpose: "reporting", Destination: "warehouse", Operator: "finance", RetentionDays: policy.RunHistoryRetentionDays, ReplayDays: policy.ReplayCheckpointRetentionDays}
	actor := model.UserEventActor("admin")
	review, _, _, err := workflowuse.Decide(scope, state.Decision, state.Digest, true, actor, "review", "", "notice", now)
	require.NoError(t, err)
	_, raw, digest, err := workflowuse.Decide(scope, state.Decision, state.Digest, true, actor, "approve", review.Fingerprint, "notice", now)
	require.NoError(t, err)
	n, err := target.Save(ctx, tx, state, raw, digest)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	req := queriessvc.ConnectorExecutionRequest{OrganizationSlug: target.Org, DataSourceSlug: "warehouse", DataSourceType: model.DataSourceTypePostgres, SinkExecution: true, Workflow: &workflowuse.Pin{Organization: target.Org, Project: target.Project, Environment: target.Environment, Operation: target.Pipeline, Resolution: target.Resolution, Source: "orders", Actor: actor, Digest: digest}}
	dispatch := func() error {
		return queriessvc.CheckWorkflowDispatch(ctx, testutil.FakeTransactionManager{Tx: tx}, req, now)
	}
	require.NoError(t, dispatch())
	req.DataSourceSlug = "other"
	require.Error(t, dispatch())
	req.DataSourceSlug = "warehouse"
	exec("UPDATE pipeline_deployments SET revision=revision+1 WHERE project_id=$1", project)
	require.Error(t, dispatch())
}

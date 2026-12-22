package e2e

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/testutil/tenantfixture"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/permissions"
)

func TestResourceSlugUpgrade(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	catalog, err := postgres.EmbeddedMigrationCatalog()
	require.NoError(t, err)
	db, migrations := tenantfixture.OpenAt(t, catalog, "core_schema_migrations", 83)
	ctx := t.Context()
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(ctx, statement)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO users (id,slug,email,role) VALUES (10,'alice','alice@example.test','user');
INSERT INTO organizations (id,slug,name) VALUES (10,'first','First'),(20,'second','Second');
INSERT INTO roles (organization_id,slug,name,deleted_at) VALUES
    (10,'ops','Archived',now()),(10,'ops','Replacement',NULL),(10,'paused','Paused',now());
INSERT INTO permissions (resource,action) VALUES ('projects','read'),('projects','delete') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id)
SELECT r.id,p.id FROM roles r JOIN permissions p ON p.resource='projects'
    AND p.action=CASE WHEN r.deleted_at IS NULL THEN 'read' ELSE 'delete' END
WHERE r.organization_id=10 AND r.slug='ops';
INSERT INTO projects (id,organization_id,slug,name) VALUES (11,10,'billing','Billing'),(21,20,'billing','Billing');
INSERT INTO environments (id,organization_id,slug,name) VALUES (12,10,'qa','QA'),(22,10,'prod','Production');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (13,10,11,12),(23,10,11,22);
INSERT INTO application_targets (organization_id,project_id,project_environment_id,slug,retired_at)
    VALUES (10,11,13,'report',NULL),(10,11,13,'retired',now());
INSERT INTO users (id,slug,email,role,verified_at) VALUES (30,'viewer','viewer@example.test','user',now());
INSERT INTO roles (id,organization_id,slug,name) VALUES (31,10,'empty','Empty'),(32,10,'viewer','Viewer');
INSERT INTO organization_members (id,organization_id,user_id,role_id) VALUES (33,10,30,31);
INSERT INTO permissions (resource,action) VALUES ('applications','view') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 32,id FROM permissions WHERE resource='applications' AND action='view';
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
    SELECT 10,33,32,'resource','applications',id FROM application_targets WHERE slug='report';
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status) VALUES
    (14,10,'key','static_secret','postgres','active'),(24,20,'key','static_secret','postgres','active');
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config) VALUES
    (15,10,14,'db','DB','postgres','{}'),(25,20,24,'db','DB','postgres','{}');
INSERT INTO queries (id,data_source_id,slug,name,data,deleted_at) VALUES (16,15,'orders','Old name','{}',now());
INSERT INTO pipeline_specs (id,project_id,slug,spec_jsonb,source_path,source_ref,last_applied_commit)
    VALUES (17,11,'daily','{"metadata":{"slug":"daily"}}','daily.json','main','commit');
INSERT INTO data_source_refs (id,pipeline_spec_id,slug,name,data_source_type,required_capabilities)
    VALUES (18,17,'pricing','Pricing','postgres','{}');
INSERT INTO events (organization_id,slug,actor_type,actor_slug,entity_type,entity_slug,action,metadata) VALUES
    (10,'evt-delete','user','removed-user','project','retired','delete','{}'),
    (10,'evt-proof','system',NULL,'organization','first','delete','{"proof_receipt_slug":"proof-retired"}'),
    (10,'evt-execution','system',NULL,'query_execution','retired-execution','execute','{}'),
    (10,'evt-purge','system',NULL,'query','purged','purge','{"data_source_slug":"db"}'),
    (10,'evt-ref','system',NULL,'data_source_ref','composite-ref','delete',
        '{"project_slug":"billing","pipeline_slug":"daily","data_source_ref_slug":"retired-ref"}'),
    (10,'evt-run','system',NULL,'pipeline_run','composite-run','execute',
        '{"project_slug":"billing","environment_slug":"qa","pipeline_run_slug":"expired"}');
INSERT INTO river_job(kind,queue,max_attempts,args) VALUES
    ('project_git_cleanup','cleanup',1,'{"organization_slug":"first","project_slug":"pending-cleanup"}'),
    ('event_record','events',1,'{"org_slug":"first","slug":"delayed-event","actor_type":"user","actor_slug":"queued-actor",
        "entity_type":"project","entity_slug":"pending-event","action":"delete"}'),
    ('event_record','events',1,'{"org_slug":"first","actor_type":"system","entity_type":"query",
        "entity_slug":"pending-purge","action":"purge","metadata":{"data_source_slug":"db"}}');
INSERT INTO pipeline_run_terminal_obligations (organization_id,project_environment_id,root_run_slug,
    attempt_run_slug,attempt_status,source_type,outcome_uncertain,excluded)
    VALUES (10,13,'removed-root','removed-intermediate','canceled','schedule',false,true);
`)
	report := func() model.AuthorizationFacts {
		t.Helper()
		facts, err := authorization.Resolve(ctx, db, "first", "viewer", "", model.AuthorizationTarget{
			Kind: "applications", ProjectSlug: "billing", EnvironmentSlug: "qa", Slug: "report",
		})
		require.NoError(t, err)
		require.True(t, facts.Valid)
		return facts
	}
	original := report()
	require.Len(t, original.Bindings, 1)
	// Version 83 allowed a second target at the same address.
	exec(`UPDATE application_targets SET retired_at=now() WHERE slug='report';
INSERT INTO application_targets (organization_id,project_id,project_environment_id,slug) VALUES (10,11,13,'report')`)
	replacement := report()
	require.NotEqual(t, original.TargetID, replacement.TargetID)
	require.Empty(t, replacement.Bindings)
	require.NoError(t, migrations.Migrate(84))
	require.Equal(t, replacement, report(), "upgrading must not give the new target the retired target's grant")

	var count int
	require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM roles WHERE slug='ops'").Scan(&count))
	require.Equal(t, 2, count, "upgrading must preserve legacy duplicate role rows")
	perms, err := permissions.NewRepository().ListForRole(ctx, db, "first", "ops")
	require.NoError(t, err)
	require.Len(t, perms, 1)
	require.Equal(t, "read", perms[0].Action, "an older role's permissions must not be listed on the active role")
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM braidplane_admin.resource_slug_reservations
		WHERE address IN (braidplane_admin.slug_address('pipeline_runs',13,'expired'),
			braidplane_admin.slug_address('pipeline_runs',13,'removed-root'),
			braidplane_admin.slug_address('pipeline_runs',13,'removed-intermediate'),
			braidplane_admin.slug_address('proof_receipts',10,'proof-retired'),
			braidplane_admin.slug_address('query_executions',0,'retired-execution'))`).Scan(&count))
	require.Equal(t, 5, count, "reserve expired history referenced by events and terminal obligations")
	conflict := func(statement, constraint string) {
		t.Helper()
		_, err := db.Exec(ctx, statement)
		require.True(t, postgres.IsUniqueViolation(err, constraint), "%s: %v", statement, err)
	}
	require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM application_targets WHERE slug='report'").Scan(&count))
	require.Equal(t, 2, count, "upgrading must preserve legacy application targets")
	conflict("INSERT INTO application_targets (organization_id,project_id,project_environment_id,slug) VALUES (10,11,13,'retired')", "application_targets_active_slug")
	exec("INSERT INTO application_targets (organization_id,project_id,project_environment_id,slug) VALUES (10,11,23,'retired')")
	exec("DELETE FROM application_targets WHERE slug='report'")
	conflict("INSERT INTO application_targets (organization_id,project_id,project_environment_id,slug) VALUES (10,11,13,'report')", "application_targets_active_slug")
	conflict("UPDATE roles SET deleted_at=NULL WHERE slug='ops' AND deleted_at IS NOT NULL", "uq_organization_role_slug")
	exec("UPDATE roles SET deleted_at=now() WHERE organization_id=10 AND slug='ops' AND deleted_at IS NULL")
	perms, err = permissions.NewRepository().ListForRole(ctx, db, "first", "ops")
	require.NoError(t, err)
	require.Empty(t, perms, "ambiguous archived roles have no unique permission list")
	conflict("UPDATE roles SET deleted_at=NULL WHERE organization_id=10 AND slug='ops'", "uq_organization_role_slug")
	conflict("INSERT INTO roles (organization_id,slug,name) VALUES (10,'paused','New')", "uq_organization_role_slug")
	conflict("INSERT INTO users (slug,email,role) VALUES ('removed-user','new@example.test','user')", "users_slug_key")
	conflict("INSERT INTO projects (organization_id,slug,name) VALUES (10,'retired','New')", "uq_projects_org_slug")
	conflict("INSERT INTO projects (organization_id,slug,name) VALUES (10,'pending-cleanup','New')", "uq_projects_org_slug")
	conflict("INSERT INTO users (slug,email,role) VALUES ('queued-actor','actor@example.test','user')", "users_slug_key")
	conflict("INSERT INTO projects (organization_id,slug,name) VALUES (10,'pending-event','New')", "uq_projects_org_slug")
	conflict("INSERT INTO queries (data_source_id,slug,name,data) VALUES (15,'pending-purge','New','{}')", "queries_data_source_id_slug_key")
	exec(`INSERT INTO events (organization_id,slug,actor_type,actor_slug,entity_type,entity_slug,action)
    VALUES (10,'delayed-event','user','queued-actor','project','pending-event','delete');
INSERT INTO projects (organization_id,slug,name) VALUES (20,'pending-event','Other organization');`)
	conflict("INSERT INTO queries (data_source_id,slug,name,data) VALUES (15,'purged','New','{}')", "queries_data_source_id_slug_key")
	conflict(`INSERT INTO data_source_refs (pipeline_spec_id,slug,name,data_source_type,required_capabilities)
		VALUES (17,'retired-ref','New','postgres','{}')`, "uq_data_source_refs_pipeline_slug")

	for _, statement := range []string{
		"UPDATE users SET slug='other' WHERE id=10",
		"UPDATE organizations SET slug='other' WHERE id=10",
		"UPDATE roles SET slug='other' WHERE slug='paused'",
		"UPDATE projects SET slug='other' WHERE id=11",
		"UPDATE environments SET slug='other' WHERE id=12",
		"UPDATE application_targets SET slug='other' WHERE project_environment_id=23",
		"UPDATE application_targets SET project_environment_id=13 WHERE project_environment_id=23",
		"UPDATE data_sources SET slug='other' WHERE id=15",
		"UPDATE queries SET slug='other' WHERE id=16",
		"UPDATE queries SET data_source_id=25 WHERE id=16",
		"UPDATE pipeline_specs SET slug='other' WHERE id=17",
		`UPDATE pipeline_specs SET spec_jsonb='{"metadata":{"slug":"other"}}' WHERE id=17`,
		`INSERT INTO pipeline_versions (project_id,pipeline_slug,spec_jsonb)
			VALUES (11,'daily','{"metadata":{"slug":"other"}}')`,
		"UPDATE data_source_refs SET slug='other' WHERE id=18",
		"UPDATE data_source_refs SET id=99 WHERE id=18",
	} {
		_, err := db.Exec(ctx, statement)
		var violation *pgconn.PgError
		require.ErrorAs(t, err, &violation, statement)
		require.Equal(t, "23514", violation.Code, statement)
		require.Equal(t, "immutable_resource_slug", violation.ConstraintName, statement)
	}

	exec(`UPDATE organizations SET name='A new name', slug=slug WHERE id=10;
UPDATE roles SET name='Restored', deleted_at=NULL WHERE slug='paused';
UPDATE queries SET name='Restored', deleted_at=NULL WHERE id=16;
INSERT INTO projects (organization_id,slug,name) VALUES (20,'retired','Other organization');
INSERT INTO queries (data_source_id,slug,name,data) VALUES (25,'purged','Other source','{}');
INSERT INTO queries (data_source_id,slug,name,data) VALUES (15,'orders','Edited','{}')
    ON CONFLICT (data_source_id,slug) DO UPDATE SET name=excluded.name`)
	var name string
	require.NoError(t, db.QueryRow(ctx, "SELECT name FROM queries WHERE id=16 AND slug='orders' AND deleted_at IS NULL").Scan(&name))
	require.Equal(t, "Edited", name)
	exec("DELETE FROM queries WHERE id=16; DELETE FROM users WHERE id=10")
	conflict("INSERT INTO queries (data_source_id,slug,name,data) VALUES (15,'orders','New','{}')", "queries_data_source_id_slug_key")
	conflict("INSERT INTO users (slug,email,role) VALUES ('alice','another@example.test','user')", "users_slug_key")
}

func TestResourceSlugReservationTransaction(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	db := e2edb.OpenIsolatedPostgresPool(t, "resource slug transactions")
	const insert = "INSERT INTO organizations (slug,name) VALUES ('example','Example')"
	tx, err := db.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, insert)
	require.NoError(t, err)
	require.NoError(t, tx.Rollback(ctx))
	_, err = db.Exec(ctx, insert)
	require.NoError(t, err, "a rolled back creation must not retire the address")

	old, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	require.NoError(t, err)
	defer func() { _ = old.Rollback(context.Background()) }()
	var id int
	require.NoError(t, old.QueryRow(ctx, "SELECT id FROM organizations WHERE slug='example'").Scan(&id))
	_, err = db.Exec(ctx, "DELETE FROM organizations WHERE id=$1", id)
	require.NoError(t, err)
	_, err = old.Exec(ctx, insert)
	var violation *pgconn.PgError
	require.ErrorAs(t, err, &violation)
	require.Contains(t, []string{"23505", "40001"}, violation.Code)
	_, err = db.Exec(ctx, insert)
	require.True(t, postgres.IsUniqueViolation(err, "organizations_slug_key"), "%v", err)

	t.Run("rollback releases nested checks but keeps the owner transaction", func(t *testing.T) {
		txm := postgres.NewTransactionManager(db)
		ctx := postgres.WithTransactionChecks(t.Context())
		checks := 0
		require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
			err := postgres.RunInSavepoint(ctx, tx, func(ctx context.Context, savepoint postgres.DBTX) error {
				postgres.AddTransactionCheck(ctx, func(context.Context, postgres.DBTX) error {
					checks++
					return nil
				})
				return txm.RunInTx(ctx, func(ctx context.Context, nested postgres.DBTX) error {
					require.Same(t, savepoint, nested)
					_, err := nested.Exec(ctx, insert)
					return err
				})
			})
			require.True(t, postgres.IsUniqueViolation(err, "organizations_slug_key"), "%v", err)
			return txm.RunInTx(ctx, func(ctx context.Context, outer postgres.DBTX) error {
				require.Same(t, tx, outer)
				_, err := outer.Exec(ctx, "INSERT INTO organizations (slug,name) VALUES ('owner','Owner')")
				return err
			})
		}))
		require.Equal(t, 2, checks, "repeat a check whose database locks were rolled back")
	})
}

func TestResourceSlugCoverage(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	db := e2edb.OpenPostgresPool(t, "slug inventory")
	var missing []string
	require.NoError(t, db.QueryRow(t.Context(), `
SELECT coalesce(array_agg(c.relname || '.' || a.attname ORDER BY c.relname, a.attname), '{}')
FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid
WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p')
AND (a.attname='slug' OR (right(a.attname,5)='_slug' AND EXISTS (
    SELECT FROM pg_index i WHERE i.indrelid=c.oid AND i.indisunique AND a.attnum=ANY(i.indkey))))
-- A completion can assign its child run once. Its existing trigger guards later updates.
AND NOT (c.relname='pipeline_completion_snapshots' AND a.attname='child_run_slug' AND EXISTS (
    SELECT FROM pg_trigger t WHERE t.tgrelid=c.oid AND t.tgname='pipeline_completion_snapshots_immutable' AND t.tgenabled='O'))
AND (
    NOT EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid=c.oid AND t.tgname='immutable_resource_slug'
        AND a.attnum=ANY(t.tgattr) AND t.tgenabled='O')
    OR (a.attname='slug' AND c.relname NOT IN ('pipeline_references','query_parameters','schema_metadata')
        AND NOT EXISTS (SELECT 1 FROM pg_trigger t WHERE t.tgrelid=c.oid AND t.tgname='reserve_resource_slug' AND t.tgenabled='O'))
)`).Scan(&missing))
	require.Empty(t, missing, "classify new slug owners and document the scope and reuse policy")
}

func TestPipelineResultSlugReferences(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	catalog, err := postgres.EmbeddedMigrationCatalog()
	require.NoError(t, err)
	db, migrations := tenantfixture.OpenAt(t, catalog, "core_schema_migrations", 84)
	ctx := t.Context()
	_, err = db.Exec(ctx, `
INSERT INTO organizations (id,slug,name) VALUES (10,'first','First');
INSERT INTO projects (id,organization_id,slug,name) VALUES (11,10,'billing','Billing');
INSERT INTO environments (id,organization_id,slug,name) VALUES (12,10,'qa','QA'),(22,10,'prod','Production');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (13,10,11,12),(23,10,11,22);
INSERT INTO pipeline_specs (id,project_id,slug,spec_jsonb,source_path,source_ref,last_applied_commit)
 VALUES (17,11,'daily','{"metadata":{"slug":"daily"}}','daily.json','main','commit'),
        (18,11,'weekly','{"metadata":{"slug":"weekly"}}','weekly.json','main','commit');`)
	require.NoError(t, err)
	require.NoError(t, migrations.Migrate(85))
	_, err = db.Exec(ctx, `
INSERT INTO pipeline_result_policies (organization_id,project_id,project_environment_id,pipeline_slug,policy)
 VALUES (10,11,13,'daily','{}');
INSERT INTO pipeline_results (organization_id,project_id,project_environment_id,pipeline_slug,run_slug,started_at,policy)
 VALUES (10,11,13,'daily','first',now(),'{}');
UPDATE pipeline_result_policies SET pipeline_slug=pipeline_slug, policy='{"days":7}';
UPDATE pipeline_results SET run_slug=run_slug, state='failed';`)
	require.NoError(t, err)
	for _, statement := range []string{
		"UPDATE pipeline_result_policies SET pipeline_slug='weekly'",
		"UPDATE pipeline_result_policies SET project_environment_id=23",
		"UPDATE pipeline_results SET pipeline_slug='weekly'",
		"UPDATE pipeline_results SET project_environment_id=23",
		"UPDATE pipeline_results SET run_slug='second'",
	} {
		_, err := db.Exec(ctx, statement)
		var violation *pgconn.PgError
		require.ErrorAs(t, err, &violation, statement)
		require.Equal(t, "23514", violation.Code, statement)
		require.Equal(t, "immutable_resource_slug", violation.ConstraintName, statement)
	}
}

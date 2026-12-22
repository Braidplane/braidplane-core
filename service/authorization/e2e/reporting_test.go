package e2e

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/application"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	repository "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/roles"
	auth "github.com/Braidplane/braidplane-core/service/authorization"
)

func TestReportingOutput(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	db := e2edb.OpenIsolatedPostgresPool(t, "reporting outputs")
	ctx := t.Context()
	exec := func(sql string) { t.Helper(); _, err := db.Exec(ctx, sql); require.NoError(t, err) }
	exec(`
INSERT INTO organizations (id,slug,name) VALUES (10,'first','First');
INSERT INTO projects (id,organization_id,slug,name) VALUES (11,10,'billing','Billing');
INSERT INTO environments (id,organization_id,slug,name) VALUES (12,10,'qa','QA');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (13,10,11,12);
INSERT INTO application_targets (id,organization_id,project_id,project_environment_id,slug) OVERRIDING SYSTEM VALUE VALUES (14,10,11,13,'report');
INSERT INTO users (id,slug,email,role,verified_at) VALUES (30,'viewer','viewer@example.test','user',now()),(40,'owner','owner@example.test','user',now());
INSERT INTO roles (id,organization_id,slug,name) VALUES (31,10,'empty','Empty'),(32,10,'viewer','Viewer'),(41,10,'owner','Owner'),(42,10,'summary','Summary');
INSERT INTO organization_members (id,organization_id,user_id,role_id) VALUES (33,10,30,31),(43,10,40,41);
INSERT INTO permissions (resource,action) VALUES ('applications','view'),('applications','use'),('reporting_outputs','summary'),
 ('reporting_outputs','approve'),('reporting_outputs','withdraw'),('pipelines','read'),('datasources','read'),('queries','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 32,id FROM permissions WHERE resource='applications' AND action IN ('view','use');
INSERT INTO role_permissions (role_id,permission_id) SELECT 42,id FROM permissions WHERE resource='reporting_outputs' AND action='summary';
INSERT INTO role_permissions (role_id,permission_id) SELECT 41,id FROM permissions WHERE (resource,action) IN
 (('reporting_outputs','approve'),('reporting_outputs','withdraw'),('pipelines','read'),('datasources','read'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id) VALUES (10,33,32,'resource','applications',14);
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status) VALUES (15,10,'key','static_secret','postgres','active');
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active) VALUES (16,10,15,'db','DB','postgres','{}',true);
INSERT INTO queries (id,data_source_id,slug,name,data) VALUES (17,16,'orders','Orders','{}');
INSERT INTO pipeline_specs (id,project_id,slug,spec_jsonb,source_path,source_ref,last_applied_commit)
 VALUES (18,11,'daily','{}','daily.json','main','commit');
INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_hash) VALUES (19,11,'daily','one');
INSERT INTO pipeline_runs (id,project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline)
 VALUES (20,11,13,19,'one','v1','daily','baseline','qa','succeeded',10,'write','{}'),
 (22,11,13,19,'one','v1','daily','later','qa','succeeded',10,'write','{}'),
 (21,11,13,19,'one','v1','daily','current','qa','failed',10,'write','{}');
`)
	txm := postgres.NewTransactionManager(db)
	policy, err := auth.New(nil, func(ctx context.Context, org, user, key slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		return postgres.InRead(ctx, txm, func(ctx context.Context, tx postgres.DBTX) (model.AuthorizationFacts, error) {
			return repository.Resolve(ctx, tx, org, user, key, target)
		})
	})
	require.NoError(t, err)
	r := auth.ReportingAuthority{Transactions: txm, Permissions: policy}
	target := func(kind, id string, name slug.Slug) auth.ApplicationTarget {
		v := model.AuthorizationTarget{Kind: kind, Slug: name}
		switch kind {
		case "project_environments", "applications", "runs":
			v.EnvironmentSlug = "qa"
			v.ProjectSlug = "billing"
		case "pipelines":
			v.ProjectSlug = "billing"
		case "queries":
			v.DataSourceSlug = "db"
		}
		return auth.ApplicationTarget{ID: kind + ":" + id, Target: v}
	}
	a := auth.ApplicationAccess{
		Organization: "first", OrganizationID: "10", PrincipalID: "member:43", User: "owner", Source: auth.SourceSession,
		Project: target("projects", "11", "billing"), Environment: target("project_environments", "13", ""), EnvironmentID: "12", Application: target("applications", "14", "report"),
	}
	nullable := false
	p := auth.ReportingPolicy{
		Name: "daily-v1", Producer: target("pipelines", "18", "daily"), Definition: "orders-v1",
		Bindings: []auth.ApplicationBinding{{Source: target("datasources", "16", "db"), Query: target("queries", "17", "orders")}},
		Set: application.ResultSet{Slug: "sales", Revision: "v1", MaxRows: 10, MaxBytes: 1024, Outputs: []application.Output{
			{Slug: "orders", Grain: "order", Keys: []string{"line"}, Fields: []application.Field{
				{Slug: "line", Type: "string", Nullable: &nullable}, {Slug: "region", Type: "string", Nullable: &nullable}, {Slug: "amount", Type: "integer", Unit: "EUR", Nullable: &nullable},
			}},
		}},
		Projection: auth.ReportingProjection{RowField: "region", Allowed: []string{"eu"}, Detail: []string{"amount"}, Sum: "amount"},
	}
	_, err = r.Approve(ctx, a, p)
	require.Error(t, err)
	exec("INSERT INTO role_permissions (role_id,permission_id) SELECT 41,id FROM permissions WHERE resource='queries' AND action='execute'")
	output, err := r.Approve(ctx, a, p)
	require.NoError(t, err)
	_, err = r.Approve(ctx, a, p)
	require.Error(t, err)
	owner := a
	a.User = "viewer"
	a.PrincipalID = "member:33"
	a.Operation = "readApplicationSummary"
	attempt := auth.ApplicationAttempt{Mode: "approved", Run: target("runs", "20", "baseline"), Producer: p.Producer, Bindings: p.Bindings}
	a.Attempts = []auth.ApplicationAttempt{attempt}
	q := auth.ReportingRead{Revision: "layout-v1", Access: a, Outputs: []auth.ApplicationTarget{output}, Action: model.ActionSummary}
	exportAllowed := false
	resolve := func(_ context.Context, _ postgres.DBTX, q auth.ReportingRead, i int, loadRows bool) (auth.ReportingSide, error) {
		side := auth.ReportingSide{ExportAllowed: exportAllowed, Revision: q.Revision, Run: q.Access.Attempts[i].Run, Policy: p, Output: output, Status: "succeeded", Rows: application.Rows{
			{"line": "private", "region": "eu", "amount": int64(3)}, {"line": "other", "region": "us", "amount": int64(9)},
		}}
		if !loadRows {
			side.Rows = nil
		}
		if side.Run.Target.Slug == "current" {
			side.Status = "failed"
			side.Rows = nil
		}
		return side, nil
	}
	read := func(allow bool) []auth.ReportingResult {
		t.Helper()
		got, err := r.Read(ctx, q, resolve, nil)
		if allow {
			require.NoError(t, err)
		} else {
			require.ErrorIs(t, err, auth.ErrApplicationUnavailable)
			require.Nil(t, got)
		}
		return got
	}
	read(false)
	grants := roles.NewRepository()
	grant := func(out auth.ApplicationTarget) slug.Slug {
		t.Helper()
		g, err := grants.CreateRoleGrant(ctx, db, a.Organization, model.NewRoleGrant{SubjectKind: "member", SubjectSlug: a.User, RoleSlug: "summary", Scope: "resource", Target: out.Target})
		require.NoError(t, err)
		return g.Slug
	}
	revoke := func(name slug.Slug) {
		t.Helper()
		_, err := grants.RevokeRoleGrant(ctx, db, a.Organization, name)
		require.NoError(t, err)
	}
	assignment := grant(output)
	data, err := json.Marshal(read(true))
	require.NoError(t, err)
	require.JSONEq(t, `[{"attempt":"baseline","sum":3}]`, string(data))
	buffered, err := r.Read(ctx, q, func(ctx context.Context, tx postgres.DBTX, q auth.ReportingRead, i int, loadRows bool) (auth.ReportingSide, error) {
		side, err := resolve(ctx, tx, q, i, loadRows)
		if !loadRows {
			side.Revision = "replacement"
		}
		return side, err
	}, nil)
	require.ErrorIs(t, err, auth.ErrApplicationUnavailable)
	require.Nil(t, buffered)
	q.Revision = "layout-v2"
	read(true)
	_, err = r.Read(ctx, q, func(ctx context.Context, tx postgres.DBTX, q auth.ReportingRead, i int, loadRows bool) (auth.ReportingSide, error) {
		revoke(assignment)
		return resolve(ctx, tx, q, i, loadRows)
	}, nil)
	require.Error(t, err)
	assignment = grant(output)
	exec("INSERT INTO role_permissions (role_id,permission_id) SELECT 32,id FROM permissions WHERE resource='queries' AND action='execute'")
	exec("INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id) VALUES (10,33,32,'resource','queries',17)")
	read(true)
	exec("DELETE FROM authorization_scoped_grants WHERE target_kind='queries'")
	read(true)
	q.Filter = "eu"
	read(false)
	q.Filter = ""
	// Simulate a replacement under the same address in both the current
	// selection and the resolver, even on installations predating reservations.
	p.Bindings[0].Query.ID = "queries:99"
	read(false)
	p.Bindings[0].Query.ID = "queries:17"
	read(true)
	p.Definition = "orders-v2"
	read(false)
	p.Definition = "orders-v1"
	p.Projection.Detail = append(p.Projection.Detail, "region")
	read(false)
	p.Projection.Detail = p.Projection.Detail[:1]
	q.Access.EnvironmentID = "99"
	read(false)
	q.Access.EnvironmentID = "12"
	q.Access.OrganizationID = "20"
	read(false)
	q.Access.OrganizationID = "10"
	q.Access.Application.ID = "applications:99"
	read(false)
	q.Access.Application = a.Application
	q.Access.Attempts[0].Run.ID = "runs:21"
	read(false)
	q.Access.Attempts[0] = attempt
	delegated := q
	delegated.Access.Source = auth.SourceDelegatedUser
	dctx := auth.WithDelegatedPrincipal(ctx, auth.DelegatedPrincipal{Organization: a.Organization, User: a.User, PrincipalID: a.PrincipalID}, []string{auth.DelegationScopeKey(auth.SourceDelegatedUser, a.Operation)}, func(context.Context, postgres.DBTX) error { return nil })
	dctx = auth.WithDelegatedCredential(dctx, 9, "issuer", "client", "credential")
	delegated.Access.CredentialRevision, err = auth.QueuedCredentialRevision(dctx)
	require.NoError(t, err)
	_, err = r.Read(dctx, delegated, resolve, nil)
	require.Error(t, err)
	expected, err := delegated.DisclosureDigest()
	require.NoError(t, err)
	consent := func(_ context.Context, _ postgres.DBTX, digest string) error {
		if digest != expected {
			return auth.ErrApplicationUnavailable
		}
		return nil
	}
	shared, err := r.Read(dctx, delegated, resolve, consent)
	require.NoError(t, err)
	text, err := json.Marshal(shared)
	require.NoError(t, err)
	require.JSONEq(t, string(data), string(text))
	require.Empty(t, shared[0].Rows)
	expected = "changed"
	_, err = r.Read(dctx, delegated, resolve, consent)
	require.Error(t, err)
	q.Access.Operation = "exportApplication"
	read(false)
	exec(`INSERT INTO permissions(resource,action) VALUES ('applications','export'),('reporting_outputs','export') ON CONFLICT DO NOTHING;
 INSERT INTO role_permissions(role_id,permission_id) SELECT 32,id FROM permissions WHERE resource='applications' AND action='export'`)
	read(false)
	exec("INSERT INTO role_permissions(role_id,permission_id) SELECT 42,id FROM permissions WHERE resource='reporting_outputs' AND action='export'")
	read(false)
	exportAllowed = true
	withheld, err := r.Read(ctx, q, func(ctx context.Context, tx postgres.DBTX, q auth.ReportingRead, i int, loadRows bool) (auth.ReportingSide, error) {
		side, err := resolve(ctx, tx, q, i, loadRows)
		if !loadRows {
			side.ExportAllowed = false
		}
		return side, err
	}, nil)
	require.ErrorIs(t, err, auth.ErrApplicationUnavailable)
	require.Nil(t, withheld)
	read(true)
	exec("DELETE FROM role_permissions WHERE role_id=42 AND permission_id IN (SELECT id FROM permissions WHERE resource='reporting_outputs' AND action='export')")
	read(false)
	q.Access.Operation = "readApplicationDetail"
	q.Action = model.ActionDetail
	read(false)
	q.Access.Operation = "listApplicationAttempts"
	q.Action = model.ActionStatus
	q.Access.Attempts[0].Run = target("runs", "21", "current")
	read(false)
	exec(`INSERT INTO permissions (resource,action) VALUES ('reporting_outputs','status') ON CONFLICT DO NOTHING;
 INSERT INTO role_permissions (role_id,permission_id) SELECT 42,id FROM permissions WHERE resource='reporting_outputs' AND action='status'`)
	data, err = json.Marshal(read(true))
	require.NoError(t, err)
	require.JSONEq(t, `[{"attempt":"current","status":"failed"}]`, string(data))
	q.Access.Operation = "readApplicationSummary"
	q.Action = model.ActionSummary
	q.Access.Attempts = []auth.ApplicationAttempt{attempt, q.Access.Attempts[0]}
	q.Outputs = append(q.Outputs, output)
	read(false)
	q.Access.Attempts[1].Run = target("runs", "22", "later")
	require.Len(t, read(true), 2)
	other := p
	other.Name = "daily-v2"
	next, err := r.Approve(ctx, owner, other)
	require.NoError(t, err)
	q.Outputs[1] = next
	pair := func(allow bool) {
		t.Helper()
		got, err := r.Read(ctx, q, func(ctx context.Context, tx postgres.DBTX, q auth.ReportingRead, i int, loadRows bool) (auth.ReportingSide, error) {
			side, err := resolve(ctx, tx, q, i, loadRows)
			if i == 1 {
				side.Output = next
				side.Policy = other
			}
			return side, err
		}, nil)
		if allow {
			require.NoError(t, err)
			require.Len(t, got, 2)
		} else {
			require.Error(t, err)
			require.Nil(t, got)
		}
	}
	pair(false)
	second := grant(next)
	pair(true)
	revoke(second)
	pair(false)
	q.Access.Attempts = q.Access.Attempts[:1]
	q.Outputs = q.Outputs[:1]
	revoke(assignment)
	read(false)
	grant(output)
	read(true)
	exec("UPDATE queries SET deleted_at=now() WHERE id=17")
	read(false)
	require.Error(t, r.Withdraw(ctx, a, output))
	require.NoError(t, r.Withdraw(ctx, owner, output))
	exec("UPDATE queries SET deleted_at=NULL WHERE id=17")
	read(false)
	var count int
	require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM reporting_outputs o JOIN reporting_output_withdrawals w ON w.output_id=o.id WHERE o.approved_by='member:43' AND w.withdrawn_by='member:43'").Scan(&count))
	require.Equal(t, 1, count)
	_, err = db.Exec(ctx, "DELETE FROM reporting_output_withdrawals")
	require.Error(t, err)
	_, err = db.Exec(ctx, "UPDATE reporting_outputs SET approved_by='changed'")
	require.Error(t, err)
	exec("DELETE FROM pipeline_specs WHERE id=18")
	read(false)
}

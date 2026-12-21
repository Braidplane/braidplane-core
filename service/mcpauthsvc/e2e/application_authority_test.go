package e2e

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/stretchr/testify/require"
)

func TestApplicationProposalRevocation(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	db := e2edb.OpenIsolatedPostgresPool(t, "application proposal")
	txm := postgres.NewTransactionManager(db)
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := db.Exec(ctx, sql, args...)
		require.NoError(t, err)
	}
	exec(`
 INSERT INTO organizations(id,slug,name) VALUES(785,'tenant','Tenant');
 INSERT INTO projects(id,organization_id,slug,name) VALUES(785,785,'sales','Sales');
 INSERT INTO environments(id,organization_id,slug,name) VALUES(785,785,'dev','Dev');
 INSERT INTO project_environments(id,organization_id,project_id,environment_id) VALUES(785,785,785,785);
 INSERT INTO users(id,slug,email,role,verified_at) VALUES(785,'author','author@example.test','user',now());
 INSERT INTO roles(id,organization_id,name,slug) VALUES(785,785,'Empty','empty'),(786,785,'Author','author'),(787,785,'Bindings','bindings');
 INSERT INTO organization_members(id,organization_id,user_id,role_id) VALUES (785,785,785,785);
 INSERT INTO permissions(resource,action) VALUES ('applications','update'),('applications','metadata'),('applications','propose'),
 ('queries','read'),('projects','read'),('datasources','read'),('datasources','update') ON CONFLICT DO NOTHING;
 INSERT INTO role_permissions(role_id,permission_id) SELECT 786,id FROM permissions WHERE resource='applications';
 INSERT INTO role_permissions(role_id,permission_id) SELECT 787,id FROM permissions WHERE (resource,action) IN
 (('queries','read'),('projects','read'),('datasources','read'),('datasources','update'));
 INSERT INTO application_targets(organization_id,project_id,project_environment_id,slug) VALUES(785,785,785,'daily');
 INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id)
 SELECT 785,785,786,'resource','applications',id FROM application_targets;
 INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id)
 VALUES(785,785,787,'organization','organizations',785);
 INSERT INTO credentials(id,organization_id,slug,kind,credential_type,status,encrypted_payload)
 VALUES(785,785,'fixture','static_secret','git','active','synthetic'::bytea);
 INSERT INTO data_sources(id,organization_id,credential_id,slug,name,type,config,is_active)
 VALUES(785,785,785,'repo','Git','git','{}',true),(786,785,785,'ledger','Ledger','git','{}',true);
 INSERT INTO queries(id,data_source_id,slug,name,data) VALUES(785,786,'total','Total','{}');`)
	const operation = "proposeApplication"
	scope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation)
	var grant, job int64
	require.NoError(t, db.QueryRow(ctx, `INSERT INTO mcp_oauth_grants(issuer,audience,client_id,member_id,authentication_version,operation_scope_keys,expires_at)
 SELECT 'https://issuer.example.test','https://resource.example.test','app-client',785,authentication_version,ARRAY[$1::text],now()+interval '1 hour' FROM users WHERE id=785 RETURNING grant_id`, scope).Scan(&grant))
	hash := strings.Repeat("a", 64)
	exec(`INSERT INTO mcp_oauth_credentials(credential_hash,grant_id,kind,redirect_uri,challenge,expires_at) VALUES($1,$2,'access','','',now()+interval '1 hour')`, hash, grant)
	request := map[string]any{"digest": "original", "delegated": true}
	require.NoError(t, db.QueryRow(ctx, `INSERT INTO river_job(kind,queue,args,state,attempt,max_attempts,attempted_at)
 VALUES('application_proposal','application_proposal_delegated',$1::jsonb,'running',1,3,now()) RETURNING id`, request).Scan(&job))
	principal := authorization.DelegatedPrincipal{Organization: "tenant", User: "author", PrincipalID: "member:785"}
	delegated := authorization.WithDelegatedPrincipal(ctx, principal, []string{scope}, func(ctx context.Context, tx postgres.DBTX) error {
		_, err := mcpauth.AuthenticateAccessToken(ctx, tx, "https://issuer.example.test", "https://resource.example.test", hash)
		return err
	})
	delegated = authorization.WithDelegatedCredential(delegated, grant, "https://issuer.example.test", "https://resource.example.test", hash)
	revision, err := authorization.QueuedCredentialRevision(delegated)
	require.NoError(t, err)
	ref := func(kind string, name slug.Slug, id string) authorization.ApplicationTarget {
		return authorization.ApplicationTarget{ID: kind + ":" + id, Target: model.AuthorizationTarget{Kind: kind, Slug: name}}
	}
	a := authorization.ApplicationAccess{
		Operation: operation, Source: authorization.SourceDelegatedUser, Organization: "tenant", User: "author", PrincipalID: principal.PrincipalID,
		OrganizationID: "785", EnvironmentID: "785", CredentialRevision: revision, Project: ref("projects", "sales", "785"), Repository: ref("datasources", "repo", "785"),
		Application: ref("applications", "daily", "1"), Live: []authorization.ApplicationBinding{{Source: ref("datasources", "ledger", "786"), Query: ref("queries", "total", "785")}},
	}
	a.Application.Target.ProjectSlug = "sales"
	a.Application.Target.EnvironmentSlug = "dev"
	a.Environment.Target.EnvironmentSlug = "dev"
	a.Live[0].Query.Target.DataSourceSlug = "ledger"
	policy, err := authorization.New(nil, func(ctx context.Context, org, user, key slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		return authstore.Resolve(ctx, db, org, user, key, target)
	})
	require.NoError(t, err)
	require.NoError(t, a.CheckCurrent(delegated, txm, policy))
	session := a
	session.Source = authorization.SourceSession
	review := authorization.ApplicationReview{Access: a, Digest: "draft", Expires: time.Now().Add(time.Minute)}
	browser := postgres.WithTransactionChecks(ctx)
	require.NoError(t, review.Confirm(delegated, browser, txm, policy, session, "draft"))
	postgres.AddTransactionCheck(browser, func(context.Context, postgres.DBTX) error { return authorization.ErrApplicationUnavailable })
	require.ErrorIs(t, review.Confirm(delegated, browser, txm, policy, session, "draft"), authorization.ErrApplicationUnavailable)
	require.NoError(t, txm.RunInTx(delegated, func(ctx context.Context, tx postgres.DBTX) error {
		return a.SaveProposalDelegation(ctx, tx, job, request)
	}))
	calls := 0
	step := func() error {
		return a.RunProposalStep(ctx, txm, job, request, func(context.Context) error { calls++; return nil })
	}
	require.NoError(t, step())
	request["digest"] = "changed"
	require.Error(t, step())
	request["digest"] = "original"
	exec("UPDATE mcp_oauth_credentials SET expires_at=now()-interval '1 second'")
	require.Error(t, step())
	require.Error(t, a.CheckCurrent(delegated, txm, policy))
	exec("UPDATE mcp_oauth_credentials SET expires_at=now()+interval '1 hour'")
	require.NoError(t, step())
	exec("DELETE FROM role_permissions WHERE role_id=787 AND permission_id IN (SELECT id FROM permissions WHERE resource='queries')")
	require.Error(t, step())
	require.Equal(t, 2, calls)

	// Restore query access so only the application identity changes.
	exec("INSERT INTO role_permissions(role_id,permission_id) SELECT 787,id FROM permissions WHERE resource='queries' AND action='read'")
	require.NoError(t, step())
	exec("UPDATE application_targets SET retired_at=now() WHERE slug='daily'")
	const create = "INSERT INTO application_targets(organization_id,project_id,project_environment_id,slug) VALUES(785,785,785,$1)"
	_, err = db.Exec(ctx, create, "daily")
	require.True(t, postgres.IsUniqueViolation(err, "application_targets_active_slug"), "%v", err)
	require.ErrorIs(t, a.CheckCurrent(delegated, txm, policy), authorization.ErrApplicationUnavailable)

	replacement := a
	replacement.Application.Target.Slug = "daily-next"
	require.NoError(t, db.QueryRow(ctx, create+" RETURNING 'applications:' || id", "daily-next").Scan(&replacement.Application.ID))
	require.ErrorIs(t, replacement.CheckCurrent(delegated, txm, policy), authorization.ErrApplicationUnavailable)
	exec(`INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id)
 SELECT 785,785,786,'resource','applications',id FROM application_targets WHERE slug='daily-next'`)
	require.NoError(t, replacement.CheckCurrent(delegated, txm, policy))
	require.Error(t, step(), "the queued proposal still belongs to the retired application")
	require.Equal(t, 3, calls)
}

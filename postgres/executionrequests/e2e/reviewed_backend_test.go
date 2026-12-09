package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres/executionrequests"
)

func TestReviewedBackendDispatchRequiresExactClaimAndRevisions(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	pool := executionClaimPool(t)
	repo := executionrequests.New()
	_, err := pool.Exec(ctx, `
INSERT INTO organizations(slug,name) VALUES ('reviewed-backend','Reviewed backend'),('unrelated','Unrelated');
INSERT INTO users(slug,email,role,verified_at) VALUES ('browser-reviewer','fixture@example.test','super_admin',now());
INSERT INTO projects(organization_id,slug,name)
SELECT id,'project','Project' FROM organizations;
INSERT INTO credentials(organization_id,slug,kind,credential_type,status,encrypted_payload)
SELECT id,'fixture-key','static_secret','git','active','\x01' FROM organizations;
INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active)
SELECT organization_id,id,'github-source','GitHub source','github','{"repository":{"web_url":"https://github.com/acme/fixture"}}',true FROM credentials;`)
	require.NoError(t, err)

	target := executionrequests.ReviewedBackendTarget{
		Org: "reviewed-backend", Project: "project", Source: "github-source", Credential: "fixture-key",
	}
	var projectRevision time.Time
	require.NoError(t, pool.QueryRow(ctx, `
SELECT p.updated_at, s.updated_at, s.connection_test_revision, c.updated_at
FROM organizations o JOIN projects p ON p.organization_id=o.id
JOIN data_sources s ON s.organization_id=o.id JOIN credentials c ON c.id=s.credential_id WHERE o.slug=$1`, target.Org).
		Scan(&projectRevision, &target.SourceUpdatedAt, &target.ConnectionRevision, &target.CredentialUpdatedAt))
	target.ProjectUpdatedAt = &projectRevision

	newRequest := func(kind string, scoped executionrequests.ReviewedBackendTarget) uuid.UUID {
		t.Helper()
		id := uuid.New()
		deadline := time.Now().Add(2 * time.Minute)
		require.NoError(t, repo.Create(ctx, pool, executionrequests.Request{
			ID: id, OrganizationSlug: target.Org.String(), Kind: kind, RequestCiphertext: []byte("synthetic-envelope"), DeadlineAt: deadline,
		}, deadline.Add(time.Hour)))
		if scoped.Project != "" {
			require.NoError(t, repo.BindUser(ctx, pool, id, target.Org.String(), "browser-reviewer"))
		}
		bound, err := repo.BindReviewedBackend(ctx, pool, id, scoped)
		require.NoError(t, err)
		require.True(t, bound)
		return id
	}
	id := newRequest("reviewed_backend_template_bootstrap", target)
	var claimToken uuid.UUID
	require.NoError(t, pool.QueryRow(ctx, "SELECT claim_token FROM public.claim_execution_request($1,true,true)", id).Scan(&claimToken))

	role := pgx.Identifier{fmt.Sprintf("reviewed_backend_executor_%d", time.Now().UnixNano())}.Sanitize()
	const function = "public.check_reviewed_backend_dispatch(uuid,uuid)"
	_, err = pool.Exec(ctx, "CREATE ROLE "+role+" NOLOGIN")
	require.NoError(t, err)
	_, err = pool.Exec(ctx, "GRANT EXECUTE ON FUNCTION "+function+" TO "+role)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup := context.WithoutCancel(ctx)
		_, err := pool.Exec(cleanup, "REVOKE ALL ON FUNCTION "+function+" FROM "+role)
		require.NoError(t, err)
		_, err = pool.Exec(cleanup, "DROP ROLE "+role)
		require.NoError(t, err)
	})
	for _, table := range []string{"execution_reviewed_backend_targets", "projects", "credentials", "data_sources"} {
		t.Run("worker cannot read "+table, func(t *testing.T) {
			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, tx.Rollback(ctx)) }()
			_, err = tx.Exec(ctx, "SET LOCAL ROLE "+role)
			require.NoError(t, err)
			_, err = tx.Exec(ctx, "SELECT * FROM "+pgx.Identifier{"public", table}.Sanitize()+" LIMIT 0")
			var denied *pgconn.PgError
			require.ErrorAs(t, err, &denied)
			require.Equal(t, "42501", denied.Code)
		})
	}

	for _, test := range []struct {
		name, mutation string
		request, token uuid.UUID
		allowed        bool
	}{
		{name: "matching claim", request: id, token: claimToken, allowed: true},
		{name: "valid lease cannot authorize a different request", request: uuid.New(), token: claimToken},
		{name: "request with wrong lease", request: id, token: uuid.New()},
		{name: "different project revision", request: id, token: claimToken, mutation: "UPDATE projects SET updated_at=updated_at+interval '1 second'"},
		{name: "different source revision", request: id, token: claimToken, mutation: "UPDATE data_sources SET connection_test_revision=connection_test_revision+1"},
		{name: "different source config", request: id, token: claimToken, mutation: "UPDATE data_sources SET config='{}'"},
		{name: "source now read only", request: id, token: claimToken, mutation: "UPDATE data_sources SET read_only=true"},
		{name: "credential replaced", request: id, token: claimToken, mutation: "UPDATE credentials SET updated_at=updated_at+interval '1 second'"},
		{name: "browser account removed", request: id, token: claimToken, mutation: "UPDATE users SET deleted_at=clock_timestamp()"},
		{name: "cancelled request", request: id, token: claimToken, mutation: "UPDATE execution_requests SET cancel_requested_at=clock_timestamp()"},
		{name: "expired lease", request: id, token: claimToken, mutation: "UPDATE execution_requests SET lease_expires_at=clock_timestamp()-interval '1 second'"},
	} {
		t.Run(test.name, func(t *testing.T) {
			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, tx.Rollback(ctx)) }()
			if test.mutation != "" {
				_, err = tx.Exec(ctx, test.mutation)
				require.NoError(t, err)
			}
			_, err = tx.Exec(ctx, "SET LOCAL ROLE "+role)
			require.NoError(t, err)
			allowed, err := repo.CheckReviewedBackendDispatch(ctx, tx, test.request, test.token)
			require.NoError(t, err)
			require.Equal(t, test.allowed, allowed)
		})
	}

	// Cleanup is fixed to the reviewed source and credential even if local attachment failed.
	cleanupTarget := target
	cleanupTarget.Project, cleanupTarget.ProjectUpdatedAt = "", nil
	cleanupID := newRequest("reviewed_backend_template_cleanup", cleanupTarget)
	var cleanupClaimToken uuid.UUID
	require.NoError(t, pool.QueryRow(ctx, "SELECT claim_token FROM public.claim_execution_request($1,true,true)", cleanupID).Scan(&cleanupClaimToken))
	_, err = pool.Exec(ctx, "UPDATE projects SET updated_at=updated_at+interval '1 second'")
	require.NoError(t, err)
	allowed, err := repo.CheckReviewedBackendDispatch(ctx, pool, cleanupID, cleanupClaimToken)
	require.NoError(t, err)
	require.True(t, allowed)
	_, err = pool.Exec(ctx, "UPDATE credentials SET updated_at=updated_at+interval '1 second'")
	require.NoError(t, err)
	allowed, err = repo.CheckReviewedBackendDispatch(ctx, pool, cleanupID, cleanupClaimToken)
	require.NoError(t, err)
	require.False(t, allowed)
}

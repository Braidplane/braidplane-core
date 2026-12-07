package e2e

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/apikeys"
)

type observedAPIKeyMetadata struct {
	apikeys.Repository
	beforeList func(context.Context) error
}

func (repo *observedAPIKeyMetadata) ListByOrganization(ctx context.Context, tx postgres.DBTX,
	org slug.Slug, role *slug.Slug, request model.ListRequest,
) ([]*apikeys.APIKey, error) {
	if repo.beforeList != nil {
		if err := repo.beforeList(ctx); err != nil {
			return nil, err
		}
	}
	return repo.Repository.ListByOrganization(ctx, tx, org, role, request)
}

func checkAPIKeyMetadata(t *testing.T, db *pgxpool.Pool, reader, writer, machine string,
	request func(*testing.T, string, string, string, string, int) string,
	call, legacy mcpFixtureCall, afterResolve *func(context.Context, model.AuthorizationTarget) error, repo *observedAPIKeyMetadata,
) {
	t.Helper()
	const path = "/organizations/first/api-keys"
	const same = "same-role-key"
	const different = "different-role-key"
	const list = "list_api_keys"
	const get = "get_api_key"
	args := func(key string) string { return fmt.Sprintf(`{"path":{"api_key_slug":%q}}`, key) }
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO permissions (resource,action) VALUES ('api_keys','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT role_id,id FROM permissions CROSS JOIN (VALUES (13),(14)) role(role_id) WHERE (resource,action)=('api_keys','read');
INSERT INTO api_keys (id,organization_id,slug,name,token_hash,token_prefix,role_id) VALUES
 (3730,10,'same-role-key','Same role key','synthetic-private-key-hash-3730','safe-3730',13),
 (3731,10,'different-role-key','Different role key','synthetic-private-key-hash-3731','safe-3731',14),
 (3732,20,'same-role-key','Foreign fixture key','synthetic-private-key-hash-3732','safe-3732',23);`)
	t.Cleanup(func() {
		*afterResolve = nil
		repo.beforeList = nil
		_, err := db.Exec(context.WithoutCancel(t.Context()), `UPDATE api_keys SET role_id=13,can_manage_api_keys=true WHERE id=15;
DELETE FROM role_permissions WHERE role_id IN (13,14) AND permission_id IN (SELECT id FROM permissions WHERE (resource,action)=('api_keys','read'));
DELETE FROM api_keys WHERE id BETWEEN 3730 AND 3732;`)
		require.NoError(t, err)
	})

	for _, subject := range []struct {
		token string
		call  mcpFixtureCall
	}{{reader, call}, {machine, legacy}} {
		listed := mcpStructuredResult(t, subject.call(subject.token, list, `{}`, http.StatusOK))
		require.JSONEq(t, request(t, http.MethodGet, path, subject.token, "", http.StatusOK), listed)
		require.Contains(t, listed, same)
		require.NotContains(t, listed, "Foreign fixture key")
		require.NotContains(t, listed, "synthetic-private-key-hash")
		if subject.token == machine {
			require.NotContains(t, listed, different)
		} else {
			require.Contains(t, listed, different)
		}
		limited := mcpStructuredResult(t, subject.call(subject.token, list, `{"query":{"limit":1.0}}`, http.StatusOK))
		require.JSONEq(t, request(t, http.MethodGet, path+"?limit=1", subject.token, "", http.StatusOK), limited)
		metadata := mcpStructuredResult(t, subject.call(subject.token, get, args(same), http.StatusOK))
		require.JSONEq(t, request(t, http.MethodGet, path+"/"+same, subject.token, "", http.StatusOK), metadata)
		require.Contains(t, metadata, `"token_prefix":"safe-3730"`)
		require.NotContains(t, metadata, `"token":`)
		require.NotContains(t, metadata, "synthetic-private-key-hash")
	}
	request(t, http.MethodGet, path+"/"+different, machine, "", http.StatusForbidden)
	requireMCPErrorCode(t, legacy(machine, get, args(different), http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodGet, "/organizations/second/api-keys/"+same, machine, "", http.StatusUnauthorized)
	request(t, http.MethodPost, path, writer, `{}`, http.StatusForbidden)
	request(t, http.MethodDelete, path+"/"+same, machine, "", http.StatusForbidden)

	for _, selection := range []struct{ key, expected string }{
		{same, `{"permissions":[{"resource":"api_keys","action":"read"}]}`},
		{different, `{"permissions":[]}`},
	} {
		result := call(machine, "get_effective_permissions",
			fmt.Sprintf(`{"query":{"target_kind":"api_keys","target_slug":%q}}`, selection.key), http.StatusOK)
		require.JSONEq(t, selection.expected, mcpStructuredResult(t, result))
	}

	exec(`UPDATE api_keys SET can_manage_api_keys=false WHERE id=15`)
	request(t, http.MethodGet, path, machine, "", http.StatusForbidden)
	requireMCPErrorCode(t, legacy(machine, list, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
	exec(`UPDATE api_keys SET can_manage_api_keys=true WHERE id=15`)

	*afterResolve = func(ctx context.Context, _ model.AuthorizationTarget) error {
		_, err := db.Exec(ctx, `UPDATE api_keys SET role_id=14 WHERE id=15`)
		return err
	}
	requireMCPErrorCode(t, legacy(machine, list, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
	*afterResolve = nil
	exec(`UPDATE api_keys SET role_id=13 WHERE id=15`)

	repo.beforeList = func(ctx context.Context) error {
		_, err := db.Exec(ctx, `UPDATE api_keys SET role_id=CASE WHEN id=15 THEN 14 ELSE 13 END WHERE id IN (15,3731)`)
		return err
	}
	listed := mcpStructuredResult(t, legacy(machine, list, "{}", http.StatusOK))
	repo.beforeList = nil
	require.Contains(t, listed, same)
	require.NotContains(t, listed, different)
}

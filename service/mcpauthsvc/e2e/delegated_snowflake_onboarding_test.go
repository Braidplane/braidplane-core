package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/snowflakewif"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkSnowflakeOnboarding(t *testing.T, db *pgxpool.Pool, server *transport.Server, dataSources datasourcessvc.Service, user, writer, machine, native string,
	request func(*testing.T, string, string, string, string, int) string, modern, legacy mcpFixtureCall,
) {
	t.Helper()
	const tool = "get_snowflake_onboarding"
	const source = "snowflake-onboarding-fixture"
	const sibling = "snowflake-onboarding-sibling"
	const path = "/data-sources/" + source + "/snowflake-onboarding"
	const args = `{"path":{"ds_slug":"snowflake-onboarding-fixture"}}`
	const canary = "synthetic-private-snowflake-provider-diagnostic"
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id=3719;
DELETE FROM roles WHERE id=3719;
DELETE FROM snowflake_wif_bindings WHERE data_source_id IN (SELECT id FROM data_sources WHERE slug IN ('snowflake-onboarding-fixture','snowflake-onboarding-sibling'));
DELETE FROM data_sources WHERE slug IN ('snowflake-onboarding-fixture','snowflake-onboarding-sibling');`)
		require.NoError(t, err)
	})
	for _, selection := range []struct{ org, source slug.Slug }{{"first", source}, {"second", source}, {"first", sibling}} {
		_, err := dataSources.Create(t.Context(), selection.org, model.SystemEventActor(), &datasourcessvc.CreateParams{
			Name: "Snowflake identity fixture", Slug: selection.source, Type: model.DataSourceTypeSnowflake,
			ConfigJSON:  []byte(`{"account":"fixture-account","warehouse":"COMPUTE","database":"TEST","schema":"PUBLIC","role":"DEDICATED","wif_objects":[{"name":"ORDERS","privilege":"SELECT"}]}`),
			Credentials: map[string]any{"auth_type": "workload_identity"}, ReadOnly: true,
		})
		require.NoError(t, err)
	}
	_, err := db.Exec(t.Context(), `
INSERT INTO roles (id,organization_id,name,slug) VALUES (3719,10,'Snowflake onboarding reader','snowflake-onboarding-reader');
INSERT INTO permissions (resource,action) VALUES ('datasources','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 3719,id FROM permissions WHERE (resource,action)=('datasources','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member_id,actor.key_id,3719,'resource','datasources',ds.id
FROM data_sources ds CROSS JOIN (VALUES (19,NULL::bigint),(NULL::integer,15)) actor(member_id,key_id)
WHERE ds.organization_id=10 AND ds.slug='snowflake-onboarding-fixture';
UPDATE snowflake_wif_bindings SET state='ready', verified_at=now()
WHERE organization_id=10 AND data_source_id=(SELECT id FROM data_sources WHERE organization_id=10 AND slug='snowflake-onboarding-fixture');`)
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `UPDATE data_sources SET test_error=$1 WHERE organization_id=10 AND slug=$2`, canary, source)
	require.NoError(t, err)

	for _, caller := range []struct {
		token string
		call  mcpFixtureCall
	}{{user, modern}, {machine, legacy}} {
		token, call := caller.token, caller.call
		body := mcpStructuredResult(t, call(token, tool, args, http.StatusOK))
		require.JSONEq(t, request(t, http.MethodGet, "/organizations/first"+path, token, "", http.StatusOK), body)
		require.Contains(t, body, `"identity_state":"ready"`)
		require.Contains(t, body, "/tenant/first/")
		require.Contains(t, body, "GRANT SELECT ON TABLE")
		require.Contains(t, body, "Snowflake connection verification failed")
		require.NotContains(t, body, canary)
		require.Contains(t, call(token, tool, `{"path":{"ds_slug":"snowflake-onboarding-sibling"}}`, http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodGet, "/organizations/first/data-sources/"+sibling+"/snowflake-onboarding", token, "", http.StatusForbidden)
		request(t, http.MethodGet, "/organizations/second"+path, token, "", http.StatusUnauthorized)
	}
	require.Contains(t, request(t, http.MethodGet, "/organizations/first"+path, native, "", http.StatusOK), canary)

	const activationTool = "prepare_snowflake_data_source_activation"
	const activationPath = "/organizations/first/data-sources/" + source + "/activate-snowflake"
	t.Run("workload identity activation requires the current browser review", func(t *testing.T) {
		_, err := db.Exec(t.Context(), `
INSERT INTO permissions(resource,action) VALUES ('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id) SELECT 3719,id FROM permissions WHERE (resource,action)=('datasources','update');
UPDATE snowflake_wif_bindings SET desired=false,state='revoking',verified_at=NULL
WHERE organization_id=10 AND data_source_id=(SELECT id FROM data_sources WHERE organization_id=10 AND slug='snowflake-onboarding-fixture');`)
		require.NoError(t, err)
		request(t, http.MethodGet, activationPath, user, "", http.StatusForbidden)
		requireMCPErrorCode(t, modern(user, activationTool, args, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, modern(writer, activationTool, `{"path":{"ds_slug":"snowflake-onboarding-sibling"}}`, http.StatusOK), "AUTH_FORBIDDEN")
		prepare := func() string {
			t.Helper()
			raw := request(t, http.MethodGet, activationPath, writer, "", http.StatusOK)
			require.JSONEq(t, raw, mcpStructuredResult(t, modern(writer, activationTool, args, http.StatusOK)))
			require.JSONEq(t, raw, mcpStructuredResult(t, legacy(machine, activationTool, args, http.StatusOK)))
			var review api.SnowflakeDataSourceActivationReview
			require.NoError(t, json.Unmarshal([]byte(raw), &review))
			require.Contains(t, review.ReviewUrl, "/orgs/first/data-sources/"+source+"/activate-snowflake/review?review=")
			require.NotContains(t, raw, "fixture-account")
			return fmt.Sprintf(`{"review_digest":%q}`, review.ReviewDigest)
		}
		checkState := func(wantDesired bool) {
			t.Helper()
			var desired, active bool
			require.NoError(t, db.QueryRow(t.Context(), `SELECT w.desired,ds.is_active FROM snowflake_wif_bindings w
JOIN data_sources ds ON ds.id=w.data_source_id WHERE ds.organization_id=10 AND ds.slug=$1`, source).Scan(&desired, &active))
			require.Equal(t, wantDesired, desired)
			require.False(t, active)
		}
		request(t, http.MethodPost, activationPath, browserProofPreviewToken, `{"review_digest":"invalid"}`, http.StatusBadRequest)
		stale := prepare()
		request(t, http.MethodPost, activationPath, writer, stale, http.StatusForbidden)
		request(t, http.MethodPost, activationPath, machine, stale, http.StatusForbidden)
		checkState(false)
		_, err = db.Exec(t.Context(), `UPDATE data_sources SET connection_test_revision=connection_test_revision+1
WHERE organization_id=10 AND slug=$1`, source)
		require.NoError(t, err)
		request(t, http.MethodPost, activationPath, browserProofPreviewToken, stale, http.StatusConflict)
		checkState(false)
		current := prepare()
		request(t, http.MethodPost, activationPath, browserProofPreviewToken, current, http.StatusOK)
		checkState(true)
		request(t, http.MethodPost, activationPath, browserProofPreviewToken, current, http.StatusConflict)
	})

	longIdentifier := strings.Repeat("<", 255)
	grants := make([]snowflakewif.ObjectGrant, 100)
	for i := range grants {
		grants[i] = snowflakewif.ObjectGrant{Name: longIdentifier[:252] + fmt.Sprintf("%03d", i), Privilege: "SELECT"}
	}
	configJSON, err := json.Marshal(map[string]any{
		"account": "fixture-account", "warehouse": longIdentifier, "database": longIdentifier,
		"schema": longIdentifier, "role": longIdentifier, "wif_objects": grants,
	})
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `UPDATE data_sources SET config=$1::jsonb WHERE organization_id=10 AND slug=$2`, configJSON, source)
	require.NoError(t, err)
	rest := request(t, http.MethodGet, "/organizations/first"+path, user, "", http.StatusOK)
	require.Greater(t, len(rest), 600*1024)
	for _, call := range []mcpFixtureCall{modern, legacy} {
		body := mcpStructuredResult(t, call(user, tool, args, http.StatusOK))
		require.JSONEq(t, rest, body)
	}

	server.WithSnowflakeWorkloadIdentity(false)
	t.Cleanup(func() { server.WithSnowflakeWorkloadIdentity(true) })
	require.Contains(t, modern(user, tool, args, http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
	request(t, http.MethodGet, "/organizations/first"+path, user, "", http.StatusNotFound)
	requireMCPErrorCode(t, modern(writer, activationTool, args, http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
	request(t, http.MethodGet, activationPath, writer, "", http.StatusServiceUnavailable)
}

package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	sqlconnector "github.com/Braidplane/braidplane-core/connector/sql"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkQueuedSchemaRefresh(t *testing.T, db *pgxpool.Pool, service datasourcessvc.Service,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair, machineToken string,
	introspect *func(context.Context) (*sqlconnector.Schema, error),
	server *transport.Server, tokens *mcpauthsvc.TokenService,
) {
	t.Helper()
	const path = "/organizations/first/data-sources/queued-schema/schema"
	const tool = "refresh_data_source_schema"
	const args = `{"path":{"ds_slug":"queued-schema"}}`
	params := datasourcee2e.NewPostgresDataSourceParams("queued-schema", "Queued schema")
	params.ConfigJSON = json.RawMessage(`{"host":"queued-schema.example.test","port":5432,"database":"app","ssl_mode":"verify-full"}`)
	_, err := service.Create(t.Context(), "first", model.SystemEventActor(), params)
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `
INSERT INTO roles (id,organization_id,name,slug) VALUES (951,10,'Schema writer','schema-writer');
INSERT INTO permissions (resource,action) VALUES ('datasources','read'),('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 951,id FROM permissions WHERE resource='datasources' AND action IN ('read','update');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member_id, actor.api_key_id, 951, 'resource','datasources', ds.id
FROM data_sources ds CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
WHERE ds.organization_id=10 AND ds.slug='queued-schema';
`)
	require.NoError(t, err)
	user := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
	reader := issueToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
	request(t, http.MethodPost, path, reader, "", http.StatusForbidden)
	modern := newMCPFixtureCall(t, server, tokens)
	requireMCPErrorCode(t, modern(reader, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodPost, strings.Replace(path, "/first/", "/second/", 1), user, "", http.StatusUnauthorized)
	readCache := func(t *testing.T) string {
		t.Helper()
		var cache string
		require.NoError(t, db.QueryRow(t.Context(), `
			SELECT COALESCE(sm.schema_data::text, '')
			FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id = ds.id
			WHERE ds.organization_id = 10 AND ds.slug = 'queued-schema'
		`).Scan(&cache))
		return cache
	}
	worker := consumer.NewDataSourceSchemaImportWorker(service, slog.New(slog.DiscardHandler))
	for _, tc := range []struct {
		name, token string
		revoke      bool
	}{
		{name: "delegated user", token: user},
		{name: "delegated machine revoked before cache publication", token: machineToken, revoke: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			protocol := "2026-07-28"
			if tc.revoke {
				protocol = "2025-11-25"
			}
			call := newMCPFixtureCallForVersion(t, server, tokens, protocol)
			initial := mcpStructuredResult(t, call(tc.token, tool, args, http.StatusOK))
			require.Contains(t, initial, `"enqueued":true`)
			existing := request(t, http.MethodPost, path, tc.token, "", http.StatusAccepted)
			require.Contains(t, existing, `"enqueued":false`)
			require.JSONEq(t, existing, mcpStructuredResult(t, call(tc.token, tool, args, http.StatusOK)))
			job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(t.Context(), `
                SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
                WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug='queued-schema'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			require.True(t, job.Args.Delegated)
			calls := 0
			*introspect = func(ctx context.Context) (*sqlconnector.Schema, error) {
				calls++
				name := "authorized_table"
				if tc.revoke {
					_, err := db.Exec(ctx, `UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1`, oauthflow.HashState(tc.token))
					require.NoError(t, err)
					name = "withheld_table"
				}
				return &sqlconnector.Schema{Tables: []sqlconnector.Table{{Name: name}}}, nil
			}
			t.Cleanup(func() { *introspect = nil })
			before := readCache(t)
			err := worker.Work(t.Context(), job)
			require.Equal(t, 1, calls)
			if tc.revoke {
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
				require.ErrorAs(t, err, new(*river.JobCancelError))
				require.Equal(t, before, readCache(t))
			} else {
				require.NoError(t, err)
				require.Contains(t, request(t, http.MethodGet, path, reader, "", http.StatusOK), "authorized_table")
			}
		})
	}
}

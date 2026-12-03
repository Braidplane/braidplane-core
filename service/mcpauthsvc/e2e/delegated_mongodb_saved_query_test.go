package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func checkDelegatedMongoDBSavedQueries(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, queries queriessvc.Service,
	queryExecutor *queriessvc.ConnectorExecutor, request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const database, marker = "core308query", "saved-mongo-row"
	ctx := t.Context()
	provider, address := openMongoFixture(t, database)
	_, err := provider.Collection("items").InsertMany(ctx, []bson.D{
		{{Key: "rank", Value: 7}, {Key: "marker", Value: marker}},
		{{Key: "rank", Value: 8}, {Key: "marker", Value: "saved-mongo-next"}},
		{{Key: "rank", Value: 1}, {Key: "marker", Value: "filtered-mongo-row"}},
	})
	require.NoError(t, err)
	for _, name := range []string{"replacement", "countreplacement"} {
		_, err = provider.Collection(name).InsertOne(ctx, bson.D{{Key: "marker", Value: "outside-replacement"}})
		require.NoError(t, err)
	}
	require.NoError(t, provider.CreateView(ctx, "unqualified_view", "items", mongo.Pipeline{}))
	credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: "mongodb-saved"},
		CredentialType: credentialssvc.StaticCredentialTypeMongoDB,
		PlaintextJSON:  []byte(`{"username":"root","password":"rootpass"}`),
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
SELECT 10,id,'MongoDB saved','mongodb-saved','mongodb',true,
    '{"host":"127.0.0.1","port":27017,"database":"core308query","auth_database":"admin","allow_private_hosts":true}'
FROM credentials WHERE organization_id=10 AND slug=$1`, credential.Slug)
	require.NoError(t, err)
	for name, statement := range map[string]string{
		"read":          `{"type":"mongodb","operation":"find","collection":"items","filter":{"rank":{"$gte":"{{minimum}}"}},"projection":{"marker":1,"_id":0},"sort":{"rank":1}}`,
		"aggregate":     `{"type":"mongodb","operation":"aggregate","collection":"items","pipeline":[{"$match":{"rank":{"$gte":"{{minimum}}"}}},{"$group":{"_id":"$marker","total":{"$sum":"$rank"}}},{"$sort":{"total":1}}]}`,
		"count":         `{"type":"mongodb","operation":"count_documents","collection":"items","filter":{"rank":{"$gte":7}}}`,
		"view":          `{"type":"mongodb","operation":"find","collection":"unqualified_view"}`,
		"replace":       `{"type":"mongodb","operation":"find","collection":"replacement"}`,
		"count-replace": `{"type":"mongodb","operation":"count_documents","collection":"countreplacement"}`,
		"write":         `{"type":"mongodb","operation":"insert_one","collection":"items","document":{"marker":"unexpected"}}`,
		"write-pipe":    `{"type":"mongodb","operation":"aggregate","collection":"items","pipeline":[{"$out":"replacement"}]}`,
		"join":          `{"type":"mongodb","operation":"aggregate","collection":"items","pipeline":[{"$lookup":{"from":"replacement","as":"joined","pipeline":[]}}]}`,
		"system":        `{"type":"mongodb","operation":"find","collection":"system.views"}`,
	} {
		data, err := json.Marshal(map[string]string{"statement": statement})
		require.NoError(t, err)
		params := &queriessvc.CreateParams{Name: name, Data: data}
		if name == "read" || name == "aggregate" {
			params.Parameters = []*queriessvc.QueryParameter{{Name: "minimum", DataType: queriessvc.ParameterDataTypeInteger, IsRequired: true}}
		}
		_, err = queries.Create(ctx, "first", "mongodb-saved", model.SystemEventActor(), params)
		require.NoError(t, err)
	}
	_, err = db.Exec(ctx, `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'MongoDB saved fixture','mongodb-saved-fixture');
INSERT INTO permissions (resource,action) VALUES ('queries','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
    WHERE r.organization_id=10 AND r.slug='mongodb-saved-fixture' AND p.resource='queries' AND p.action='execute';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource','queries',q.id FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
    JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='mongodb-saved-fixture'
    CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
    WHERE ds.organization_id=10 AND ds.slug='mongodb-saved';`)
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	factory := connector.NewConnectorWithTransportPolicy(connector.NewConnector, true)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, factory, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	pool, err := connector.NewManager(factory, connector.RuntimePoolSettings{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	direct, err := queriessvc.NewLocalConnectorExecutor(pool)
	require.NoError(t, err)
	*queryExecutor = broker
	t.Cleanup(func() {
		*queryExecutor = nil
		require.NoError(t, isolated.Close())
	})
	for _, tc := range []struct {
		name, query, change   string
		machine, noHandoff    bool
		direct                bool
		status                int
		metadata, reads, more int32
	}{
		{name: "allowed_find", status: http.StatusOK, metadata: 1, reads: 1, more: 1},
		{name: "allowed_count", query: "count", machine: true, status: http.StatusOK, metadata: 1, reads: 1},
		{name: "allowed_aggregation", query: "aggregate", status: http.StatusOK, metadata: 1, reads: 1},
		{name: "allowed_find_direct", direct: true, noHandoff: true, status: http.StatusOK, metadata: 1, reads: 1},
		{name: "revoked_before_find_direct", direct: true, noHandoff: true, change: "revoke-metadata", status: http.StatusForbidden, metadata: 1},
		{name: "denied_write", query: "write", status: http.StatusForbidden, noHandoff: true},
		{name: "denied_aggregation_output", query: "write-pipe", status: http.StatusForbidden, noHandoff: true},
		{name: "denied_join", query: "join", status: http.StatusForbidden, noHandoff: true},
		{name: "denied_system_collection", query: "system", status: http.StatusForbidden, noHandoff: true},
		{name: "denied_view", query: "view", status: http.StatusUnprocessableEntity, metadata: 1},
		{name: "missing_collection_uuid", change: "missing-uuid", status: http.StatusUnprocessableEntity, metadata: 1},
		{name: "changed_statement_after_handoff", change: "statement", status: http.StatusForbidden},
		{name: "changed_configuration_after_handoff", change: "database", status: http.StatusForbidden},
		{name: "changed_credential_after_handoff", change: "credential", status: http.StatusForbidden},
		{name: "revoked_before_find", change: "revoke-metadata", status: http.StatusForbidden, metadata: 1},
		{name: "revoked_before_get_more", change: "revoke-read", status: http.StatusForbidden, metadata: 1, reads: 1},
		{name: "revoked_before_aggregation_get_more", query: "aggregate", change: "revoke-read", status: http.StatusForbidden, metadata: 1, reads: 1},
		{name: "revoked_after_count_response", query: "count", change: "revoke-read", status: http.StatusForbidden, metadata: 1, reads: 1},
		{name: "foreign_collection_cursor", change: "foreign-cursor", status: http.StatusUnprocessableEntity, metadata: 1, reads: 1},
		{name: "truncated_response", change: "truncate", status: http.StatusUnprocessableEntity, metadata: 1, reads: 1, more: 1},
		{name: "replaced_collection_before_find", query: "replace", change: "replace", status: http.StatusUnprocessableEntity, metadata: 1, reads: 1},
		{name: "replaced_collection_before_count", query: "count-replace", change: "replace", status: http.StatusUnprocessableEntity, metadata: 1, reads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.direct {
				*queryExecutor = direct
				t.Cleanup(func() { *queryExecutor = broker })
			}
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			query, parameters := tc.query, `{}`
			if query == "" {
				query = "read"
			}
			if query == "read" || query == "aggregate" {
				parameters = `{"parameters":{"minimum":7}}`
			}
			token := issueToken(t, tc.machine)
			revoke := func() {
				if _, err := db.Exec(ctx, `UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1`, oauthflow.HashState(token)); err != nil {
					t.Errorf("revoke MongoDB fixture grant: %v", err)
				}
			}
			var metadata, reads, more atomic.Int32
			port, connections := proxyMongo(t, ctx, address, func(name string, command bson.Raw, reply []byte) []byte {
				switch name {
				case "listCollections":
					metadata.Add(1)
					assert.Equal(t, database, command.Lookup("$db").StringValue())
					if tc.change == "revoke-metadata" {
						revoke()
					}
					if tc.change == "missing-uuid" {
						assert.Contains(t, string(reply), "uuid\x00")
						return bytes.Replace(reply, []byte("uuid\x00"), []byte("none\x00"), 1)
					}
					if tc.change == "replace" {
						name := "replacement"
						if query == "count-replace" {
							name = "countreplacement"
						}
						assert.Equal(t, name, command.Lookup("filter", "name").StringValue())
						if err := provider.Collection(name).Drop(ctx); err != nil {
							t.Errorf("drop synthetic collection: %v", err)
						} else if err := provider.CreateView(ctx, name, "items", mongo.Pipeline{}); err != nil {
							t.Errorf("replace synthetic collection with view: %v", err)
						}
					}
				case "find", "aggregate":
					reads.Add(1)
					assert.Equal(t, database, command.Lookup("$db").StringValue())
					subtype, id, ok := command.Lookup("collectionUUID").BinaryOK()
					assert.True(t, ok)
					assert.Equal(t, bson.TypeBinaryUUID, subtype)
					assert.Len(t, id, 16)
					if query == "read" {
						assert.EqualValues(t, 7, command.Lookup("filter", "rank", "$gte").AsInt64())
					}
					if query == "aggregate" {
						assert.Equal(t, "aggregate", name)
						pipeline := command.Lookup("pipeline").Array()
						assert.EqualValues(t, 7, pipeline.Index(0).Document().Lookup("$match", "rank", "$gte").AsInt64())
						assert.EqualValues(t, 301, pipeline.Index(3).Document().Lookup("$limit").AsInt64())
					}
					switch tc.change {
					case "revoke-read":
						revoke()
					case "foreign-cursor":
						assert.Contains(t, string(reply), database+".items")
						return bytes.Replace(reply, []byte(database+".items"), []byte(database+".alien"), 1)
					case "replace":
						assert.Equal(t, "CollectionUUIDMismatch", mongoFixtureCommand(reply).Lookup("codeName").StringValue())
					}
				case "getMore":
					more.Add(1)
					assert.Equal(t, database, command.Lookup("$db").StringValue())
					assert.Equal(t, "items", command.Lookup("collection").StringValue())
					if tc.change == "truncate" {
						return reply[:len(reply)/2]
					}
				}
				return reply
			})
			_, err := db.Exec(ctx, `UPDATE data_sources SET config=config || jsonb_build_object('port',$1::int,'database',$2::text),
    connection_test_revision=connection_test_revision+1 WHERE organization_id=10 AND slug='mongodb-saved'`, port, database)
			require.NoError(t, err)
			processed := make(chan error, 1)
			if !tc.noHandoff {
				go func() {
					select {
					case id := <-dispatch:
						if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
							processed <- err
							return
						}
						var kind string
						err := db.QueryRow(ctx, "SELECT kind FROM execution_requests WHERE id=$1", id.String()).Scan(&kind)
						if err == nil {
							assert.Equal(t, "delegated_mongodb_saved_query", kind)
							switch tc.change {
							case "statement":
								_, err = db.Exec(ctx, `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb(replace(data->>'statement','items','replacement'))),
    updated_at=updated_at+interval '1 second' WHERE slug='read' AND data_source_id=(SELECT id FROM data_sources WHERE slug='mongodb-saved' AND organization_id=10)`)
							case "database":
								_, err = db.Exec(ctx, `UPDATE data_sources SET config=config || '{"database":"other"}'::jsonb WHERE organization_id=10 AND slug='mongodb-saved'`)
							case "credential":
								_, err = db.Exec(ctx, `UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE organization_id=10 AND slug=$1`, credential.Slug)
							}
						}
						if err == nil {
							_, err = isolated.Process(ctx, id)
						}
						processed <- err
					case <-ctx.Done():
						processed <- ctx.Err()
					}
				}()
			}
			history := func() int {
				t.Helper()
				var count int
				require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM query_executions e JOIN queries q ON q.id=e.query_id
JOIN data_sources ds ON ds.id=q.data_source_id WHERE ds.organization_id=10 AND ds.slug='mongodb-saved' AND q.slug=$1`, query).Scan(&count))
				return count
			}
			before := history()
			response := request(t, http.MethodPost, "/organizations/first/data-sources/mongodb-saved/queries/"+query+"/execute", token, parameters, tc.status)
			if tc.direct && tc.status == http.StatusForbidden {
				require.Contains(t, response, "MCP_DELEGATION_CHANGED")
			}
			if tc.noHandoff {
				require.Empty(t, dispatch)
			} else {
				require.NoError(t, <-processed)
			}
			if tc.change == "statement" {
				_, err = db.Exec(ctx, `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb(replace(data->>'statement','replacement','items')))
WHERE slug='read' AND data_source_id=(SELECT id FROM data_sources WHERE slug='mongodb-saved' AND organization_id=10)`)
				require.NoError(t, err)
			}
			switch {
			case tc.status != http.StatusOK:
				require.NotContains(t, response, marker)
				require.Equal(t, before, history())
			case query == "read" || query == "aggregate":
				require.Contains(t, response, marker)
				require.Contains(t, response, "saved-mongo-next")
				if query == "aggregate" {
					require.Contains(t, response, `"total":7`)
					require.Contains(t, response, `"total":8`)
				}
				require.Equal(t, before+1, history())
			default:
				require.JSONEq(t, `2`, mongoSavedQueryDocumentCount(t, response))
				require.Equal(t, before+1, history())
			}
			require.NotContains(t, response, "rootpass")
			require.NotContains(t, response, "filtered-mongo-row")
			if tc.metadata == 0 {
				require.Zero(t, connections.Load())
			}
			require.Equal(t, tc.metadata, metadata.Load())
			require.Equal(t, tc.reads, reads.Load())
			if tc.status == http.StatusOK && (query == "read" || query == "aggregate") {
				require.Positive(t, more.Load())
			} else {
				require.Equal(t, tc.more, more.Load())
			}
		})
	}
}

func mongoSavedQueryDocumentCount(t *testing.T, response string) string {
	t.Helper()
	var result struct {
		Payload struct {
			Count json.RawMessage `json:"document_count"`
		} `json:"payload"`
	}
	require.NoError(t, json.Unmarshal([]byte(response), &result))
	return string(result.Payload.Count)
}

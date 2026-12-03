package e2e

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/wiremessage"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/depsports"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

const mongoSchemaFixtureDatabase = "core308mongo"

func openMongoFixture(t *testing.T, database string) (*mongo.Database, string) {
	t.Helper()
	address := net.JoinHostPort("127.0.0.1", strconv.Itoa(depsports.MongoConnectorPort()))
	client, err := mongo.Connect(options.Client().SetHosts([]string{address}).SetDirect(true).
		SetAuth(options.Credential{AuthSource: "admin", Username: "root", Password: "rootpass"}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Disconnect(context.WithoutCancel(t.Context()))) })
	return client.Database(database), address
}

func checkDelegatedMongoDBSchema(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, schemaJobs producer.DataSourceSchemaImportProducer,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	ctx := t.Context()
	provider, address := openMongoFixture(t, mongoSchemaFixtureDatabase)
	documents := []bson.D{
		{{Key: "qualified_mongo_id", Value: 1}}, {{Key: "qualified_mongo_id", Value: 2}},
	}
	_, err := provider.Collection("items").InsertMany(ctx, documents)
	require.NoError(t, err)
	require.NoError(t, provider.CreateView(ctx, "excluded_view", "items", mongo.Pipeline{}))

	credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: "mongodb-schema"},
		CredentialType: credentialssvc.StaticCredentialTypeMongoDB,
		PlaintextJSON:  []byte(`{"username":"root","password":"rootpass"}`),
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
SELECT 10,id,'MongoDB schema','mongodb-schema','mongodb',true,'{}' FROM credentials WHERE organization_id=10 AND slug=$1`, credential.Slug)
	require.NoError(t, err)
	_, err = db.Exec(ctx, `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'MongoDB schema fixture','mongodb-schema-fixture');
INSERT INTO permissions (resource,action) VALUES ('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
    WHERE r.organization_id=10 AND r.slug='mongodb-schema-fixture' AND p.resource='datasources' AND p.action='update';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource','datasources',ds.id FROM data_sources ds
    JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='mongodb-schema-fixture'
    CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
    WHERE ds.organization_id=10 AND ds.slug='mongodb-schema';`)
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, connector.NewConnectorWithTransportPolicy(connector.NewConnector, true), logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, isolated.Close()) })
	service, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, stack.Credentials,
		datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission,
		nil, eventtest.NewProducer(nil), schemaJobs, datasourcessvc.ServiceConfig{SchemaIntrospectionExecutor: broker})
	require.NoError(t, err)
	worker := consumer.NewDataSourceSchemaImportWorker(service, logger)
	for _, tc := range []struct {
		name                             string
		ready, machine, lost, noProvider bool
		change                           string
	}{
		{name: "allowed_user", ready: true},
		{name: "allowed_machine", ready: true, machine: true},
		{name: "credential_changed_before_claim", change: "credential", lost: true, noProvider: true},
		{name: "database_changed_before_claim", change: "database", lost: true, noProvider: true},
		{name: "revoked_before_claim", change: "before-claim", lost: true, noProvider: true},
		{name: "revoked_during_authentication", change: "during-authentication", lost: true},
		{name: "revoked_before_get_more", change: "after-sample", lost: true},
		{name: "foreign_cursor", change: "foreign-cursor"},
		{name: "foreign_collection_cursor", change: "foreign-collection"},
		{name: "missing_cursor_id", change: "missing-cursor-id"},
		{name: "truncated_sample_page", change: "truncated-page"},
		{name: "missing_collection_uuid", change: "missing-uuid"},
		{name: "replaced_collection_before_count", change: "replace-before-count"},
		{name: "replaced_collection_before_sample", change: "replace-before-sample"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			token := issueToken(t, tc.machine)
			revoke := func() error {
				_, err := db.Exec(ctx, `UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1`, oauthflow.HashState(token))
				return err
			}
			replace := func() {
				if err := provider.Collection("items").Drop(ctx); err != nil {
					t.Errorf("drop synthetic collection: %v", err)
					return
				}
				if err := provider.CreateView(ctx, "items", "unexpected_items", mongo.Pipeline{}); err != nil {
					t.Errorf("replace synthetic collection with view: %v", err)
				}
			}
			if strings.HasPrefix(tc.change, "replace-before-") {
				t.Cleanup(func() {
					cleanupCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
					defer stop()
					require.NoError(t, provider.Collection("items").Drop(cleanupCtx))
					_, err := provider.Collection("items").InsertMany(cleanupCtx, documents)
					require.NoError(t, err)
				})
			}
			var counts, samples, pages, cleanup, pings atomic.Int32
			var authObserved atomic.Bool
			port, connections := proxyMongo(t, ctx, address, func(name string, command bson.Raw, reply []byte) []byte {
				switch {
				case name == "saslStart" || name == "saslContinue":
					assert.Equal(t, "admin", command.Lookup("$db").StringValue())
					if !authObserved.Swap(true) && tc.change == "during-authentication" {
						if err := revoke(); err != nil {
							t.Errorf("revoke MongoDB fixture grant: %v", err)
						}
					}
				case name == "ping":
					pings.Add(1)
				case name == "killCursors" || name == "endSessions":
					cleanup.Add(1)
				case name == "listCollections":
					switch tc.change {
					case "missing-uuid":
						assert.Contains(t, string(reply), "uuid\x00")
						return bytes.Replace(reply, []byte("uuid\x00"), []byte("none\x00"), 1)
					case "replace-before-count":
						replace()
					}
				case name == "aggregate" && !bytes.Contains(command, []byte("$sample\x00")):
					counts.Add(1)
					assertMongoSchemaCollectionUUID(t, command)
					switch tc.change {
					case "replace-before-count":
						assert.Equal(t, "CollectionUUIDMismatch", mongoFixtureCommand(reply).Lookup("codeName").StringValue())
					case "replace-before-sample":
						replace()
					}
				case name == "aggregate" && bytes.Contains(command, []byte("$sample\x00")):
					samples.Add(1)
					assertMongoSchemaCollectionUUID(t, command)
					switch tc.change {
					case "after-sample":
						if err := revoke(); err != nil {
							t.Errorf("revoke MongoDB fixture grant: %v", err)
						}
					case "foreign-cursor":
						assert.Contains(t, string(reply), mongoSchemaFixtureDatabase+".items")
						return bytes.Replace(reply, []byte(mongoSchemaFixtureDatabase+".items"), []byte("core308other.items"), 1)
					case "foreign-collection":
						assert.Contains(t, string(reply), mongoSchemaFixtureDatabase+".items")
						return bytes.Replace(reply, []byte(mongoSchemaFixtureDatabase+".items"), []byte(mongoSchemaFixtureDatabase+".alien"), 1)
					case "replace-before-sample":
						assert.Equal(t, "CollectionUUIDMismatch", mongoFixtureCommand(reply).Lookup("codeName").StringValue())
					case "missing-cursor-id":
						assert.Contains(t, string(reply), "\x12id\x00")
						return bytes.Replace(reply, []byte("\x12id\x00"), []byte("\x12xx\x00"), 1)
					}
				case name == "getMore" && command.Lookup("collection").StringValue() == "items":
					pages.Add(1)
					assert.Equal(t, mongoSchemaFixtureDatabase, command.Lookup("$db").StringValue())
					if tc.change == "truncated-page" {
						return reply[:len(reply)/2]
					}
				}
				return reply
			})
			_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_build_object('host','127.0.0.1','port',$1::int,
                'database',$2::text,'auth_database','admin','allow_private_hosts',true), connection_test_revision=connection_test_revision+1
                WHERE organization_id=10 AND slug='mongodb-schema'`, port, mongoSchemaFixtureDatabase)
			require.NoError(t, err)
			cache := func() (string, string, string) {
				t.Helper()
				var data, status, failure string
				require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(sm.schema_data::text,''), ds.schema_import_status, coalesce(ds.schema_import_error_message,'')
FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id=ds.id WHERE ds.organization_id=10 AND ds.slug='mongodb-schema'`).Scan(&data, &status, &failure))
				return data, status, failure
			}
			before, _, _ := cache()
			request(t, http.MethodPost, "/organizations/first/data-sources/mongodb-schema/schema", token, "", http.StatusAccepted)
			job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(ctx, `SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug='mongodb-schema'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			require.True(t, job.Args.Delegated && job.Args.Provider != nil && job.Args.Provider.MongoDB)
			require.NotContains(t, string(job.EncodedArgs), "rootpass")
			processed := make(chan error, 1)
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
						assert.Equal(t, "delegated_mongodb_schema_introspection", kind)
						switch tc.change {
						case "credential":
							_, err = db.Exec(ctx, `UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE organization_id=10 AND slug=$1`, credential.Slug)
						case "database":
							_, err = db.Exec(ctx, `UPDATE data_sources SET config=config || '{"database":"other"}'::jsonb WHERE organization_id=10 AND slug='mongodb-schema'`)
						case "before-claim":
							err = revoke()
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
			err = worker.Work(ctx, job)
			require.NoError(t, <-processed)
			if tc.lost {
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			} else {
				require.NoError(t, err)
			}
			after, status, failure := cache()
			if tc.ready {
				require.Equal(t, "ready", status, "%s. Saw %d samples and %d page requests", failure, samples.Load(), pages.Load())
				require.Contains(t, after, "qualified_mongo_id")
				require.NotContains(t, after, "excluded_view")
				require.EqualValues(t, 1, samples.Load())
				require.Positive(t, pages.Load())
			} else {
				require.Equal(t, "failed", status)
				require.Equal(t, before, after)
			}
			switch {
			case tc.noProvider:
				require.Zero(t, connections.Load())
			case tc.change == "during-authentication":
				require.True(t, authObserved.Load())
				require.Zero(t, pings.Load())
				require.Zero(t, samples.Load())
			case tc.change == "missing-uuid":
				require.Zero(t, counts.Load())
				require.Zero(t, samples.Load())
			case tc.change == "replace-before-count":
				require.EqualValues(t, 1, counts.Load())
				require.Zero(t, samples.Load())
			default:
				require.EqualValues(t, 1, counts.Load())
				require.EqualValues(t, 1, samples.Load())
			}
			if tc.change == "after-sample" || tc.change == "foreign-cursor" || tc.change == "foreign-collection" {
				require.Zero(t, pages.Load())
				require.Zero(t, cleanup.Load())
			}
			if tc.change == "truncated-page" {
				require.EqualValues(t, 1, pages.Load())
			}
		})
	}
}

func assertMongoSchemaCollectionUUID(t *testing.T, command bson.Raw) {
	t.Helper()
	assert.Equal(t, mongoSchemaFixtureDatabase, command.Lookup("$db").StringValue())
	assert.Equal(t, "items", command.Lookup("aggregate").StringValue())
	subtype, id, ok := command.Lookup("collectionUUID").BinaryOK()
	assert.True(t, ok)
	assert.Equal(t, bson.TypeBinaryUUID, subtype)
	assert.Len(t, id, 16)
}

func proxyMongo(t *testing.T, ctx context.Context, address string, response func(string, bson.Raw, []byte) []byte) (int, *atomic.Int32) {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	connections := &atomic.Int32{}
	done := make(chan struct{})
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
	go func() {
		defer close(done)
		var group sync.WaitGroup
		defer group.Wait()
		for {
			client, err := listener.Accept()
			if err != nil {
				return
			}
			connections.Add(1)
			group.Go(func() {
				defer func() { _ = client.Close() }()
				provider, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
				if err != nil {
					return
				}
				defer func() { _ = provider.Close() }()
				stop := context.AfterFunc(ctx, func() { _ = client.Close(); _ = provider.Close() })
				defer stop()
				for {
					request := mongoFixtureMessage(client)
					if request == nil {
						return
					}
					if _, err := provider.Write(request); err != nil {
						return
					}
					reply := mongoFixtureMessage(provider)
					if reply == nil {
						return
					}
					length := len(reply)
					if cmd := mongoFixtureCommand(request); cmd != nil {
						first, err := cmd.IndexErr(0)
						if err == nil {
							reply = response(first.Key(), cmd, reply)
						}
					}
					if _, err := client.Write(reply); err != nil || len(reply) != length {
						return
					}
				}
			})
		}
	}()
	return port, connections
}

func mongoFixtureMessage(conn net.Conn) []byte {
	var header [16]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return nil
	}
	size := int(binary.LittleEndian.Uint32(header[:4]))
	if size < len(header) || size > 17<<20 {
		return nil
	}
	message := make([]byte, size)
	copy(message, header[:])
	if _, err := io.ReadFull(conn, message[len(header):]); err != nil {
		return nil
	}
	return message
}

func mongoFixtureCommand(message []byte) bson.Raw {
	_, _, _, op, body, ok := wiremessage.ReadHeader(message)
	if !ok || op != wiremessage.OpMsg {
		return nil
	}
	_, body, ok = wiremessage.ReadMsgFlags(body)
	if !ok {
		return nil
	}
	section, body, ok := wiremessage.ReadMsgSectionType(body)
	if !ok || section != wiremessage.SingleDocument {
		return nil
	}
	doc, _, _ := wiremessage.ReadMsgSectionSingleDocument(body)
	return bson.Raw(doc)
}

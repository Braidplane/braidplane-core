package e2e

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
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
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkQueuedMongoRead(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service,
	webhookCipher crypto.CredentialCipher, queuedExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const pipelineID = 9947
	const source, database = "mongodb-queued", "core308mongoread"
	const path = "/organizations/first/projects/visible/environments/queued-mongodb-queued-qa/pipelines/queued-mongodb-queued-read:execute"
	const read = `{"type":"mongodb","operation":"find","collection":"items","filter":{"rank":{"$gte":1}},"sort":{"rank":1},"limit":2}`
	const replayRead = `{"type":"mongodb","operation":"find","collection":"items","filter":{"rank":{"$gte":"{{count}}"}},"sort":{"rank":1},"limit":2}`
	provider, address := openMongoFixture(t, database)
	_, err := provider.Collection("items").InsertMany(t.Context(), []bson.D{
		{{Key: "rank", Value: 1}, {Key: "marker", Value: "first-row"}},
		{{Key: "rank", Value: 2}, {Key: "marker", Value: "second-row"}},
		{{Key: "rank", Value: 3}, {Key: "marker", Value: "other-row"}},
	})
	require.NoError(t, err)
	_, err = provider.Collection("large").InsertMany(t.Context(), []bson.D{
		{{Key: "rank", Value: 1}, {Key: "marker", Value: strings.Repeat("x", 100<<10)}},
		{{Key: "rank", Value: 2}, {Key: "marker", Value: "other-row"}},
	})
	require.NoError(t, err)
	require.NoError(t, provider.CreateView(t.Context(), "unqualified_view", "items", mongo.Pipeline{}))
	credential, err := stack.Credentials.CreateStaticSecret(t.Context(), credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: source},
		CredentialType: credentialssvc.StaticCredentialTypeMongoDB,
		PlaintextJSON:  []byte(`{"username":"root","password":"rootpass"}`),
	})
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,read_only,config)
        SELECT 10,id,'MongoDB queued read',$1,'mongodb',true,false,
            jsonb_build_object('host','127.0.0.1','port',27017,'database',$2::text,'auth_database','admin','allow_private_hosts',true)
        FROM credentials WHERE organization_id=10 AND slug=$3`, source, database, credential.Slug)
	require.NoError(t, err)
	seedQueuedReadPipeline(t, db, pipelineID, model.DataSourceTypeMongoDB, source, source, "mongodb", read)
	replay := newQueuedReadReplayFixture(t, db, webhooks, webhookCipher, pipelineID, source, "mongodb", replayRead)
	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	control, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, connector.NewConnectorWithTransportPolicy(connector.NewConnector, true), logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	previous := *queuedExecutor
	*queuedExecutor = control
	t.Cleanup(func() {
		*queuedExecutor = previous
		require.NoError(t, isolated.Close())
		require.NoError(t, control.Close())
	})
	worker := consumer.NewPipelineRunExecutionWorker(pipelines, logger)
	for _, viaReplay := range []bool{false, true} {
		for _, tc := range []struct {
			name, status         string
			handoff              bool
			metadata, reads, get int32
			kills                int32
		}{
			{"find", "succeeded", true, 1, 1, 1, 0},
			{"count", "succeeded", true, 1, 1, 0, 0},
			{"aggregate", "succeeded", true, 1, 1, 1, 0},
			{"join", "canceled", false, 0, 0, 0, 0},
			{"mutation", "canceled", false, 0, 0, 0, 0},
			{"view", "failed", true, 1, 0, 0, 0},
			{"missing-uuid", "failed", true, 1, 0, 0, 0},
			{"collection-replaced", "failed", true, 1, 1, 0, 0},
			{"changed-config-at-claim", "canceled", true, 0, 0, 0, 0},
			{"changed-credential-at-claim", "canceled", true, 0, 0, 0, 0},
			{"revoked-after-metadata", "canceled", true, 1, 0, 0, 0},
			{"revoked-before-get-more", "canceled", true, 1, 1, 0, 0},
			{"revoked-during-final-batch", "canceled", true, 1, 1, 1, 0},
			{"changed-cursor-namespace", "failed", true, 1, 1, 0, 0},
			{"changed-cursor-id", "failed", true, 1, 1, 1, 0},
			{"truncated-batch", "failed", true, 1, 1, 1, 0},
			{"authorized-cleanup", "failed", true, 1, 1, 0, 1},
			{"revoked-before-cleanup", "canceled", true, 1, 1, 0, 0},
		} {
			mode := "manual"
			if viaReplay {
				mode = "replay"
			}
			t.Run(mode+"-"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				token := issueToken(t, viaReplay)
				statement, queryID := read, int64(pipelineID)
				if viaReplay {
					statement, queryID = replayRead, pipelineID+100
				}
				collection, operation := "items", "find"
				switch tc.name {
				case "count":
					operation = "aggregate"
					statement = `{"type":"mongodb","operation":"count_documents","collection":"items","filter":{"rank":{"$gte":1}}}`
				case "aggregate":
					operation = "aggregate"
					statement = `{"type":"mongodb","operation":"aggregate","collection":"items","pipeline":[{"$match":{"rank":{"$gte":1}}},{"$group":{"_id":null,"n":{"$sum":1}}}]}`
				case "join":
					statement = `{"type":"mongodb","operation":"aggregate","collection":"items","pipeline":[{"$lookup":{"from":"large","as":"joined","pipeline":[]}}]}`
				case "mutation":
					statement = `{"type":"mongodb","operation":"insert_one","collection":"items","document":{"rank":0}}`
				case "view":
					collection = "unqualified_view"
					statement = `{"type":"mongodb","operation":"find","collection":"unqualified_view"}`
				case "collection-replaced":
					collection = "replacement-" + mode
					_, err := provider.Collection(collection).InsertOne(ctx, bson.D{{Key: "marker", Value: "original"}})
					require.NoError(t, err)
					statement = fmt.Sprintf(`{"type":"mongodb","operation":"find","collection":%q}`, collection)
				case "authorized-cleanup", "revoked-before-cleanup":
					collection = "large"
					statement = `{"type":"mongodb","operation":"find","collection":"large","sort":{"rank":1}}`
				}
				revoke := func() {
					_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
					assert.NoError(t, err)
				}
				var metadata, reads, more, kills atomic.Int32
				var cursorID atomic.Int64
				port, connections := proxyMongo(t, ctx, address, func(name string, command bson.Raw, reply []byte) []byte {
					switch name {
					case "listCollections":
						metadata.Add(1)
						assert.Equal(t, database, command.Lookup("$db").StringValue())
						assert.Equal(t, collection, command.Lookup("filter", "name").StringValue())
						switch tc.name {
						case "revoked-after-metadata":
							revoke()
						case "missing-uuid":
							assert.Contains(t, string(reply), "uuid\x00")
							return bytes.Replace(reply, []byte("uuid\x00"), []byte("none\x00"), 1)
						case "collection-replaced":
							if assert.NoError(t, provider.Collection(collection).Drop(ctx)) {
								_, err := provider.Collection(collection).InsertOne(ctx, bson.D{{Key: "marker", Value: "replacement"}})
								assert.NoError(t, err)
							}
						}
					case "find", "aggregate":
						reads.Add(1)
						assert.Equal(t, operation, name)
						assert.Equal(t, collection, command.Lookup(name).StringValue())
						assert.Equal(t, database, command.Lookup("$db").StringValue())
						subtype, id, valid := command.Lookup("collectionUUID").BinaryOK()
						assert.True(t, valid)
						assert.Equal(t, bson.TypeBinaryUUID, subtype)
						assert.Len(t, id, 16)
						if tc.name == "find" && viaReplay {
							assert.EqualValues(t, 1, command.Lookup("filter", "rank", "$gte").AsInt64())
						}
						response := mongoFixtureCommand(reply)
						if tc.name == "collection-replaced" {
							assert.Equal(t, "CollectionUUIDMismatch", response.Lookup("codeName").StringValue())
							return reply
						}
						cursorID.Store(response.Lookup("cursor", "id").Int64())
						switch tc.name {
						case "revoked-before-get-more", "revoked-before-cleanup":
							revoke()
						case "changed-cursor-namespace":
							return bytes.Replace(reply, []byte(database+".items"), []byte(database+".alien"), 1)
						}
					case "getMore":
						more.Add(1)
						assert.Equal(t, database, command.Lookup("$db").StringValue())
						assert.Equal(t, collection, command.Lookup("collection").StringValue())
						assert.Equal(t, cursorID.Load(), command.Lookup("getMore").Int64())
						switch tc.name {
						case "changed-cursor-id":
							return replaceMongoFixtureCursorID(t, reply)
						case "truncated-batch":
							return reply[:len(reply)/2]
						case "revoked-during-final-batch":
							revoke()
						}
					case "killCursors":
						kills.Add(1)
						assert.Equal(t, database, command.Lookup("$db").StringValue())
						assert.Equal(t, collection, command.Lookup("killCursors").StringValue())
						ids, err := command.Lookup("cursors").Array().Values()
						if assert.NoError(t, err) && assert.Len(t, ids, 1) {
							assert.Equal(t, cursorID.Load(), ids[0].Int64())
						}
					}
					return reply
				})
				_, err := db.Exec(ctx, `
UPDATE data_sources SET config=config || jsonb_build_object('port',$1::int,'database',$2::text),
    connection_test_revision=connection_test_revision+1 WHERE organization_id=10 AND slug=$3;
UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb($4::text)) WHERE id=$5;`,
					pgx.QueryExecModeSimpleProtocol, port, database, source, statement, queryID)
				require.NoError(t, err)
				releases := func() int {
					var count int
					require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM events WHERE organization_id=10 AND entity_slug=$1
                        AND entity_type='data_source' AND event_class='security_audit' AND action='read'
                        AND metadata->>'operation'='runtime' AND metadata->>'outcome'='released'`, source).Scan(&count))
					return count
				}
				before := releases()
				run := mode + "-" + tc.name
				var jobID int64
				var work func() error
				if viaReplay {
					job := replay.enqueue(t, run, token, false, request)
					jobID, work = job.ID, func() error { return replay.worker.Work(ctx, job) }
				} else {
					request(t, http.MethodPost, path, token, `{"run_slug":"`+run+`"}`, http.StatusAccepted)
					job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
					require.NoError(t, db.QueryRow(ctx, `UPDATE river_job job SET state='running' FROM pipeline_runs run
                        WHERE run.worker_job_id=job.id AND run.project_environment_id=$1 AND run.run_slug=$2 RETURNING job.id,job.args,job.queue`, pipelineID, run).
						Scan(&job.ID, &job.EncodedArgs, &job.Queue))
					require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
					jobID, work = job.ID, func() error { return worker.Work(ctx, job) }
				}
				var workErr error
				if tc.handoff {
					done := make(chan error, 1)
					go func() { done <- work() }()
					select {
					case err := <-done:
						var timeline string
						require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&timeline))
						t.Fatalf("run stopped before MongoDB handoff: %v\n%s", err, timeline)
					case <-ctx.Done():
						t.Fatal("run did not dispatch to the MongoDB executor")
					case id := <-dispatch:
						require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
						var sourceSlug string
						var readOnly bool
						require.NoError(t, db.QueryRow(ctx, `SELECT ds.slug,target.read_only FROM execution_pipeline_connector_targets target
                            JOIN data_sources ds ON ds.id=target.source_id WHERE target.request_id=$1 AND target.job_id=$2`, id, jobID).Scan(&sourceSlug, &readOnly))
						require.Equal(t, source, sourceSlug)
						require.False(t, readOnly)
						switch tc.name {
						case "changed-config-at-claim":
							_, err := db.Exec(ctx, `UPDATE data_sources SET config=config || '{"database":"other"}' WHERE organization_id=10 AND slug=$1`, source)
							require.NoError(t, err)
						case "changed-credential-at-claim":
							_, err := db.Exec(ctx, "UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE organization_id=10 AND slug=$1", credential.Slug)
							require.NoError(t, err)
						}
						_, err := isolated.Process(ctx, id)
						require.NoError(t, err)
					}
					workErr = <-done
				} else {
					workErr = work()
				}
				if tc.status == "canceled" {
					require.ErrorIs(t, workErr, authorization.ErrQueuedAuthorityLost)
				} else {
					require.NoError(t, workErr)
				}
				var status, timeline string
				require.NoError(t, db.QueryRow(ctx, "SELECT status,timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&status, &timeline))
				require.Equal(t, tc.status, status, timeline)
				require.NotContains(t, timeline, "rootpass")
				require.Equal(t, tc.metadata, metadata.Load())
				require.Equal(t, tc.reads, reads.Load())
				require.Equal(t, tc.get, more.Load())
				require.Equal(t, tc.kills, kills.Load())
				if tc.metadata == 0 {
					require.Zero(t, connections.Load())
				}
				wantReleases := before
				if tc.handoff {
					wantReleases++
				}
				require.Equal(t, wantReleases, releases())
				require.Empty(t, dispatch)
			})
		}
	}
}

func replaceMongoFixtureCursorID(t *testing.T, reply []byte) []byte {
	t.Helper()
	field := []byte{byte(bson.TypeInt64), 'i', 'd', 0}
	offset := bytes.Index(reply, field)
	if offset < 0 || offset+len(field)+8 > len(reply) {
		t.Errorf("missing cursor ID in synthetic reply")
		return reply
	}
	value := reply[offset+len(field):][:8]
	binary.LittleEndian.PutUint64(value, binary.LittleEndian.Uint64(value)^0x80)
	return reply
}

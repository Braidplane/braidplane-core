package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"strconv"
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

	"github.com/Braidplane/braidplane-core/connector"
	mongoconnector "github.com/Braidplane/braidplane-core/connector/mongo"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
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

func checkQueuedMongoMutation(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack,
	pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service, webhookCipher crypto.CredentialCipher,
	queuedExecutor *queriessvc.ConnectorExecutor, request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const pipelineID = 9741
	const name, source, sink = "mongodb-mutation", "mongodb-mutation-input", "mongodb-mutation-target"
	const database, collection = "core308mutation", "target"
	const path = "/organizations/first/projects/visible/environments/queued-mongodb-mutation-qa/pipelines/queued-mongodb-mutation-read:execute"
	ctx := t.Context()
	provider, address := openMongoFixture(t, database)
	_, portString, err := net.SplitHostPort(address)
	require.NoError(t, err)
	port, err := strconv.Atoi(portString)
	require.NoError(t, err)
	makeConfig := func(port int) []byte {
		config, err := json.Marshal(map[string]any{"host": "127.0.0.1", "port": port, "database": database, "auth_database": "admin", "allow_private_hosts": true})
		require.NoError(t, err)
		return config
	}
	_, err = provider.Collection("input").InsertMany(ctx, []bson.D{
		{{Key: "_id", Value: "first"}, {Key: "order", Value: 1}},
		{{Key: "_id", Value: "second"}, {Key: "order", Value: 2}},
	})
	require.NoError(t, err)
	require.NoError(t, provider.CreateCollection(ctx, collection))
	for _, phase := range []string{"revoked-before-next-batch", "canceled-before-next-batch", "canceled-after-write", "canceled-after-acknowledgement", "check-failed-before-next-batch"} {
		t.Run(phase, func(t *testing.T) { checkMongoInterruptedMutation(t, phase) })
	}
	for _, dataSource := range []slug.Slug{source, sink} {
		credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
			Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: dataSource},
			CredentialType: credentialssvc.StaticCredentialTypeMongoDB,
			PlaintextJSON:  []byte(`{"username":"root","password":"rootpass"}`),
		})
		require.NoError(t, err)
		_, err = db.Exec(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config,read_only)
            SELECT 10,id,$1,$1,'mongodb',true,$2,$3 FROM credentials WHERE organization_id=10 AND slug=$4`,
			dataSource, makeConfig(port), dataSource == source, credential.Slug)
		require.NoError(t, err)
	}
	seedQueuedReadPipeline(t, db, pipelineID, model.DataSourceTypeMongoDB, name, source, "mongodb",
		`{"type":"mongodb","operation":"find","collection":"input","sort":{"order":1}}`)
	replay := newQueuedReadReplayFixture(t, db, webhooks, webhookCipher, pipelineID, name, "mongodb",
		`{"type":"mongodb","operation":"find","collection":"input","filter":{"order":{"$gte":"{{count}}"}},"sort":{"order":1}}`)
	const sinkStep = `[{"kind":"sink","slug":"publish","sink":{"input":"read","data_source_ref":"destination","operation_type":"mongodb",
        "input_contract":{"name":"documents","representation":"json","root_shape":"array","fields":[{"name":"_id","type":"string","required":true}]},
        "idempotency_class":"deduplicated_by_ledger","operation_ref":"mutation-write"}}]`
	const write = `{"type":"mongodb","operation":"insert_many","collection":"target","documents":"{{input}}"}`
	_, err = db.Exec(ctx, `
UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',spec_jsonb->'steps' || $3::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',spec_jsonb->'steps' || $3::jsonb) WHERE id IN ($1,$1::bigint+100);
INSERT INTO data_source_refs (id,slug,name,data_source_type,required_capabilities,pipeline_spec_id)
    VALUES ($1::bigint+200,'destination','Mutation destination','mongodb',ARRAY['pipeline_sink'],$1);
INSERT INTO data_source_bindings (project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
    SELECT $1,$1::bigint+200,id,10,11,$1 FROM data_sources WHERE slug=$2 AND organization_id=10;
INSERT INTO queries (id,data_source_id,slug,name,data)
    SELECT $1::bigint+200,id,'mutation-write','Mutation write',jsonb_build_object('statement',$4::text) FROM data_sources WHERE slug=$2 AND organization_id=10;
INSERT INTO query_parameters (query_id,slug,name,data_type,is_required) VALUES ($1::bigint+200,'input','Input','text',true)`,
		pgx.QueryExecModeSimpleProtocol, pipelineID, sink, sinkStep, write)
	require.NoError(t, err)

	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch, 10*time.Second,
		connector.NewConnectorWithTransportPolicy(connector.NewConnector, true), logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	previousExecutor := *queuedExecutor
	*queuedExecutor = broker
	t.Cleanup(func() {
		*queuedExecutor = previousExecutor
		require.NoError(t, isolated.Close())
		require.NoError(t, broker.Close())
	})
	worker := consumer.NewPipelineRunExecutionWorker(pipelines, logger)
	for _, entry := range []struct {
		name   string
		replay bool
	}{{"manual", false}, {"replay", true}} {
		for _, tc := range []struct {
			name, runStatus, ledger string
			metadata, writes        int32
			inserted                int64
			uncertain               bool
		}{
			{"confirmed", "succeeded", "succeeded", 1, 1, 2, false},
			{"full-rejection", "failed", "in_progress", 1, 1, 0, false},
			{"partial", "failed", "in_progress", 1, 1, 1, true},
			{"lost-ack", "failed", "in_progress", 1, 1, 2, true},
			{"revoked-after-metadata", "canceled", "in_progress", 1, 0, 0, false},
			{"revoked-after-write", "canceled", "in_progress", 1, 1, 2, false},
			{"collection-replaced", "failed", "in_progress", 1, 1, 0, false},
			{"changed-database-after-handoff", "canceled", "in_progress", 0, 0, 0, false},
			{"rotated-credential-after-handoff", "canceled", "in_progress", 0, 0, 0, false},
		} {
			t.Run(entry.name+"-"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				token := issueToken(t, entry.replay)
				revoke := func() {
					_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
					assert.NoError(t, err)
				}
				destination := provider.Collection(collection)
				_, err := destination.DeleteMany(ctx, bson.D{})
				require.NoError(t, err)
				if tc.name == "partial" || tc.name == "full-rejection" {
					duplicate := "first"
					if tc.name == "partial" {
						duplicate = "second"
					}
					_, err := destination.InsertOne(ctx, bson.D{{Key: "_id", Value: duplicate}})
					require.NoError(t, err)
				}
				countWrites := func() int64 {
					t.Helper()
					count, err := destination.CountDocuments(ctx, bson.D{})
					require.NoError(t, err)
					return count
				}
				before := countWrites()
				var metadata, writes atomic.Int32
				var listedUUID atomic.Value
				proxyPort, connections := proxyMongo(t, ctx, address, func(name string, command bson.Raw, reply []byte) []byte {
					switch name {
					case "listCollections":
						metadata.Add(1)
						assert.Equal(t, database, command.Lookup("$db").StringValue())
						assert.Equal(t, collection, command.Lookup("filter", "name").StringValue())
						if array, ok := mongoFixtureCommand(reply).Lookup("cursor", "firstBatch").ArrayOK(); assert.True(t, ok) {
							if first, err := array.IndexErr(0); assert.NoError(t, err) {
								idType, id, valid := first.Document().Lookup("info", "uuid").BinaryOK()
								assert.True(t, valid)
								assert.Equal(t, bson.TypeBinaryUUID, idType)
								listedUUID.Store(id)
							}
						}
						switch tc.name {
						case "revoked-after-metadata":
							revoke()
						case "collection-replaced":
							if assert.NoError(t, destination.Drop(ctx)) {
								assert.NoError(t, provider.CreateCollection(ctx, collection))
							}
						}
					case "insert":
						writes.Add(1)
						assert.Equal(t, database, command.Lookup("$db").StringValue())
						assert.Equal(t, collection, command.Lookup("insert").StringValue())
						idType, id, valid := command.Lookup("collectionUUID").BinaryOK()
						assert.True(t, valid)
						assert.Equal(t, bson.TypeBinaryUUID, idType)
						assert.Equal(t, listedUUID.Load(), id)
						assert.Equal(t, "majority", command.Lookup("writeConcern", "w").StringValue())
						if tc.name == "lost-ack" {
							return reply[:len(reply)/2]
						}
						if tc.name == "revoked-after-write" {
							revoke()
						}
					}
					return reply
				})
				_, err = db.Exec(ctx, "UPDATE data_sources SET config=$1 WHERE organization_id=10 AND slug=$2", makeConfig(proxyPort), sink)
				require.NoError(t, err)
				run := entry.name + "-mutation-" + tc.name
				var jobID int64
				var work func() error
				if entry.replay {
					job := replay.enqueue(t, run, token, tc.uncertain, request)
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
				done := make(chan error, 1)
				go func() { done <- work() }()
				for _, ds := range []string{source, sink} {
					select {
					case err := <-done:
						var timeline string
						require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&timeline))
						t.Fatalf("run stopped before %s dispatch: %v\n%s", ds, err, timeline)
					case <-ctx.Done():
						t.Fatalf("run did not dispatch to %s", ds)
					case id := <-dispatch:
						require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
						var bound string
						require.NoError(t, db.QueryRow(ctx, `SELECT ds.slug FROM execution_pipeline_connector_targets target JOIN data_sources ds ON ds.id=target.source_id
                            WHERE target.request_id=$1 AND target.job_id=$2`, id, jobID).Scan(&bound))
						require.Equal(t, ds, bound)
						if ds == sink {
							switch tc.name {
							case "changed-database-after-handoff":
								_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(config,'{database}','"foreign"') WHERE organization_id=10 AND slug=$1`, sink)
								require.NoError(t, err)
							case "rotated-credential-after-handoff":
								_, err := db.Exec(ctx, `UPDATE credentials SET updated_at=clock_timestamp() WHERE id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, sink)
								require.NoError(t, err)
							}
						}
						_, err := isolated.Process(ctx, id)
						require.NoError(t, err)
					}
				}
				if tc.runStatus == "canceled" {
					require.ErrorIs(t, <-done, authorization.ErrQueuedAuthorityLost)
				} else {
					require.NoError(t, <-done)
				}
				var status, ledger string
				var raw []byte
				require.NoError(t, db.QueryRow(ctx, `SELECT run.status,effect.state,run.timeline
                    FROM pipeline_runs run JOIN pipeline_sink_effects effect ON (effect.project_environment_id,effect.run_slug)=(run.project_environment_id,run.source_root_run_slug)
                    WHERE run.worker_job_id=$1 AND effect.sink_step_slug='publish'`, jobID).Scan(&status, &ledger, &raw))
				require.Equal(t, tc.runStatus, status, string(raw))
				require.Equal(t, tc.ledger, ledger)
				require.NotContains(t, string(raw), "rootpass")
				require.Equal(t, before+tc.inserted, countWrites())
				if tc.runStatus == "failed" {
					if entry.replay && tc.uncertain {
						replay.checkUncertainOutcome(t, ctx, run)
					}
					var timeline pipelinerun.RunTimeline
					require.NoError(t, json.Unmarshal(raw, &timeline))
					require.NotNil(t, timeline.Failure)
					require.Equal(t, tc.uncertain, timeline.Failure.OutcomeUncertain)
					if tc.uncertain {
						require.Equal(t, pipelinerun.FailureReasonCodeSinkAcknowledgementUncertain, timeline.Failure.ReasonCode)
						require.True(t, timeline.Failure.AutomaticRetryProhibited)
						if entry.replay {
							require.ErrorIs(t, work(), authorization.ErrQueuedAuthorityLost)
							replay.checkUncertainOutcome(t, ctx, run)
						} else {
							require.NoError(t, work())
						}
						require.Equal(t, before+tc.inserted, countWrites())
					}
				}
				if strings.HasSuffix(tc.name, "after-handoff") {
					require.Zero(t, connections.Load())
				}
				require.Equal(t, tc.metadata, metadata.Load())
				require.Equal(t, tc.writes, writes.Load())
				require.Empty(t, dispatch)
			})
		}
	}
}

func checkMongoInterruptedMutation(t *testing.T, phase string) {
	t.Helper()
	database := strings.ReplaceAll(phase, "-", "_")
	const collection = "target"
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	operation, cancelOperation := context.WithCancel(ctx)
	defer cancelOperation()
	provider, address := openMongoFixture(t, database)
	require.NoError(t, provider.CreateCollection(ctx, collection))
	var writes atomic.Int32
	port, _ := proxyMongo(t, ctx, address, func(name string, _ bson.Raw, reply []byte) []byte {
		if name == "insert" {
			writes.Add(1)
			if phase == "canceled-after-write" {
				cancelOperation()
				return nil
			}
		}
		return reply
	})
	denied := xerror.Forbidden(xerror.DataSource).Detail("Synthetic grant expired after the first batch")
	unavailable := xerror.Unavailable(xerror.DataSource).Detail("Synthetic authority check failed")
	guard := providercall.WithCheck(transportsecurity.WithPlaintext(operation), func(context.Context) error {
		if writes.Load() != 0 {
			switch phase {
			case "revoked-before-next-batch":
				return denied
			case "canceled-before-next-batch", "canceled-after-acknowledgement":
				cancelOperation()
			case "check-failed-before-next-batch":
				return unavailable
			}
		}
		return nil
	})
	conn, err := mongoconnector.New(guard, mongoconnector.Config{
		Host: "127.0.0.1", Port: port, Database: database, AuthDatabase: "admin", AllowPrivateHosts: true,
	}, mongoconnector.Credentials{Username: "root", Password: "rootpass"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	documents := []map[string]string{{"_id": "first"}}
	if strings.HasSuffix(phase, "before-next-batch") {
		data := strings.Repeat("x", 8<<20)
		documents = []map[string]string{{"_id": "first", "body": data}, {"_id": "second", "body": data}}
	}
	statement, err := json.Marshal(map[string]any{
		"operation": "insert_many", "collection": collection,
		"documents": documents,
	})
	require.NoError(t, err)
	got, err := conn.Execute(sinkbinding.WithSinkExecution(guard), statement, nil)
	switch phase {
	case "revoked-before-next-batch":
		require.ErrorIs(t, err, denied)
	case "check-failed-before-next-batch":
		require.ErrorIs(t, err, unavailable)
	default:
		require.ErrorIs(t, err, context.Canceled)
	}
	require.Nil(t, got)
	require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
	require.EqualValues(t, 1, writes.Load())
	count, err := provider.Collection(collection).CountDocuments(ctx, bson.D{})
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
}

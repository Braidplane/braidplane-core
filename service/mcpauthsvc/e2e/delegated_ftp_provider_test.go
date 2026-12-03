package e2e

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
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

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

const ftpReadMarker = "qualified-ftp-row"

type ftpProviderCalls struct {
	connections, passwords, passive, dataConnections, listing, reads atomic.Int32
}

func serveDelegatedFTP(t *testing.T, ctx context.Context, scenario string, revoke func() error, calls *ftpProviderCalls,
	store func(string, net.Conn, func(string)) bool, commands ...func(string, string, func(string)) bool,
) int {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	stop := context.AfterFunc(ctx, func() { _ = listener.Close() })
	done := make(chan struct{})
	t.Cleanup(func() {
		stop()
		_ = listener.Close()
		<-done
	})
	serve := func(control net.Conn) {
		session := calls.connections.Add(1)
		defer func() { _ = control.Close() }()
		stop := context.AfterFunc(ctx, func() { _ = control.Close() })
		defer stop()
		reply := func(line string) { _, _ = io.WriteString(control, line+"\r\n") }
		expire := func() bool {
			if err := revoke(); err != nil {
				t.Errorf("expire the fixture grant: %v", err)
				return false
			}
			return true
		}
		reply("220 synthetic FTP")
		reader := bufio.NewReader(control)
		var passive net.Listener
		var pendingData chan net.Conn
		defer func() {
			if passive != nil {
				_ = passive.Close()
			}
		}()
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				return
			}
			verb, arg, _ := strings.Cut(strings.TrimRight(line, "\r\n"), " ")
			switch verb {
			case "USER":
				assert.Equal(t, "synthetic-ftp-user", arg)
				if (scenario == "saved-read-revoked-before-password" || scenario == "revoked-during-cleanup-login" && session == 2) && !expire() {
					return
				}
				reply("331 need password")
			case "PASS":
				calls.passwords.Add(1)
				assert.Equal(t, "synthetic-ftp-password", arg)
				reply("230 logged in")
			case "FEAT":
				reply("211 no features")
			case "TYPE":
				reply("200 binary")
			case "EPSV", "PASV":
				if verb == "EPSV" && scenario == "saved-read-pasv-pinned-to-control" {
					reply("502 use PASV")
					continue
				}
				calls.passive.Add(1)
				passive, err = (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
				if err != nil {
					t.Error(err)
					return
				}
				port := passive.Addr().(*net.TCPAddr).Port
				pendingData = make(chan net.Conn)
				go func(listener net.Listener, accepted chan<- net.Conn) {
					defer close(accepted)
					data, err := listener.Accept()
					if err != nil {
						return
					}
					calls.dataConnections.Add(1)
					select {
					case accepted <- data:
					case <-ctx.Done():
						_ = data.Close()
					}
				}(passive, pendingData)
				if (scenario == "saved-read-revoked-before-data-dial" || scenario == "write-revoked-before-data-dial") && !expire() {
					return
				}
				if verb == "EPSV" {
					reply(fmt.Sprintf("229 passive (|||%d|)", port))
				} else {
					reply(fmt.Sprintf("227 passive (127,0,0,2,%d,%d)", port/256, port%256))
				}
			case "LIST", "RETR", "STOR":
				if passive == nil {
					t.Error("FTP transfer arrived without a passive listener")
					return
				}
				var data net.Conn
				select {
				case data = <-pendingData:
				case <-ctx.Done():
				}
				_ = passive.Close()
				passive = nil
				if data == nil {
					t.Error("FTP transfer did not open a data socket")
					return
				}
				if verb == "STOR" && store != nil {
					keepControl := store(arg, data, reply)
					_ = data.Close()
					if !keepControl {
						return
					}
					continue
				}
				if verb == "STOR" {
					_ = data.Close()
					t.Error("unexpected FTP write")
					return
				}
				reply("150 data ready")
				incomplete := false
				if verb == "LIST" {
					count := calls.listing.Add(1)
					if count == 1 {
						assert.Equal(t, "/exports", arg)
						_, _ = io.WriteString(data, "drwxr-xr-x 1 user group 0 Jan 01 2026 nested\r\n")
						if scenario == "schema-revoked-before-nested-list" && !expire() {
							_ = data.Close()
							return
						}
						incomplete = scenario == "schema-incomplete-list"
					} else {
						assert.Equal(t, "/exports/nested", arg)
						_, _ = io.WriteString(data, "-rw-r--r-- 1 user group 31 Jan 01 2026 fixture.csv\r\n")
						if scenario == "schema-revoked-before-sampling" && !expire() {
							_ = data.Close()
							return
						}
					}
				} else {
					calls.reads.Add(1)
					assert.Equal(t, "/exports/nested/fixture.csv", arg)
					_, _ = fmt.Fprintf(data, "qualified_id\n%s\n", ftpReadMarker)
					if scenario == "saved-read-revoked-during-response" && !expire() {
						_ = data.Close()
						return
					}
					incomplete = scenario == "schema-incomplete-sample" || scenario == "saved-read-incomplete-transfer"
				}
				_ = data.Close()
				if incomplete {
					reply("426 incomplete transfer")
				} else {
					reply("226 transfer complete")
				}
			case "QUIT":
				return
			case "RNFR", "RNTO", "DELE":
				if len(commands) == 1 {
					if !commands[0](verb, arg, reply) {
						return
					}
					continue
				}
				fallthrough
			default:
				t.Errorf("unexpected FTP command %s", verb)
				reply("500 unsupported")
			}
		}
	}
	go func() {
		defer close(done)
		var sessions sync.WaitGroup
		defer sessions.Wait()
		for {
			control, err := listener.Accept()
			if err != nil {
				return
			}
			if len(commands) == 0 {
				serve(control)
				return
			}
			sessions.Go(func() { serve(control) })
		}
	}()
	return port
}

func checkDelegatedFTPProvider(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack,
	schemaJobs producer.DataSourceSchemaImportProducer, queries queriessvc.Service, queryExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const path = "/organizations/first/data-sources/ftp-provider"
	ctx := t.Context()
	credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: "ftp-provider"},
		CredentialType: credentialssvc.StaticCredentialTypeFTP,
		PlaintextJSON:  []byte(`{"username":"synthetic-ftp-user","password":"synthetic-ftp-password"}`),
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
		SELECT 10,id,'Qualified FTP source','ftp-provider','ftp',true,'{"host":"127.0.0.1","port":21,"base_path":"/exports","allow_private_hosts":true}'
		FROM credentials WHERE organization_id=10 AND slug=$1`, credential.Slug)
	require.NoError(t, err)
	for name, payload := range map[string]string{
		"read":  `{"type":"ftp","operation":"read","path":"nested/fixture.csv","format":"csv"}`,
		"write": `{"type":"ftp","operation":"write","path":"nested/fixture.csv","content":[{"id":"sample"}]}`,
	} {
		data, err := json.Marshal(map[string]string{"statement": payload})
		require.NoError(t, err)
		_, err = queries.Create(ctx, "first", "ftp-provider", model.SystemEventActor(), &queriessvc.CreateParams{Name: name, Data: data})
		require.NoError(t, err)
	}
	_, err = db.Exec(ctx, `
		INSERT INTO roles (organization_id,name,slug) VALUES (10,'FTP provider fixture','ftp-provider-fixture');
		INSERT INTO permissions (resource,action) VALUES ('datasources','update'),('queries','execute') ON CONFLICT DO NOTHING;
		INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
			WHERE r.organization_id=10 AND r.slug='ftp-provider-fixture' AND (p.resource,p.action) IN (('datasources','update'),('queries','execute'));
		INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
			SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','datasources',ds.id FROM data_sources ds
			JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='ftp-provider-fixture'
			CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
			WHERE ds.organization_id=10 AND ds.slug='ftp-provider';
		INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
			SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','queries',q.id FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
			JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='ftp-provider-fixture'
			CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
			WHERE ds.organization_id=10 AND ds.slug='ftp-provider'`)
	require.NoError(t, err)
	request(t, http.MethodPost, path+"/queries/write/execute", issueToken(t, false), "{}", http.StatusForbidden)

	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, connector.NewConnectorWithTransportPolicy(connector.NewConnector, true), logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	*queryExecutor = broker
	t.Cleanup(func() {
		*queryExecutor = nil
		require.NoError(t, isolated.Close())
	})
	service, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, stack.Credentials,
		datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission,
		nil, eventtest.NewProducer(nil), schemaJobs, datasourcessvc.ServiceConfig{SchemaIntrospectionExecutor: broker})
	require.NoError(t, err)
	worker := consumer.NewDataSourceSchemaImportWorker(service, logger)
	for _, tc := range []struct {
		name                                       string
		schema, machine                            bool
		logins, passwords, passive, listing, reads int32
		status                                     int
	}{
		{name: "schema-refresh", schema: true, machine: true, logins: 1, passwords: 1, passive: 3, listing: 2, reads: 1},
		{name: "schema-revoked-before-nested-list", schema: true, logins: 1, passwords: 1, passive: 1, listing: 1},
		{name: "schema-revoked-before-sampling", schema: true, logins: 1, passwords: 1, passive: 2, listing: 2},
		{name: "schema-incomplete-list", schema: true, logins: 1, passwords: 1, passive: 1, listing: 1},
		{name: "schema-incomplete-sample", schema: true, logins: 1, passwords: 1, passive: 3, listing: 2, reads: 1},
		{name: "saved-read-pasv-pinned-to-control", logins: 1, passwords: 1, passive: 1, reads: 1, status: http.StatusOK},
		{name: "saved-read-revoked-before-password", logins: 1, status: http.StatusForbidden},
		{name: "saved-read-revoked-before-data-dial", logins: 1, passwords: 1, passive: 1, status: http.StatusForbidden},
		{name: "saved-read-revoked-during-response", logins: 1, passwords: 1, passive: 1, reads: 1, status: http.StatusForbidden},
		{name: "saved-read-credential-changed-at-handoff", status: http.StatusForbidden},
		{name: "saved-read-incomplete-transfer", logins: 1, passwords: 1, passive: 1, reads: 1, status: http.StatusUnprocessableEntity},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			token := issueToken(t, tc.machine)
			revoke := func() error {
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				return err
			}
			var calls ftpProviderCalls
			port := serveDelegatedFTP(t, ctx, tc.name, revoke, &calls, nil)
			_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(config,'{port}',to_jsonb($1::int)),connection_test_revision=connection_test_revision+1
				WHERE organization_id=10 AND slug='ftp-provider'`, port)
			require.NoError(t, err)
			processed := make(chan error, 1)
			go func() {
				select {
				case id := <-dispatch:
					if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
						processed <- err
						return
					}
					var kind string
					if err := db.QueryRow(ctx, "SELECT kind FROM execution_requests WHERE id=$1", id.String()).Scan(&kind); err != nil {
						processed <- err
						return
					}
					if tc.schema {
						assert.Equal(t, "delegated_ftp_schema_introspection", kind)
					} else {
						assert.Equal(t, "delegated_ftp_saved_query", kind)
					}
					if tc.name == "saved-read-credential-changed-at-handoff" {
						if _, err := db.Exec(ctx, "UPDATE credentials SET updated_at=clock_timestamp() WHERE organization_id=10 AND slug=$1", credential.Slug); err != nil {
							processed <- err
							return
						}
					}
					_, err := isolated.Process(ctx, id)
					processed <- err
				case <-ctx.Done():
					processed <- ctx.Err()
				}
			}()
			if tc.schema {
				cache := func() (string, string) {
					t.Helper()
					var schema, status string
					require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(sm.schema_data::text,''),ds.schema_import_status
						FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id=ds.id
						WHERE ds.organization_id=10 AND ds.slug='ftp-provider'`).Scan(&schema, &status))
					return schema, status
				}
				before, _ := cache()
				request(t, http.MethodPost, path+"/schema", token, "", http.StatusAccepted)
				job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, db.QueryRow(ctx, `SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
					WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug='ftp-provider'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				require.True(t, job.Args.Delegated && job.Args.Provider != nil && job.Args.Provider.FTP)
				require.NotContains(t, string(job.EncodedArgs), "synthetic-ftp-password")
				err := worker.Work(ctx, job)
				after, status := cache()
				switch {
				case tc.name == "schema-refresh":
					require.NoError(t, err)
					require.Equal(t, "ready", status)
					require.Contains(t, after, "qualified_id")
				case strings.HasPrefix(tc.name, "schema-revoked-"):
					require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
					require.Equal(t, "failed", status)
					require.Equal(t, before, after)
				default:
					require.NoError(t, err)
					require.Equal(t, "failed", status)
					require.Equal(t, before, after)
				}
			} else {
				history := func() int {
					t.Helper()
					var count int
					require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM query_executions e JOIN queries q ON q.id=e.query_id
						JOIN data_sources ds ON ds.id=q.data_source_id WHERE ds.organization_id=10 AND ds.slug='ftp-provider'`).Scan(&count))
					return count
				}
				before := history()
				body := request(t, http.MethodPost, path+"/queries/read/execute", token, "{}", tc.status)
				if tc.status == http.StatusOK {
					require.Contains(t, body, ftpReadMarker)
					require.Equal(t, before+1, history())
				} else {
					require.NotContains(t, body, ftpReadMarker)
					require.Equal(t, before, history())
				}
				require.NotContains(t, body, "synthetic-ftp-password")
			}
			require.NoError(t, <-processed)
			require.Equal(t, tc.logins, calls.connections.Load())
			require.Equal(t, tc.passwords, calls.passwords.Load())
			require.Equal(t, tc.passive, calls.passive.Load())
			require.Equal(t, tc.listing+tc.reads, calls.dataConnections.Load())
			require.Equal(t, tc.listing, calls.listing.Load())
			require.Equal(t, tc.reads, calls.reads.Load())
		})
	}
}

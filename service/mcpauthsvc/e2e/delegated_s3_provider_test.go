package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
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

func checkDelegatedS3Provider(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack,
	schemaJobs producer.DataSourceSchemaImportProducer, queries queriessvc.Service, queryExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const path = "/organizations/first/data-sources/s3-provider"
	const marker = "qualified-s3-row"
	ctx := t.Context()
	var active atomic.Pointer[http.HandlerFunc]
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler := active.Load()
		if handler == nil {
			t.Errorf("unexpected S3 request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		(*handler)(w, r)
	}))
	t.Cleanup(server.Close)
	previous := http.DefaultTransport
	http.DefaultTransport = server.Client().Transport
	t.Cleanup(func() { http.DefaultTransport = previous })
	credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: "s3-provider"},
		CredentialType: credentialssvc.StaticCredentialTypeS3,
		PlaintextJSON:  []byte(`{"access_key_id":"synthetic-s3-access","secret_access_key":"synthetic-s3-secret"}`),
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
		SELECT 10,id,'Qualified S3 source','s3-provider','s3',true,jsonb_build_object('endpoint',$1::text,
			'region','us-east-1','bucket','owned-fixture','prefix','saved','allow_private_hosts',true,'force_path_style',true)
		FROM credentials WHERE organization_id=10 AND slug=$2`, server.URL, credential.Slug)
	require.NoError(t, err)
	for name, payload := range map[string]string{
		"read":         `{"type":"s3","operation":"read","key":"first.csv","format":"csv"}`,
		"other-bucket": `{"type":"s3","operation":"read","bucket":"different-bucket","key":"first.csv","format":"csv"}`,
		"write":        `{"type":"s3","operation":"write","key":"first.csv","content":[{"id":"sample"}]}`,
	} {
		data, err := json.Marshal(map[string]string{"statement": payload})
		require.NoError(t, err)
		_, err = queries.Create(ctx, "first", "s3-provider", model.SystemEventActor(), &queriessvc.CreateParams{Name: name, Data: data})
		require.NoError(t, err)
	}
	_, err = db.Exec(ctx, `
		INSERT INTO roles (organization_id,name,slug) VALUES (10,'S3 provider fixture','s3-provider-fixture');
		INSERT INTO permissions (resource,action) VALUES ('datasources','update'),('queries','execute') ON CONFLICT DO NOTHING;
		INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
			WHERE r.organization_id=10 AND r.slug='s3-provider-fixture' AND (p.resource,p.action) IN (('datasources','update'),('queries','execute'));
		INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
			SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','datasources',ds.id FROM data_sources ds
			JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='s3-provider-fixture'
			CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
			WHERE ds.organization_id=10 AND ds.slug='s3-provider';
		INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
			SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','queries',q.id FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
			JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='s3-provider-fixture'
			CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
			WHERE ds.organization_id=10 AND ds.slug='s3-provider'`)
	require.NoError(t, err)
	request(t, http.MethodPost, path+"/queries/write/execute", issueToken(t, false), "{}", http.StatusForbidden)

	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, connector.NewConnector, logger, testutil.FakeOperationAdmission{})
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
		name, query       string
		schema, machine   bool
		listings, samples int32
		status            int
	}{
		{name: "schema-refresh", schema: true, machine: true, listings: 2, samples: 2},
		{name: "schema-revoked-before-next-page", schema: true, listings: 1},
		{name: "schema-revoked-before-sampling", schema: true, listings: 2},
		{name: "schema-outside-prefix", schema: true, listings: 1},
		{name: "schema-incomplete-list", schema: true, listings: 1},
		{name: "schema-incomplete-sample", schema: true, listings: 2, samples: 1},
		{name: "saved-read", query: "read", samples: 1, status: http.StatusOK},
		{name: "saved-read-revoked-during-response", query: "read", samples: 1, status: http.StatusForbidden},
		{name: "saved-read-credential-changed-at-handoff", query: "read", status: http.StatusForbidden},
		{name: "saved-read-incomplete-object", query: "read", samples: 1, status: http.StatusUnprocessableEntity},
		{name: "saved-read-redirect", query: "read", samples: 1, status: http.StatusUnprocessableEntity},
		{name: "saved-read-other-bucket", query: "other-bucket", status: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			token := issueToken(t, tc.machine)
			revoke := func() error {
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				return err
			}
			var lists, samples atomic.Int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				assert.Contains(t, r.Header.Get("Authorization"), "Credential=synthetic-s3-access/")
				switch r.URL.Path {
				case "/owned-fixture":
					page := lists.Add(1)
					assert.Equal(t, "saved/", r.URL.Query().Get("prefix"))
					assert.Equal(t, "2", r.URL.Query().Get("list-type"))
					w.Header().Set("Content-Type", "application/xml")
					switch {
					case tc.name == "schema-outside-prefix":
						_, _ = fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>outside.csv</Key></Contents></ListBucketResult>`)
					case tc.name == "schema-incomplete-list":
						_, _ = fmt.Fprint(w, `<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>saved/first.csv</Key></Contents></ListBucketResult>`)
					case page == 1:
						if tc.name == "schema-revoked-before-next-page" {
							assert.NoError(t, revoke())
						}
						_, _ = fmt.Fprint(w, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>page-two</NextContinuationToken><Contents><Key>saved/first.csv</Key></Contents></ListBucketResult>`)
					default:
						assert.Equal(t, "page-two", r.URL.Query().Get("continuation-token"))
						if tc.name == "schema-revoked-before-sampling" {
							assert.NoError(t, revoke())
						}
						_, _ = fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>saved/second.csv</Key></Contents></ListBucketResult>`)
					}
				case "/owned-fixture/saved/first.csv", "/owned-fixture/saved/second.csv":
					samples.Add(1)
					if tc.name == "saved-read-redirect" {
						http.Redirect(w, r, "/outside-redirect.csv", http.StatusTemporaryRedirect)
						return
					}
					if tc.name == "saved-read-revoked-during-response" {
						assert.NoError(t, revoke())
					}
					w.Header().Set("Content-Type", "text/csv")
					if tc.name == "schema-incomplete-sample" || tc.name == "saved-read-incomplete-object" {
						w.Header().Set("Content-Length", "200")
					}
					_, _ = fmt.Fprintf(w, "qualified_id\n%s\n", marker)
				default:
					t.Errorf("unexpected S3 request to %s", r.URL.Path)
					http.NotFound(w, r)
				}
			})
			active.Store(&handler)
			t.Cleanup(func() { active.Store(nil) })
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
						assert.Equal(t, "delegated_s3_schema_introspection", kind)
					} else {
						assert.Equal(t, "delegated_s3_saved_query", kind)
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
						WHERE ds.organization_id=10 AND ds.slug='s3-provider'`).Scan(&schema, &status))
					return schema, status
				}
				before, _ := cache()
				request(t, http.MethodPost, path+"/schema", token, "", http.StatusAccepted)
				job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, db.QueryRow(ctx, `SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
					WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug='s3-provider'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				require.True(t, job.Args.Delegated && job.Args.Provider != nil && job.Args.Provider.S3)
				require.NotContains(t, string(job.EncodedArgs), "synthetic-s3-secret")
				err := worker.Work(ctx, job)
				after, status := cache()
				switch tc.name {
				case "schema-refresh":
					require.NoError(t, err)
					require.Equal(t, "ready", status)
					require.Contains(t, after, "qualified_id")
				case "schema-revoked-before-next-page", "schema-revoked-before-sampling":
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
						JOIN data_sources ds ON ds.id=q.data_source_id WHERE ds.organization_id=10 AND ds.slug='s3-provider'`).Scan(&count))
					return count
				}
				before := history()
				body := request(t, http.MethodPost, path+"/queries/"+tc.query+"/execute", token, "{}", tc.status)
				if tc.status == http.StatusOK {
					require.Contains(t, body, marker)
					require.Equal(t, before+1, history())
				} else {
					require.NotContains(t, body, marker)
					require.Equal(t, before, history())
				}
				require.NotContains(t, body, "synthetic-s3-secret")
			}
			require.NoError(t, <-processed)
			require.Equal(t, tc.listings, lists.Load())
			require.Equal(t, tc.samples, samples.Load())
		})
	}
}

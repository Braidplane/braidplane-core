package e2e

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	adapter "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/depsports"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
)

func previewPools(t *testing.T, pool *pgxpool.Pool) (*pgxpool.Pool, *pgxpool.Pool) {
	t.Helper()
	ctx := t.Context()
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	var owner string
	require.NoError(t, conn.QueryRow(ctx, `SELECT current_user`).Scan(&owner))
	suffix := fmt.Sprint(time.Now().UnixNano())
	runtime, executor := "runtime_"+suffix, "executor_"+suffix
	runtimeID, executorID := pgx.Identifier{runtime}.Sanitize(), pgx.Identifier{executor}.Sanitize()
	_, err = conn.Exec(ctx, "CREATE ROLE "+runtimeID+"; CREATE ROLE "+executorID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), "DROP OWNED BY "+runtimeID+", "+executorID+"; DROP ROLE "+runtimeID+", "+executorID)
		require.NoError(t, err)
	})
	replace := strings.NewReplacer(`:'runtime_role'`, "'"+runtime+"'", `:"runtime_role"`, runtimeID,
		`:'executor_role'`, "'"+executor+"'", `:"executor_role"`, executorID,
		`:'migrator_role'`, "'"+strings.ReplaceAll(owner, "'", "''")+"'", `:"migrator_role"`, pgx.Identifier{owner}.Sanitize())
	for _, script := range []string{"../../../../../scripts/self-hosted-runtime-grants.sql", "../../../../../scripts/installation/execution-grants.sql"} {
		raw, err := os.ReadFile(script)
		require.NoError(t, err)
		_, err = conn.Exec(ctx, replace.Replace(string(raw)))
		require.NoError(t, err)
	}

	asRole := func(role string) *pgxpool.Pool {
		opts := pool.Config()
		after := opts.AfterConnect
		opts.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
			if after != nil {
				if err := after(ctx, c); err != nil {
					return err
				}
			}
			_, err := c.Exec(ctx, "SET ROLE "+role)
			return err
		}
		p, err := pgxpool.NewWithConfig(ctx, opts)
		require.NoError(t, err)
		t.Cleanup(p.Close)
		return p
	}
	return asRole(runtimeID), asRole(executorID)
}

// Rotate after the broker has written the envelope, before a poller can claim it.
type previewDispatch struct{ rotate bool }

func (d *previewDispatch) Dispatch(ctx context.Context, tx postgres.DBTX, _ uuid.UUID) error {
	if !d.rotate {
		return nil
	}
	_, err := tx.Exec(ctx, "UPDATE credentials SET updated_at=updated_at+interval '1 second'")
	return err
}

func TestPostgresPreviewBroker(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL servers")
	}
	ctx := providercall.WithCheck(transportsecurity.WithPlaintext(t.Context()), func(context.Context) error { return nil })
	pool := e2edb.OpenIsolatedPostgresPool(t, "capture preview broker")
	runtime, executor := previewPools(t, pool)
	port := depsports.PostgresConnectorPort()
	admin, err := pgx.Connect(ctx, fmt.Sprintf("host=127.0.0.1 port=%d dbname=braidplane user=postgres password=postgres sslmode=disable", port))
	require.NoError(t, err)
	defer func() { require.NoError(t, admin.Close(ctx)) }()
	name := fmt.Sprintf("brokerpreview_%d", time.Now().UnixNano())
	setup := adapter.CaptureSetup{Schema: name, Table: "orders", Slot: name + "_slot", Publication: name + "_pub"}
	cfg := adapter.Config{Host: "127.0.0.1", Port: port, Database: "braidplane", User: name + "_reader", Password: rand.Text(), SSLMode: "disable", AllowPrivateHosts: true}
	// All SQL identifiers below derive from a fixed prefix and decimal digits.
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := admin.Exec(cleanup, fmt.Sprintf("DROP PUBLICATION IF EXISTS %s; DROP SCHEMA IF EXISTS %s CASCADE; DROP ROLE IF EXISTS %s", setup.Publication, name, cfg.User))
		require.NoError(t, err)
	}()
	_, err = admin.Exec(ctx, fmt.Sprintf(`CREATE SCHEMA %[1]s;
 CREATE TABLE %[1]s.orders(id int PRIMARY KEY);
 ALTER TABLE %[1]s.orders REPLICA IDENTITY FULL;
 INSERT INTO %[1]s.orders VALUES(1);
 CREATE PUBLICATION %[2]s FOR TABLE %[1]s.orders;
 CREATE ROLE %[3]s LOGIN REPLICATION PASSWORD '%[4]s';
 GRANT USAGE ON SCHEMA %[1]s TO %[3]s;
 GRANT SELECT ON %[1]s.orders TO %[3]s`, name, setup.Publication, cfg.User, cfg.Password))
	require.NoError(t, err)
	credentials, err := json.Marshal(map[string]string{"username": cfg.User, "password": cfg.Password})
	require.NoError(t, err)
	config, err := json.Marshal(map[string]any{
		"host": cfg.Host, "port": cfg.Port, "database": cfg.Database,
		"allow_private_hosts": true, "ssl_mode": "disable",
	})
	require.NoError(t, err)

	_, err = pool.Exec(ctx, "INSERT INTO organizations(slug,name) VALUES ('preview','Preview')")
	require.NoError(t, err)
	key := make([]byte, 32)
	_, err = rand.Read(key)
	require.NoError(t, err)
	ring, err := crypto.NewCredentialKeyring("initial", map[string][]byte{"initial": key}, key)
	require.NoError(t, err)
	resolver, err := credentialssvc.New(postgres.NewTransactionManager(runtime), repocredentials.New(), ring, nil, testutil.FakeClock{NowFn: time.Now}, true)
	require.NoError(t, err)
	meta, err := resolver.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "preview", DataSourceSlug: "orders"},
		CredentialType: credentialssvc.StaticCredentialTypePostgres, PlaintextJSON: credentials,
	})
	require.NoError(t, err)
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active,read_only)
 SELECT organization_id,id,'orders','Orders','postgres',$1,true,true FROM credentials WHERE slug=$2 RETURNING config`, config, meta.Slug).Scan(&config))
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := &previewDispatch{}
	newBroker := func(p *pgxpool.Pool, factory connector.NewConnectorFunc) *executionbroker.Broker {
		b, err := executionbroker.New(postgres.NewTransactionManager(p), cipher, dispatch, 10*time.Second, factory, nil, testutil.FakeOperationAdmission{})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, b.Close()) })
		return b
	}
	api := newBroker(runtime, nil)
	var opened atomic.Int32
	factory := connector.NewConnectorWithTracing(connector.NewConnectorWithTransportPolicy(connector.NewConnector, true))
	worker := newBroker(executor, func(ctx context.Context, kind model.DataSourceType, config, credentials []byte) (connector.Connector, error) {
		opened.Add(1)
		return factory(ctx, kind, config, credentials)
	})
	workerCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, worker.Start(workerCtx, 1))
	req := executionbroker.PostgresPreviewRequest{
		OrganizationSlug: "preview", DataSourceSlug: "orders", ConfigVersion: fmt.Sprintf("%x", sha256.Sum256(config)), CredentialVersion: credentialssvc.RuntimeCredentialVersion(meta.Slug, meta.UpdatedAt),
		Setup: setup, Limits: types.ExecutionLimits{ReadOnly: true, ConnectorTimeout: 5 * time.Second}, ConcurrencyLimit: 1, QueueCapacity: 1, QueueTimeout: 5 * time.Second,
	}
	for _, denied := range []context.Context{t.Context(), authorization.WithQueuedPublication(ctx, authorization.QueuedPublication{})} {
		observed, err := api.PreviewPostgresCapture(denied, resolver, req)
		require.Error(t, err)
		require.Zero(t, observed)
	}
	write := req
	write.Limits.ReadOnly = false
	_, err = api.PreviewPostgresCapture(ctx, resolver, write)
	require.Error(t, err)
	stale := req
	stale.ConfigVersion = fmt.Sprintf("%064x", 0)
	_, err = api.PreviewPostgresCapture(ctx, resolver, stale)
	require.Error(t, err)
	var releases int
	countReleases := func() int {
		t.Helper()
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE entity_slug='orders' AND metadata->>'outcome'='released'`).Scan(&releases))
		return releases
	}
	require.Zero(t, countReleases())
	expected, err := adapter.PreviewCapture(ctx, cfg, setup, req.Limits)
	require.NoError(t, err)
	observed, err := api.PreviewPostgresCapture(ctx, resolver, req)
	require.NoError(t, err)
	require.Equal(t, expected, observed)
	require.Equal(t, 1, countReleases())
	var n int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE entity_slug='orders' AND metadata->>'operation'='postgres_capture_preview'`).Scan(&n))
	require.Equal(t, 1, n)
	var completed int
	revoke := providercall.WithCheck(ctx, func(context.Context) error {
		require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM execution_requests WHERE kind='postgres_capture_preview' AND state='succeeded'").Scan(&completed))
		if completed > 1 {
			return context.Canceled
		}
		return nil
	})
	observed, err = api.PreviewPostgresCapture(revoke, resolver, req)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, observed)
	// Change the endpoint after the worker finishes, before the runtime returns the identity.
	drift := providercall.WithCheck(ctx, func(context.Context) error {
		_, err := pool.Exec(ctx, `UPDATE data_sources SET config='{"host":"changed"}'
 WHERE slug='orders' AND (SELECT count(*) FROM execution_requests WHERE kind='postgres_capture_preview' AND state='succeeded')=3`)
		return err
	})
	observed, err = api.PreviewPostgresCapture(drift, resolver, req)
	require.Error(t, err)
	require.Zero(t, observed)
	tag, err := pool.Exec(ctx, "UPDATE data_sources SET config=$1 WHERE slug='orders' AND config->>'host'='changed'", config)
	require.NoError(t, err)
	require.EqualValues(t, 1, tag.RowsAffected())
	before := opened.Load()
	require.Positive(t, before)
	dispatch.rotate = true
	observed, err = api.PreviewPostgresCapture(ctx, resolver, req)
	require.Error(t, err)
	require.Zero(t, observed)
	require.NotContains(t, err.Error(), cfg.Password)
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM execution_requests WHERE kind='postgres_capture_preview' AND state='failed' AND started_at IS NOT NULL`).Scan(&n))
	require.Equal(t, 1, n)
	require.Equal(t, before, opened.Load(), "stale request reached the connector factory")
	require.NoError(t, admin.QueryRow(ctx, "SELECT count(*) FROM pg_replication_slots WHERE slot_name=$1", setup.Slot).Scan(&n))
	require.Zero(t, n)
}

package e2e

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	adapter "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/depsports"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime/internal/capture"
)

// The logical slot and Core's encrypted checkpoint live on separate servers.
// A completed save can still roll back with the enclosing run transaction.
func TestFeedbackAfterCommit(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL servers")
	}
	ctx := providercall.WithCheck(transportsecurity.WithPlaintext(t.Context()), func(context.Context) error { return nil })
	pool := e2edb.OpenIsolatedPostgresPool(t, "capture checkpoint")
	txm := postgres.NewTransactionManager(pool)
	store, owner, _, _ := seedReader(t, pool, txm)
	run := boundRun(t, pool, owner)
	port := depsports.PostgresConnectorPort()
	admin, err := pgx.Connect(ctx, fmt.Sprintf("host=127.0.0.1 port=%d dbname=braidplane user=postgres password=postgres sslmode=disable", port))
	require.NoError(t, err)
	defer func() { require.NoError(t, admin.Close(ctx)) }()
	cfg := adapter.Config{Host: "127.0.0.1", Port: port, Database: "braidplane", User: "feedback_reader", Password: rand.Text(), SSLMode: "disable", AllowPrivateHosts: true}
	_, err = admin.Exec(ctx, `CREATE SCHEMA feedback;
 CREATE TABLE feedback.orders(id int PRIMARY KEY);
 ALTER TABLE feedback.orders REPLICA IDENTITY FULL;
 INSERT INTO feedback.orders VALUES(1);
 CREATE PUBLICATION feedback_pub FOR TABLE feedback.orders;
 CREATE ROLE feedback_reader LOGIN REPLICATION PASSWORD '`+cfg.Password+`';
 GRANT USAGE ON SCHEMA feedback TO feedback_reader;
 GRANT SELECT ON feedback.orders TO feedback_reader`)
	require.NoError(t, err)
	setup := adapter.CaptureSetup{Schema: "feedback", Table: "orders", Slot: "feedback_slot", Publication: "feedback_pub"}
	var source adapter.CaptureSource
	var first capture.Reader
	var generation [16]byte
	initial, err := adapter.StartCapture(ctx, cfg, setup, types.ExecutionLimits{}, func(ctx context.Context, id adapter.CaptureSource) error {
		source = id
		owner.SystemID, owner.SlotName, owner.Digest = id.SystemID, id.Slot, id.Digest
		var reserveErr error
		first, generation, reserveErr = store.ReserveSnapshot(ctx, owner, run)
		return reserveErr
	})
	require.NoError(t, err)
	require.Equal(t, 1, initial.Result.RowCount)
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		return first.Complete(ctx, capture.Batch{End: initial.End, Data: initial.Data})
	}))
	confirmed := func(end uint64) {
		t.Helper()
		lsn := fmt.Sprintf("%X/%X", end>>32, end&0xffffffff)
		require.Eventually(t, func() bool {
			var ok bool
			err := admin.QueryRow(ctx, "SELECT NOT active AND confirmed_flush_lsn=$2::pg_lsn FROM pg_replication_slots WHERE slot_name=$1", setup.Slot, lsn).Scan(&ok)
			return err == nil && ok
		}, 5*time.Second, 20*time.Millisecond)
	}
	confirmed(initial.End)
	defer func() {
		_, err := admin.Exec(ctx, `SELECT pg_drop_replication_slot('feedback_slot'); DROP PUBLICATION feedback_pub; DROP SCHEMA feedback CASCADE; DROP ROLE feedback_reader`)
		require.NoError(t, err)
	}()
	_, err = admin.Exec(ctx, "BEGIN; INSERT INTO feedback.orders VALUES(2); DELETE FROM feedback.orders WHERE id=1; COMMIT")
	require.NoError(t, err)
	manager, err := connector.NewManager(connector.NewConnectorWithTracing(connector.NewConnectorWithTransportPolicy(connector.NewConnector, true)), connector.RuntimePoolSettings{})
	require.NoError(t, err)
	defer func() { require.NoError(t, manager.Close()) }()
	id := connector.RuntimeIdentity{OrganizationSlug: run.Org, DataSourceType: model.DataSourceTypePostgres}
	credentials, err := json.Marshal(map[string]string{"username": cfg.User, "password": cfg.Password})
	require.NoError(t, err)
	config, err := json.Marshal(map[string]any{
		"host": cfg.Host, "port": cfg.Port, "database": cfg.Database,
		"allow_private_hosts": true, "ssl_mode": "disable",
	})
	require.NoError(t, err)

	require.NoError(t, pool.QueryRow(ctx, "UPDATE data_sources SET slug='physical-source',config=$1 WHERE id=$2 RETURNING slug, config", config, owner.DataSourceID).Scan(&id.DataSourceSlug, &config))
	id.ConfigVersion = fmt.Sprintf("%x", sha256.Sum256(config))
	var updated time.Time
	require.NoError(t, pool.QueryRow(ctx, "SELECT updated_at FROM credentials WHERE organization_id=$1 AND slug='secret'", owner.OrganizationID).Scan(&updated))
	id.CredentialVersion = credentialssvc.RuntimeCredentialVersion("secret", updated)
	_, err = pool.Exec(ctx, `INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active)
 SELECT organization_id,credential_id,'source','Other',type,config,true FROM data_sources WHERE id=$1`, owner.DataSourceID)
	require.NoError(t, err)
	request := capture.Poll{Owner: owner, Generation: generation, Run: run, Source: source, Identity: id}
	for _, change := range []func(*capture.Poll){
		func(p *capture.Poll) { p.Identity.OrganizationSlug = "other" },
		func(p *capture.Poll) { p.Identity.DataSourceSlug = run.Ref },
		func(p *capture.Poll) { p.Identity.CredentialVersion = "old" },
		func(p *capture.Poll) { p.Identity.ConfigVersion = "outdated" },
		func(p *capture.Poll) { p.Source.Digest[0] ^= 1 },
		func(p *capture.Poll) { p.Source.Slot = "other" },
		func(p *capture.Poll) { p.Source.SystemID++ },
	} {
		wrong := request
		change(&wrong)
		rows, d, err := store.ReadPostgres(ctx, manager, wrong, credentials)
		require.ErrorIs(t, err, postgrescapture.ErrOwnership)
		require.Nil(t, d)
		require.Zero(t, rows.RowCount)
	}
	poll := func() *capture.Delivery {
		t.Helper()
		rows, d, err := store.ReadPostgres(ctx, manager, request, credentials)
		require.NoError(t, err)
		if d != nil {
			require.Equal(t, 2, rows.RowCount)
			require.Equal(t, "insert", rows.Rows[0]["operation"])
			require.Equal(t, "delete", rows.Rows[1]["operation"])
			sealed, err := d.Seal(ctx, owner, run, rows)
			require.NoError(t, err)
			d, err = store.Accept(ctx, owner, generation, run, rows, sealed)
			require.NoError(t, err)
		} else {
			require.Zero(t, rows.RowCount)
		}
		return d
	}
	pending := poll()
	require.NotNil(t, pending)
	require.Greater(t, pending.Batch.End, initial.End)
	err = txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		require.NoError(t, pending.Reader.Complete(ctx, pending.Batch))
		return context.Canceled
	})
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, pending.Reader.Discard(ctx))
	confirmed(initial.End)
	retry := poll()
	require.NotNil(t, retry)
	require.Equal(t, initial.End, retry.Reader.End())
	require.Equal(t, pending.Batch, retry.Batch)
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error {
		return retry.Reader.Complete(ctx, retry.Batch)
	}))
	confirmed(initial.End)
	require.Nil(t, poll())
	confirmed(retry.Batch.End)
}

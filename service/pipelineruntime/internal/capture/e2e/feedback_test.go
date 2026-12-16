package e2e

import (
	"context"
	"crypto/rand"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	adapter "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/depsports"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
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
	poll := func() *capture.Delivery {
		t.Helper()
		rows, d, err := store.Read(ctx, owner, generation, run, func(ctx context.Context, progress func(context.Context) (uint64, error)) (result.SQLResult, capture.Batch, error) {
			observed, err := adapter.ReadCapture(ctx, cfg, source, types.ExecutionLimits{}, progress)
			return observed.Result, capture.Batch{End: observed.End, Data: observed.Data}, err
		})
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

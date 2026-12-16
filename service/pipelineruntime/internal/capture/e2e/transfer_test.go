package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	adapter "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime/internal/capture"
)

func TestTransferDelivery(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "capture transfer")
	txm := postgres.NewTransactionManager(pool)
	store, owner, generation, _ := seedReader(t, pool, txm)
	run := boundRun(t, pool, owner)
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	complete := func(d *capture.Delivery) error {
		return txm.RunInTx(ctx, func(ctx context.Context, _ postgres.DBTX) error { return d.Reader.Complete(ctx, d.Batch) })
	}
	reader, err := store.Resume(ctx, owner, generation)
	require.NoError(t, err)
	d := capture.Delivery{Reader: reader, RunSlug: run.Slug, Step: run.Step, Batch: capture.Batch{End: 20, Data: []byte("private checkpoint\nsecond line")}}
	rows := result.SQLResult{RowCount: 1, Rows: []map[string]any{{"ordinal": "0", "before_row": nil, "after_row": "current"}}}
	var updated time.Time
	require.NoError(t, pool.QueryRow(ctx, "SELECT updated_at FROM credentials WHERE organization_id=$1 AND slug='secret'", owner.OrganizationID).Scan(&updated))
	approved := capture.Assignment{
		Owner: owner, Run: run,
		Source: adapter.CaptureSource{Slot: owner.SlotName, SystemID: owner.SystemID, Digest: owner.Digest},
		Identity: connector.RuntimeIdentity{
			OrganizationSlug: run.Org, DataSourceSlug: "source", DataSourceType: model.DataSourceTypePostgres,
			ConfigVersion:     fmt.Sprintf("%x", sha256.Sum256([]byte("{}"))),
			CredentialVersion: credentialssvc.RuntimeCredentialVersion("secret", updated),
		},
	}
	raw, err := json.Marshal(rows)
	require.NoError(t, err)
	approved.Limits.MaxResultRows = rows.RowCount
	approved.Limits.MaxResponseBytes = int64(len(raw))
	t.Run("worker exceeds the assignment", func(t *testing.T) {
		more := rows
		more.Rows = []map[string]any{rows.Rows[0], rows.Rows[0]}
		more.RowCount = len(more.Rows)
		rowLimit := approved
		rowLimit.Limits.MaxResponseBytes = 0
		_, err := d.Seal(ctx, rowLimit, more)
		require.ErrorIs(t, err, xerror.ExecutionRowLimitExceeded())
	})
	t.Run("response one byte over budget", func(t *testing.T) {
		byteLimit := approved
		byteLimit.Limits.MaxResponseBytes--
		_, err := d.Seal(ctx, byteLimit, rows)
		require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
	})
	// Neither rejected transfer consumed the claim. Exact limits are inclusive.
	sealed, err := d.Seal(ctx, approved, rows)
	require.NoError(t, err)
	require.False(t, bytes.Contains(sealed, d.Batch.Data))
	var received result.SQLResult
	require.NoError(t, json.Unmarshal(raw, &received))
	for _, mode := range []string{"no authority", "tenant", "generation", "snapshot", "run", "source", "limits", "credential", "rows", "corrupt"} {
		t.Run(mode, func(t *testing.T) {
			target, gen, output, data := approved, generation, received, bytes.Clone(sealed)
			request := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
			switch mode {
			case "no authority":
				request = t.Context()
			case "tenant":
				target.Owner.OrganizationID++
			case "generation":
				gen[0] ^= 1
			case "snapshot":
				gen = [16]byte{}
			case "run":
				target.Run.Slug = "different"
			case "source":
				target.Run.Ref = "another"
			case "limits":
				target.Limits.MaxResultRows++
			case "credential":
				target.Identity.CredentialVersion = "another"
			case "rows":
				output.Rows = []map[string]any{{"ordinal": "1"}}
			case "corrupt":
				data[len(data)-1] ^= 1
			}
			rejected, err := store.Accept(request, target, gen, output, data)
			require.Error(t, err)
			require.Nil(t, rejected)
		})
	}
	// A failed check after token rotation must roll the entire exchange back.
	_, err = pool.Exec(ctx, "UPDATE data_source_refs SET slug='renamed' WHERE id=$1", owner.DataSourceRefID)
	require.NoError(t, err)
	_, err = store.Accept(ctx, approved, generation, received, sealed)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	_, err = pool.Exec(ctx, "UPDATE data_source_refs SET slug='source' WHERE id=$1", owner.DataSourceRefID)
	require.NoError(t, err)

	// A rotated credential also invalidates a batch already in transit.
	_, err = pool.Exec(ctx, "UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE organization_id=$1 AND slug='secret'", owner.OrganizationID)
	require.NoError(t, err)
	_, err = store.Accept(ctx, approved, generation, received, sealed)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	_, err = pool.Exec(ctx, "UPDATE credentials SET updated_at=$1 WHERE organization_id=$2 AND slug='secret'", updated, owner.OrganizationID)
	require.NoError(t, err)

	// Establish a repeatable-read snapshot. Rotate on another connection
	// before TransferClaim locks the source and its credential.
	snapshot := postgres.WithTransactionChecks(ctx)
	rotated := false
	postgres.AddTransactionCheck(snapshot, func(txCtx context.Context, db postgres.DBTX) error {
		var prior time.Time
		if err := db.QueryRow(txCtx, "SELECT updated_at FROM credentials WHERE organization_id=$1 AND slug='secret'", owner.OrganizationID).Scan(&prior); err != nil {
			return err
		}
		require.True(t, updated.Equal(prior))
		tag, err := pool.Exec(ctx, "UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE organization_id=$1 AND slug='secret'", owner.OrganizationID)
		rotated = tag.RowsAffected() == 1
		return err
	})
	refused, err := store.Accept(snapshot, approved, generation, received, sealed)
	require.True(t, rotated)
	require.Error(t, err, "accepted the pre-rotation credential from a stale transaction snapshot")
	require.Nil(t, refused)
	_, err = pool.Exec(ctx, "UPDATE credentials SET updated_at=$1 WHERE organization_id=$2 AND slug='secret'", updated, owner.OrganizationID)
	require.NoError(t, err)

	// Even simultaneous receivers cannot both accept the same batch.
	type outcome struct {
		delivery *capture.Delivery
		err      error
	}
	attempts := make(chan outcome, 2)
	for range 2 {
		go func() {
			delivery, err := store.Accept(ctx, approved, generation, received, sealed)
			attempts <- outcome{delivery, err}
		}()
	}
	winner, other := <-attempts, <-attempts
	if winner.err != nil {
		winner, other = other, winner
	}
	require.NoError(t, winner.err)
	require.ErrorIs(t, other.err, postgrescapture.ErrOwnership)
	require.Nil(t, other.delivery)
	next := winner.delivery
	require.NotNil(t, next)
	require.Equal(t, d.Batch, next.Batch)
	require.Equal(t, reader.End(), next.Reader.End())
	require.ErrorIs(t, reader.Discard(ctx), postgrescapture.ErrOwnership)
	require.Error(t, complete(&d))
	_, err = store.Accept(ctx, approved, generation, received, sealed)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	require.NoError(t, complete(next))
	resumed, err := store.Resume(ctx, owner, generation)
	require.NoError(t, err)
	require.Equal(t, uint64(20), resumed.End())
	require.NoError(t, resumed.Discard(ctx))

	// An empty snapshot also needs a single-use handoff.
	owner.SlotName = "empty"
	initial, id, err := store.ReserveSnapshot(ctx, owner, run)
	require.NoError(t, err)
	d.Reader = initial
	d.Batch = capture.Batch{End: 30, Data: []byte("empty snapshot")}
	empty := result.SQLResult{Rows: []map[string]any{}}
	approved.Owner = owner
	approved.Source.Slot = owner.SlotName
	setup, err := d.Seal(ctx, approved, empty)
	require.NoError(t, err)
	_, err = store.Accept(ctx, approved, id, empty, setup)
	require.Error(t, err)
	first, err := store.Accept(ctx, approved, [16]byte{}, empty, setup)
	require.NoError(t, err)
	require.Error(t, initial.Discard(ctx))
	require.NoError(t, complete(first))
	resumed, err = store.Resume(ctx, owner, id)
	require.NoError(t, err)
	require.Equal(t, uint64(30), resumed.End())
	require.NoError(t, resumed.Discard(ctx))
}

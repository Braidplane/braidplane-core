package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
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
	sealed, err := d.Seal(ctx, owner, run, rows)
	require.NoError(t, err)
	require.False(t, bytes.Contains(sealed, d.Batch.Data))
	raw, err := json.Marshal(rows)
	require.NoError(t, err)
	var received result.SQLResult
	require.NoError(t, json.Unmarshal(raw, &received))
	for _, mode := range []string{"no authority", "tenant", "generation", "snapshot", "run", "source", "rows", "corrupt"} {
		t.Run(mode, func(t *testing.T) {
			target, gen, scope, output, data := owner, generation, run, received, bytes.Clone(sealed)
			request := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
			switch mode {
			case "no authority":
				request = t.Context()
			case "tenant":
				target.OrganizationID++
			case "generation":
				gen[0] ^= 1
			case "snapshot":
				gen = [16]byte{}
			case "run":
				scope.Slug = "different"
			case "source":
				scope.Ref = "another"
			case "rows":
				output.Rows = []map[string]any{{"ordinal": "1"}}
			case "corrupt":
				data[len(data)-1] ^= 1
			}
			rejected, err := store.Accept(request, target, gen, scope, output, data)
			require.Error(t, err)
			require.Nil(t, rejected)
		})
	}
	// A failed check after token rotation must roll the entire exchange back.
	_, err = pool.Exec(ctx, "UPDATE data_source_refs SET slug='renamed' WHERE id=$1", owner.DataSourceRefID)
	require.NoError(t, err)
	_, err = store.Accept(ctx, owner, generation, run, received, sealed)
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	_, err = pool.Exec(ctx, "UPDATE data_source_refs SET slug='source' WHERE id=$1", owner.DataSourceRefID)
	require.NoError(t, err)

	// Even simultaneous receivers cannot both accept the same batch.
	type outcome struct {
		delivery *capture.Delivery
		err      error
	}
	attempts := make(chan outcome, 2)
	for range 2 {
		go func() {
			delivery, err := store.Accept(ctx, owner, generation, run, received, sealed)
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
	_, err = store.Accept(ctx, owner, generation, run, received, sealed)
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
	setup, err := d.Seal(ctx, owner, run, empty)
	require.NoError(t, err)
	_, err = store.Accept(ctx, owner, id, run, empty, setup)
	require.Error(t, err)
	first, err := store.Accept(ctx, owner, [16]byte{}, run, empty, setup)
	require.NoError(t, err)
	require.Error(t, initial.Discard(ctx))
	require.NoError(t, complete(first))
	resumed, err = store.Resume(ctx, owner, id)
	require.NoError(t, err)
	require.Equal(t, uint64(30), resumed.End())
	require.NoError(t, resumed.Discard(ctx))
}

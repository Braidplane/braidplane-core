package e2e

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime/internal/capture"
)

func TestReadClaim(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "capture source")
	store, owner, generation, _ := seedReader(t, pool, postgres.NewTransactionManager(pool))
	bound := boundRun(t, pool, owner)
	for name, change := range map[string]func(*postgrescapture.Run){
		"organization": func(r *postgrescapture.Run) { r.Org = "another" },
		"project":      func(r *postgrescapture.Run) { r.Project = "another" },
		"environment":  func(r *postgrescapture.Run) { r.Environment = "another" },
		"pipeline":     func(r *postgrescapture.Run) { r.Pipeline = "another" },
		"step":         func(r *postgrescapture.Run) { r.Step = "another" },
		"reference":    func(r *postgrescapture.Run) { r.Ref = "another" },
		"version":      func(r *postgrescapture.Run) { r.Version++ },
	} {
		t.Run("wrong "+name, func(t *testing.T) {
			run := bound
			change(&run)
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
			rows, d, err := store.Read(ctx, owner, generation, run, func(context.Context, func(context.Context) (uint64, error)) (result.SQLResult, capture.Batch, error) {
				t.Fatal("mismatched source reached the provider")
				return result.SQLResult{}, capture.Batch{}, nil
			})
			require.ErrorIs(t, err, postgrescapture.ErrOwnership)
			require.Zero(t, rows)
			require.Nil(t, d)
		})
	}
	for _, mode := range []string{"before progress", "before handoff", "unauthorized", "skipped", "twice", "failed", "canceled", "revoked", "rows only", "batch only", "stale", "idle", "delivery"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			revoked := false
			if mode != "unauthorized" {
				ctx = providercall.WithCheck(ctx, func(context.Context) error {
					if revoked {
						return context.Canceled
					}
					return nil
				})
			}
			rows := result.SQLResult{Rows: []map[string]any{{"operation": "insert"}}, RowCount: 1}
			batch := capture.Batch{End: 20, Data: []byte("private")}
			rename := func() {
				_, err := pool.Exec(ctx, "UPDATE data_source_refs SET slug='renamed' WHERE id=$1", owner.DataSourceRefID)
				require.NoError(t, err)
				t.Cleanup(func() {
					_, err := pool.Exec(context.WithoutCancel(ctx), "UPDATE data_source_refs SET slug='source' WHERE id=$1", owner.DataSourceRefID)
					require.NoError(t, err)
				})
			}
			called := false
			out, d, err := store.Read(ctx, owner, generation, bound, func(ctx context.Context, progress func(context.Context) (uint64, error)) (result.SQLResult, capture.Batch, error) {
				called = true
				if mode == "before progress" {
					rename()
					end, err := progress(ctx)
					require.ErrorIs(t, err, postgrescapture.ErrOwnership)
					require.Zero(t, end)
					return rows, batch, nil
				}
				if mode == "skipped" {
					return rows, batch, nil
				}
				end, err := progress(ctx)
				require.NoError(t, err)
				require.Equal(t, uint64(10), end)
				switch mode {
				case "before handoff":
					rename()
				case "twice":
					_, err = progress(ctx)
					require.Error(t, err)
				case "failed":
					return rows, batch, context.DeadlineExceeded
				case "canceled":
					cancel()
				case "revoked":
					revoked = true
				case "rows only":
					return rows, capture.Batch{}, nil
				case "batch only":
					return result.SQLResult{}, batch, nil
				case "stale":
					return rows, capture.Batch{End: end, Data: batch.Data}, nil
				case "idle":
					return result.SQLResult{}, capture.Batch{}, nil
				}
				return rows, batch, nil
			})
			switch mode {
			case "unauthorized":
				require.Error(t, err)
				require.False(t, called)
				require.Nil(t, d)
				require.Zero(t, out)
			case "before handoff", "before progress":
				require.ErrorIs(t, err, postgrescapture.ErrOwnership)
				require.Nil(t, d)
				require.Zero(t, out)
			case "delivery":
				require.NoError(t, err)
				require.Equal(t, rows, out)
				require.NotNil(t, d)
				require.Equal(t, batch, d.Batch)
				require.Equal(t, "run-new", d.RunSlug)
				require.Equal(t, owner.SourceStepSlug, string(d.Step))
				_, err = store.Resume(ctx, owner, generation)
				require.Error(t, err)
				require.NoError(t, d.Reader.Discard(ctx))
			case "idle":
				require.NoError(t, err)
				require.Nil(t, d)
			default:
				require.Error(t, err)
				require.Nil(t, d)
				require.Zero(t, out)
			}
			// Every path must leave the original checkpoint readable.
			fresh := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
			reader, err := store.Resume(fresh, owner, generation)
			require.NoError(t, err)
			require.Equal(t, uint64(10), reader.End())
			require.NoError(t, reader.Discard(fresh))
		})
	}
}

func boundRun(t *testing.T, pool *pgxpool.Pool, owner postgrescapture.Owner) postgrescapture.Run {
	t.Helper()
	bound := postgrescapture.Run{Project: "project", Environment: "dev", Pipeline: "pipeline-0", Version: int64(owner.PipelineVersionID), Step: "orders", Ref: "source", Slug: "run-new"}
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT slug FROM organizations WHERE id=$1", owner.OrganizationID).Scan(&bound.Org))
	return bound
}

func TestReadRejectsReplacedClaim(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "capture claim replacement")
	store, owner, generation, _ := seedReader(t, pool, postgres.NewTransactionManager(pool))
	run := boundRun(t, pool, owner)
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	var replacement postgrescapture.ClaimKey
	rows, pending, err := store.Read(ctx, owner, generation, run, func(ctx context.Context, progress func(context.Context) (uint64, error)) (result.SQLResult, capture.Batch, error) {
		end, err := progress(ctx)
		require.NoError(t, err)
		require.Equal(t, uint64(10), end)
		// The session has disconnected. Recovery fenced this worker while
		// its result was still in transit.
		prior, err := store.InspectRecovery(ctx, owner, generation)
		require.NoError(t, err)
		replacement, err = store.Recover(ctx, owner, prior)
		require.NoError(t, err)
		require.ErrorIs(t, providercall.CheckDispatch(ctx), postgrescapture.ErrOwnership)
		return result.SQLResult{Rows: []map[string]any{{"id": 1}}, RowCount: 1}, capture.Batch{End: 20, Data: []byte("late")}, nil
	})
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	require.Zero(t, rows)
	require.Nil(t, pending)
	// Neither the old worker's cleanup nor another read may take over.
	_, _, err = store.Read(ctx, owner, generation, run, func(context.Context, func(context.Context) (uint64, error)) (result.SQLResult, capture.Batch, error) {
		t.Fatal("busy source was contacted")
		return result.SQLResult{}, capture.Batch{}, nil
	})
	require.ErrorIs(t, err, postgrescapture.ErrOwnership)
	saved, err := store.Committed(ctx, replacement)
	require.NoError(t, err)
	require.Equal(t, uint64(10), saved.End)
	require.NoError(t, postgrescapture.Release(ctx, pool, owner.OrganizationID, generation, replacement.Token))
}

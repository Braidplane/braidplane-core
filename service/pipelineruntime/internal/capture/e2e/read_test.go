package e2e

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime/internal/capture"
)

func TestReadClaim(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "capture source")
	store, owner, generation, _ := seedReader(t, pool, postgres.NewTransactionManager(pool))
	for _, mode := range []string{"unauthorized", "skipped", "twice", "failed", "canceled", "revoked", "rows only", "batch only", "stale", "idle", "delivery"} {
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
			out, d, err := store.Read(ctx, owner, generation, "run-new", func(ctx context.Context, progress func(context.Context) (uint64, error)) (result.SQLResult, capture.Batch, error) {
				require.NotEqual(t, "unauthorized", mode)
				if mode == "skipped" {
					return rows, batch, nil
				}
				end, err := progress(ctx)
				require.NoError(t, err)
				require.Equal(t, uint64(10), end)
				switch mode {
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

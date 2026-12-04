package e2e

import (
	"io/fs"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/stretchr/testify/require"
)

func TestWishlistRemovalRequiresEmptyTable(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable Postgres")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "wishlist removal")
	conn, err := pool.Acquire(t.Context())
	require.NoError(t, err)
	defer conn.Release()

	tableExists := func() bool {
		t.Helper()
		var exists bool
		err := conn.QueryRow(t.Context(), "SELECT to_regclass('public.wishlist_registrations') IS NOT NULL").Scan(&exists)
		require.NoError(t, err)
		return exists
	}
	require.False(t, tableExists(), "fresh Core install")

	_, err = conn.Exec(t.Context(), `
		CREATE TABLE public.wishlist_registrations (work_email text PRIMARY KEY);
		INSERT INTO public.wishlist_registrations VALUES ('legacy@example.test');
	`)
	require.NoError(t, err)
	catalog, err := postgres.EmbeddedMigrationCatalog()
	require.NoError(t, err)
	migration, err := fs.ReadFile(catalog, "000025_remove_wishlist_registrations.up.sql")
	require.NoError(t, err)

	_, err = conn.Exec(t.Context(), string(migration))
	require.ErrorContains(t, err, "Resolve existing wishlist registrations")
	_, err = conn.Exec(t.Context(), "ROLLBACK")
	require.NoError(t, err)
	var records int
	err = conn.QueryRow(t.Context(), "SELECT count(*) FROM public.wishlist_registrations").Scan(&records)
	require.NoError(t, err)
	require.Equal(t, 1, records)

	_, err = conn.Exec(t.Context(), "DELETE FROM public.wishlist_registrations")
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), string(migration))
	require.NoError(t, err)
	require.False(t, tableExists())
}

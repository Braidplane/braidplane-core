package repostore

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadChangedFile(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	repo := t.TempDir()
	require.NoError(t, runGit(ctx, repo, "init", "--initial-branch=main"))
	require.NoError(t, runGit(ctx, repo, "config", "user.name", "Fixture"))
	require.NoError(t, runGit(ctx, repo, "config", "user.email", "fixture@example.test"))
	commit := func(value string) {
		require.NoError(t, os.WriteFile(filepath.Join(repo, "orders.csv"), []byte(value), 0o600))
		require.NoError(t, runGit(ctx, repo, "add", "--all"))
		require.NoError(t, runGit(ctx, repo, "commit", "--no-gpg-sign", "-m", "fixture"))
	}
	commit("id\n1\n")
	first, store, cleanup, err := ReadChangedFile(ctx, repo, "main", "orders.csv", "", 4096, nil)
	require.NoError(t, err)
	defer cleanup()
	data, err := store.ReadFile(ctx, "orders.csv", 4096)
	require.NoError(t, err)
	require.Equal(t, "id\n1\n", string(data))
	same, none, stop, err := ReadChangedFile(ctx, repo, "main", "orders.csv", first, 1, nil)
	require.NoError(t, err)
	require.Equal(t, first, same)
	require.Nil(t, none)
	require.Nil(t, stop)
	commit("id\n2\n")
	require.Error(t, verifyBranchCheckout(ctx, repo, "main", first))
	next, second, closeSecond, err := ReadChangedFile(ctx, repo, "main", "orders.csv", first, 4096, nil)
	require.NoError(t, err)
	defer closeSecond()
	require.NotEqual(t, first, next)
	data, err = second.ReadFile(ctx, "orders.csv", 4096)
	require.NoError(t, err)
	require.Equal(t, "id\n2\n", string(data))
	require.NoError(t, runGit(ctx, repo, "checkout", "--detach", "HEAD"))
	require.Error(t, verifyBranchCheckout(ctx, repo, "main", next))
}

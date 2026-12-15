package repostore

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestExactBranchTip(t *testing.T) {
	t.Parallel()
	for _, size := range []int{40, 64} {
		oid := strings.Repeat("a", size)
		branch := oid + "\trefs/heads/orders/main"
		other := oid + "\trefs/heads/main\n" + oid + "\trefs/tags/orders/main\n"
		got, err := exactBranchTip(other+branch, "orders/main")
		require.NoError(t, err)
		require.Equal(t, oid, got)
		for _, refs := range []string{other, branch + "\n" + branch, "abc\trefs/heads/orders/main", strings.Repeat("0", size) + "\trefs/heads/orders/main", strings.Repeat("g", size) + "\trefs/heads/orders/main"} {
			got, err = exactBranchTip(refs, "orders/main")
			require.Error(t, err)
			require.Empty(t, got)
		}
	}
}

func TestBranchTipDetectsAttributeOnlyChange(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	repo := t.TempDir()
	require.NoError(t, runGit(ctx, repo, "init", "--initial-branch=main"))
	require.NoError(t, runGit(ctx, repo, "config", "user.name", "Fixture"))
	require.NoError(t, runGit(ctx, repo, "config", "user.email", "fixture@example.test"))
	require.NoError(t, os.WriteFile(filepath.Join(repo, "orders.txt"), []byte("one\n"), 0o600))
	commit := func(eol string) (string, string, string) {
		require.NoError(t, os.WriteFile(filepath.Join(repo, ".gitattributes"), []byte("*.txt text eol="+eol+"\n"), 0o600))
		require.NoError(t, runGit(ctx, repo, "add", "--all"))
		require.NoError(t, runGit(ctx, repo, "commit", "--no-gpg-sign", "-m", eol))
		head, err := RemoteBranchTip(ctx, repo, "main", nil)
		require.NoError(t, err)
		blob, _, err := runGitCommandOutput(ctx, repo, nil, "rev-parse", "HEAD:orders.txt")
		require.NoError(t, err)
		store, cleanup, err := CloneReadFileRemote(ctx, repo, "main", "orders.txt", 4096, nil)
		require.NoError(t, err)
		defer cleanup()
		data, err := store.ReadFile(ctx, "orders.txt", 4096)
		require.NoError(t, err)
		return head, blob, string(data)
	}
	first, blob, lf := commit("lf")
	same, err := RemoteBranchTip(ctx, repo, "main", nil)
	require.NoError(t, err)
	require.Equal(t, first, same)
	second, other, crlf := commit("crlf")
	require.NotEqual(t, first, second)
	require.Equal(t, blob, other)
	require.Equal(t, "one\n", lf)
	require.Equal(t, "one\r\n", crlf)
	_, err = RemoteBranchTip(ctx, repo, "missing", nil)
	require.Error(t, err)
}

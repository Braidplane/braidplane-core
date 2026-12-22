//go:build linux || darwin

package repostore

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/schemaquota"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestCheckoutMissingAndNonDirectoryPaths(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := t.TempDir()
	s := &checkoutRepoStore{repoRoot: root}
	entries, err := s.ListFiles(ctx, "missing/sub")
	require.NoError(t, err)
	require.Equal(t, []FileEntry{}, entries)
	require.ErrorIs(t, s.DeleteFile(ctx, "missing/sub/item", "remove"), ErrFileNotFound)
	require.NoDirExists(t, filepath.Join(root, "missing"))
	require.NoError(t, writeRepositoryFile(root, "nested/item", []byte("original")))
	data, err := s.ReadFile(ctx, "nested", 20)
	require.ErrorIs(t, err, ErrInvalidPath)
	require.Nil(t, data)
	require.ErrorIs(t, s.DeleteFile(ctx, "nested", "remove"), ErrInvalidPath)
	entries, err = s.ListFiles(ctx, "nested/item")
	require.ErrorIs(t, err, ErrInvalidPath)
	require.Nil(t, entries)
	require.ErrorIs(t, s.WriteFile(ctx, "nested/item/child", []byte("new"), "add"), ErrInvalidPath)
	data, err = s.ReadFile(ctx, "nested/item", 8)
	require.NoError(t, err)
	require.Equal(t, "original", string(data))

	for _, name := range []string{"missing", "nested/item"} {
		invalid := &checkoutRepoStore{repoRoot: filepath.Join(root, name)}
		require.ErrorIs(t, invalid.WriteFile(ctx, "data", nil, "add"), ErrRepositorySetup)
		entries, err = invalid.ListFiles(ctx, ".")
		if name == "missing" {
			require.NoError(t, err)
			require.Equal(t, []FileEntry{}, entries)
			continue
		}
		require.ErrorIs(t, err, ErrRepositorySetup)
		require.NotContains(t, err.Error(), root)
	}
}

func TestCheckoutDiscoveryLimitsDiscardPartialResults(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	s := &checkoutRepoStore{repoRoot: root}
	path := strings.Repeat("d/", 33) + "leaf"
	require.NoError(t, writeRepositoryFile(root, path, []byte("ok")))
	entries, err := s.ListFiles(schemaquota.WithQuota(t.Context(), 100, 4096), ".")
	require.ErrorIs(t, err, ErrInvalidPath)
	require.Nil(t, entries)
	entries, err = s.ListFiles(schemaquota.WithQuota(t.Context(), 100, 4096), "d")
	require.NoError(t, err)
	require.Equal(t, []FileEntry{{Path: path, Size: 2}}, entries)
	entries, err = s.ListFiles(schemaquota.WithQuota(t.Context(), 1, 4096), "d")
	require.ErrorIs(t, err, xerror.ExecutionUnavailable())
	require.Nil(t, entries)
}

func TestCheckoutReadAfterFileGrowth(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	require.NoError(t, writeRepositoryFile(root, "data", []byte("abc")))
	f, err := os.Open(filepath.Join(root, "data"))
	require.NoError(t, err)

	info, err := f.Stat()
	require.NoError(t, err)
	require.NoError(t, writeRepositoryFile(root, "data", []byte("abcd")))
	data, err := readFileWithinLimit(f, info.Size())
	require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
	require.Nil(t, data)
	data, err = readRepositoryFile(root, "data", 0)
	require.NoError(t, err)
	require.Equal(t, "abcd", string(data))
	require.NoError(t, f.Close())
	for _, limit := range []int64{0, 3} {
		data, err = readFileWithinLimit(f, limit)
		require.ErrorIs(t, err, ErrRepositorySetup)
		require.Nil(t, data)
	}
}

func TestCheckoutInterruptedDirectoryRead(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dir, err := openRepositoryRoot(root)
	require.NoError(t, err)
	require.NoError(t, dir.Close())
	entries, err := listRepositoryFiles(canceledCheckoutContext(t), root, "")
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, entries)
	require.ErrorIs(t, listRepositoryDirectory(t.Context(), dir, "", &entries, 0), ErrRepositorySetup)
	require.Empty(t, entries)
}

func TestCheckoutCancellationLeavesFilesIntact(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	ctx := canceledCheckoutContext(t)
	_, err := newCheckoutRepoStore(ctx, root)
	require.ErrorIs(t, err, context.Canceled)
	s := &checkoutRepoStore{repoRoot: root}
	require.NoError(t, writeRepositoryFile(root, "item", []byte("old")))
	_, err = s.ReadFile(ctx, "item", 8)
	require.ErrorIs(t, err, context.Canceled)
	_, err = s.ListFiles(ctx, ".")
	require.ErrorIs(t, err, context.Canceled)
	exists, err := s.FileExists(ctx, "item")
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, exists)
	require.ErrorIs(t, s.DeleteFile(ctx, "item", "remove"), context.Canceled)
	data, err := s.ReadFile(t.Context(), "item", 8)
	require.NoError(t, err)
	require.Equal(t, "old", string(data))
}

func TestCheckoutMissingPathIsDistinctFromInvalidPath(t *testing.T) {
	t.Parallel()
	s := &checkoutRepoStore{repoRoot: t.TempDir()}
	for _, path := range []string{" ", ".", "/item"} {
		exists, err := s.FileExists(t.Context(), path)
		require.ErrorIs(t, err, ErrInvalidPath)
		require.False(t, exists)
	}
	exists, err := s.FileExists(t.Context(), "item")
	require.NoError(t, err)
	require.False(t, exists)
}

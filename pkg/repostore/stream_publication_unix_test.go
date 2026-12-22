//go:build linux || darwin

package repostore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/filestream"
	filepayload "github.com/Braidplane/braidplane-core/pkg/payload/file"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestCheckoutStreamRejectsInvalidInputs(t *testing.T) {
	t.Parallel()
	s := &checkoutRepoStore{repoRoot: t.TempDir()}
	ctx := t.Context()
	require.NoError(t, writeRepositoryFile(s.repoRoot, "dir/item", []byte("original")))
	for _, tc := range []struct {
		path string
		want error
	}{
		{"missing/item", ErrFileNotFound},
		{"absent", ErrFileNotFound},
		{"dir", ErrInvalidPath},
		{"dir/item", xerror.ExecutionResponseSizeExceeded()},
	} {
		var out bytes.Buffer
		meta, err := s.ReadFileTo(ctx, tc.path, 3, &out)
		require.ErrorIs(t, err, tc.want)
		require.Nil(t, meta)
		require.Zero(t, out.Len())
	}
	ref := publicationReference()
	src := strings.NewReader("new")
	require.ErrorIs(t, s.WriteFileFrom(ctx, "item", src, filepayload.Reference{}, true, "write"), filestream.ErrUnavailable)
	require.ErrorIs(t, s.WriteFileFrom(ctx, "../item", src, ref, true, "write"), ErrInvalidPath)
	require.ErrorIs(t, s.WriteFileFrom(ctx, "dir", src, ref, true, "write"), ErrInvalidPath)
	require.ErrorIs(t, s.WriteFileFrom(canceledCheckoutContext(t), "item", src, ref, true, "write"), context.Canceled)
	require.Equal(t, 3, src.Len())
	require.NoFileExists(t, filepath.Join(s.repoRoot, "item"))
	require.ErrorIs(t, s.WriteFileFrom(ctx, "dir/item", strings.NewReader("long"), ref, true, "write"), xerror.ExecutionResponseSizeExceeded())
	requireOnlyPublishedItem(t, filepath.Join(s.repoRoot, "dir"), "original")
}

func publicationReference() filepayload.Reference {
	return filepayload.Reference{ID: "ea946443-7b39-4f64-8faf-eb3fac36c17f", SizeBytes: 3, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("new")))}
}

func requireOnlyPublishedItem(t *testing.T, root, want string) {
	t.Helper()
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	data, err := os.ReadFile(filepath.Join(root, "item"))
	require.NoError(t, err)
	require.Equal(t, want, string(data))
}

type publishDuringCopy func()

func (publish publishDuringCopy) Read([]byte) (int, error) {
	publish()
	return 0, io.EOF
}

func TestCheckoutStreamConcurrentPublication(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		overwrite bool
		want      string
		wantErr   error
	}{
		{"create only", false, "first", ErrFileExists},
		{"replace", true, "new", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			// Publish after the initial existence check, before the final link or rename.
			src := io.MultiReader(publishDuringCopy(func() {
				require.NoError(t, os.WriteFile(filepath.Join(root, "item"), []byte("first"), 0o600))
			}), strings.NewReader("new"))
			err := writeRepositoryStream(t.Context(), root, "item", src, publicationReference(), tc.overwrite)
			require.ErrorIs(t, err, tc.wantErr)
			requireOnlyPublishedItem(t, root, tc.want)
		})
	}
}

func TestCheckoutStreamPublishAndRenameFailure(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := t.TempDir()
	ref := publicationReference()
	require.NoError(t, writeRepositoryStream(ctx, root, "item", strings.NewReader("new"), ref, false))
	requireOnlyPublishedItem(t, root, "new")
	require.ErrorIs(t, writeRepositoryStream(ctx, filepath.Join(root, "item"), "child", strings.NewReader("new"), ref, false), ErrRepositorySetup)
	src := io.MultiReader(publishDuringCopy(func() {
		require.NoError(t, os.Mkdir(filepath.Join(root, "dir"), 0o700))
	}), strings.NewReader("new"))
	err := writeRepositoryStream(ctx, root, "dir", src, ref, true)
	require.ErrorIs(t, err, syscall.EISDIR)
	require.DirExists(t, filepath.Join(root, "dir"))
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.Equal(t, "item", entries[1].Name())
}

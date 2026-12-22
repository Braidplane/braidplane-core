package repostore

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestRevisionSelectionReadFailuresAndCleanup(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root, tip := newRevisionSelectionRepo(t)
	for _, tc := range []struct {
		branch, path string
		limit        int64
		want         error
	}{
		{"main", "report", 0, xerror.ValidationFailed()},
		{"main", "../report", 4, ErrInvalidPath},
		{"absent", "report", 4, ErrRepositorySetup},
		{"main", "nested", 8, ErrInvalidPath},
	} {
		got, store, cleanup, err := ReadChangedFile(ctx, root, tc.branch, tc.path, "", tc.limit, nil)
		if cleanup != nil {
			t.Cleanup(cleanup)
		}
		require.ErrorIs(t, err, tc.want)
		require.Empty(t, got)
		require.Nil(t, store)
		require.Nil(t, cleanup)
	}
	got, store, cleanup, err := ReadChangedFile(ctx, root, "main", "missing/report", "", 4, nil)
	require.NoError(t, err)
	cleanup = sync.OnceFunc(cleanup)
	t.Cleanup(cleanup)
	require.Equal(t, tip, got)
	data, err := store.ReadFile(ctx, "missing/report", 4)
	require.ErrorIs(t, err, ErrFileNotFound)
	require.Nil(t, data)
	checkout := store.(*checkoutRepoStore).repoRoot
	require.DirExists(t, checkout)
	cleanup()
	require.NoDirExists(t, checkout)
	require.FileExists(t, filepath.Join(root, "report"))
	_, selected, release, err := ReadChangedFile(ctx, root, "main", "report", "", 4, nil)
	require.NoError(t, err)
	defer release()
	data, err = selected.ReadFile(ctx, "report", 3)
	require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
	require.Nil(t, data)
	data, err = selected.ReadFile(ctx, "report", 4)
	require.NoError(t, err)
	require.Equal(t, "base", string(data))
}

func TestProposalSelectionRequiresValidBase(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root, _ := newRevisionSelectionRepo(t)
	for _, tc := range []struct {
		url, base, branch string
		want              error
	}{
		{root, "", "proposal", ErrInvalidPath},
		{root, "main", "bad..branch", ErrInvalidPath},
		{root, "missing", "proposal", ErrRepositorySetup},
		{filepath.Join(root, "absent"), "main", "proposal", ErrRepositorySetup},
	} {
		base, head, err := ProposalHeads(ctx, tc.url, tc.base, tc.branch, nil)
		require.ErrorIs(t, err, tc.want)
		require.Empty(t, base)
		require.Empty(t, head)
	}
	denied := providercall.WithCheck(ctx, func(context.Context) error { return context.Canceled })
	_, _, err := ProposalHeads(denied, root, "main", "proposal", nil)
	require.ErrorIs(t, err, context.Canceled)
}

func TestProposalSelectionRejectsStaleAndUnchangedInputs(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root, tip := newRevisionSelectionRepo(t)
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte("base")))
	preserved := ProposalFile{Path: "report", BeforeSHA256: digest}
	for _, tc := range []struct {
		name string
		file ProposalFile
		want error
	}{
		{"directory target", ProposalFile{Path: "nested", Content: []byte("replacement")}, ErrInvalidPath},
		{"missing input", ProposalFile{Path: "missing", BeforeSHA256: digest}, ErrFileNotFound},
		{"existing target", ProposalFile{Path: "report", Content: []byte("new")}, ErrFileExists},
		{"same bytes", ProposalFile{Path: "report", BeforeSHA256: digest, Content: []byte("base")}, ErrInvalidPath},
		{"only preserved", preserved, ErrInvalidPath},
		{"file as parent", ProposalFile{Path: "report/data", Content: []byte("new")}, ErrInvalidPath},
		{"noncanonical", ProposalFile{Path: "./report"}, ErrInvalidPath},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id, err := StageProposal(ctx, root, "main", tip, digest, 1700000000, []ProposalFile{tc.file})
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, id)
		})
	}
	files := []ProposalFile{preserved, {Path: "added", Content: []byte("new")}}
	_, err := StageProposal(ctx, root, "main", strings.Repeat("0", len(tip)), digest, 1700000000, files)
	require.ErrorIs(t, err, ErrRepositorySetup)
	_, err = StageProposal(ctx, root, "main", tip, "invalid", 1700000000, files)
	require.ErrorIs(t, err, ErrInvalidPath)
	require.NoError(t, os.WriteFile(filepath.Join(root, ".git", "index.lock"), nil, 0o600))
	_, err = StageProposal(ctx, root, "main", tip, digest, 1700000000, files)
	require.ErrorIs(t, err, ErrRepositorySetup)
	require.NoError(t, verifyBranchCheckout(ctx, root, "main", tip))
	require.NoFileExists(t, filepath.Join(root, "added"))
}

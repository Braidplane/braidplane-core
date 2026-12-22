package repostore

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func canceledCheckoutContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	return ctx
}

func newRevisionSelectionRepo(t *testing.T) (string, string) {
	t.Helper()
	root := t.TempDir()
	ctx := t.Context()
	require.NoError(t, runGit(ctx, root, "init", "--initial-branch=main"))
	store, err := newCheckoutRepoStore(ctx, root)
	require.NoError(t, err)
	require.NoError(t, store.WriteFile(ctx, "nested/item", []byte("value"), "add directory"))
	require.NoError(t, store.WriteFile(ctx, "report", []byte("base"), ""))
	tip, _, err := runGitCommandOutput(ctx, root, nil, "rev-parse", "HEAD")
	require.NoError(t, err)
	return root, tip
}

func TestCheckoutGitRepeatedWriteKeepsRevision(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root, tip := newRevisionSelectionRepo(t)
	store, err := newCheckoutRepoStore(ctx, root)
	require.NoError(t, err)
	require.NoError(t, store.WriteFile(ctx, "report", []byte("base"), "redundant"))
	require.ErrorIs(t, runGit(ctx, root, "rev-parse", "--quiet", "--verify", "refs/heads/absent"), ErrRepositorySetup)
	got, _, err := runGitCommandOutput(ctx, root, nil, "log", "-1", "--format=%H:%s")
	require.NoError(t, err)
	require.Equal(t, tip+":"+defaultCommitMessage, got)
	require.NoError(t, os.WriteFile(filepath.Join(root, ".git", "index.lock"), nil, 0o600))
	require.ErrorIs(t, store.WriteFile(ctx, "report", []byte("changed"), "blocked"), ErrRepositorySetup)
	require.NoError(t, verifyBranchCheckout(ctx, root, "main", tip))
}

func TestCheckoutGitSetupAndIndexFailures(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := t.TempDir()
	_, err := newCheckoutRepoStore(ctx, " ")
	require.ErrorIs(t, err, ErrInvalidPath)
	_, err = newCheckoutRepoStore(ctx, root)
	require.ErrorIs(t, err, ErrRepositorySetup)
	require.NoError(t, runGit(ctx, root, "init", "--initial-branch=main"))
	require.NoError(t, os.WriteFile(filepath.Join(root, ".git", "config.lock"), nil, 0o600))
	_, err = newCheckoutRepoStore(ctx, root)
	require.ErrorIs(t, err, ErrRepositorySetup)
	require.NoError(t, os.WriteFile(filepath.Join(root, ".git", "index"), []byte("truncated"), 0o600))
	changed, err := hasStagedChanges(ctx, root, "report")
	require.ErrorIs(t, err, ErrRepositorySetup)
	require.False(t, changed)
	require.NoError(t, os.WriteFile(filepath.Join(root, ".git", "config"), []byte("[broken"), 0o600))
	configured, err := hasGitConfig(ctx, root, "user.name")
	require.ErrorIs(t, err, ErrRepositorySetup)
	require.False(t, configured)
}

func TestCheckoutGitUnavailableWorkingDirectory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "removed")
	require.ErrorIs(t, ensureCommitIdentity(ctx, root), ErrRepositorySetup)
	configured, err := hasGitConfig(ctx, root, "user.name")
	require.ErrorIs(t, err, ErrRepositorySetup)
	require.False(t, configured)
	changed, err := hasStagedChanges(ctx, root, "report")
	require.ErrorIs(t, err, ErrRepositorySetup)
	require.False(t, changed)
}

func TestCheckoutGitRejectsOversizedBlobOutput(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	ctx := t.Context()
	require.NoError(t, runGit(ctx, root, "init", "--initial-branch=main"))
	require.NoError(t, os.WriteFile(filepath.Join(root, "large"), make([]byte, gitCommandOutputMax+1), 0o600))
	oid, _, err := runGitCommandOutput(ctx, root, nil, "hash-object", "-w", "large")
	require.NoError(t, err)
	data, _, err := runGitCommandRawOutput(ctx, root, nil, "cat-file", "blob", oid)
	require.ErrorIs(t, err, errGitCommandOutputExceeded)
	require.LessOrEqual(t, len(data), gitCommandOutputMax)
}

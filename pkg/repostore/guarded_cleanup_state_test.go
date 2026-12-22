package repostore

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func cleanupHistoryGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, detail, err := runGitCommandOutput(t.Context(), dir, localGitCleanupEnv(), args...)
	require.NoError(t, err, detail)
	return out
}

func cleanupHistoryRepo(t *testing.T) (string, string) {
	t.Helper()
	dir := t.TempDir()
	cleanupHistoryGit(t, dir, "init", "--template=", "--initial-branch=main")
	cleanupHistoryGit(t, dir, "config", "user.name", "Fixture")
	cleanupHistoryGit(t, dir, "config", "user.email", "fixture@example.test")
	for _, file := range []string{"saved", "retained"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, file), []byte(file), 0o600))
	}
	cleanupHistoryGit(t, dir, "add", "saved", "retained")
	cleanupHistoryGit(t, dir, "commit", "-m", "Initial files")
	return dir, cleanupHistoryGit(t, dir, "rev-parse", "HEAD")
}

func TestGuardedCleanupPreservesUnverifiedFiles(t *testing.T) {
	dir, base := cleanupHistoryRepo(t)
	allow := func(context.Context) error { return nil }
	saved := GitCleanupFile{Path: "saved", Commit: base}
	check := func(guard func(context.Context) error, want error, files ...GitCleanupFile) {
		ctx := t.Context()
		if guard != nil {
			ctx = providercall.WithCheck(ctx, guard)
		}
		t.Helper()
		changed, err := CommitGuardedCleanup(ctx, dir, files)
		require.ErrorIs(t, err, want)
		require.False(t, changed)
		require.Equal(t, base, cleanupHistoryGit(t, dir, "rev-parse", "HEAD"))
		require.Equal(t, "retained\nsaved", cleanupHistoryGit(t, dir, "ls-files"))
	}
	check(nil, ErrRepositorySetup, saved)
	check(allow, ErrGitCleanupConflict, saved)
	fetchCleanupHistory(t, dir)
	unrelated := cleanupHistoryGit(t, dir, "commit-tree", "HEAD^{tree}", "-m", "Another root")
	for _, invalid := range []GitCleanupFile{saved, {Path: "retained", Commit: strings.Repeat("0", len(base))}, {Path: "retained", Commit: unrelated}} {
		check(allow, ErrGitCleanupConflict, saved, invalid)
	}
	denied := func(context.Context) error { return context.Canceled }
	check(denied, context.Canceled, saved)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "retained"), []byte("pending"), 0o600))
	cleanupHistoryGit(t, dir, "add", "retained")
	check(allow, ErrGitCleanupConflict, saved)
	require.Equal(t, "pending", cleanupHistoryGit(t, dir, "show", ":retained"))
}

func TestGuardedCleanupCommitsOnlySavedDeletion(t *testing.T) {
	dir, base := cleanupHistoryRepo(t)
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	fetchCleanupHistory(t, dir)
	files := []GitCleanupFile{{Path: "saved", Commit: base}}
	changed, err := CommitGuardedCleanup(ctx, dir, files)
	require.NoError(t, err)
	require.True(t, changed)
	require.Equal(t, "D\tsaved", cleanupHistoryGit(t, dir, "diff", "--name-status", base, "HEAD"))
	require.Equal(t, "retained", cleanupHistoryGit(t, dir, "show", "HEAD:retained"))
	head := cleanupHistoryGit(t, dir, "rev-parse", "HEAD")
	fetchCleanupHistory(t, dir)
	changed, err = CommitGuardedCleanup(ctx, dir, files)
	require.NoError(t, err)
	require.False(t, changed)
	require.Equal(t, head, cleanupHistoryGit(t, dir, "rev-parse", "HEAD"))
}

func TestGuardedCleanupReportsLockedIndexAndRef(t *testing.T) {
	for _, lock := range []string{"index.lock", "refs/heads/main.lock"} {
		t.Run(lock, func(t *testing.T) {
			dir, base := cleanupHistoryRepo(t)
			fetchCleanupHistory(t, dir)
			require.NoError(t, os.WriteFile(filepath.Join(dir, ".git", lock), nil, 0o600))
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
			changed, err := CommitGuardedCleanup(ctx, dir, []GitCleanupFile{{Path: "saved", Commit: base}})
			require.ErrorIs(t, err, ErrRepositorySetup)
			require.False(t, changed)
			require.Equal(t, base, cleanupHistoryGit(t, dir, "rev-parse", "HEAD"))
			want := "retained\nsaved"
			if lock != "index.lock" {
				want = "retained"
			}
			require.Equal(t, want, cleanupHistoryGit(t, dir, "ls-files"))
		})
	}
}

func TestGuardedPushRequiresSingleDescendant(t *testing.T) {
	dir, base := cleanupHistoryRepo(t)
	ctx := WithGuardedSSHRead(providercall.WithCheck(t.Context(), func(context.Context) error { return nil }), hostguard.DestinationPolicy{})
	const remote = "ssh://git@example.test/repo"
	require.ErrorIs(t, PushGuardedFile(ctx, dir, remote, "bad..ref", nil), xerror.ValidationFailed())
	require.ErrorIs(t, PushGuardedFile(ctx, dir, remote, "main", nil), ErrRepositorySetup)
	fetchCleanupHistory(t, dir)
	require.NoError(t, PushGuardedFile(ctx, dir, remote, "main", nil))
	cleanupHistoryGit(t, dir, "commit", "--allow-empty", "-m", "First")
	cleanupHistoryGit(t, dir, "commit", "--allow-empty", "-m", "Second")
	require.ErrorIs(t, PushGuardedFile(ctx, dir, remote, "main", nil), ErrRepositorySetup)
	require.Equal(t, base, cleanupHistoryGit(t, dir, "rev-parse", "FETCH_HEAD"))
}

func TestRemoteCreateOnlyRejectsForceAndInvalidBranch(t *testing.T) {
	dir, base := cleanupHistoryRepo(t)
	remote := t.TempDir()
	cleanupHistoryGit(t, remote, "init", "--bare", "--template=")
	env := withGitEnvOverrides(localGitCleanupEnv(), "GIT_ALLOW_PROTOCOL=file")
	client := NewRemoteGit()
	require.NoError(t, client.PushRemote(t.Context(), dir, remote, env, PushOptions{CreateOnly: true, Refspec: base + ":refs/heads/main"}))
	cleanupHistoryGit(t, dir, "commit", "--allow-empty", "-m", "New tip")
	tip := cleanupHistoryGit(t, dir, "rev-parse", "HEAD")
	for _, opts := range []PushOptions{
		{CreateOnly: true, Force: true, Refspec: tip + ":refs/heads/main"},
		{CreateOnly: true, Refspec: tip + ":refs/heads/bad..name"},
	} {
		require.ErrorIs(t, client.PushRemote(t.Context(), dir, remote, env, opts), ErrInvalidPath)
	}
	require.Equal(t, base, cleanupHistoryGit(t, remote, "rev-parse", "refs/heads/main"))
}

func TestRemoteCandidateRejectsUnavailableBlob(t *testing.T) {
	dir, base := cleanupHistoryRepo(t)
	t.Chdir(dir)
	_, err := ReadCommitFile(t.Context(), base, "../saved")
	require.ErrorIs(t, err, ErrInvalidPath)
	_, err = ReadCommitFile(t.Context(), strings.Repeat("0", len(base)), "saved")
	require.ErrorIs(t, err, xerror.ValidationFailed())
	blob := cleanupHistoryGit(t, dir, "rev-parse", "HEAD:saved")
	require.NoError(t, os.Remove(filepath.Join(dir, ".git", "objects", blob[:2], blob[2:])))
	_, err = ReadCommitFile(t.Context(), base, "saved")
	require.ErrorIs(t, err, ErrRepositorySetup)
	require.ErrorIs(t, prepareFileCheckout(t.Context(), dir, fileCheckout{path: "saved", maxBytes: 10}, nil), ErrRepositorySetup)
	require.Equal(t, "retained", cleanupHistoryGit(t, dir, "show", "HEAD:retained"))
}

func fetchCleanupHistory(t *testing.T, dir string) {
	t.Helper()
	_, err := runGitCommand(t.Context(), dir, withGitEnvOverrides(localGitCleanupEnv(), "GIT_ALLOW_PROTOCOL=file"), "fetch", ".", "main")
	require.NoError(t, err)
}

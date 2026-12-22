package repostore

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestRemoteOperationsRejectMalformedDestinations(t *testing.T) {
	ctx := t.Context()
	client := NewRemoteGit()
	dir := t.TempDir()
	for _, remote := range []string{" ", "https://%zz", "git@github.com:%zz", "git@gitlab.com:%zz"} {
		t.Run(remote, func(t *testing.T) {
			env := []string{"GITHUB_TOKEN=fixture", "GITLAB_TOKEN=fixture", "GIT_ALLOW_PROTOCOL="}
			require.ErrorIs(t, client.CheckRemote(ctx, remote, env), ErrRepositorySetup)
			branches, err := client.ListRemoteBranches(ctx, remote, env)
			require.ErrorIs(t, err, ErrRepositorySetup)
			require.Nil(t, branches)
			store, path, cleanup, err := client.CloneRemote(ctx, remote, "main", env)
			require.ErrorIs(t, err, ErrRepositorySetup)
			require.Nil(t, store)
			require.Empty(t, path)
			require.Nil(t, cleanup)
			require.ErrorIs(t, client.PushRemote(ctx, dir, remote, env, PushOptions{}), ErrRepositorySetup)
			tip, err := RemoteBranchTip(ctx, remote, "main", env)
			require.ErrorIs(t, err, ErrRepositorySetup)
			require.Empty(t, tip)
			_, _, cleanup, err = CloneNativeFileRemote(ctx, remote, "main", "data", 10, env)
			require.ErrorIs(t, err, ErrRepositorySetup)
			require.Nil(t, cleanup)
		})
	}
}

func TestRemoteProviderIdentityPreservesIncompletePaths(t *testing.T) {
	for _, raw := range []string{"", "https://github.com/", "https://gitlab.com/.git"} {
		require.Equal(t, raw, NormalizeRemoteURL(raw))
	}
	const remote = "ssh://git@github.com/team/repo"
	env := []string{"GITHUB_TOKEN=fixture"}
	url, got, cleanup, err := providerPATGitEnv(remote, env, ProviderGitHub)
	require.NoError(t, err)
	defer cleanup()
	require.Equal(t, remote, url)
	require.Equal(t, env, got)
	require.Equal(t, "failed https://[REDACTED]@example.test/repo", SanitizeGitErrorDetail("failed https://user:fixture@example.test/repo"))
	require.Equal(t, "git clone failed", gitRemoteCommandPublicDetail("clone", " "))
}

func TestRemoteBranchTipRejectsInvalidOrExcessRefs(t *testing.T) {
	for _, branch := range []string{"", "-main", "bad..name"} {
		tip, err := RemoteBranchTip(t.Context(), t.TempDir(), branch, nil)
		require.ErrorIs(t, err, xerror.ValidationFailed())
		require.Empty(t, tip)
	}
	oid := strings.Repeat("a", 40)
	var refs strings.Builder
	refs.WriteString("malformed\trefs/heads/main\textra\n")
	fmt.Fprintf(&refs, "%s\trefs/heads/main\n", oid)
	tip, err := exactBranchTip(refs.String(), "main")
	require.NoError(t, err)
	require.Equal(t, oid, tip)
	for i := range gitRemoteBranchMax {
		fmt.Fprintf(&refs, "%s\trefs/heads/topic%d\n", oid, i)
	}
	tip, err = exactBranchTip(refs.String(), "main")
	require.ErrorIs(t, err, ErrRepositorySetup)
	require.Empty(t, tip)
}

func TestRemoteGuardRequiresMatchingTransport(t *testing.T) {
	ctx := t.Context()
	checked := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	https := WithGuardedHTTPSRead(checked, hostguard.DestinationPolicy{})
	ssh := WithGuardedSSHRead(checked, hostguard.DestinationPolicy{})
	const remote = "https://example.test/repo"
	require.ErrorIs(t, CheckGuardedRemote(ctx, remote, nil), xerror.Unavailable(xerror.DataSource))
	require.ErrorIs(t, CheckGuardedRemote(checked, remote, nil), xerror.Unavailable(xerror.DataSource))
	require.ErrorIs(t, PushGuardedFile(ctx, t.TempDir(), remote, "main", nil), xerror.ExecutionUnavailable())
	for _, tc := range []struct {
		ctx  context.Context
		url  string
		want error
	}{
		{https, "https:///repo", ErrRepositorySetup},
		{https, "ssh://git@example.test/repo", xerror.Unavailable(xerror.DataSource)},
		{https, remote + "?extra", xerror.ValidationFailed()},
		{ssh, remote, xerror.Unavailable(xerror.DataSource)},
		{ssh, "https:///repo", ErrRepositorySetup},
		{ssh, "ssh://git@example.test/repo", xerror.InvalidCredentials()},
	} {
		require.ErrorIs(t, CheckGuardedRemote(tc.ctx, tc.url, nil), tc.want)
		path, cleanup, err := CloneGuardedCleanupBranch(tc.ctx, tc.url, "main", nil)
		require.ErrorIs(t, err, tc.want)
		require.Empty(t, path)
		require.Nil(t, cleanup)
	}
	path, cleanup, err := CloneGuardedCleanupBranch(ctx, remote, "main", nil)
	require.ErrorIs(t, err, ErrRepositorySetup)
	require.Empty(t, path)
	require.Nil(t, cleanup)
}

func TestRemoteCloneCancellationDiscardsTemporaryCheckout(t *testing.T) {
	root := t.TempDir()
	remote := t.TempDir()
	t.Setenv("TMPDIR", root)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	client := NewRemoteGit()
	require.ErrorIs(t, client.CheckRemote(ctx, remote, nil), ErrRepositorySetup)
	_, path, cleanup, err := client.CloneRemote(ctx, remote, "main", nil)
	require.ErrorIs(t, err, ErrRepositorySetup)
	require.Empty(t, path)
	require.Nil(t, cleanup)
	entries, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Empty(t, entries)
	t.Setenv("TMPDIR", filepath.Join(root, "missing"))
	_, path, cleanup, err = client.CloneRemote(t.Context(), remote, "main", nil)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.Empty(t, path)
	require.Nil(t, cleanup)
}

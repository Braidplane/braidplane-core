package pipelinegit

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

// Use a disposable directory as the provider transport so real Git reads stay local.
func snapshotDirectoryAuth(t *testing.T, root string) datasourcessvc.GitExecutionAuth {
	t.Helper()
	config, err := json.Marshal(map[string]string{"repo_url": root})
	require.NoError(t, err)
	return datasourcessvc.GitExecutionAuth{DataSourceType: model.DataSourceTypeGitlab, ConfigJSON: config, CredentialsJSON: []byte(`{"auth_type":"https"}`)}
}

func TestSourceSnapshotSelectionPinsBranchAndBoundsContents(t *testing.T) {
	ctx := t.Context()
	_, root, commit := newCommittedSourceRepo(t)
	runSourceResolverGit(t, ctx, root, "branch", "-M", "saved")
	runSourceResolverGit(t, ctx, root, "checkout", "-B", "later")
	require.NoError(t, os.WriteFile(filepath.Join(root, "notes"), []byte("next"), 0o600))
	runSourceResolverGit(t, ctx, root, "add", "notes")
	runSourceResolverGit(t, ctx, root, "commit", "-m", "advance default branch")
	const path = "pipelines/daily-sync.pipeline.yaml"
	content := []byte("metadata:\n  slug: daily-sync\n")
	q := RemoteSourceRequest{Auth: snapshotDirectoryAuth(t, root), Branch: "saved", MaxFiles: 1, MaxBytes: int64(len(content))}
	snapshot, err := ExecuteGitSourceSnapshot(ctx, q)
	require.NoError(t, err)
	require.Equal(t, &commit, snapshot.LastAppliedCommit)
	require.Equal(t, new("refs/heads/saved"), snapshot.SourceRef)
	require.Equal(t, map[string][]byte{path: content}, snapshot.Files)
	q.Branch = "later"
	snapshot, err = ExecuteGitSourceSnapshot(ctx, q)
	require.ErrorContains(t, err, "file-count limit")
	require.Nil(t, snapshot)
	q.MaxFiles = 2
	snapshot, err = ExecuteGitSourceSnapshot(ctx, q)
	require.ErrorContains(t, err, "byte limit")
	require.Nil(t, snapshot)
	q.Branch = "absent"
	snapshot, err = ExecuteGitSourceSnapshot(ctx, q)
	require.ErrorContains(t, err, "clone Git source")
	require.Nil(t, snapshot)
	before := repostore.ResolveGitMetadata(ctx, root)
	require.ErrorContains(t, ExecuteResolvedGitDelete(ctx, RemoteDeleteRequest{Auth: q.Auth, Operation: DeleteFileOperation{Branch: &q.Branch, Path: path}}), "clone git datasource")
	require.Equal(t, before, repostore.ResolveGitMetadata(ctx, root))

	q.Auth = snapshotDirectoryAuth(t, filepath.Join(root, "missing"))
	snapshot, err = ExecuteGitSourceSnapshot(ctx, q)
	require.ErrorContains(t, err, "Git source pre-flight check")
	require.Nil(t, snapshot)
}

func TestSourceSnapshotSelectionReadOnlyCopies(t *testing.T) {
	ctx := t.Context()
	files := map[string][]byte{"a/x": []byte("abc"), "ab/y": []byte("d")}
	store := NewSnapshotRepoStore(files)
	files["a/x"][0] = 'z'
	delete(files, "ab/y")
	entries, err := store.ListFiles(ctx, ".")
	require.NoError(t, err)
	require.Equal(t, []repostore.FileEntry{{Path: "a/x", Size: 3}, {Path: "ab/y", Size: 1}}, entries)
	entries, err = store.ListFiles(ctx, " /a/ ")
	require.NoError(t, err)
	require.Equal(t, []repostore.FileEntry{{Path: "a/x", Size: 3}}, entries)
	first, err := store.ReadFile(ctx, "a/x", 3)
	require.NoError(t, err)
	first[0] = 'x'
	require.ErrorContains(t, store.WriteFile(ctx, "a/x", nil, "replace"), "read-only")
	require.ErrorContains(t, store.DeleteFile(ctx, "a/x", "remove"), "read-only")
	exists, err := store.FileExists(ctx, "a/x")
	require.NoError(t, err)
	require.True(t, exists)
	data, err := store.ReadFile(ctx, "a/x", 2)
	require.ErrorContains(t, err, "byte limit")
	require.Nil(t, data)
	_, err = store.ReadFile(ctx, "missing", 0)
	require.ErrorIs(t, err, repostore.ErrFileNotFound)
	data, err = store.ReadFile(ctx, "a/x", 0)
	require.NoError(t, err)
	require.Equal(t, "abc", string(data))
}

func TestSourceSnapshotSelectionRejectsUnboundReads(t *testing.T) {
	ctx := t.Context()
	check := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	denied := providercall.WithCheck(ctx, func(context.Context) error { return context.Canceled })
	q := RemoteSourceRequest{Reviewed: &ReviewedBackendExecution{}}
	reject := func(ctx context.Context, want error) {
		t.Helper()
		s, err := ExecuteGitSourceSnapshot(ctx, q)
		require.ErrorIs(t, err, want)
		require.Nil(t, s)
	}
	reject(ctx, ErrReviewedBackendExecutionStale)
	reject(denied, context.Canceled)
	reject(check, authorization.ErrQueuedAuthorityLost)
	q.Reviewed = nil
	_, err := ExecuteGitSourceSnapshot(ctx, q)
	require.ErrorContains(t, err, "limits")
	q.MaxBytes, q.MaxFiles = 32, 1
	_, err = ExecuteGitSourceSnapshot(ctx, q)
	require.ErrorContains(t, err, "invalid Git credentials")
	q.Branch, q.DataSourceSlug = "stable", "source"
	q.Delegated = &datasourcessvc.DelegatedGitProjectSource{Branch: "other", Source: "source", Repository: "example.test/org/repo"}
	reject(check, authorization.ErrQueuedAuthorityLost)
	q.Delegated.Branch = q.Branch
	reject(check, authorization.ErrQueuedDelegationDenied)
}

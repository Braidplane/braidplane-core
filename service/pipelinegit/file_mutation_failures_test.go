package pipelinegit

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func TestFileMutationFailureStopsPushAndReleasesClone(t *testing.T) {
	_, err := NewFileExecutor(nil)
	require.ErrorContains(t, err, "resolver")
	for _, stage := range []string{"auth", "preflight", "read", "write", "delete", "push"} {
		t.Run(stage, func(t *testing.T) {
			var released []string
			auth := fakeGitAuthResolver{resolveFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitDataSourceAuth, error) {
				if stage == "auth" {
					return nil, context.Canceled
				}
				return &datasourcessvc.GitDataSourceAuth{RepoURL: "local", Cleanup: func() { released = append(released, "auth") }}, nil
			}}
			store := &recordingOperationRepoStore{readContent: []byte("previous")}
			remote := &recordingRemoteGit{repoStore: store, cleanup: func() { released = append(released, "clone") }}
			executor := &fileExecutor{gitAuthResolver: auth, remoteGit: remote}
			want := context.Canceled
			switch stage {
			case "preflight":
				executor.remoteGit = proposalPreflightFailure{remote}
			case "read":
				store.readErr = want
			case "write":
				remote.repoStore = proposalWriteFailure{store}
				want = xerror.Forbidden(xerror.RepoFile)
			case "delete":
				store.deleteErr = want
			case "push":
				remote.pushErr = want
			}
			var err error
			if stage == "delete" {
				err = executor.DeleteFile(t.Context(), DeleteFileOperation{Path: "daily.yaml"})
				require.Equal(t, "daily.yaml", store.deletedPath)
			} else {
				err = executor.WriteFile(t.Context(), WriteFileOperation{Path: "daily.yaml", Content: []byte("new")})
			}
			require.ErrorIs(t, err, want)
			if stage == "push" {
				require.Equal(t, 1, remote.pushCalls)
				require.Empty(t, remote.pushedOptions.Refspec)
				require.Equal(t, "new", string(store.writtenContent))
			} else {
				require.Zero(t, remote.pushCalls)
				require.Empty(t, store.writtenPath)
			}
			switch stage {
			case "auth":
				require.Empty(t, released)
			case "preflight":
				require.Equal(t, []string{"auth"}, released)
			default:
				require.Equal(t, []string{"clone", "auth"}, released)
			}
		})
	}
}

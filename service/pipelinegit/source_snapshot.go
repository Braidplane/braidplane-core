package pipelinegit

import (
	"context"
	"sort"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

type snapshotRepoStore struct{ files map[string][]byte }

// NewSnapshotRepoStore creates a read-only in-memory repository from an
// executor-produced snapshot. Callers can reconcile Git content without
// materializing tenant-controlled files in the control-plane process.
func NewSnapshotRepoStore(files map[string][]byte) repostore.RepoStore {
	cloned := make(map[string][]byte, len(files))
	for path, data := range files {
		cloned[path] = append([]byte(nil), data...)
	}
	return &snapshotRepoStore{files: cloned}
}

func (s *snapshotRepoStore) ReadFile(_ context.Context, path string, maxBytes int64) ([]byte, error) {
	data, ok := s.files[path]
	if !ok {
		return nil, repostore.ErrFileNotFound
	}
	if maxBytes > 0 && int64(len(data)) > maxBytes {
		return nil, xerror.ExecutionUnavailable().Detail("repository file exceeds byte limit")
	}
	return append([]byte(nil), data...), nil
}

func (*snapshotRepoStore) WriteFile(context.Context, string, []byte, string) error {
	return xerror.ExecutionUnavailable().Detail("remote source snapshot is read-only")
}

func (*snapshotRepoStore) DeleteFile(context.Context, string, string) error {
	return xerror.ExecutionUnavailable().Detail("remote source snapshot is read-only")
}

func (s *snapshotRepoStore) ListFiles(_ context.Context, dir string) ([]repostore.FileEntry, error) {
	prefix := strings.Trim(strings.TrimSpace(dir), "/")
	if prefix != "" && prefix != "." {
		prefix += "/"
	} else {
		prefix = ""
	}
	entries := make([]repostore.FileEntry, 0, len(s.files))
	for path, data := range s.files {
		if strings.HasPrefix(path, prefix) {
			entries = append(entries, repostore.FileEntry{Path: path, Size: int64(len(data))})
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Path < entries[j].Path })
	return entries, nil
}

func (s *snapshotRepoStore) FileExists(_ context.Context, path string) (bool, error) {
	_, ok := s.files[path]
	return ok, nil
}

func ExecuteGitSourceSnapshot(ctx context.Context, request RemoteSourceRequest) (*RemoteSourceSnapshot, error) {
	delegated := request.Delegated != nil
	reviewed := request.Reviewed != nil
	if reviewed {
		if !providercall.HasCheck(ctx) || delegated {
			return nil, ErrReviewedBackendExecutionStale
		}
		if err := providercall.Check(ctx); err != nil {
			return nil, err
		}
		var err error
		ctx, err = datasourcessvc.BindGuardedGitRemote(ctx, request.Auth.ConfigJSON, request.Auth.CredentialsJSON)
		if err != nil {
			return nil, err
		}
	}
	if request.MaxBytes <= 0 || request.MaxFiles <= 0 {
		return nil, xerror.ExecutionUnavailable().Detail("Git source snapshot limits are required")
	}
	if delegated {
		if request.Delegated.Source != request.DataSourceSlug || request.Delegated.Branch != request.Branch ||
			request.Delegated.Repository == "" || request.Branch == "" {
			return nil, authorization.ErrQueuedAuthorityLost
		}
		var err error
		ctx, request.Auth, err = datasourcessvc.BindDelegatedProjectSourceRead(ctx, request.Auth, request.Delegated)
		if err != nil {
			return nil, err
		}
		if err := providercall.Check(ctx); err != nil {
			return nil, err
		}
	}
	auth, err := datasourcessvc.PrepareGitExecutionAuth(ctx, request.Auth)
	if err != nil {
		return nil, err
	}
	defer auth.Cleanup()
	remote := repostore.NewRemoteGit()
	repository := repostore.NormalizeRemoteURL(auth.RepoURL)
	check := remote.CheckRemote
	if delegated {
		if !matchesDelegatedSnapshotRepository(auth.RepoURL, request.Delegated.Repository, request.Auth.GitLabFileRead != nil) {
			return nil, authorization.ErrQueuedAuthorityLost
		}
		repository = request.Delegated.Repository
	}
	if delegated || reviewed {
		check = repostore.CheckGuardedRemote
	}
	if err := check(ctx, auth.RepoURL, auth.Env); err != nil {
		return nil, xerror.Wrapf("Git source pre-flight check: %w", err)
	}
	if reviewed {
		if err := providercall.Check(ctx); err != nil {
			return nil, err
		}
	}
	store, root, cleanup, err := remote.CloneRemote(ctx, auth.RepoURL, request.Branch, auth.Env)
	if err != nil {
		return nil, xerror.Wrapf("clone Git source: %w", err)
	}
	if cleanup != nil {
		defer cleanup()
	}
	directory := ""
	if delegated {
		directory = request.Delegated.PipelineDir
		if directory == "" {
			directory = "contracts"
		}
	}
	entries, err := store.ListFiles(ctx, directory)
	if err != nil {
		return nil, err
	}
	if len(entries) > request.MaxFiles {
		return nil, xerror.ExecutionUnavailable().Detail("Git source exceeds file-count limit")
	}
	files := make(map[string][]byte, len(entries))
	var total int64
	for _, entry := range entries {
		remaining := request.MaxBytes - total
		if remaining <= 0 || entry.Size > remaining {
			return nil, xerror.ExecutionUnavailable().Detail("Git source exceeds byte limit")
		}
		data, err := store.ReadFile(ctx, entry.Path, remaining)
		if err != nil {
			return nil, err
		}
		total += int64(len(data))
		files[entry.Path] = data
	}
	metadata := repostore.ResolveGitMetadata(ctx, root)
	sourceRef := metadata.SourceRef
	if request.Branch != "" {
		ref := "refs/heads/" + request.Branch
		sourceRef = &ref
	}
	if delegated {
		if err := providercall.Check(ctx); err != nil {
			return nil, err
		}
	}
	return &RemoteSourceSnapshot{
		Files: files, SourceRepo: &repository, SourceRef: sourceRef,
		LastAppliedCommit: metadata.LastCommit,
	}, nil
}

func matchesDelegatedSnapshotRepository(cloneURL, expectedRepository string, managedGitLab bool) bool {
	if repostore.NormalizeRemoteURL(cloneURL) == expectedRepository {
		return true
	}
	// Managed GitLab's verified clone URL appends .git to the saved web URL.
	return managedGitLab && repostore.NormalizeRemoteURL(strings.TrimSuffix(cloneURL, ".git")) == expectedRepository
}

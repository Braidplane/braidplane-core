package repostore

import (
	"context"
	"encoding/hex"
	"net/http"
	"slices"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var ErrGitCleanupConflict = xerror.New(xerror.KindAlreadyExists, "GIT_CLEANUP_CONFLICT", "The saved Git file changed or its provenance cannot be verified")

// GitCleanupFile identifies one repository path and its retained commit.
type GitCleanupFile struct {
	Path   string
	Commit string
}

// CloneGuardedCleanupBranch fetches bounded branch history without materializing its files.
func CloneGuardedCleanupBranch(ctx context.Context, repoURL, branch string, env []string) (string, func(), error) {
	transport, _ := ctx.Value(guardedHTTPSReadKey{}).(http.RoundTripper)
	_, ssh := ctx.Value(guardedSSHReadKey{}).(hostguard.DestinationPolicy)
	if !providercall.HasCheck(ctx) || branch == "" || transport == nil && !ssh {
		return "", nil, ErrRepositorySetup.Detail("Git cleanup requires a guarded saved branch")
	}
	_, root, cleanup, err := cloneRemote(ctx, repoURL, branch, env, nil, true)
	if err != nil {
		return "", nil, err
	}
	if _, err := runGitCommand(ctx, root, localGitCleanupEnv(), "--no-replace-objects", "read-tree", "HEAD"); err != nil {
		cleanup()
		return "", nil, ErrRepositorySetup.Detail("could not prepare the Git cleanup index")
	}
	return root, cleanup, nil
}

// CommitGuardedCleanup stages only verified removals and commits them together locally.
func CommitGuardedCleanup(ctx context.Context, repoDir string, files []GitCleanupFile) (bool, error) {
	if !providercall.HasCheck(ctx) || repoDir == "" || len(files) == 0 {
		return false, ErrRepositorySetup.Detail("Git cleanup requires a guarded saved file inventory")
	}
	env := localGitCleanupEnv()
	revisions, _, err := runGitCommandOutput(ctx, repoDir, env, "--no-replace-objects", "rev-parse", "FETCH_HEAD", "HEAD")
	base, head, found := strings.Cut(revisions, "\n")
	if err != nil || !found || base != head || !fullCleanupCommit(base) {
		return false, ErrGitCleanupConflict
	}
	staged, err := cleanupIndexChanges(ctx, repoDir, env)
	if err != nil || len(staged) != 0 {
		return false, ErrGitCleanupConflict
	}
	verified := make(map[string]bool)
	paths := make(map[string]bool, len(files))
	var remove []string
	for _, file := range files {
		path, err := normalizeRepoPath(file.Path)
		if err != nil || path != file.Path || paths[path] || !fullCleanupCommit(file.Commit) {
			return false, ErrGitCleanupConflict
		}
		paths[path] = true
		commit := strings.ToLower(file.Commit)
		if !verified[commit] {
			resolved, _, err := runGitCommandOutput(ctx, repoDir, env, "--no-replace-objects", "rev-parse", "--verify", commit+"^{commit}")
			if err != nil || resolved != commit {
				return false, ErrGitCleanupConflict
			}
			if _, err := runGitCommand(ctx, repoDir, env, "--no-replace-objects", "merge-base", "--is-ancestor", commit, base); err != nil {
				return false, ErrGitCleanupConflict
			}
			verified[commit] = true
		}
		expected, err := cleanupTreeFile(ctx, repoDir, env, commit, path)
		if err != nil || expected == "" {
			return false, ErrGitCleanupConflict
		}
		current, err := cleanupTreeFile(ctx, repoDir, env, base, path)
		if err != nil || current != "" && current != expected {
			return false, ErrGitCleanupConflict
		}
		if current != "" {
			remove = append(remove, path)
		}
	}
	if err := providercall.Check(ctx); err != nil {
		return false, err
	}
	if len(remove) == 0 {
		return false, nil
	}
	for batch := range slices.Chunk(remove, 128) {
		args := append([]string{"--no-replace-objects", "--literal-pathspecs", "rm", "--cached", "--force", "--quiet", "--"}, batch...)
		if _, err := runGitCommand(ctx, repoDir, env, args...); err != nil {
			return false, ErrRepositorySetup.Detail("could not stage the exact Git cleanup")
		}
	}
	staged, err = cleanupIndexChanges(ctx, repoDir, env)
	if err != nil || len(staged) != 2*len(remove) {
		return false, ErrGitCleanupConflict
	}
	stagedPaths := make([]string, 0, len(remove))
	slices.Sort(remove)
	for index := 0; index < len(staged); index += 2 {
		if staged[index] != "D" {
			return false, ErrGitCleanupConflict
		}
		stagedPaths = append(stagedPaths, staged[index+1])
	}
	slices.Sort(stagedPaths)
	if !slices.Equal(stagedPaths, remove) {
		return false, ErrGitCleanupConflict
	}
	if _, err := runGitCommand(ctx, repoDir, env, "--no-replace-objects", "-c", "core.hooksPath=/dev/null",
		"commit", "--no-verify", "--no-gpg-sign", "--quiet", "-m", "Remove deleted project pipeline files"); err != nil {
		return false, ErrRepositorySetup.Detail("could not commit the exact Git cleanup")
	}
	return true, nil
}

func localGitCleanupEnv() []string {
	return withGitEnvOverrides(gitReadRelayEnv(), "GIT_NO_LAZY_FETCH=1", "GIT_ALLOW_PROTOCOL=")
}

func fullCleanupCommit(commit string) bool {
	_, err := hex.DecodeString(commit)
	return err == nil && (len(commit) == 40 || len(commit) == 64)
}

func cleanupTreeFile(ctx context.Context, repoDir string, env []string, commit, path string) (string, error) {
	entry, _, err := runGitCommandOutput(ctx, repoDir, env, "--no-replace-objects", "--literal-pathspecs",
		"ls-tree", "--full-tree", "--format=%(objectmode) %(objectname)", commit, "--", path)
	if err != nil || entry == "" {
		return entry, err
	}
	mode, blob, found := strings.Cut(entry, " ")
	if !found || (mode != "100644" && mode != "100755") || !fullCleanupCommit(blob) {
		return "", ErrGitCleanupConflict
	}
	return entry, nil
}

func cleanupIndexChanges(ctx context.Context, repoDir string, env []string) ([]string, error) {
	changes, _, err := runGitCommandRawOutput(ctx, repoDir, env, "--no-replace-objects", "diff", "--cached", "--name-status", "--no-renames", "-z", "--")
	if err != nil || changes == "" {
		return nil, err
	}
	if !strings.HasSuffix(changes, "\x00") {
		return nil, ErrGitCleanupConflict
	}
	return strings.Split(strings.TrimSuffix(changes, "\x00"), "\x00"), nil
}

package repostore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path"
	"strconv"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
)

// ProposalHeads reads both branches in one advertisement using the same
// pinned transport as CloneRemote and PushRemote. Only the proposal may be absent.
func ProposalHeads(ctx context.Context, url, base, branch string, env []string) (string, string, error) {
	for _, name := range []string{base, branch} {
		if strings.HasPrefix(name, "-") || name == "" {
			return "", "", ErrInvalidPath
		}
		if _, err := runGitCommand(ctx, "", gitReadRelayEnv(), "check-ref-format", "refs/heads/"+name); err != nil {
			return "", "", ErrInvalidPath
		}
	}
	url, env, cleanup, err := providerPATGitEnv(url, env, DetectProvider(url))
	if err != nil {
		return "", "", err
	}
	defer cleanup()
	if err := providercall.Check(ctx); err != nil {
		return "", "", err
	}
	refs, err := readRemoteReferences(ctx, url, env, false, true)
	if err != nil {
		return "", "", err
	}
	tip, err := exactBranchTip(refs, base)
	if err != nil {
		return "", "", err
	}
	for line := range strings.SplitSeq(refs, "\n") {
		if strings.HasSuffix(line, "\trefs/heads/"+branch) {
			head, err := exactBranchTip(refs, branch)
			return tip, head, err
		}
	}
	return tip, "", nil
}

// ProposalFile names a required input. Empty BeforeSHA256 requires absence.
// Nil Content preserves the original blob.
type ProposalFile struct {
	Path, BeforeSHA256 string
	Content            []byte
}

// StageProposal builds a reproducible child of base in a disposable clone.
// Use Git objects directly so filters, symlinks and filesystem aliases cannot
// redirect edits or change the reviewed bytes. HEAD stays on the base.
func StageProposal(ctx context.Context, dir, branch, base, digest string, unix int64, files []ProposalFile) (string, error) {
	if err := verifyBranchCheckout(ctx, dir, branch, base); err != nil {
		return "", err
	}
	if _, err := hex.DecodeString(digest); err != nil || len(digest) != 64 || unix <= 0 {
		return "", ErrInvalidPath
	}
	tree, _, err := runGitCommandRawOutput(ctx, dir, nil, "ls-tree", "-rtz", "HEAD")
	if err != nil {
		return "", ErrRepositorySetup
	}
	modes := map[string]string{}
	for entry := range strings.SplitSeq(tree, "\x00") {
		meta, name, ok := strings.Cut(entry, "\t")
		if ok {
			mode, _, _ := strings.Cut(meta, " ")
			modes[name] = mode
		}
	}
	if _, err := runGitCommand(ctx, dir, nil, "read-tree", "HEAD"); err != nil {
		return "", ErrRepositorySetup
	}
	changed := false
	for _, f := range files {
		name, err := validatedCheckoutPath(f.Path)
		if err != nil || name != f.Path {
			return "", ErrInvalidPath
		}
		for parent := path.Dir(name); parent != "."; parent = path.Dir(parent) {
			if m := modes[parent]; m != "" && m != "040000" {
				return "", ErrInvalidPath
			}
		}
		mode := modes[name]
		if mode == "" {
			if f.BeforeSHA256 != "" || f.Content == nil {
				return "", ErrFileNotFound
			}
			mode = "100644"
		} else {
			if mode != "100644" && mode != "100755" {
				return "", ErrInvalidPath
			}
			raw, _, err := runGitCommandRawOutput(ctx, dir, nil, "cat-file", "blob", "HEAD:"+name)
			if err != nil || fmt.Sprintf("%x", sha256.Sum256([]byte(raw))) != f.BeforeSHA256 {
				return "", ErrFileExists
			}
			if f.Content == nil {
				continue
			}
			if bytes.Equal(f.Content, []byte(raw)) {
				return "", ErrInvalidPath
			}
		}
		oid, err := proposalBlob(ctx, dir, f.Content)
		if err != nil {
			return "", err
		}
		if _, err := runGitCommand(ctx, dir, nil, "update-index", "--add", "--cacheinfo", mode, oid, name); err != nil {
			return "", ErrRepositorySetup
		}
		changed = true
	}
	if !changed {
		return "", ErrInvalidPath
	}
	id, _, err := runGitCommandOutput(ctx, dir, nil, "write-tree")
	if err != nil {
		return "", ErrRepositorySetup
	}
	var env []string
	for _, role := range []string{"GIT_AUTHOR_", "GIT_COMMITTER_"} {
		env = append(env, role+"NAME="+defaultGitUserName, role+"EMAIL="+defaultGitUserEmail, role+"DATE=@"+strconv.FormatInt(unix, 10)+" +0000")
	}
	commit, _, err := runGitCommandOutput(ctx, dir, env, "commit-tree", id, "-p", base, "-m", "Propose application changes "+digest)
	if err != nil {
		return "", ErrRepositorySetup
	}
	return commit, nil
}

func proposalBlob(ctx context.Context, dir string, data []byte) (string, error) {
	ctx, cancel := gitCommandContext(ctx)
	defer cancel()
	cmd := newGitCommand(ctx, "hash-object", "-w", "--stdin")
	cmd.Dir = dir
	cmd.Env = sanitizedGitEnv(os.Environ(), nil)
	cmd.Stdin = bytes.NewReader(data)
	out, err := cmd.Output()
	if err != nil {
		return "", ErrRepositorySetup
	}
	return strings.TrimSpace(string(out)), nil
}

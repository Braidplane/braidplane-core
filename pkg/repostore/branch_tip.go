package repostore

import (
	"context"
	"encoding/hex"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// RemoteBranchTip reads one exact branch from the bounded advertisement
// without fetching a pack. A missing branch is not evidence of file removal.
// Check the actual checkout before associating any content with this ID.
func RemoteBranchTip(ctx context.Context, repoURL, branch string, env []string) (string, error) {
	if branch == "" || strings.HasPrefix(branch, "-") || strings.ContainsRune(branch, 0) {
		return "", xerror.ValidationFailed().Detail("invalid Git branch")
	}
	if _, err := runGitCommand(ctx, "", gitReadRelayEnv(), "check-ref-format", "refs/heads/"+branch); err != nil {
		return "", xerror.ValidationFailed().Detail("invalid Git branch")
	}
	repoURL, env, cleanup, err := providerPATGitEnv(repoURL, env, DetectProvider(repoURL))
	if err != nil {
		return "", err
	}
	defer cleanup()
	refs, err := readRemoteReferences(ctx, repoURL, env, providercall.HasCheck(ctx), true)
	if err != nil {
		return "", err
	}
	return exactBranchTip(refs, branch)
}

func exactBranchTip(refs, branch string) (string, error) {
	if _, err := parseRemoteBranches(refs, gitRemoteBranchMax); err != nil {
		return "", err
	}
	var tip string
	for line := range strings.SplitSeq(refs, "\n") {
		oid, ref, ok := strings.Cut(line, "\t")
		if !ok || ref != "refs/heads/"+branch {
			continue
		}
		if _, err := hex.DecodeString(oid); tip != "" || len(oid) != 40 && len(oid) != 64 || err != nil || strings.Trim(oid, "0") == "" {
			return "", ErrRepositorySetup.Detail("invalid or duplicate Git branch tip")
		}
		tip = strings.ToLower(oid)
	}
	if tip == "" {
		return "", ErrRepositorySetup.WithPublicDetail("The selected Git branch is missing or inaccessible. Check the branch and repository access.")
	}
	return tip, nil
}

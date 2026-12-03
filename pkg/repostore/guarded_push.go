package repostore

import (
	"context"
	"net/http"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/hostguard"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// PushGuardedFile publishes one local file commit on the exact branch fetched by the guarded checkout.
func PushGuardedFile(ctx context.Context, repoDir, repoURL, branch string, env []string) error {
	transport, _ := ctx.Value(guardedHTTPSReadKey{}).(http.RoundTripper)
	policy, ssh := ctx.Value(guardedSSHReadKey{}).(hostguard.DestinationPolicy)
	if !providercall.HasCheck(ctx) || branch == "" || transport == nil && !ssh {
		return xerror.ExecutionUnavailable().Detail("guarded Git writes require a saved remote and branch")
	}
	gitEnv := gitReadRelayEnv()
	ref := "refs/heads/" + branch
	if _, err := runGitCommand(ctx, repoDir, gitEnv, "check-ref-format", ref); err != nil {
		return xerror.ValidationFailed().Detail("invalid saved Git branch")
	}
	revisions, _, err := runGitCommandOutput(ctx, repoDir, gitEnv, "rev-parse", "FETCH_HEAD", "HEAD")
	base, commit, found := strings.Cut(revisions, "\n")
	if err != nil || !found || len(base) != len(commit) || len(base) != 40 && len(base) != 64 {
		return ErrRepositorySetup.Detail("guarded Git checkout has no valid base and head")
	}
	if base == commit {
		return providercall.Check(ctx)
	}
	parent, _, err := runGitCommandOutput(ctx, repoDir, gitEnv, "rev-parse", "--verify", "HEAD^")
	if err != nil || parent != base {
		return ErrRepositorySetup.Detail("guarded Git commit must descend from the fetched branch tip")
	}
	push := &gitPushBinding{ref: ref, base: base, commit: commit}
	var relay *gitReadRelay
	var stop func()
	pushCtx := ctx
	if ssh {
		pushCtx, gitEnv, relay, stop, err = startGitSSHRelay(ctx, repoURL, env, policy)
	} else {
		relay, stop, err = startGitHTTPSRelay(ctx, repoURL, env, transport, push)
	}
	if err != nil {
		return err
	}
	defer stop()
	output, _, err := runGitCommandOutput(pushCtx, repoDir, gitEnv, "push", "--porcelain", "--no-verify", "--no-signed", "--no-follow-tags",
		"--force-with-lease="+ref+":"+base, "--", relay.endpoint, "HEAD:"+ref)
	// SSH encrypts the ref update inside the session. A connected SSH
	// transport can have sent an update even if the acknowledgement is lost.
	mayHaveWritten := push.dispatched.Load() || relay.connected.Load()
	if dispatchErr := relay.err(); dispatchErr != nil {
		if mayHaveWritten {
			return writegate.ErrAcknowledgementUncertain.Detail("Git push acknowledgement was incomplete")
		}
		return dispatchErr
	}
	confirmed := false
	for _, line := range strings.Split(output, "\n") {
		flag, status, found := strings.Cut(line, "\tHEAD:"+ref+"\t")
		if !found {
			continue
		}
		if flag == "!" && (strings.HasPrefix(status, "[remote rejected]") || strings.HasPrefix(status, "[rejected]")) {
			return ErrRepositorySetup.WithPublicDetail("The Git provider rejected the branch update.")
		}
		confirmed = flag == " " || flag == "="
	}
	if err != nil || !confirmed {
		if mayHaveWritten {
			return writegate.ErrAcknowledgementUncertain
		}
		return ErrRepositorySetup.WithPublicDetail("The saved Git branch could not be updated.")
	}
	if err = providercall.Check(ctx); err != nil && mayHaveWritten {
		return writegate.ErrAcknowledgementUncertain.Detail("Authority changed before the push could be confirmed")
	}
	return err
}

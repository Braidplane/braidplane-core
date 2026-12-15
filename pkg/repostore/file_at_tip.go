package repostore

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// ReadChangedFile compares the configured branch before downloading a pack.
// A matching prior tip returns no checkout. Otherwise the caller owns cleanup.
// A changed branch can include unrelated changes. Missing paths remain errors
// when the caller reads the selected file.
func ReadChangedFile(ctx context.Context, repoURL, branch, target, prior string, maxBytes int64, env []string) (string, RepoStore, func(), error) {
	if maxBytes <= 0 {
		return "", nil, nil, xerror.ValidationFailed().Detail("Git change reads require a byte limit")
	}
	if _, err := validatedCheckoutPath(target); err != nil {
		return "", nil, nil, err
	}
	tip, err := RemoteBranchTip(ctx, repoURL, branch, env)
	if err != nil {
		return "", nil, nil, err
	}
	if tip == prior {
		return tip, nil, nil, nil
	}
	ctx = context.WithValue(ctx, gitWriteLimitKey{}, gitReadFetchMaxBytes)
	store, root, cleanup, err := cloneRemoteFile(ctx, repoURL, branch, env, fileCheckout{
		path: target, maxBytes: min(repositoryReadLimit(maxBytes), gitReadFetchMaxBytes), preserveAttributes: true,
	})
	if err != nil {
		return "", nil, nil, err
	}
	if err = verifyBranchCheckout(ctx, root, branch, tip); err != nil {
		cleanup()
		return "", nil, nil, err
	}
	if err = providercall.Check(ctx); err != nil {
		cleanup()
		return "", nil, nil, err
	}
	return tip, store, cleanup, nil
}

func verifyBranchCheckout(ctx context.Context, root, branch, tip string) error {
	// A branch can move between discovery and clone, or a tag of the
	// same name can become the only remaining ref.
	ref, _, err := runGitCommandOutput(ctx, root, nil, "symbolic-ref", "--quiet", "HEAD")
	if err == nil && ref == "refs/heads/"+branch {
		actual, _, err := runGitCommandOutput(ctx, root, nil, "rev-parse", "--verify", "HEAD")
		if err == nil && actual == tip {
			return nil
		}
	}
	return ErrRepositorySetup.WithPublicDetail("The Git checkout no longer matches the selected branch. Retry from the last committed checkpoint.")
}

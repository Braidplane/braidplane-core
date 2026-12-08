package pipelinegit

import (
	"context"
	"encoding/json"
	"io/fs"
	"strings"
	"time"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

// RemoteProjectGitCleanupRequest binds an isolated write to one claimed worker and source.
type RemoteProjectGitCleanupRequest struct {
	Claim authorization.DeletedProjectCleanupClaim `json:"claim"`
	Args  model.ProjectGitCleanupArgs              `json:"args"`
	Auth  datasourcessvc.GitExecutionAuth          `json:"auth"`
}

// ExecuteResolvedProjectGitCleanup verifies provenance and pushes one guarded branch update.
func ExecuteResolvedProjectGitCleanup(ctx context.Context, request RemoteProjectGitCleanupRequest, check func(context.Context) error) error {
	args, claim, authRequest := request.Args, request.Claim, request.Auth
	if check == nil || !args.Delegated || claim.JobID <= 0 || claim.Attempt <= 0 || claim.AttemptedAt.IsZero() ||
		args.Repository == "" || args.Branch == "" || !fs.ValidPath(args.PipelineDir) || args.PipelineDir == "." ||
		repostore.ValidateRepositoryPath(args.PipelineDir) != nil || strings.Contains(args.PipelineDir, "\\") || len(args.Files) == 0 {
		return authorization.ErrQueuedDelegationDenied
	}
	kind := args.GitSourceType()
	if kind == model.DataSourceTypeUnknown || authRequest.DataSourceType != kind ||
		!authRequest.GitWritable || authRequest.GitDataSourceSlug != args.DataSourceSlug.String() ||
		authRequest.GitConfigurationHash != args.Provider.ConfigDigest || model.GitConfigurationHash(authRequest.ConfigJSON) != args.Provider.ConfigDigest ||
		authRequest.GitHubProposalAuthority != nil || authRequest.GitHubFileRead != nil || authRequest.GitLabFileRead != nil {
		return authorization.ErrQueuedAuthorityLost
	}
	var expiry *time.Time
	switch {
	case args.Provider.GitLabAccountID != "":
		config, apiBase, err := datasourcessvc.GitLabProjectCleanupConfig(authRequest.ConfigJSON, args.Provider)
		api := authRequest.ProviderAPI
		admittedSlug, _, admitted := strings.Cut(args.Provider.CredentialVersion, "/")
		currentSlug, currentRevision, current := strings.Cut(authRequest.CredentialReference, "/")
		var credentials gitconnector.Credentials
		if err != nil || authRequest.GitHubCleanupExpiresAt != nil || authRequest.GitHubContentsPermission != nil ||
			!admitted || !current || currentSlug != admittedSlug || authRequest.GitCredentialSlug != currentSlug || authRequest.GitCredentialRevision != currentRevision ||
			api == nil || !api.OAuth || api.GitHubAppID != 0 || api.RepositoryPath != args.Provider.ProviderRepositoryID ||
			api.APIBaseURL != apiBase || !api.ExpiresAt.After(time.Now()) ||
			json.Unmarshal(authRequest.CredentialsJSON, &credentials) != nil || credentials.AuthType != gitconnector.AuthTypeHTTPS ||
			credentials.Username != "oauth2" || strings.TrimSpace(credentials.Token) == "" {
			return authorization.ErrQueuedAuthorityLost
		}
		authRequest.ConfigJSON = config
		expiry = &api.ExpiresAt
	case authRequest.ProviderAPI != nil || authRequest.CredentialReference != args.Provider.CredentialVersion:
		return authorization.ErrQueuedAuthorityLost
	case args.Provider.GitHubInstallationID > 0:
		if authRequest.GitHubCleanupExpiresAt == nil || !authRequest.GitHubCleanupExpiresAt.After(time.Now()) ||
			authRequest.GitHubContentsPermission == nil || *authRequest.GitHubContentsPermission != "write" {
			return authorization.ErrQueuedAuthorityLost
		}
		config, err := datasourcessvc.GitHubProjectCleanupConfig(authRequest.ConfigJSON, args.Provider)
		if err != nil {
			return err
		}
		authRequest.ConfigJSON = config
		expiry = authRequest.GitHubCleanupExpiresAt
	case authRequest.GitHubCleanupExpiresAt != nil:
		return authorization.ErrQueuedAuthorityLost
	}
	files := make([]repostore.GitCleanupFile, 0, len(args.Files))
	for _, file := range args.Files {
		if !strings.HasPrefix(file.Path, args.PipelineDir+"/") || !fs.ValidPath(file.Path) ||
			strings.Contains(file.Path, "\\") || repostore.ValidateRepositoryPath(file.Path) != nil {
			return authorization.ErrQueuedDelegationDenied
		}
		files = append(files, repostore.GitCleanupFile{Path: file.Path, Commit: file.Commit})
	}
	ctx = providercall.WithCheck(ctx, func(ctx context.Context) error {
		if expiry != nil && !expiry.After(time.Now()) {
			return authorization.ErrQueuedAuthorityLost
		}
		return check(ctx)
	})
	if err := providercall.Check(ctx); err != nil {
		return err
	}
	ctx, err := datasourcessvc.BindGuardedGitRemote(ctx, authRequest.ConfigJSON, authRequest.CredentialsJSON)
	if err != nil {
		return err
	}
	auth, err := datasourcessvc.PrepareGitExecutionAuth(ctx, authRequest)
	if err != nil {
		return err
	}
	defer auth.Cleanup()
	if repostore.NormalizeRemoteURL(auth.RepoURL) != args.Repository {
		return authorization.ErrQueuedAuthorityLost
	}
	root, cleanup, err := repostore.CloneGuardedCleanupBranch(ctx, auth.RepoURL, args.Branch, auth.Env)
	if err != nil {
		return xerror.Wrapf("fetch saved branch for project cleanup: %w", err)
	}
	defer cleanup()
	changed, err := repostore.CommitGuardedCleanup(ctx, root, files)
	if err != nil || !changed {
		return err
	}
	if err := providercall.Check(ctx); err != nil {
		return err
	}
	if err := repostore.PushGuardedFile(ctx, root, auth.RepoURL, args.Branch, auth.Env); err != nil {
		return xerror.Wrapf("confirm project Git cleanup: %w", err)
	}
	return nil
}

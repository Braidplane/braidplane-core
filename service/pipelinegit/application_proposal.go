package pipelinegit

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	gitlabprovider "github.com/Braidplane/braidplane-core/pkg/gitprovider/gitlab"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

// ApplicationProposal contains the complete validated source map in review
// order. Paths are relative to Root. Preserve the admission time across retries.
type ApplicationProposal struct {
	Organization, Project, Member, DataSource slug.Slug
	JobID                                     int64
	GrantID, CredentialHash                   string
	Root, BaseBranch, BaseCommit, Branch      string
	AdmittedUnix                              int64
	Authority                                 model.PipelineProposalAuthorityPayload
	GitHub                                    model.GitHubProposalBinding
	Files                                     []repostore.ProposalFile
}

// ApplicationProposalBinding records the admitted job independently of the payload.
type ApplicationProposalBinding struct {
	GrantID, CredentialHash, Digest string
	ReviewReserved                  bool
}

// ApplicationProposalGuard belongs to the trusted queue, outside the job payload.
// CurrentBinding verifies the live claim and returns the saved digest with
// the currently authorized grant and access credential hash. CheckPath checks
// source ownership and current read or write permission under that claim.
// ReserveReview atomically records the only allowed create attempt for a
// digest. A previous reservation permits lookup only, even after a crash.
type ApplicationProposalGuard interface {
	CurrentBinding(ctx context.Context, job int64) (ApplicationProposalBinding, error)
	CheckPath(ctx context.Context, job int64, repositoryPath string, write bool) error
	ReserveReview(ctx context.Context, job int64, digest string) (bool, error)
}

var applicationPath = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._-]*$`)

func validApplicationPath(name string) bool {
	if len(name) > 512 || strings.Count(name, "/") > 15 {
		return false
	}
	for part := range strings.SplitSeq(name, "/") {
		if !applicationPath.MatchString(part) || strings.HasSuffix(part, ".") {
			return false
		}
	}
	return true
}

func validProposalHash(h string, n int) bool {
	if len(h) != n || strings.ToLower(h) != h || strings.Trim(h, "0") == "" {
		return false
	}
	_, err := hex.DecodeString(h)
	return err == nil
}

// Digest binds the reviewed bytes, unchanged inputs, grant, credential,
// destination and principal. Store it separately from the queued payload.
func (p ApplicationProposal) Digest() (string, error) {
	if p.JobID <= 0 || p.AdmittedUnix <= 0 || p.Organization == "" || p.Project == "" || p.Member == "" || p.DataSource == "" ||
		(p.GrantID == "") != (p.CredentialHash == "") || p.GrantID != "" && !validProposalHash(p.CredentialHash, 64) || validateProposalAuthority(p.Authority) != nil {
		return "", ErrProposalAuthorityInvalid
	}
	if !validApplicationPath(p.Root) || !strings.Contains(p.Root, "/") || !validApplicationPath(p.Branch) || !strings.HasPrefix(p.Branch, "braidplane/applications/") ||
		p.BaseBranch != gitprovider.NormalizeBranchName(p.BaseBranch) || p.Branch == p.BaseBranch || !validApplicationPath(p.BaseBranch) || (!validProposalHash(p.BaseCommit, 40) && !validProposalHash(p.BaseCommit, 64)) ||
		len(p.Files) == 0 || len(p.Files) > 64 {
		return "", repostore.ErrInvalidPath
	}
	a := p.Authority
	if a.AuthoritySource != "github_app_installation" && (a.GitBaseRef != "refs/heads/"+p.BaseBranch || a.GitDataSourceSlug != p.DataSource.String() ||
		(a.PublicationMode != model.PipelineProposalModeRepositoryCredential && a.AuthoritySource != model.PipelineProposalAuthoritySourceGitLabOAuth)) {
		return "", ErrProposalAuthorityInvalid
	}
	manifests, changes, total := 0, 0, 0
	var names []string
	for _, f := range p.Files {
		if !validApplicationPath(f.Path) || !validApplicationPath(p.Root+"/"+f.Path) {
			return "", repostore.ErrInvalidPath
		}
		switch path.Ext(f.Path) {
		case ".yaml", ".yml", ".json":
		default:
			return "", repostore.ErrInvalidPath
		}
		if strings.TrimSuffix(path.Base(f.Path), path.Ext(f.Path)) == "application" {
			if strings.Contains(f.Path, "/") {
				return "", repostore.ErrInvalidPath
			}
			manifests++
		}
		name := strings.ToLower(f.Path) + "/"
		for _, prior := range names {
			if strings.HasPrefix(prior, name) || strings.HasPrefix(name, prior) {
				return "", repostore.ErrInvalidPath
			}
		}
		names = append(names, name)
		if f.BeforeSHA256 != "" && !validProposalHash(f.BeforeSHA256, 64) {
			return "", repostore.ErrInvalidPath
		}
		if f.Content == nil {
			if f.BeforeSHA256 == "" {
				return "", repostore.ErrInvalidPath
			}
			continue
		}
		changes++
		total += len(f.Content)
		if len(f.Content) == 0 || len(f.Content) > 1<<20 || total > 4<<20 {
			return "", repostore.ErrInvalidPath
		}
	}
	if manifests != 1 || changes == 0 {
		return "", repostore.ErrInvalidPath
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return "", ErrProposalAuthorityInvalid
	}
	return fmt.Sprintf("%x", sha256.Sum256(raw)), nil
}

// Keep one private snapshot with repository-relative paths for all effects.
type applicationAttempt struct {
	ApplicationProposal
	digest string
	guard  ApplicationProposalGuard
}

func (p ApplicationProposal) authorize(ctx context.Context, guard ApplicationProposalGuard) (*applicationAttempt, error) {
	if guard == nil {
		return nil, ErrProposalAuthorityInvalid
	}
	digest, err := p.Digest()
	if err != nil {
		return nil, err
	}
	p.Files = append([]repostore.ProposalFile(nil), p.Files...)
	for i, f := range p.Files {
		p.Files[i].Path = p.Root + "/" + f.Path
		p.Files[i].Content = bytes.Clone(f.Content)
	}
	a := &applicationAttempt{p, digest, guard}
	if err := a.check(ctx); err != nil {
		return nil, err
	}
	return a, nil
}

func (a *applicationAttempt) check(ctx context.Context) error {
	binding, err := a.guard.CurrentBinding(ctx, a.JobID)
	if err != nil || binding.GrantID != a.GrantID || binding.CredentialHash != a.CredentialHash || binding.Digest != a.digest {
		return ErrProposalAuthorityInvalid
	}
	for _, f := range a.Files {
		if ctx.Err() != nil || a.guard.CheckPath(ctx, a.JobID, f.Path, f.Content != nil) != nil {
			return ErrProposalAuthorityInvalid
		}
	}
	return nil
}

// ResolveApplicationProposalAuth runs on the control worker. Send its result
// only through the encrypted execution boundary.
func ResolveApplicationProposalAuth(ctx context.Context, resolver GitExecutionAuthResolver, guard ApplicationProposalGuard, p ApplicationProposal) (*datasourcessvc.GitExecutionAuth, error) {
	attempt, err := p.authorize(ctx, guard)
	if err != nil || resolver == nil {
		return nil, ErrProposalAuthorityInvalid
	}
	original := ctx
	check := func(child context.Context) error {
		if providercall.Check(original) != nil {
			return ErrProposalAuthorityInvalid
		}
		return attempt.check(child)
	}
	if check(ctx) != nil {
		return nil, ErrProposalAuthorityInvalid
	}
	a := p.Authority
	if a.AuthoritySource == "github_app_installation" {
		ctx = datasourcessvc.WithGitHubProposalCredential(ctx, a, p.GitHub, check)
	} else {
		ctx, _ = datasourcessvc.WithGitBranchProposalCredential(ctx, a, func(child context.Context, version string) error {
			if version != a.GitCredentialSlug+"/"+a.GitCredentialRevision {
				return ErrProposalAuthorityInvalid
			}
			return check(child)
		})
	}
	auth, err := resolver.ResolveGitExecutionAuth(ctx, p.Organization, p.DataSource)
	if err != nil || auth == nil || check(ctx) != nil || !p.bound(*auth) {
		return nil, ErrProposalAuthorityInvalid
	}
	return auth, nil
}

func (p ApplicationProposal) bound(auth datasourcessvc.GitExecutionAuth) bool {
	if !auth.GitWritable ||
		auth.GitDataSourceSlug != p.DataSource.String() ||
		auth.GitCredentialSlug == "" ||
		auth.GitCredentialRevision == "" ||
		auth.GitConfigurationHash == "" ||
		auth.CredentialReference != auth.GitCredentialSlug+"/"+auth.GitCredentialRevision {
		return false
	}
	a := p.Authority
	if a.AuthoritySource == "github_app_installation" {
		return auth.DataSourceType == model.DataSourceTypeGithub &&
			auth.GitHubProposalAuthority != nil &&
			auth.GitHubProposalAuthority.Authority.Payload() == a &&
			auth.GitCredentialSlug == p.GitHub.CredentialSlug &&
			auth.GitCredentialRevision == p.GitHub.CredentialRevision &&
			auth.GitConfigurationHash == p.GitHub.ConfigurationHash
	}
	return auth.GitCredentialSlug == a.GitCredentialSlug &&
		auth.GitCredentialRevision == a.GitCredentialRevision &&
		auth.GitConfigurationHash == a.GitConfigurationHash && model.GitConfigurationHash(auth.ConfigJSON) == a.GitConfigurationHash &&
		(auth.DataSourceType == model.DataSourceTypeGit && a.PublicationMode == model.PipelineProposalModeRepositoryCredential ||
			auth.DataSourceType == model.DataSourceTypeGitlab && a.AuthoritySource == model.PipelineProposalAuthoritySourceGitLabOAuth)
}

// ExecuteResolvedApplicationProposal runs on the isolated executor. The guard
// must recheck the original queued job through the current executor claim.
func ExecuteResolvedApplicationProposal(ctx context.Context, request datasourcessvc.GitExecutionAuth, guard ApplicationProposalGuard, p ApplicationProposal) (*ProposalResult, error) {
	attempt, err := p.authorize(ctx, guard)
	if err != nil {
		return nil, err
	}
	if !p.bound(request) {
		return nil, ErrProposalAuthorityInvalid
	}
	api := request.ProviderAPI
	original := ctx
	ctx = providercall.WithCheck(ctx, func(child context.Context) error {
		if providercall.Check(original) != nil || api != nil && !api.ExpiresAt.After(time.Now()) {
			return ErrProposalAuthorityInvalid
		}
		return attempt.check(child)
	})
	if providercall.Check(ctx) != nil {
		return nil, ErrProposalAuthorityInvalid
	}
	var auth *datasourcessvc.GitDataSourceAuth
	if request.DataSourceType == model.DataSourceTypeGitlab {
		auth, err = datasourcessvc.PrepareGitLabProposalExecutionAuth(ctx, request, p.Authority)
	} else {
		auth, err = datasourcessvc.PrepareGitExecutionAuth(ctx, request)
	}
	if err != nil || auth == nil {
		return nil, ErrProposalAuthorityInvalid
	}
	if auth.Cleanup != nil {
		defer auth.Cleanup()
	}
	if !p.matches(auth) {
		return nil, ErrProposalAuthorityInvalid
	}
	var client gitprovider.ProposalClient
	switch auth.Provider {
	case providerGitHub:
		adapter, err := newGitHubProposalProvider(ctx, auth.RepoURL, tokenFromEnv(auth.Env, "GITHUB_TOKEN"))
		if err != nil {
			return nil, ErrProposalAuthorityInvalid
		}
		client = adapter.client
	case providerGitLab:
		if api == nil {
			return nil, ErrProposalAuthorityInvalid
		}
		client, err = gitlabprovider.NewOAuth(ctx, gitprovider.Config{BaseURL: api.APIBaseURL}, gitprovider.Credentials{Token: tokenFromEnv(auth.Env, "GITLAB_TOKEN")}, gitprovider.RepositoryRef{Provider: repostore.ProviderGitLab, ProjectPath: p.Authority.ProviderRepositoryID})
		if err != nil {
			return nil, ErrProposalAuthorityInvalid
		}
	}
	return attempt.publish(ctx, auth, repostore.NewRemoteGit(), client)
}

func (p ApplicationProposal) matches(auth *datasourcessvc.GitDataSourceAuth) bool {
	a := p.Authority
	if !auth.GitWritable ||
		auth.GitDataSourceSlug != p.DataSource.String() ||
		auth.GitCredentialSlug == "" ||
		auth.GitCredentialRevision == "" ||
		auth.GitConfigurationHash == "" ||
		auth.RepoURL == "" {
		return false
	}
	if a.AuthoritySource == "github_app_installation" {
		if auth.Provider != providerGitHub ||
			auth.GitHubProposalAuthority == nil {
			return false
		}
		current := auth.GitHubProposalAuthority.Authority.Payload()
		current.ID = a.ID
		return repostore.NormalizeRemoteURL(auth.RepoURL) == p.GitHub.Repository && current == a &&
			auth.GitCredentialSlug == p.GitHub.CredentialSlug &&
			auth.GitCredentialRevision == p.GitHub.CredentialRevision &&
			auth.GitConfigurationHash == p.GitHub.ConfigurationHash
	}
	// PrepareGitLabProposalExecutionAuth already verified the saved web URL and immutable project ID.
	provider := "git"
	if a.AuthoritySource == model.PipelineProposalAuthoritySourceGitLabOAuth {
		provider = providerGitLab
	}
	return auth.Provider == provider &&
		auth.GitHubProposalAuthority == nil && (provider == providerGitLab || repostore.NormalizeRemoteURL(auth.RepoURL) == a.GitRepository) &&
		auth.GitConfigurationHash == a.GitConfigurationHash &&
		auth.GitCredentialSlug == a.GitCredentialSlug &&
		auth.GitCredentialRevision == a.GitCredentialRevision
}

func (a *applicationAttempt) publish(ctx context.Context, auth *datasourcessvc.GitDataSourceAuth, remote repostore.RemoteGit, client gitprovider.ProposalClient) (*ProposalResult, error) {
	if err := providercall.Check(ctx); err != nil {
		return nil, ErrProposalAuthorityInvalid
	}
	dir, cleanup, err := repostore.CloneProposal(ctx, auth.RepoURL, a.BaseBranch, auth.Env)
	if err != nil {
		return nil, repostore.ErrRepositorySetup
	}
	defer cleanup()
	commit, err := repostore.StageProposal(ctx, dir, a.BaseBranch, a.BaseCommit, a.digest, a.AdmittedUnix, a.Files)
	if err != nil {
		return nil, ErrProposalBranchHeadConflict
	}
	heads := func() (string, error) {
		base, head, err := repostore.ProposalHeads(ctx, auth.RepoURL, a.BaseBranch, a.Branch, auth.Env)
		if err != nil {
			return "", repostore.ErrRepositorySetup
		}
		if base != a.BaseCommit || head != "" && head != commit {
			return "", ErrProposalBranchHeadConflict
		}
		return head, nil
	}
	head, err := heads()
	if err != nil {
		return nil, err
	}
	if head == "" {
		binding, err := a.guard.CurrentBinding(ctx, a.JobID)
		if err != nil || binding.Digest != a.digest {
			return nil, ErrProposalAuthorityInvalid
		}
		if binding.ReviewReserved {
			return nil, ErrProposalBranchHeadConflict
		}
		if err := providercall.Check(ctx); err != nil {
			return nil, ErrProposalAuthorityInvalid
		}
		if err := remote.PushRemote(ctx, dir, auth.RepoURL, auth.Env, repostore.PushOptions{CreateOnly: true, Refspec: commit + ":refs/heads/" + a.Branch}); err != nil {
			return nil, gitprovider.ErrProposalWriteUncertain
		}
	}
	verify := func() error {
		if err := providercall.Check(ctx); err != nil {
			return ErrProposalAuthorityInvalid
		}
		current, err := heads()
		if err != nil {
			return err
		}
		if current != commit {
			return ErrProposalBranchHeadConflict
		}
		return providercall.Check(ctx)
	}
	if err := verify(); err != nil {
		return nil, err
	}
	result := &ProposalResult{Provider: auth.Provider, BranchName: a.Branch, BranchHeadSHA: commit}
	if client != nil {
		if err := a.review(ctx, client, result, verify); err != nil {
			return nil, err
		}
		if err := verify(); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (a *applicationAttempt) review(ctx context.Context, client gitprovider.ProposalClient, result *ProposalResult, verify func() error) error {
	refs, err := client.ListOpenProposals(ctx, gitprovider.ProposalListRequest{SourceBranch: a.Branch, TargetBranch: a.BaseBranch})
	if err != nil || len(refs) > 1 {
		return gitprovider.ErrProposalWriteUncertain
	}
	var ref *gitprovider.ProposalRef
	if len(refs) == 1 {
		ref = &refs[0]
	} else {
		if err := verify(); err != nil {
			return err
		}
		reserved, err := a.guard.ReserveReview(ctx, a.JobID, a.digest)
		if err != nil || !reserved {
			return gitprovider.ErrProposalWriteUncertain
		}
		if err := verify(); err != nil {
			return err
		}
		ref, err = client.CreateProposal(ctx, gitprovider.ProposalRequest{SourceBranch: a.Branch, TargetBranch: a.BaseBranch, Title: "Propose application changes"})
		if err != nil || ref == nil {
			return gitprovider.ErrProposalWriteUncertain
		}
	}
	id, err := strconv.ParseInt(ref.ID, 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != ref.ID || string(ref.Provider) != result.Provider ||
		ref.RepositoryID != a.Authority.ProviderRepositoryID ||
		ref.SourceBranch != a.Branch ||
		ref.TargetBranch != a.BaseBranch ||
		ref.State != gitprovider.ProposalStateOpen ||
		ref.Closed ||
		ref.Merged {
		return gitprovider.ErrProposalWriteUncertain
	}
	if ref.HeadSHA == "" {
		return gitprovider.ErrProposalWriteUncertain
	}
	if ref.HeadSHA != result.BranchHeadSHA {
		return ErrProposalBranchHeadConflict
	}
	result.ProposalID = ref.ID
	result.ProposalState = string(ref.State)
	return nil
}

package pipelinegit

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/stretchr/testify/require"
)

type applicationGuard struct {
	saved, denied     string
	revoked, reserved bool
	afterPush         func() bool
}

func (g *applicationGuard) CurrentBinding(context.Context, int64) (ApplicationProposalBinding, error) {
	return ApplicationProposalBinding{GrantID: "grant", CredentialHash: appHash("original"), Digest: g.saved, ReviewReserved: g.reserved}, nil
}

func (g *applicationGuard) CheckPath(_ context.Context, job int64, name string, write bool) error {
	if job != 42 || g.revoked || g.denied == name || g.afterPush != nil && g.afterPush() {
		return xerror.Unexpected().Detail("private reason")
	}
	return nil
}

func (g *applicationGuard) ReserveReview(context.Context, int64, string) (bool, error) {
	if g.reserved {
		return false, nil
	}
	g.reserved = true
	return true, nil
}

func appGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "git", args...)
	cmd.Dir = dir
	cmd.Env = sourceResolverGitEnv()
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, string(out))
	return string(out)
}

func appHash(s string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(s))) }

func applicationFixture(t *testing.T) (ApplicationProposal, *applicationGuard, fakeGitAuthResolver) {
	t.Helper()
	dir := t.TempDir()
	appGit(t, dir, "init", "-b", "main")
	root := "applications/sales"
	require.NoError(t, os.MkdirAll(filepath.Join(dir, root), 0o700))
	for name, content := range map[string]string{"application.yaml": "metrics: [{file: metrics.yaml}]\r\n", "metrics.yaml": "old", "other.yaml": "keep"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, root, name), []byte(content), 0o600))
	}
	require.NoError(t, os.Symlink("metrics.yaml", filepath.Join(dir, root, "link.yaml")))
	appGit(t, dir, "add", ".")
	appGit(t, dir, "-c", "user.name=Test", "-c", "user.email=test@example.test", "commit", "-m", "base")
	p := ApplicationProposal{
		Organization: "org", Project: "project", Member: "author", DataSource: "repo", JobID: 42, GrantID: "grant", CredentialHash: appHash("original"),
		Root: root, BaseBranch: "main", BaseCommit: strings.TrimSpace(appGit(t, dir, "rev-parse", "HEAD")), Branch: "braidplane/applications/sales", AdmittedUnix: 1797800000,
		Authority: model.PipelineProposalAuthorityPayload{
			ID: 1, PublicationMode: model.PipelineProposalModeRepositoryCredential, AuthoritySource: "git_data_source_credential", ExecutingPrincipalDisplay: "Git connection",
			GitConfigurationHash: "config", GitRepository: dir, GitBaseRef: "refs/heads/main",
			GitDataSourceSlug: "repo", GitCredentialSlug: "key", GitCredentialRevision: "first",
		},
		Files: []repostore.ProposalFile{
			{Path: "application.yaml", BeforeSHA256: appHash("metrics: [{file: metrics.yaml}]\r\n")},
			{Path: "metrics.yaml", BeforeSHA256: appHash("old"), Content: []byte("new\r\n")},
			{Path: "pages/home.json", Content: []byte("{}")},
		},
	}
	auth := &datasourcessvc.GitDataSourceAuth{
		RepoURL: dir, GitWritable: true, Provider: "git",
		GitConfigurationHash: "config", GitCredentialSlug: "key", GitCredentialRevision: "first",
		GitDataSourceSlug: "repo", DefaultBranch: "main",
	}
	digest, err := p.Digest()
	require.NoError(t, err)
	return p, &applicationGuard{saved: digest}, fakeGitAuthResolver{resolveFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitDataSourceAuth, error) {
		return auth, nil
	}}
}

func TestApplicationAtomicRetry(t *testing.T) {
	p, g, r := applicationFixture(t)
	dir := p.Authority.GitRepository
	g.afterPush = func() bool { _, err := os.Stat(filepath.Join(dir, ".git/refs/heads", p.Branch)); return err == nil }
	result, err := publishFixture(t.Context(), r, g, p)
	require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
	require.Nil(t, result)
	g.afterPush = nil
	head := strings.TrimSpace(appGit(t, dir, "rev-parse", p.Branch))
	for range 2 {
		result, err = publishFixture(t.Context(), r, g, p)
		require.NoError(t, err)
		require.Equal(t, &ProposalResult{Provider: "git", BranchName: p.Branch, BranchHeadSHA: head}, result)
	}
	require.Equal(t, p.BaseCommit+"\n", appGit(t, dir, "rev-parse", p.Branch+"^"))
	require.Equal(t, p.BaseCommit+"\n", appGit(t, dir, "rev-parse", "main"))
	require.Equal(t, "applications/sales/metrics.yaml\napplications/sales/pages/home.json\n", appGit(t, dir, "diff", "--name-only", "main", p.Branch))
	require.Equal(t, "new\r\n", appGit(t, dir, "show", p.Branch+":"+p.Root+"/metrics.yaml"))
	require.Equal(t, "metrics: [{file: metrics.yaml}]\r\n", appGit(t, dir, "show", p.Branch+":"+p.Root+"/application.yaml"))
	p.Files[1].Content = []byte("different")
	g.saved, err = p.Digest()
	require.NoError(t, err)
	_, err = publishFixture(t.Context(), r, g, p)
	require.ErrorIs(t, err, ErrProposalBranchHeadConflict)
}

func TestApplicationCreation(t *testing.T) {
	p, g, r := applicationFixture(t)
	p.Root = "applications/new"
	p.Files[0].BeforeSHA256 = ""
	p.Files[0].Content = []byte("metrics: [{file: metrics.yaml}]")
	p.Files[1].BeforeSHA256 = ""
	var err error
	g.saved, err = p.Digest()
	require.NoError(t, err)
	result, err := publishFixture(t.Context(), r, g, p)
	require.NoError(t, err)
	require.Equal(t, "{}", appGit(t, p.Authority.GitRepository, "show", result.BranchHeadSHA+":"+p.Root+"/pages/home.json"))
}

func TestApplicationRejectsBeforePush(t *testing.T) {
	p, g, r := applicationFixture(t)
	dir := p.Authority.GitRepository
	for _, name := range []string{"../other.yaml", "/x.yaml", "a//b.yaml", "x.txt", "metrics.yaml", "METRICS.yaml", "metrics.yaml/x.yaml", ".git/x.yaml", "pages/application.json", "a\\b.yaml"} {
		p.Files[2].Path = name
		_, err := p.Digest()
		require.Error(t, err, name)
	}
	p.Files[2].Path = "pages/home.json"
	deny := func() {
		t.Helper()
		result, err := publishFixture(t.Context(), r, g, p)
		require.Error(t, err)
		require.Nil(t, result)
		require.NotContains(t, err.Error(), "private")
	}
	g.revoked = true
	deny()
	g.revoked = false
	g.denied = p.Root + "/pages/home.json"
	deny()
	g.denied = ""
	for _, alter := range []func(*ApplicationProposal){
		func(q *ApplicationProposal) { q.GrantID = "other" },
		func(q *ApplicationProposal) { q.CredentialHash = appHash("replacement") },
		func(q *ApplicationProposal) { q.Organization = "other" },
		func(q *ApplicationProposal) { q.Files = q.Files[:2] },
		func(q *ApplicationProposal) { q.Files[1].Content = []byte("unreviewed") },
		func(q *ApplicationProposal) { q.Files[2].Path = "unrelated.yaml" },
	} {
		q := p
		q.Files = append([]repostore.ProposalFile(nil), p.Files...)
		alter(&q)
		_, err := publishFixture(t.Context(), r, g, q)
		require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
	}
	for _, name := range []string{"link.yaml", "link.yaml/a.yaml", "other.yaml", "pages/home.json"} {
		p.Files[2].Path = name
		if name == "pages/home.json" {
			p.Files[0].BeforeSHA256 = appHash("changed")
		}
		var err error
		g.saved, err = p.Digest()
		require.NoError(t, err)
		deny()
	}
	p.Files[0].BeforeSHA256 = appHash("metrics: [{file: metrics.yaml}]\r\n")
	p.BaseCommit = strings.Repeat("a", 40)
	g.saved, _ = p.Digest()
	deny()
	require.Equal(t, "main\n", appGit(t, dir, "branch", "--format=%(refname:short)"))
}

type reviewClientStub struct {
	gitprovider.ProposalClient
	refs    []gitprovider.ProposalRef
	created *gitprovider.ProposalRef
	calls   int
}

func (c *reviewClientStub) ListOpenProposals(context.Context, gitprovider.ProposalListRequest) ([]gitprovider.ProposalRef, error) {
	return c.refs, nil
}

func (c *reviewClientStub) CreateProposal(context.Context, gitprovider.ProposalRequest) (*gitprovider.ProposalRef, error) {
	c.calls++
	if c.created != nil {
		return c.created, nil
	}
	return nil, xerror.Unexpected().Detail("private response")
}

func TestApplicationReviewLostResponse(t *testing.T) {
	p, g, _ := applicationFixture(t)
	p.Authority.ProviderRepositoryID = "123"
	c := &reviewClientStub{}
	result := &ProposalResult{Provider: "github", BranchHeadSHA: p.BaseCommit}
	attempt := applicationAttempt{p, g.saved, g}
	review := func() error { return attempt.review(t.Context(), c, result, func() error { return nil }) }
	for range 2 {
		require.ErrorIs(t, review(), gitprovider.ErrProposalWriteUncertain)
	}
	c.refs = []gitprovider.ProposalRef{{Provider: repostore.ProviderGitHub, ID: "17", RepositoryID: "123", SourceBranch: p.Branch, TargetBranch: "main", State: gitprovider.ProposalStateOpen, HeadSHA: p.BaseCommit, URL: "private response"}}
	require.NoError(t, review())
	require.Equal(t, "17", result.ProposalID)
	require.Empty(t, result.ProposalURL)
	require.Equal(t, 1, c.calls)
	c.refs[0].HeadSHA = "other"
	require.ErrorIs(t, review(), ErrProposalBranchHeadConflict)
}

func TestApplicationReviewCreation(t *testing.T) {
	p, g, _ := applicationFixture(t)
	p.Authority.ProviderRepositoryID = "123"
	head := strings.Repeat("b", 40)
	c := &reviewClientStub{created: &gitprovider.ProposalRef{
		Provider: repostore.ProviderGitHub, ID: "17", RepositoryID: "123",
		SourceBranch: p.Branch, TargetBranch: p.BaseBranch, State: gitprovider.ProposalStateOpen, HeadSHA: head,
	}}
	result := &ProposalResult{Provider: "github", BranchHeadSHA: head}
	attempt := applicationAttempt{p, g.saved, g}
	review := func() error { return attempt.review(t.Context(), c, result, func() error { return nil }) }
	require.NoError(t, review())
	require.Equal(t, "17", result.ProposalID)
	require.Equal(t, 1, c.calls)

	// A different proposal may move while the provider processes creation.
	g.reserved = false
	result = &ProposalResult{Provider: "github", BranchHeadSHA: head}
	c.created.HeadSHA = strings.Repeat("c", 40)
	require.ErrorIs(t, review(), ErrProposalBranchHeadConflict)
	require.Empty(t, result.ProposalID)
}

func publishFixture(ctx context.Context, r fakeGitAuthResolver, g *applicationGuard, p ApplicationProposal) (*ProposalResult, error) {
	a, err := p.authorize(ctx, g)
	if err != nil {
		return nil, err
	}
	auth, err := r.ResolveGitAuth(ctx, p.Organization, p.DataSource)
	if err != nil || !p.matches(auth) {
		return nil, ErrProposalAuthorityInvalid
	}
	return a.publish(providercall.WithCheck(ctx, a.check), auth, repostore.NewRemoteGit(), nil)
}

type applicationCredentials struct {
	auth   datasourcessvc.GitExecutionAuth
	revoke func()
}

func (r applicationCredentials) ResolveGitExecutionAuth(ctx context.Context, org, source slug.Slug) (*datasourcessvc.GitExecutionAuth, error) {
	if org != "org" || source != "repo" || !providercall.HasCheck(ctx) {
		return nil, xerror.Unexpected().Detail("guard missing")
	}
	if r.revoke != nil {
		r.revoke()
	}
	return &r.auth, nil
}

func TestApplicationCredentialRelease(t *testing.T) {
	p, g, _ := applicationFixture(t)
	p.Authority.GitConfigurationHash = appHash("config")
	var err error
	g.saved, err = p.Digest()
	require.NoError(t, err)
	r := applicationCredentials{auth: datasourcessvc.GitExecutionAuth{
		GitConfigurationHash: p.Authority.GitConfigurationHash, GitWritable: true, DataSourceType: model.DataSourceTypeGit,
		GitDataSourceSlug: "repo", GitCredentialSlug: "key", GitCredentialRevision: "first", CredentialReference: "key/first", ConfigJSON: []byte("config"),
	}}
	_, err = ResolveApplicationProposalAuth(t.Context(), r, g, p)
	require.NoError(t, err)
	r.revoke = func() { g.revoked = true }
	auth, err := ResolveApplicationProposalAuth(t.Context(), r, g, p)
	require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
	require.Nil(t, auth)
	g.revoked = false
	r.auth.GitCredentialRevision = "second"
	r.auth.CredentialReference = "key/second"
	result, err := ExecuteResolvedApplicationProposal(t.Context(), r.auth, g, p)
	require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
	require.Nil(t, result)
}

type lostPush struct {
	repostore.RemoteGit
	t *testing.T
}

func (r lostPush) PushRemote(ctx context.Context, dir, url string, env []string, opts repostore.PushOptions) error {
	require.NoFileExists(r.t, filepath.Join(dir, "applications/sales/other.yaml"))
	if err := r.RemoteGit.PushRemote(ctx, dir, url, env, opts); err != nil {
		return err
	}
	return xerror.Unexpected().Detail("lost acknowledgement")
}

func TestApplicationLostPush(t *testing.T) {
	p, g, r := applicationFixture(t)
	a, err := p.authorize(t.Context(), g)
	require.NoError(t, err)
	auth, err := r.ResolveGitAuth(t.Context(), p.Organization, p.DataSource)
	require.NoError(t, err)
	remote := lostPush{repostore.NewRemoteGit(), t}
	ctx := providercall.WithCheck(t.Context(), a.check)
	result, err := a.publish(ctx, auth, remote, nil)
	require.ErrorIs(t, err, gitprovider.ErrProposalWriteUncertain)
	require.Nil(t, result)
	head := strings.TrimSpace(appGit(t, auth.RepoURL, "rev-parse", p.Branch))
	result, err = a.publish(ctx, auth, remote, nil)
	require.NoError(t, err)
	require.Equal(t, head, result.BranchHeadSHA)
}

func TestApplicationCannotDropDelegation(t *testing.T) {
	p, g, _ := applicationFixture(t)
	var err error
	p.GrantID, p.CredentialHash = "", ""
	g.saved, err = p.Digest()
	require.NoError(t, err)
	_, err = p.authorize(t.Context(), g)
	require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
}

type competingPush struct {
	repostore.RemoteGit
	create func()
}

func (r competingPush) PushRemote(ctx context.Context, dir, url string, env []string, opts repostore.PushOptions) error {
	r.create()
	return r.RemoteGit.PushRemote(ctx, dir, url, env, opts)
}

func TestApplicationConcurrentBranchCreation(t *testing.T) {
	p, g, r := applicationFixture(t)
	a, err := p.authorize(t.Context(), g)
	require.NoError(t, err)
	auth, err := r.ResolveGitAuth(t.Context(), p.Organization, p.DataSource)
	require.NoError(t, err)
	remote := competingPush{repostore.NewRemoteGit(), func() {
		appGit(t, auth.RepoURL, "branch", p.Branch, p.BaseCommit)
	}}
	ctx := providercall.WithCheck(t.Context(), a.check)
	result, err := a.publish(ctx, auth, remote, nil)
	require.ErrorIs(t, err, gitprovider.ErrProposalWriteUncertain)
	require.Nil(t, result)
	require.Equal(t, p.BaseCommit+"\n", appGit(t, auth.RepoURL, "rev-parse", p.Branch))
	p.BaseBranch = "refs/heads/main"
	p.Authority.GitBaseRef = "refs/heads/" + p.BaseBranch
	_, err = p.Digest()
	require.ErrorIs(t, err, repostore.ErrInvalidPath)
}

func TestApplicationRetryDoesNotRestoreDeletedReviewBranch(t *testing.T) {
	p, g, r := applicationFixture(t)
	g.reserved = true
	result, err := publishFixture(t.Context(), r, g, p)
	require.ErrorIs(t, err, ErrProposalBranchHeadConflict)
	require.Nil(t, result)
	require.Empty(t, appGit(t, p.Authority.GitRepository, "branch", "--list", p.Branch))
}

func TestApplicationAttemptKeepsReviewedFiles(t *testing.T) {
	p, g, _ := applicationFixture(t)
	a, err := p.authorize(t.Context(), g)
	require.NoError(t, err)
	require.Len(t, a.Files, 3)
	require.Nil(t, a.Files[0].Content)
	require.Equal(t, p.Files[0].BeforeSHA256, a.Files[0].BeforeSHA256)
	require.Equal(t, "applications/sales/metrics.yaml", a.Files[1].Path)
	require.Empty(t, a.Files[2].BeforeSHA256)
	p.Files[1].Content[0] = 'X'
	p.Files[2].Path = "other.yaml"
	require.Equal(t, "new\r\n", string(a.Files[1].Content))
	require.Equal(t, "applications/sales/pages/home.json", a.Files[2].Path)
}

func TestApplicationProposalLimits(t *testing.T) {
	p, _, _ := applicationFixture(t)
	p.Files[1].Content = make([]byte, 1<<20+1)
	_, err := p.Digest()
	require.ErrorIs(t, err, repostore.ErrInvalidPath)
	block := make([]byte, 1<<20)
	p.Files = p.Files[:1]
	for i := range 4 {
		p.Files = append(p.Files, repostore.ProposalFile{Path: fmt.Sprintf("part%d.yaml", i), Content: block})
	}
	_, err = p.Digest()
	require.NoError(t, err)
	p.Files = append(p.Files, repostore.ProposalFile{Path: "extra.yaml", Content: []byte("x")})
	_, err = p.Digest()
	require.ErrorIs(t, err, repostore.ErrInvalidPath)
	p.Files = p.Files[:2]
	for i := range 63 {
		p.Files = append(p.Files, repostore.ProposalFile{Path: fmt.Sprintf("input%d.yaml", i), BeforeSHA256: appHash("input")})
	}
	_, err = p.Digest()
	require.ErrorIs(t, err, repostore.ErrInvalidPath)
}

package pipelinegit

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/stretchr/testify/require"
)

func TestApplicationAdmissionRequiresBoundInputsAndChanges(t *testing.T) {
	p, _, _ := applicationFixture(t)
	for _, tc := range []struct {
		name string
		edit func(*ApplicationProposal)
		want error
	}{
		{"missing grant", func(q *ApplicationProposal) { q.GrantID = "" }, ErrProposalAuthorityInvalid},
		{"different base", func(q *ApplicationProposal) { q.BaseBranch = "release" }, ErrProposalAuthorityInvalid},
		{"deep path", func(q *ApplicationProposal) { q.Files[2].Path = strings.Repeat("x/", 15) + "page.json" }, repostore.ErrInvalidPath},
		{"zero prior hash", func(q *ApplicationProposal) { q.Files[1].BeforeSHA256 = strings.Repeat("0", 64) }, repostore.ErrInvalidPath},
		{"unbound input", func(q *ApplicationProposal) { q.Files[0].BeforeSHA256 = "" }, repostore.ErrInvalidPath},
		{"unchanged manifest only", func(q *ApplicationProposal) { q.Files = q.Files[:1] }, repostore.ErrInvalidPath},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := p
			q.Files = append([]repostore.ProposalFile(nil), p.Files...)
			tc.edit(&q)
			result, err := ExecuteResolvedApplicationProposal(t.Context(), datasourcessvc.GitExecutionAuth{}, &applicationGuard{}, q)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, result)
			digest, err := q.Digest()
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, digest)
		})
	}
}

type applicationDispatchResolver struct {
	t        *testing.T
	proposal ApplicationProposal
	request  datasourcessvc.GitExecutionAuth
}

func (r applicationDispatchResolver) ResolveGitExecutionAuth(ctx context.Context, org, source slug.Slug) (*datasourcessvc.GitExecutionAuth, error) {
	require.Equal(r.t, r.proposal.Organization, org)
	require.Equal(r.t, r.proposal.DataSource, source)
	if r.request.DataSourceType == model.DataSourceTypeGithub {
		require.True(r.t, datasourcessvc.HasGitHubProposalCredentialCheck(ctx, r.proposal.Authority))
	} else {
		require.True(r.t, datasourcessvc.HasGitBranchProposalCredentialCheck(ctx, r.proposal.Authority))
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	return &r.request, nil
}

func TestApplicationDispatchRechecksClaimAndCredential(t *testing.T) {
	p, g, _ := applicationFixture(t)
	config := []byte("config")
	p.Authority.GitConfigurationHash = model.GitConfigurationHash(config)
	var err error
	g.saved, err = p.Digest()
	require.NoError(t, err)
	r := applicationDispatchResolver{t, p, datasourcessvc.GitExecutionAuth{
		GitConfigurationHash: p.Authority.GitConfigurationHash, GitWritable: true, DataSourceType: model.DataSourceTypeGit,
		GitDataSourceSlug: "repo", GitCredentialSlug: "key", GitCredentialRevision: "first", CredentialReference: "key/first", ConfigJSON: config,
	}}
	auth, err := ResolveApplicationProposalAuth(t.Context(), r, g, p)
	require.NoError(t, err)
	require.Equal(t, &r.request, auth)
	denied := providercall.WithCheck(t.Context(), func(context.Context) error { return ErrProposalAuthorityInvalid })
	for _, tc := range []struct {
		ctx      context.Context
		guard    ApplicationProposalGuard
		resolver GitExecutionAuthResolver
	}{
		{denied, g, r}, {t.Context(), nil, r}, {t.Context(), g, nil},
	} {
		auth, err := ResolveApplicationProposalAuth(tc.ctx, tc.resolver, tc.guard, p)
		require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
		require.Nil(t, auth)
	}
	for _, edit := range []func(*datasourcessvc.GitExecutionAuth){
		func(a *datasourcessvc.GitExecutionAuth) { a.CredentialReference = "key/second" },
		func(a *datasourcessvc.GitExecutionAuth) { a.ProviderAPI = &datasourcessvc.GitProviderAPIAccess{} },
		func(a *datasourcessvc.GitExecutionAuth) { a.CredentialsJSON = []byte("invalid") },
	} {
		request := r.request
		edit(&request)
		result, err := ExecuteResolvedApplicationProposal(t.Context(), request, g, p)
		require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
		require.Nil(t, result)
	}
}

func TestApplicationInstallationRequiresSavedRepositoryAndRevision(t *testing.T) {
	p, g, _ := applicationFixture(t)
	dir := p.Authority.GitRepository
	identity := model.PipelineProposalAuthority{ID: 1, PublicationMode: model.PipelineProposalModeOrganizationService, ProviderHost: "github.com", ProviderAccountID: "2", ProviderRepositoryID: "42", ExecutingPrincipalID: "77", ExecutingPrincipalDisplay: "example[bot]", AuthoritySource: "github_app_installation"}
	p.Authority = identity.Payload()
	p.GitHub = model.GitHubProposalBinding{Repository: dir, CredentialSlug: "app", CredentialRevision: "first", ConfigurationHash: "config"}
	var err error
	g.saved, err = p.Digest()
	require.NoError(t, err)
	r := applicationDispatchResolver{t, p, datasourcessvc.GitExecutionAuth{
		DataSourceType: model.DataSourceTypeGithub, GitWritable: true, GitDataSourceSlug: "repo", GitCredentialSlug: "app", GitCredentialRevision: "first", CredentialReference: "app/first", GitConfigurationHash: "config",
		GitHubProposalAuthority: &datasourcessvc.GitHubProposalAuthority{Authority: identity},
		ConfigJSON:              []byte(fmt.Sprintf(`{"repo_url":%q}`, dir)), CredentialsJSON: []byte(`{"auth_type":"https","token":"synthetic"}`),
	}}
	auth, err := ResolveApplicationProposalAuth(t.Context(), r, g, p)
	require.NoError(t, err)
	require.Equal(t, &r.request, auth)
	prepared, err := datasourcessvc.PrepareGitExecutionAuth(t.Context(), *auth)
	require.NoError(t, err)
	defer prepared.Cleanup()
	require.True(t, p.matches(prepared))
	prepared.GitHubProposalAuthority = nil
	require.False(t, p.matches(prepared))
	prepared.GitWritable = false
	require.False(t, p.matches(prepared))
	// A local fixture cannot identify a GitHub owner/repository.
	for _, repo := range []string{dir, dir + "/other"} {
		p.GitHub.Repository = repo
		g.saved, err = p.Digest()
		require.NoError(t, err)
		result, err := ExecuteResolvedApplicationProposal(t.Context(), *auth, g, p)
		require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
		require.Nil(t, result)
	}
	require.Empty(t, appGit(t, dir, "branch", "--list", p.Branch))
	r.request.CredentialReference = "app/second"
	r.request.GitCredentialRevision = "second"
	auth, err = ResolveApplicationProposalAuth(t.Context(), r, g, p)
	require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
	require.Nil(t, auth)
}

func TestApplicationReviewRetryPreservesPushedRevision(t *testing.T) {
	p, g, r := applicationFixture(t)
	p.Authority = testProposalAuthority("github.com")
	p.Authority.AuthoritySource = "github_app_installation"
	p.Authority.PublicationMode = model.PipelineProposalModeOrganizationService
	p.Authority.ProviderRepositoryID = "42"
	var err error
	g.saved, err = p.Digest()
	require.NoError(t, err)
	a, err := p.authorize(t.Context(), g)
	require.NoError(t, err)
	auth, err := r.ResolveGitAuth(t.Context(), p.Organization, p.DataSource)
	require.NoError(t, err)
	auth.Provider = "github"
	client := &reviewClientStub{}
	publish := func() (*ProposalResult, error) {
		return a.publish(providercall.WithCheck(t.Context(), a.check), auth, repostore.NewRemoteGit(), client)
	}
	result, err := publish()
	require.ErrorIs(t, err, gitprovider.ErrProposalWriteUncertain)
	require.Nil(t, result)
	require.True(t, g.reserved)
	head := strings.TrimSpace(appGit(t, auth.RepoURL, "rev-parse", p.Branch))
	require.Equal(t, "new\r\n", appGit(t, auth.RepoURL, "show", head+":"+p.Root+"/metrics.yaml"))
	ref := gitprovider.ProposalRef{Provider: repostore.ProviderGitHub, ID: "17", RepositoryID: "42", SourceBranch: p.Branch, TargetBranch: p.BaseBranch, State: gitprovider.ProposalStateOpen, HeadSHA: head}
	missing := ref
	missing.HeadSHA = ""
	for _, refs := range [][]gitprovider.ProposalRef{{ref, ref}, {missing}} {
		client.refs = refs
		result, err = publish()
		require.ErrorIs(t, err, gitprovider.ErrProposalWriteUncertain)
		require.Nil(t, result)
	}
	client.refs = []gitprovider.ProposalRef{ref}
	result, err = publish()
	require.NoError(t, err)
	require.Equal(t, "17", result.ProposalID)
	require.Equal(t, head, result.BranchHeadSHA)
	require.Equal(t, 1, client.calls)
}

func TestApplicationReviewReservationSurvivesRevocation(t *testing.T) {
	p, g, _ := applicationFixture(t)
	a, err := p.authorize(t.Context(), g)
	require.NoError(t, err)
	client := &reviewClientStub{}
	result := &ProposalResult{Provider: "github", BranchHeadSHA: p.BaseCommit}
	for _, afterReservation := range []bool{false, true} {
		err = a.review(t.Context(), client, result, func() error {
			if g.reserved == afterReservation {
				return ErrProposalAuthorityInvalid
			}
			return nil
		})
		require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
		require.Equal(t, afterReservation, g.reserved)
		require.Zero(t, client.calls)
		require.Empty(t, result.ProposalID)
	}
	err = a.review(t.Context(), client, result, func() error { return nil })
	require.ErrorIs(t, err, gitprovider.ErrProposalWriteUncertain)
	require.Zero(t, client.calls)
}

type applicationDroppedPush struct{ repostore.RemoteGit }

func (applicationDroppedPush) PushRemote(context.Context, string, string, []string, repostore.PushOptions) error {
	return nil
}

func TestApplicationPublicationRequiresConfirmedRemoteHead(t *testing.T) {
	p, g, r := applicationFixture(t)
	a, err := p.authorize(t.Context(), g)
	require.NoError(t, err)
	auth, err := r.ResolveGitAuth(t.Context(), p.Organization, p.DataSource)
	require.NoError(t, err)
	client := &reviewClientStub{}
	publish := func(ctx context.Context, want error) {
		t.Helper()
		result, err := a.publish(ctx, auth, applicationDroppedPush{}, client)
		require.ErrorIs(t, err, want)
		require.Nil(t, result)
		require.False(t, g.reserved)
		require.Zero(t, client.calls)
	}
	publish(providercall.WithCheck(t.Context(), a.check), ErrProposalBranchHeadConflict)
	g.saved = "superseded"
	publish(providercall.WithCheck(t.Context(), a.check), ErrProposalAuthorityInvalid)
	// Even without a dispatch callback the pre-push binding must still match.
	publish(t.Context(), ErrProposalAuthorityInvalid)
	auth.RepoURL = t.TempDir()
	publish(t.Context(), repostore.ErrRepositorySetup)
}

func TestApplicationGitLabDispatchRequiresProviderAccess(t *testing.T) {
	p, g, _ := applicationFixture(t)
	config := []byte(`{"repository":{"id":"42"}}`)
	a := testProposalAuthority("gitlab.com")
	a.AuthoritySource = model.PipelineProposalAuthoritySourceGitLabOAuth
	a.PublicationMode = model.PipelineProposalModeOrganizationService
	a.GitDataSourceSlug = "repo"
	a.GitCredentialSlug = "key"
	a.GitCredentialRevision = "first"
	a.GitConfigurationHash = model.GitConfigurationHash(config)
	a.GitBaseRef = "refs/heads/main"
	a.ProviderRepositoryID = "42"
	p.Authority = a
	var err error
	g.saved, err = p.Digest()
	require.NoError(t, err)
	request := datasourcessvc.GitExecutionAuth{
		GitConfigurationHash: a.GitConfigurationHash, GitWritable: true, DataSourceType: model.DataSourceTypeGitlab,
		GitDataSourceSlug: "repo", GitCredentialSlug: "key", GitCredentialRevision: "first", CredentialReference: "key/first", ConfigJSON: config,
	}
	require.True(t, p.bound(request))
	result, err := ExecuteResolvedApplicationProposal(t.Context(), request, g, p)
	require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
	require.Nil(t, result)
	prepared := &datasourcessvc.GitDataSourceAuth{RepoURL: "https://gitlab.com/team/sales.git", Provider: "gitlab", GitConfigurationHash: a.GitConfigurationHash, GitWritable: true, GitDataSourceSlug: "repo", GitCredentialSlug: "key", GitCredentialRevision: "first"}
	require.True(t, p.matches(prepared))
	prepared.GitCredentialRevision = "second"
	require.False(t, p.matches(prepared))
}

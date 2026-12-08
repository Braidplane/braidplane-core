package pipelinegit

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func TestResolvedProjectGitCleanupRequiresBoundSourceAndClaim(t *testing.T) {
	authorityErr := xerror.New(xerror.KindForbidden, "FIXTURE_AUTHORITY_DENIED", "fixture authority denied")
	for _, test := range []struct {
		name    string
		change  func(*RemoteProjectGitCleanupRequest)
		checked bool
		want    error
	}{
		{name: "live authority must allow dispatch", checked: true, want: authorityErr},
		{name: "wrong credential revision", change: func(r *RemoteProjectGitCleanupRequest) { r.Auth.CredentialReference = "rotated" }, want: authorization.ErrQueuedAuthorityLost},
		{name: "wrong raw configuration", change: func(r *RemoteProjectGitCleanupRequest) { r.Auth.ConfigJSON = []byte(`{}`) }, want: authorization.ErrQueuedAuthorityLost},
		{name: "wrong saved source", change: func(r *RemoteProjectGitCleanupRequest) { r.Auth.GitDataSourceSlug = "another-source" }, want: authorization.ErrQueuedAuthorityLost},
		{name: "read-only source", change: func(r *RemoteProjectGitCleanupRequest) { r.Auth.GitWritable = false }, want: authorization.ErrQueuedAuthorityLost},
		{name: "missing worker claim", change: func(r *RemoteProjectGitCleanupRequest) { r.Claim.JobID = 0 }, want: authorization.ErrQueuedDelegationDenied},
		{name: "file outside the approved directory", change: func(r *RemoteProjectGitCleanupRequest) { r.Args.Files[0].Path = "another/pipeline.yaml" }, want: authorization.ErrQueuedDelegationDenied},
	} {
		t.Run(test.name, func(t *testing.T) {
			const repoURL = "https://git.example.test/fixture/pipelines.git"
			config := []byte(`{"repo_url":"` + repoURL + `"}`)
			digest := model.GitConfigurationHash(config)
			request := RemoteProjectGitCleanupRequest{
				Claim: authorization.DeletedProjectCleanupClaim{JobID: 1, Attempt: 1, AttemptedAt: time.Unix(1, 0)},
				Args: model.ProjectGitCleanupArgs{
					Delegated: true, DataSourceSlug: "fixture-git", Repository: repoURL, Branch: "main", PipelineDir: "pipelines",
					Provider: model.GitProviderBinding{Provider: "git", ConfigDigest: digest, CredentialVersion: "fixture-credential"},
					Files:    []model.ProjectGitCleanupFile{{Path: "pipelines/pipeline.yaml", Commit: strings.Repeat("a", 40)}},
				},
				Auth: datasourcessvc.GitExecutionAuth{
					DataSourceType: model.DataSourceTypeGit, GitWritable: true, GitDataSourceSlug: "fixture-git",
					GitConfigurationHash: digest, CredentialReference: "fixture-credential", ConfigJSON: config,
				},
			}
			require.ErrorIs(t, ExecuteResolvedProjectGitCleanup(t.Context(), request, nil), authorization.ErrQueuedDelegationDenied)
			if test.change != nil {
				test.change(&request)
			}
			checked := false
			err := ExecuteResolvedProjectGitCleanup(t.Context(), request, func(context.Context) error {
				checked = true
				return authorityErr
			})
			require.ErrorIs(t, err, test.want)
			require.Equal(t, test.checked, checked)
		})
	}
}

func TestResolvedManagedGitHubProjectCleanupRequiresExactUnexpiredScope(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		change  func(*RemoteProjectGitCleanupRequest)
		checked bool
	}{
		{name: "valid scope reaches authorization fence", checked: true},
		{name: "missing expiry", change: func(r *RemoteProjectGitCleanupRequest) { r.Auth.GitHubCleanupExpiresAt = nil }},
		{name: "expired token", change: func(r *RemoteProjectGitCleanupRequest) { r.Auth.GitHubCleanupExpiresAt = new(time.Unix(1, 0)) }},
		{name: "read-only token", change: func(r *RemoteProjectGitCleanupRequest) { r.Auth.GitHubContentsPermission = new("read") }},
		{name: "different GitHub repository", change: func(r *RemoteProjectGitCleanupRequest) { r.Args.Provider.GitHubRepositoryName = "fixture/other" }},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := []byte(`{"repository":{"id":"42","name":"pipelines","full_name":"fixture/pipelines","web_url":"https://github.com/fixture/pipelines"}}`)
			digest := model.GitConfigurationHash(config)
			request := RemoteProjectGitCleanupRequest{
				Claim: authorization.DeletedProjectCleanupClaim{JobID: 1, Attempt: 1, AttemptedAt: time.Unix(1, 0)},
				Args: model.ProjectGitCleanupArgs{
					Delegated: true, DataSourceSlug: "fixture-github", Repository: "github.com/fixture/pipelines", Branch: "main", PipelineDir: "pipelines",
					Provider: model.GitProviderBinding{
						Provider: "github", ConfigDigest: digest, CredentialVersion: "fixture-credential", ProviderRepositoryID: "42",
						GitHubInstallationID: 9, GitHubAccountID: 2, GitHubRepositoryName: "fixture/pipelines",
					},
					Files: []model.ProjectGitCleanupFile{{Path: "pipelines/pipeline.yaml", Commit: strings.Repeat("a", 40)}},
				},
				Auth: datasourcessvc.GitExecutionAuth{
					DataSourceType: model.DataSourceTypeGithub, GitWritable: true, GitDataSourceSlug: "fixture-github",
					GitConfigurationHash: digest, CredentialReference: "fixture-credential", ConfigJSON: config,
					GitHubCleanupExpiresAt: new(time.Now().Add(time.Hour)), GitHubContentsPermission: new("write"),
				},
			}
			if test.change != nil {
				test.change(&request)
			}
			checked := false
			err := ExecuteResolvedProjectGitCleanup(t.Context(), request, func(context.Context) error {
				checked = true
				return authorization.ErrQueuedAuthorityLost
			})
			require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			require.Equal(t, test.checked, checked)
		})
	}
}

func TestResolvedManagedGitLabProjectCleanupRequiresExactUnexpiredScope(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		change  func(*RemoteProjectGitCleanupRequest)
		checked bool
	}{
		{name: "verified renewal reaches authorization fence", checked: true},
		{name: "different GitLab repository", change: func(r *RemoteProjectGitCleanupRequest) { r.Auth.ProviderAPI.RepositoryPath = "43" }},
		{name: "different GitLab instance", change: func(r *RemoteProjectGitCleanupRequest) {
			r.Auth.ProviderAPI.APIBaseURL = "https://other.example.test/api/v4"
		}},
		{name: "different credential", change: func(r *RemoteProjectGitCleanupRequest) { r.Auth.CredentialReference = "another/renewed" }},
		{name: "expired GitLab token", change: func(r *RemoteProjectGitCleanupRequest) { r.Auth.ProviderAPI.ExpiresAt = time.Unix(1, 0) }},
		{name: "SSH instead of OAuth", change: func(r *RemoteProjectGitCleanupRequest) {
			r.Auth.CredentialsJSON = []byte(`{"auth_type":"ssh","ssh_private_key":"synthetic"}`)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			config := []byte(`{"repository":{"id":"42","name":"pipelines","full_name":"fixture/pipelines","web_url":"https://gitlab.example.test/prefix/fixture/pipelines"}}`)
			digest := model.GitConfigurationHash(config)
			request := RemoteProjectGitCleanupRequest{
				Claim: authorization.DeletedProjectCleanupClaim{JobID: 1, Attempt: 1, AttemptedAt: time.Unix(1, 0)},
				Args: model.ProjectGitCleanupArgs{
					Delegated: true, DataSourceSlug: "fixture-gitlab", Repository: "https://gitlab.example.test/prefix/fixture/pipelines.git", Branch: "main", PipelineDir: "pipelines",
					Provider: model.GitProviderBinding{
						Provider: "gitlab", ConfigDigest: digest, CredentialVersion: "fixture/original", ProviderRepositoryID: "42", GitLabAccountID: "9",
					},
					Files: []model.ProjectGitCleanupFile{{Path: "pipelines/pipeline.yaml", Commit: strings.Repeat("a", 40)}},
				},
				Auth: datasourcessvc.GitExecutionAuth{
					DataSourceType: model.DataSourceTypeGitlab, GitWritable: true, GitDataSourceSlug: "fixture-gitlab",
					GitConfigurationHash: digest, CredentialReference: "fixture/renewed", ConfigJSON: config,
					GitCredentialSlug: "fixture", GitCredentialRevision: "renewed",
					ProviderAPI: &datasourcessvc.GitProviderAPIAccess{
						RepositoryPath: "42", APIBaseURL: "https://gitlab.example.test/prefix/api/v4", OAuth: true, ExpiresAt: time.Now().Add(time.Hour),
					},
					CredentialsJSON: []byte(`{"auth_type":"https","username":"oauth2","token":"synthetic"}`),
				},
			}
			if test.change != nil {
				test.change(&request)
			}
			checked := false
			err := ExecuteResolvedProjectGitCleanup(t.Context(), request, func(context.Context) error {
				checked = true
				return authorization.ErrQueuedAuthorityLost
			})
			require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			require.Equal(t, test.checked, checked)
		})
	}
}

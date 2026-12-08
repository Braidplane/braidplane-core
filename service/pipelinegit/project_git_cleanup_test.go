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

package pipelinegit

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func TestCleanupBindingRejectsMixedProviderAndInvalidTransport(t *testing.T) {
	config := []byte(`{"repo_url":"https://127.0.0.1/team/daily.git"}`)
	digest := model.GitConfigurationHash(config)
	q := RemoteProjectGitCleanupRequest{
		Claim: authorization.DeletedProjectCleanupClaim{JobID: 1, Attempt: 1, AttemptedAt: time.Unix(1, 0)},
		Args: model.ProjectGitCleanupArgs{
			Delegated: true, DataSourceSlug: "source", Repository: "127.0.0.1/team/daily", Branch: "stable", PipelineDir: "flows",
			Provider: model.GitProviderBinding{Provider: "git", ConfigDigest: digest, CredentialVersion: "writer/1"},
			Files:    []model.ProjectGitCleanupFile{{Path: "flows/daily.yaml", Commit: strings.Repeat("a", 40)}},
		},
		Auth: datasourcessvc.GitExecutionAuth{
			DataSourceType: model.DataSourceTypeGit, GitWritable: true, GitDataSourceSlug: "source",
			GitConfigurationHash: digest, CredentialReference: "writer/1", ConfigJSON: config,
			GitHubCleanupExpiresAt: new(time.Now().Add(time.Hour)),
		},
	}
	checks := 0
	check := func(context.Context) error { checks++; return nil }
	require.ErrorIs(t, ExecuteResolvedProjectGitCleanup(t.Context(), q, check), authorization.ErrQueuedAuthorityLost)
	require.Zero(t, checks)
	q.Auth.GitHubCleanupExpiresAt = nil
	require.ErrorIs(t, ExecuteResolvedProjectGitCleanup(t.Context(), q, check), authorization.ErrQueuedAuthorityLost)
	require.Equal(t, 1, checks)
	q.Auth.CredentialsJSON = []byte(`{"auth_type":"https","username":"fixture"}`)
	require.ErrorContains(t, ExecuteResolvedProjectGitCleanup(t.Context(), q, check), "validate Git destination")
	require.Equal(t, 2, checks)
}

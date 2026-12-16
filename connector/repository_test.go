package connector

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func TestManagedRepositorySelection(t *testing.T) {
	const remote = "https://git.example.test/team/pipelines.git"
	require.True(t, MatchesRepository(model.DataSourceTypeGitlab, "https://git.example.test/team/pipelines", remote))
	require.False(t, MatchesRepository(model.DataSourceTypeGitlab, remote, remote))
	require.True(t, MatchesSnapshotRepository(remote, remote, true))
	require.False(t, MatchesRepository(model.DataSourceTypeGit, "https://git.example.test/team/pipelines", remote))

	_, err := GitExecutionConfigForRepository([]byte("null"), remote)
	require.Error(t, err)
}

func TestGitExecutionConfigForRepositoryPreservesConnectionPolicy(t *testing.T) {
	t.Parallel()

	got, err := GitExecutionConfigForRepository(
		[]byte(`{"repo_url":"https://github.com/acme/auth-source.git","allow_private_hosts":false}`),
		"https://github.com/acme/new-pipelines.git",
	)

	require.NoError(t, err)
	require.JSONEq(t, `{"repo_url":"https://github.com/acme/new-pipelines.git","allow_private_hosts":false}`, string(got))
}

func TestMatchesDelegatedSnapshotRepository(t *testing.T) {
	const clone = "https://git.example.test:8443/gitlab/team/pipelines.git"
	for _, test := range []struct {
		name, expected string
		managedGitLab  bool
		want           bool
	}{
		{"exact clone URL", clone, false, true},
		{"saved GitLab web URL", "https://git.example.test:8443/gitlab/team/pipelines", true, true},
		{"different repository", "https://git.example.test:8443/gitlab/team/unselected", true, false},
		{"different instance", "https://git.example.test:8444/gitlab/team/pipelines", true, false},
		{"plain Git does not accept a different URL", "https://git.example.test:8443/gitlab/team/pipelines", false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := MatchesSnapshotRepository(clone, test.expected, test.managedGitLab); got != test.want {
				t.Fatalf("repository match = %t, want %t", got, test.want)
			}
		})
	}
}

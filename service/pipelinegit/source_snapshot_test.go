package pipelinegit

import "testing"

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
			if got := matchesDelegatedSnapshotRepository(clone, test.expected, test.managedGitLab); got != test.want {
				t.Fatalf("repository match = %t, want %t", got, test.want)
			}
		})
	}
}

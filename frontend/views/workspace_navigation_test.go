package views

import (
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
)

func TestWorkspaceLinksRequireActiveOrganization(t *testing.T) {
	t.Parallel()

	shell := AuthenticatedShellData{ActiveProjectSlug: "ops", ActiveEnvironmentSlug: "prod"}
	require.Equal(t, "/dashboard", DashboardProjectsHref(shell))
	require.Equal(t, "/dashboard", DashboardRunDetailHref(shell, "daily"))
	require.Equal(t, "/dashboard", DashboardPipelinesFilterHref(shell, "status", "failed"))
	require.Equal(t, "/dashboard", DashboardDataSourcesFilterHref(shell, "active"))
	require.Equal(t, "/dashboard", DashboardDataSourceDetailHref(shell, "warehouse"))
	require.Equal(t, "/dashboard", DashboardQueriesForDataSourceHref(shell, "warehouse"))
	require.Equal(t, "/dashboard", DashboardScopeHref(" ", "prod"))
	require.Equal(t, "Dashboard", ShellActiveRouteLabel(nil, " "))
	require.Equal(t, "Settings", ShellActiveRouteLabel(nil, "Settings"))
	require.Equal(t, "ops@example.test", ShellUserDisplay(ShellUserSummary{Email: " ops@example.test "}))
}

func TestProjectRepositoryLinkRequiresKnownSourceAndUsableRemote(t *testing.T) {
	t.Parallel()

	project := api.Project{PipelineBackend: &api.ProjectPipelineBackend{DataSourceSlug: "origin", Repo: "git@git.example.test:ops/sync.git"}}
	controls := ProjectPipelineBackendControls{}
	require.Nil(t, ProjectPipelineBackendExternalURL(project, controls))
	controls.DataSourceOptions = []ProjectPipelineBackendDataSourceOption{{Slug: "origin", Type: "gitlab"}}
	link := ProjectPipelineBackendExternalURL(project, controls)
	require.NotNil(t, link)
	require.Equal(t, "https://git.example.test/ops/sync", link.Href)
	require.Equal(t, "Open GitLab", link.Label)
	for _, remote := range []string{"", "ops/sync", "git@host:.git", "ssh://git.example.test/", "https://:443/ops", "ftp://git.example.test/ops"} {
		project.PipelineBackend.Repo = remote
		require.Nil(t, ProjectPipelineBackendExternalURL(project, controls), remote)
	}
}

func TestRuntimeTargetSelectionRejectsUnavailableCatalogEntry(t *testing.T) {
	t.Parallel()

	require.Empty(t, SelectedCatalogEnvironmentSlug([]api.Environment{{Slug: "prod"}}, "stage"))
	require.Equal(t, "/orgs/acme/projects/ops/environments", ProjectEnvironmentSelectionHref("acme", "ops", "", ""))
	require.Equal(t, "No runtime target selected", ShellEnvironmentRiskLabel("", false))
	require.Equal(t, "Custom protected runtime target.", EnvironmentRiskSummary("preview", true))
	require.Equal(t, "Custom runtime target.", EnvironmentRiskSummary("preview", false))
}

func TestDashboardOverflowUsesSingularAndPluralIssueCounts(t *testing.T) {
	t.Parallel()

	require.Empty(t, DashboardHiddenIssueLabel(0))
	require.Equal(t, "1 more issue is available on the owning page.", DashboardHiddenIssueLabel(1))
	require.Equal(t, "2 more issues are available on the owning page.", DashboardHiddenIssueLabel(2))
}

package inventory_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/instanceadmins"
	"github.com/Braidplane/braidplane-core/service/instanceadminsvc"
)

func TestOrganizationResourceInventory(t *testing.T) {
	fixture := newFixture(t)
	_, err := fixture.pool.Exec(t.Context(), `
		INSERT INTO projects (organization_id,slug,name,pipeline_backend_repo)
			SELECT id,'project-a','Project A','fixture-private-repo' FROM organizations WHERE slug='org-a'
			UNION ALL SELECT id,'project-b','Project B',NULL FROM organizations WHERE slug='org-a'
			UNION ALL SELECT id,'project-c','Project C',NULL FROM organizations WHERE slug='org-b';
		INSERT INTO credentials (organization_id,slug,kind,credential_type,status,encrypted_payload)
			SELECT id,'fixture-credential','static_secret','environment_secret','active',
				convert_to('fixture-credential-ciphertext','UTF8') FROM organizations;
		INSERT INTO data_sources (organization_id,credential_id,slug,name,type,config,is_active)
			SELECT o.id,c.id,'source-' || right(o.slug,1),'Source ' || right(o.slug,1),'postgres',
				'{"host":"fixture-private.example.test"}',o.slug='org-a'
			FROM organizations o JOIN credentials c ON c.organization_id=o.id;
		INSERT INTO data_sources (organization_id,credential_id,slug,name,type,config,deleted_at)
			SELECT o.id,c.id,'removed-source','Removed source','postgres','{}',now()
			FROM organizations o JOIN credentials c ON c.organization_id=o.id WHERE o.slug='org-a';
		INSERT INTO environments (organization_id,slug,name)
			SELECT id,'dev','Development' FROM organizations
			UNION ALL SELECT id,'prod','Production' FROM organizations WHERE slug='org-a';
		INSERT INTO project_environments (organization_id,project_id,environment_id)
			SELECT p.organization_id,p.id,e.id FROM projects p
			JOIN environments e ON e.organization_id=p.organization_id
			WHERE e.slug='dev' OR p.slug='project-a';
		INSERT INTO pipeline_specs (project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit)
			SELECT id,'shared','Pipeline ' || right(slug,1),'{"fixture":"fixture-private-spec"}',
				'fixture/private-path.yml','main','commit' FROM projects;
		INSERT INTO pipeline_versions (project_id,pipeline_slug,spec_hash)
			SELECT id,'shared',repeat(right(slug,1),64) FROM projects;
		INSERT INTO pipeline_deployments (project_environment_id,project_id,pipeline_slug,current_version_id,deployed_by_actor_type)
			SELECT pe.id,pe.project_id,'shared',v.id,'member'
			FROM project_environments pe JOIN pipeline_versions v ON v.project_id=pe.project_id;
		INSERT INTO pipeline_execution_controls (project_id,project_environment_id,pipeline_slug,paused)
			SELECT pe.project_id,pe.id,'shared',true FROM project_environments pe
			JOIN projects p ON p.id=pe.project_id
			JOIN environments e ON e.id=pe.environment_id
			WHERE p.slug='project-a' AND e.slug='dev';
	`)
	require.NoError(t, err)

	const (
		orgA = inventoryPath + "/organizations/org-a"
		orgB = inventoryPath + "/organizations/org-b"
	)
	for _, tc := range []struct {
		resource, key, a, b string
	}{
		{"projects", "slug", "project-a", "project-c"},
		{"data-sources", "slug", "source-a", "source-b"},
		{"pipelines", "project_slug", "project-a", "project-c"},
		{"deployments", "project_slug", "project-a", "project-c"},
	} {
		t.Run(tc.resource, func(t *testing.T) {
			for _, scope := range []struct{ path, want, other string }{{orgA, tc.a, tc.b}, {orgB, tc.b, tc.a}} {
				path := scope.path + "/" + tc.resource
				raw := fixture.get(t, path, fixture.operator, http.StatusOK)
				items := decode[struct{ Items []map[string]any }](t, raw).Items
				require.NotEmpty(t, items)
				require.Equal(t, scope.want, items[0][tc.key])
				for _, item := range items {
					require.NotEqual(t, scope.other, item[tc.key])
				}
				for _, private := range []string{"fixture-private", "fixture-credential", "removed-source", `"id":`, `"config":`, "current_version_id"} {
					require.NotContains(t, string(raw), private)
				}
			}
			for _, token := range []string{fixture.ordinary, fixture.organizationAdmin, fixture.apiKey} {
				fixture.get(t, orgA+"/"+tc.resource, token, http.StatusForbidden)
			}
			require.JSONEq(t, `{"items":[]}`, string(fixture.get(t, inventoryPath+"/organizations/missing/"+tc.resource, fixture.operator, http.StatusOK)))
		})
	}

	projects := decode[api.ProjectListResponse](t, fixture.get(t, "/api/organizations/org-a/projects", fixture.operator, http.StatusOK))
	require.Len(t, projects.Projects, 2)
	fixture.get(t, "/api/organizations/org-b/projects", fixture.operator, http.StatusForbidden)
	sources := decode[api.InventoryDataSourcePage](t, fixture.get(t, orgA+"/data-sources", fixture.operator, http.StatusOK))
	require.Len(t, sources.Items, 1)
	require.True(t, sources.Items[0].Active)
	require.Equal(t, "not_imported", sources.Items[0].SchemaImportStatus)

	pipelines := decode[api.InventoryPipelinePage](t, fixture.get(t, orgA+"/pipelines?limit=1", fixture.operator, http.StatusOK))
	require.Equal(t, new("project-a:shared"), pipelines.NextCursor)
	require.Equal(t, "synced", pipelines.Items[0].SyncStatus)
	pipelines = decode[api.InventoryPipelinePage](t, fixture.get(t, orgA+"/pipelines?limit=1&cursor=project-a%3Ashared", fixture.operator, http.StatusOK))
	require.Len(t, pipelines.Items, 1)
	require.Equal(t, "project-b", pipelines.Items[0].ProjectSlug)
	require.Nil(t, pipelines.NextCursor)

	deployments := decode[api.InventoryDeploymentPage](t, fixture.get(t, orgA+"/deployments?limit=1", fixture.operator, http.StatusOK))
	require.Equal(t, new("project-a:dev:shared"), deployments.NextCursor)
	require.True(t, deployments.Items[0].Paused)
	require.Equal(t, strings.Repeat("a", 64), deployments.Items[0].VersionSpecHash)
	deployments = decode[api.InventoryDeploymentPage](t, fixture.get(t, orgA+"/deployments?limit=1&cursor=project-a%3Adev%3Ashared", fixture.operator, http.StatusOK))
	require.Equal(t, new("project-a:prod:shared"), deployments.NextCursor)
	require.False(t, deployments.Items[0].Paused)
	deployments = decode[api.InventoryDeploymentPage](t, fixture.get(t, orgA+"/deployments?limit=1&cursor=project-a%3Aprod%3Ashared", fixture.operator, http.StatusOK))
	require.Len(t, deployments.Items, 1)
	require.Equal(t, "project-b", deployments.Items[0].ProjectSlug)
	require.Nil(t, deployments.NextCursor)
	fixture.get(t, orgA+"/deployments?cursor=invalid%40cursor", fixture.operator, http.StatusBadRequest)
	fixture.get(t, inventoryPath+"/organizations/bad%40example.test/projects", fixture.operator, http.StatusBadRequest)
	auditOffset := fixture.audit.Len()
	fixture.get(t, inventoryPath+"/organizations/ORG-A/projects", fixture.operator, http.StatusBadRequest)
	require.NotContains(t, fixture.audit.String()[auditOffset:], "target_organization_slug")

	roleChanges, err := instanceadminsvc.New(postgres.NewTransactionManager(fixture.pool), instanceadmins.NewRepository())
	require.NoError(t, err)
	require.NoError(t, roleChanges.Revoke(t.Context(), "operator"))
	fixture.get(t, orgA+"/deployments", fixture.operator, http.StatusForbidden)

	log := fixture.audit.String()
	require.Contains(t, log, `"action":"listInventoryDeployments","target_scope":"organization","actor_type":"user","actor_slug":"operator","outcome":"success","http.status_code":200,"target_organization_slug":"org-b"`)
	require.Contains(t, log, `"action":"listInventoryDeployments","target_scope":"organization","actor_type":"user","actor_slug":"operator","outcome":"error","http.status_code":403,"target_organization_slug":"org-a"`)
	for _, private := range []string{"project-a:prod:shared", "invalid@cursor", "bad@example.test", "bad%40example.test", "fixture-credential", "fixture-private", "Pipeline A"} {
		require.NotContains(t, log, private)
	}
}

package e2e

import (
	"context"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
)

type unavailableRepositorySetupPolicy struct{}

func (unavailableRepositorySetupPolicy) CheckSetup(context.Context, slug.Slug, slug.Slug) error {
	panic("a setup read must not start setup")
}

func (unavailableRepositorySetupPolicy) CreateRepositorySource(context.Context, projectssvc.RepositorySourceService, slug.Slug, slug.Slug, model.EventActor, *datasourcessvc.CreateParams) (*datasourcessvc.DataSource, error) {
	panic("a setup read must not create a repository source")
}

func checkRepositorySetup(t *testing.T, db *pgxpool.Pool, user, writer, machine, native string, request func(*testing.T, string, string, string, string, int) string) {
	t.Helper()
	const org, foreign = "/organizations/first", "/organizations/second"
	const current = "/projects/visible/repository-setup"
	const attempt = "/projects/visible/repository-setups/fixture-repo"
	exec := func(sql string) {
		t.Helper()
		_, err := db.Exec(t.Context(), sql)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO project_repository_setups (organization_id,project_id,slug,request,result,status)
VALUES (10,11,'fixture-repo','{"provider":"github","owner":"fixture","repository_name":"local-repo","create_private_repository":true}',
        '{"repository_url":"https://synthetic-user:synthetic-secret@git.example.test/local.git?token=synthetic-secret"}','repository_created'),
       (20,21,'fixture-repo','{"provider":"github","owner":"fixture","repository_name":"foreign-repo","create_private_repository":true}',
        '{"repository_url":"https://git.example.test/foreign.git"}','repository_created');
`)
	for _, token := range []string{user, machine} {
		body := request(t, http.MethodGet, org+current, token, "", http.StatusOK)
		require.Contains(t, body, "https://git.example.test/local.git")
		require.NotContains(t, body, "synthetic-secret")
		request(t, http.MethodGet, org+attempt, token, "", http.StatusForbidden)
		request(t, http.MethodGet, foreign+current, token, "", http.StatusUnauthorized)
	}
	require.Contains(t, request(t, http.MethodGet, org+current, native, "", http.StatusOK), "synthetic-secret")
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,19,NULL,14,'resource','project_repository_setups',authorization_id
FROM project_repository_setups WHERE organization_id=10 AND project_id=11
UNION ALL SELECT 10,NULL,15,14,'resource','project_repository_setups',authorization_id
FROM project_repository_setups WHERE organization_id=10 AND project_id=11;
`)
	for _, token := range []string{user, machine} {
		body := request(t, http.MethodGet, org+attempt, token, "", http.StatusOK)
		require.Contains(t, body, "local-repo")
		require.NotContains(t, body, "synthetic-secret")
		request(t, http.MethodGet, org+"/projects/hidden/repository-setups/fixture-repo", token, "", http.StatusForbidden)
		request(t, http.MethodGet, foreign+attempt, token, "", http.StatusUnauthorized)
	}
	request(t, http.MethodPost, org+current, writer, "{}", http.StatusForbidden)
	request(t, http.MethodPost, org+current+"/abandon", machine, "{}", http.StatusForbidden)
}

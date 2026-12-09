package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

type pipelineBackendTemplateReviewerFixture interface {
	SupportsPipelineBackendTemplateReview() bool
	ReviewPipelineBackendTemplate(context.Context, slug.Slug, slug.Slug, model.SetProjectPipelineBackend) (projectssvc.PipelineBackendTemplateReview, error)
}

func (f *projectBackendAdoptionFixture) SupportsPipelineBackendTemplateReview() bool {
	reviewer, ok := f.adopt.(pipelineBackendTemplateReviewerFixture)
	return ok && reviewer.SupportsPipelineBackendTemplateReview()
}

func (f *projectBackendAdoptionFixture) ReviewPipelineBackendTemplate(ctx context.Context, org, project slug.Slug, params model.SetProjectPipelineBackend) (projectssvc.PipelineBackendTemplateReview, error) {
	return f.adopt.(pipelineBackendTemplateReviewerFixture).ReviewPipelineBackendTemplate(ctx, org, project, params)
}

type backendTemplateRepositoryFixture struct {
	bootstrap func(context.Context, pipelinegit.RepositoryBootstrapOperation) (*pipelinegit.RepositoryBootstrapResult, error)
	cleanup   bool
}

func (f *backendTemplateRepositoryFixture) ValidateRepository(context.Context, slug.Slug, slug.Slug, string) error {
	panic("unexpected validation for repository template creation")
}

func (f *backendTemplateRepositoryFixture) BootstrapRepository(ctx context.Context, operation pipelinegit.RepositoryBootstrapOperation) (*pipelinegit.RepositoryBootstrapResult, error) {
	return f.bootstrap(ctx, operation)
}

func (f *backendTemplateRepositoryFixture) DeleteRepository(context.Context, pipelinegit.RepositoryBootstrapOperation) error {
	f.cleanup = true
	return nil
}

func checkPipelineBackendTemplateReview(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, fixture *projectBackendAdoptionFixture,
	pipelineStore pipelinesvc.PipelineStore, request func(*testing.T, string, string, string, string, int) string,
	reader, writer, browser string, modern, legacy mcpFixtureCall,
) {
	t.Helper()
	const (
		org                         = "first"
		project                     = "backend-template-project"
		source                      = "backend-template-source"
		path                        = "/organizations/first/projects/" + project + "/pipeline-backend"
		reviewPath                  = path + "/template-review"
		reviewTool                  = "prepare_project_pipeline_backend_template"
		repository                  = "https://github.com/acme/template-pipelines.git"
		commit                      = "1111111111111111111111111111111111111111"
		syntheticProviderCredential = "synthetic-template-placeholder"
	)
	ctx := t.Context()
	stored, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner: credentialssvc.CredentialOwner{OrgSlug: org, DataSourceSlug: source}, CredentialType: credentialssvc.StaticCredentialTypeGit,
		PlaintextJSON: []byte(`{"auth_type":"https","token":"` + syntheticProviderCredential + `"}`), Actor: model.SystemEventActor(),
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO data_sources(organization_id,credential_id,name,slug,type,is_active,config)
SELECT 10,id,'Fixture GitHub source',$1,'github',true,'{"repo_url":"https://github.com/acme/connection.git","repository":{"web_url":"https://github.com/acme/connection"}}'
FROM credentials WHERE organization_id=10 AND slug=$2`, source, stored.Slug)
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO projects(organization_id,name,slug) VALUES(10,'Template backend fixture',$1)`, project)
	require.NoError(t, err)
	_, err = db.Exec(ctx, `
INSERT INTO roles(id,organization_id,name,slug) VALUES(7491,10,'Template review fixture','backend-template-review');
INSERT INTO permissions(resource,action) VALUES ('projects','read'),('projects','update'),('datasources','read'),('pipelines','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id) SELECT 7491,id FROM permissions
 WHERE (resource,action) IN (('projects','read'),('projects','update'),('datasources','read'),('pipelines','update'));
INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id)
 SELECT 10,19,7491,'resource','projects',id FROM projects WHERE organization_id=10 AND slug='backend-template-project'
 UNION ALL SELECT 10,19,7491,'resource','datasources',id FROM data_sources WHERE organization_id=10 AND slug='backend-template-source';`)
	require.NoError(t, err)

	calls := 0
	manager := &backendTemplateRepositoryFixture{bootstrap: func(ctx context.Context, operation pipelinegit.RepositoryBootstrapOperation) (*pipelinegit.RepositoryBootstrapResult, error) {
		require.NoError(t, providercall.Check(ctx))
		calls++
		require.Equal(t, pipelinegit.RepositoryBootstrapOperation{
			OrganizationSlug: org, DataSourceSlug: source, Owner: "acme", Name: "template-pipelines",
			DefaultBranch: "main", PipelineDir: "pipelines",
		}, operation)
		return &pipelinegit.RepositoryBootstrapResult{RepositoryID: "23", RemoteURL: repository, FirstCommitSHA: commit}, nil
	}}
	executor := projectBackendSnapshotFunc(func(checkCtx context.Context, operation pipelinegit.RemoteSourceRequest) (*pipelinegit.RemoteSourceSnapshot, error) {
		require.NoError(t, providercall.Check(checkCtx))
		require.Equal(t, slug.Slug(source), operation.DataSourceSlug)
		require.Contains(t, string(operation.Auth.ConfigJSON), repository)
		return &pipelinegit.RemoteSourceSnapshot{SourceRepo: new(repository), SourceRef: new("refs/heads/main"), LastAppliedCommit: new(commit)}, nil
	})
	fixture.adopt = projectssvc.New(stack.Txm, projects.NewRepository(), nil, nil, stack.Service(t, nil),
		pipelineStore, nil, manager, nil, projectssvc.WithRemotePipelineBackendExecution(executor, 1<<20))
	t.Cleanup(func() { fixture.adopt = nil })

	const body = `{"data_source_slug":"backend-template-source","provider_owner":"acme","repository_name":"template-pipelines","tracked_branch":"main","pipeline_dir":"pipelines"}`
	args := `{"path":{"project_slug":"backend-template-project"},"body":` + body + `}`
	request(t, http.MethodPost, reviewPath, reader, body, http.StatusForbidden)
	requireMCPErrorCode(t, modern(reader, reviewTool, args, http.StatusOK), "AUTH_FORBIDDEN")
	rest := request(t, http.MethodPost, reviewPath, writer, body, http.StatusOK)
	for _, call := range []mcpFixtureCall{modern, legacy} {
		require.JSONEq(t, rest, mcpStructuredResult(t, call(writer, reviewTool, args, http.StatusOK)))
	}
	require.NotContains(t, rest, syntheticProviderCredential)
	require.Zero(t, calls)

	confirm := func(review string) string {
		t.Helper()
		var result api.ProjectPipelineBackendTemplateReview
		require.NoError(t, json.Unmarshal([]byte(review), &result))
		require.Contains(t, result.ReviewUrl, "/orgs/first/projects/"+project+"/pipeline-backend/template-review?")
		return body[:len(body)-1] + `,"mode":"create_from_template","template_review_digest":"` + result.ReviewDigest + `"}`
	}
	request(t, http.MethodPut, path, writer, confirm(rest), http.StatusForbidden)
	_, err = db.Exec(ctx, "UPDATE data_sources SET connection_test_revision=connection_test_revision+1 WHERE organization_id=10 AND slug=$1", source)
	require.NoError(t, err)
	request(t, http.MethodPut, path, browser, confirm(rest), http.StatusConflict)
	require.Zero(t, calls)
	fresh := request(t, http.MethodPost, reviewPath, writer, body, http.StatusOK)
	request(t, http.MethodPut, path, browser, confirm(fresh), http.StatusOK)
	require.Equal(t, 1, calls)
	require.False(t, manager.cleanup)

	var savedRepo, savedCommit string
	require.NoError(t, db.QueryRow(ctx, "SELECT pipeline_backend_repo,pipeline_backend_first_commit_sha FROM projects WHERE organization_id=10 AND slug=$1", project).Scan(&savedRepo, &savedCommit))
	require.Equal(t, "github.com/acme/template-pipelines", savedRepo)
	require.Equal(t, commit, savedCommit)
}

package queriessvc_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

type reportExecutor struct {
	t     *testing.T
	calls int
}

func (e *reportExecutor) ExecuteConnector(ctx context.Context, r queriessvc.ConnectorExecutionRequest) (*result.ExecutionResult, error) {
	e.calls++
	_, config, err := r.BindQueuedManagedGit(ctx)
	require.NoError(e.t, err)
	require.Contains(e.t, string(config), "https://gitlab.example.test/team/project.git")
	require.Empty(e.t, r.Parameters)
	return result.NewObjectRowsResult("gitlab", &result.ObjectRowsResult{ObjectType: "issues", Operation: "project_report", Rows: []map[string]any{}, ColumnNames: []string{"project_id", "iid", "state", "updated_at"}}, 0, nil), nil
}

func TestProjectReportDispatch(t *testing.T) {
	c := &credentialssvc.CredentialMetadata{Kind: credentialssvc.CredentialKindOAuth2Grant, Slug: "access", Status: credentialssvc.CredentialStatusActive, UpdatedAt: time.Now()}
	c.OAuth.Provider = "gitlab"
	c.OAuth.Account.ID = "21"
	c.OAuth.Scopes = []string{"read_api", "read_repository", "read_user"}
	c.OAuth.AccessTokenExpiresAt = time.Now().Add(time.Hour)
	saved := &datasourcessvc.DataSource{Slug: "selected-project", Type: model.DataSourceTypeGitlab, IsActive: true, ReadOnly: true, Credential: c, Config: json.RawMessage(`{"repository":{"id":"42","full_name":"team/project","web_url":"https://gitlab.example.test/team/project","default_branch":"main"}}`)}
	ds := &fakes.DataSourceService{FindBySlugFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.DataSource, error) { return saved, nil }}
	authCalls := 0
	ds.ResolveGitExecutionAuthFn = func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitExecutionAuth, error) {
		authCalls++
		return &datasourcessvc.GitExecutionAuth{GitConfigurationHash: model.GitConfigurationHash(saved.Config), DataSourceType: saved.Type, CredentialReference: credentialssvc.RuntimeCredentialVersion(c.Slug, c.UpdatedAt), GitLabFileRead: &datasourcessvc.GitLabFileRead{AccountID: "21"}, CredentialsJSON: []byte(`{"username":"oauth2","token":"synthetic"}`)}, nil
	}
	exec := &reportExecutor{t: t}
	svc, err := queriessvc.NewWithExecutionLimits(&testutil.FakeTransactionManager{}, &testutil.FakeQueryRepository{}, ds, exec, newFakeCredentialService(), &testutil.FakeClock{}, testExecutionLimits(), eventtest.NewProducer(&fakeQueryEventRecorder{}))
	require.NoError(t, err)
	query := map[string]any{"type": "git", "operation": "project_report", "object_type": "issues", "updated_from": "2026-01-01T00:00:00Z", "updated_before": "2026-01-02T00:00:00Z"}
	_, err = svc.ExecuteInline(t.Context(), "acme", saved.Slug, query, nil)
	require.Error(t, err)
	require.Zero(t, authCalls)
	manual := authorization.WithQueuedJobID(t.Context(), 1)
	_, err = svc.ExecuteInline(manual, "acme", saved.Slug, query, nil)
	require.Error(t, err)
	require.Zero(t, authCalls)
	denied := authorization.WithStandingCompletionPublication(t.Context(), 1, func(context.Context, postgres.DBTX) error { return authorization.ErrQueuedAuthorityLost })
	_, err = svc.ExecuteInline(denied, "acme", saved.Slug, query, nil)
	require.Error(t, err)
	require.Zero(t, authCalls)
	ctx := authorization.WithStandingCompletionPublication(t.Context(), 1, func(context.Context, postgres.DBTX) error { return nil })
	_, err = svc.ExecuteInline(ctx, "acme", saved.Slug, query, nil)
	require.NoError(t, err)
	require.Equal(t, 1, exec.calls)
	require.Equal(t, 1, authCalls)
	c.OAuth.Scopes = []string{"read_repository"}
	_, err = svc.ExecuteInline(ctx, "acme", saved.Slug, query, nil)
	require.Error(t, err)
	require.Equal(t, 1, authCalls)
	require.Equal(t, 1, exec.calls)
}

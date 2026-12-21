package queriessvc

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	pg "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/stretchr/testify/require"
)

type applicationExecutor func(context.Context, ConnectorExecutionRequest) (*result.ExecutionResult, error)

func (f applicationExecutor) ExecuteConnector(ctx context.Context, r ConnectorExecutionRequest) (*result.ExecutionResult, error) {
	return f(ctx, r)
}

type applicationSources struct {
	datasourcessvc.Service
	calls  int
	source *datasourcessvc.DataSource
}

func (s *applicationSources) FindBySlug(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.DataSource, error) {
	s.calls++
	return s.source, nil
}

func TestReadApplication(t *testing.T) {
	ref := func(kind string, name slug.Slug) authorization.ApplicationTarget {
		return authorization.ApplicationTarget{ID: kind + ":" + name.String(), Target: model.AuthorizationTarget{Kind: kind, Slug: name}}
	}
	a := authorization.ApplicationAccess{
		User: "reader", Source: authorization.SourceSession, Organization: "tenant", PrincipalID: "member:1", EnvironmentID: "dev", OrganizationID: "1", Operation: "readApplicationDetail",
		Project: ref("projects", "sales"), Application: ref("applications", "daily"), Live: []authorization.ApplicationBinding{{Source: ref("datasources", "ledger"), Query: ref("queries", "total")}},
	}
	a.Application.Target.ProjectSlug = "sales"
	a.Application.Target.EnvironmentSlug = "dev"
	a.Environment.Target.EnvironmentSlug = "dev"
	a.Live[0].Query.Target.DataSourceSlug = "ledger"
	permissions := []string{"applications:view", "applications:use", "queries:execute", "datasources:read"}
	policy, err := authorization.New(nil, func(_ context.Context, _, _, _ slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		return model.AuthorizationFacts{PrincipalID: "member:1", OrganizationID: "1", Valid: true, TargetID: target.Kind + ":" + target.Slug.String(), ProjectID: "sales", EnvironmentID: "dev", Bindings: []model.AuthorizationBinding{{Scope: "organization", ScopeID: "1", Permissions: permissions}}}, nil
	})
	require.NoError(t, err)
	ds := &datasourcessvc.DataSource{Slug: "ledger", ReadOnly: true, IsActive: true, Type: model.DataSourceTypePostgres, Config: []byte(`{"database":"reporting"}`)}
	saved := func(sql string) json.RawMessage {
		stmt, err := json.Marshal(map[string]string{"type": "postgres", "sql": sql})
		require.NoError(t, err)
		data, err := json.Marshal(map[string]string{"statement": string(stmt)})
		require.NoError(t, err)
		return data
	}
	const sql = `SELECT "id", "category" FROM ONLY "finance"."sales" WHERE "category" = {{category}} ORDER BY "id"`
	repo := &runtimeCredentialQueryRepo{query: &queries.Query{Slug: "total", Data: saved(sql)}, params: []*queries.QueryParameter{{Name: "category", DataType: "text", IsRequired: true}}}
	sources := &applicationSources{source: ds}
	s := &service{
		txm: testutil.FakeTransactionManager{}, repo: repo, datasourcesSvc: sources,
		credentials: &recordingCredentialService{version: "first", payload: []byte(`{"username":"reports","password":"fixture"}`)},
		limits:      ExecutionLimits{QueryTimeout: time.Minute, ConnectorTimeout: time.Minute, MaxResultRows: 20, MaxResponseBytes: 2 << 20, ConnectorConcurrencyPerDataSource: 2},
	}
	plan := ApplicationRead{
		Access: a, Select: pg.ReportingSelect{Role: "reports", Schema: "finance", Table: "sales", Key: "id", Columns: []string{"id", "category"}, Filters: []string{"category"}},
		Current: func(context.Context) error { return nil }, QueryDigest: ApplicationQueryDigest(repo.query.Data, []*QueryParameter{{Name: "category", DataType: ParameterDataTypeText, IsRequired: true}}), ConfigDigest: jsonPayloadVersion(ds.Config),
	}
	values := map[string]any{"category": "Joe's"}
	calls := 0
	revoke, hidden, drift := false, false, false
	exec := applicationExecutor(func(ctx context.Context, r ConnectorExecutionRequest) (*result.ExecutionResult, error) {
		calls++
		require.True(t, r.Limits.ReadOnly)
		require.Equal(t, 20, r.Limits.MaxResultRows)
		require.Equal(t, int64(1<<20), r.Limits.MaxResponseBytes)
		require.Equal(t, 2, r.ConcurrencyLimit)
		require.Equal(t, "Joe's", r.Parameters["category"].Value)
		require.NotContains(t, string(r.StatementJSON), "Joe")
		if drift {
			ds.ReadOnly = false
		}
		if revoke {
			permissions = nil
		}
		row := map[string]any{"id": 1, "category": "Joe's"}
		if hidden {
			row["hidden"] = "private"
		}
		return result.NewSQLResult("postgres", &result.SQLResult{ColumnNames: plan.Select.Columns, RowCount: 1, Rows: []map[string]any{row}}, 1, nil), nil
	})
	s.connectorExecutor = exec
	wrapped := NewServiceWithLogging(s, slog.Default())
	read := func(allowed bool, want int) {
		t.Helper()
		rows, err := wrapped.ReadApplication(t.Context(), policy, plan, values)
		if allowed {
			require.NoError(t, err)
			require.Len(t, rows, 1)
		} else {
			require.ErrorIs(t, err, authorization.ErrApplicationUnavailable)
			require.Nil(t, rows)
			require.NotContains(t, err.Error(), "private")
		}
		require.Equal(t, want, calls)
	}
	for _, op := range []string{"listApplicationAttempts", "inspectApplicationEvidence", "inspectApplicationBindings", "openApplication", "unknown"} {
		plan.Access.Operation = op
		read(false, 0)
	}
	plan.Access.Operation = "readApplicationDetail"
	read(true, 1)
	// One lookup at entry, one before dispatch and one before release.
	require.Equal(t, 3, sources.calls)
	creds := s.credentials.(*recordingCredentialService)
	creds.version = ""
	read(false, 1)
	creds.version = "first"
	checks := 0
	plan.Current = func(context.Context) error {
		checks++
		if checks == 2 {
			creds.version = "rotated"
		}
		return nil
	}
	read(false, 1)
	require.Equal(t, 2, checks)
	plan.Current = func(context.Context) error { return nil }
	for _, other := range []string{strings.Replace(sql, "FROM ONLY", "FROM", 1), "DELETE FROM sales", sql + " FOR UPDATE", sql + "; SELECT 1", "SELECT now()", "WITH x AS (DELETE FROM sales) SELECT * FROM x"} {
		repo.query.Data = saved(other)
		plan.QueryDigest = ApplicationQueryDigest(repo.query.Data, []*QueryParameter{{Name: "category", DataType: ParameterDataTypeText, IsRequired: true}})
		read(false, 1)
	}
	repo.query.Data = saved(sql)
	read(false, 1)
	plan.QueryDigest = ApplicationQueryDigest(repo.query.Data, []*QueryParameter{{Name: "category", DataType: ParameterDataTypeText, IsRequired: true}})
	values["credentials"] = "private"
	read(false, 1)
	delete(values, "credentials")
	values["category"] = 1
	read(false, 1)
	values["category"] = "Joe's"
	ds.Type = model.DataSourceTypeMySQL
	read(false, 1)
	ds.Type = model.DataSourceTypePostgres
	ds.ReadOnly = false
	read(false, 1)
	ds.ReadOnly = true
	plan.Access.Operation = "exportApplication"
	read(false, 1)
	plan.Access.Operation = "readApplicationDetail"
	hidden = true
	read(false, 2)
	hidden = false
	drift = true
	read(false, 3)
	drift = false
	ds.ReadOnly = true
	revoke = true
	read(false, 4)
	read(false, 4)
}
